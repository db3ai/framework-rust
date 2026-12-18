//! Application-owned agent declarations and overrides of repository-backed agents.

use super::defined_agent::valid_agent_name;
use super::{
	render_agent_instructions, Agent, AgentContextField, AgentDescription, AgentOptions, Ai,
	AiError, AiFuture, ErrorKind, FileAgentStore, ReasoningEffort, Tool,
};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Trusted application values and the inherited prompt or registered tools.
pub struct AgentSpecInput<'a, T> {
	pub context: &'a Map<String, Value>,
	pub base: T,
}

/// Builds instructions asynchronously once per binding using the rendered base prompt.
pub type AgentInstructionsBuilder =
	Arc<dyn for<'a> Fn(AgentSpecInput<'a, &'a str>) -> AiFuture<'a, String> + Send + Sync>;

/// Selects tools once per binding using the available base tools.
pub type AgentToolSelector =
	Arc<dyn Fn(AgentSpecInput<'_, Vec<Arc<dyn Tool>>>) -> Vec<Arc<dyn Tool>> + Send + Sync>;

/// Fixed instructions or an application-owned instruction builder.
pub enum AgentInstructions {
	Text(String),
	Build(AgentInstructionsBuilder),
}

/// A fixed tool list or an application-owned selector.
pub enum AgentTools {
	Fixed(Vec<Arc<dyn Tool>>),
	Select(AgentToolSelector),
}

/// A code agent, optionally based on the current files of an existing agent.
/// Omitted fields inherit. An explicit empty context or tool list replaces the file value.
#[derive(Default)]
pub struct AgentSpec {
	pub name: String,
	pub from: Option<String>,
	pub title: Option<String>,
	pub description: Option<String>,
	pub model: Option<String>,
	pub max_turns: Option<usize>,
	pub reasoning_effort: Option<ReasoningEffort>,
	pub context: Option<Vec<AgentContextField>>,
	pub instructions: Option<AgentInstructions>,
	pub tools: Option<AgentTools>,
}

impl FileAgentStore {
	/// Lists files and code declarations without running builders or opening a provider.
	/// A derivative replaces the raw entry and retains its file path and revision.
	pub fn describe_agents(&self, specs: &[AgentSpec]) -> Result<Vec<AgentDescription>, AiError> {
		let sources: BTreeMap<_, _> = self
			.list()?
			.iter()
			.map(|stored| (stored.definition.name.clone(), stored.description()))
			.collect();
		let mut visible = sources.clone();
		for spec in specs {
			spec.validate()?;
			let source = spec
				.from
				.as_ref()
				.and_then(|name| sources.get(name))
				.cloned();
			visible.insert(spec.name.clone(), spec.describe(source.unwrap_or_default()));
			if let Some(from) = &spec.from {
				if from != &spec.name
					&& visible.get(from).is_some_and(|entry| entry.kind == "files")
				{
					visible.remove(from);
				}
			}
		}
		Ok(visible.into_values().collect())
	}

	/// Resolves a matching code declaration before falling back to the current agent files.
	pub async fn bind_agent(
		&self,
		name: &str,
		specs: &[AgentSpec],
		ai: Arc<Ai>,
		context: &Map<String, Value>,
		registered: &HashMap<String, Arc<dyn Tool>>,
	) -> Result<Agent, AiError> {
		if let Some(spec) = specs.iter().find(|spec| spec.name == name) {
			return spec.bind(self, ai, context, registered).await;
		}
		let stored = self
			.read(name)?
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "Agent files were not found."))?;
		stored.bind(ai, context, registered)
	}
}

impl AgentSpec {
	/// Binds trusted context and application tools to an ordinary agent using the current base revision.
	pub async fn bind(
		&self,
		store: &FileAgentStore,
		ai: Arc<Ai>,
		context: &Map<String, Value>,
		registered: &HashMap<String, Arc<dyn Tool>>,
	) -> Result<Agent, AiError> {
		self.validate()?;
		let base = match &self.from {
			Some(name) => Some(store.read(name)?.ok_or_else(|| {
				AiError::new(
					ErrorKind::Configuration,
					format!("agent {:?} extends missing file agent {name:?}", self.name),
				)
			})?),
			None => None,
		};
		let prompt = base
			.as_ref()
			.map(|source| render_agent_instructions(&source.instructions, context))
			.unwrap_or_default();
		let instructions = match &self.instructions {
			None => prompt,
			Some(AgentInstructions::Text(text)) => render_agent_instructions(text, context),
			Some(AgentInstructions::Build(builder)) => {
				let text = builder(AgentSpecInput {
					context,
					base: prompt.as_str(),
				})
				.await?;
				render_agent_instructions(&text, context)
			}
		};
		let tools = match &self.tools {
			Some(AgentTools::Fixed(tools)) => tools.clone(),
			selection => {
				let inherited = match &base {
					Some(source) => source.registered_tools(registered, selection.is_some())?,
					None => Vec::new(),
				};
				match selection {
					Some(AgentTools::Select(select)) => select(AgentSpecInput {
						context,
						base: inherited,
					}),
					_ => inherited,
				}
			}
		};
		let definition = base.as_ref().map(|source| &source.definition);
		let options = AgentOptions {
			max_turns: Some(
				self.max_turns
					.or_else(|| definition.and_then(|base| base.max_turns))
					.unwrap_or(8),
			),
			..AgentOptions::default()
		};
		Ok(Agent::new(ai, &self.name, instructions, tools, options)?
			.with_model(
				self.model
					.clone()
					.or_else(|| definition.and_then(|base| base.model.clone())),
			)
			.with_reasoning_effort(
				self.reasoning_effort
					.or_else(|| definition.and_then(|base| base.reasoning_effort)),
			))
	}

	/// Checks the identity and the portable model-turn setting for a declaration.
	fn validate(&self) -> Result<(), AiError> {
		if !valid_agent_name(&self.name)
			|| self
				.from
				.as_deref()
				.is_some_and(|name| !valid_agent_name(name))
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"agent names use lowercase letters, digits and dashes",
			));
		}
		if self.from.is_none() && self.instructions.is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				format!(
					"agent {:?} needs instructions or a file agent to start from",
					self.name
				),
			));
		}
		if self
			.max_turns
			.is_some_and(|turns| !(1..=100).contains(&turns))
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"maxTurns must be an integer from 1 to 100",
			));
		}
		Ok(())
	}

	/// Marks fields set by code and projects independent metadata for release discovery.
	fn describe(&self, mut base: AgentDescription) -> AgentDescription {
		base.name = self.name.clone();
		base.kind = if self.from.is_some() {
			"files+code"
		} else {
			"code"
		}
		.into();
		base.title = self.title.clone().or(base.title);
		base.description = self.description.clone().or(base.description);
		base.model = self.model.clone().or(base.model);
		base.max_turns = self.max_turns.or(base.max_turns);
		base.reasoning_effort = self
			.reasoning_effort
			.map(|effort| effort.as_str().into())
			.or(base.reasoning_effort);
		if let Some(context) = &self.context {
			base.context = context.clone();
		}
		if let Some(AgentTools::Fixed(tools)) = &self.tools {
			base.tools = tools.iter().map(|tool| tool.definition().name).collect();
		}
		match &self.instructions {
			Some(AgentInstructions::Text(text)) => base.instructions = Some(text.clone()),
			Some(AgentInstructions::Build(_)) => base.instructions = None,
			None => (),
		}
		base.overrides = [
			("title", self.title.is_some()),
			("description", self.description.is_some()),
			("model", self.model.is_some()),
			("maxTurns", self.max_turns.is_some()),
			("reasoningEffort", self.reasoning_effort.is_some()),
			("context", self.context.is_some()),
			("instructions", self.instructions.is_some()),
			("tools", self.tools.is_some()),
		]
		.into_iter()
		.filter(|(_, configured)| *configured)
		.map(|(name, _)| name.into())
		.collect();
		base
	}
}
