//! Bounded application-tool loops that preserve completed tool results across model retries.

use super::agent_credit_budget::AGENT_CREDIT_BUDGET;
use super::compaction::{
	CompletedRun, HostedContinuation, ModelCheckpoint, ModelHistory, ModelTarget, ResponsesSpan,
};
use super::*;
use futures_util::stream::{self, StreamExt};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// One boxed independent tool completion accepted by the bounded unordered executor.
type ToolResultFuture<'a> = std::pin::Pin<
	Box<
		dyn std::future::Future<
				Output = (
					ToolCall,
					Result<ToolOutput, AiError>,
					bool,
					WorkspaceToolKind,
				),
			> + Send
			+ 'a,
	>,
>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkspaceToolKind {
	Function,
	ApplyPatch,
	Shell,
}

impl WorkspaceToolKind {
	/// Requires the registered handler to have the same native protocol as the incoming call.
	fn matches(self, tool: &dyn Tool) -> bool {
		tool.native_file_editor() == (self == Self::ApplyPatch)
			&& tool.native_shell() == (self == Self::Shell)
	}
}

/// Converts one actual completed call into its canonical result, leaving dependency waits and cancellation unresolved for recovery.
fn completed_tool_item(
	call: ToolCall,
	result: Result<Value, AiError>,
	text_result: bool,
	kind: WorkspaceToolKind,
) -> Result<(InputItem, AiEvent, Value), AiError> {
	let (output, event) = match result {
		Ok(value) => {
			let result = if kind != WorkspaceToolKind::Function {
				value["output"].clone()
			} else {
				value.clone()
			};
			let event = if kind == WorkspaceToolKind::ApplyPatch && value["status"] == "failed" {
				AiEvent::ToolError {
					id: call.id.clone(),
					name: call.name,
					error: result.as_str().unwrap_or("The file edit failed.").into(),
				}
			} else if call.name == "view_image" && value["status"] == "error" {
				AiEvent::ToolError {
					id: call.id.clone(),
					name: call.name.clone(),
					error: value["message"]
						.as_str()
						.unwrap_or("The workspace image could not be read.")
						.into(),
				}
			} else {
				AiEvent::ToolSuccess {
					id: call.id.clone(),
					name: call.name,
					result,
				}
			};
			(value, event)
		}
		Err(error) => {
			if matches!(
				error.kind,
				ErrorKind::Cancelled | ErrorKind::Timeout | ErrorKind::Waiting
			) {
				return Err(error);
			}
			let event = AiEvent::ToolError {
				id: call.id.clone(),
				name: call.name,
				error: error.message.clone(),
			};
			(serde_json::json!({"error":{"code":"tool_failed","message":error.message}}), event)
		}
	};
	Ok((tool_result_item(call.id, output, text_result), event, call.arguments))
}

/// Keeps explicitly formatted tool text intact on the provider wire and in saved history.
fn tool_result_item(id: String, output: Value, text_result: bool) -> InputItem {
	match (text_result, output) {
		(true, Value::String(text)) => InputItem::ToolTextResult { id, text },
		(_, output) => InputItem::ToolResult { id, output },
	}
}

/// Preserves callback-owned input and applies normal validation to ordinary tools.
fn prepare_tool_arguments(
	tool: &dyn Tool,
	arguments: Value,
	message: &str,
) -> Result<Value, AiError> {
	if tool.validates_own_arguments() {
		return Ok(arguments);
	}
	let definition = tool.definition();
	let arguments = definition.normalize_arguments(&arguments)?;
	let validator = jsonschema::validator_for(&definition.parameters)
		.map_err(|_| AiError::new(ErrorKind::Configuration, "tool schema became invalid"))?;
	if !validator.is_valid(&arguments) {
		return Err(AiError::new(ErrorKind::Tool, message));
	}
	Ok(arguments)
}

/// Application-owned executable tool; authorization and effect idempotency belong to its code.
pub trait Tool: Send + Sync {
	/// Declares the exact JSON schema and model-visible metadata for this tool.
	fn definition(&self) -> ToolDefinition;
	/// Provides an application-owned display label for generic tool activity.
	fn title(&self) -> Option<&str> {
		None
	}
	/// Registers the named editor as a native Responses file action.
	fn native_file_editor(&self) -> bool {
		false
	}
	/// Registers an application-owned command runner as a native Responses shell.
	fn native_shell(&self) -> bool {
		false
	}
	/// Enables the per-turn running_command companion for a native coding shell.
	fn supports_check_ins(&self) -> bool {
		false
	}
	/// Selects Responses before a tool can produce an image on the result channel.
	fn model_image_output(&self) -> bool {
		false
	}
	/// Uses the authored schema for discovery and validates the model's original input in the callback.
	fn validates_own_arguments(&self) -> bool {
		false
	}
	/// Carries string results as provider text rather than JSON-encoded strings.
	fn text_result(&self) -> bool {
		false
	}
	/// Supplies a larger framing allowance for a tool with a bounded large argument.
	fn provider_argument_bytes(&self) -> Option<usize> {
		None
	}
	/// Performs one application operation under cooperative cancellation and trusted identity.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value>;
	/// Runs a tool with optional image output that is available only in the current turn.
	fn execute_with_output<'a>(
		&'a self,
		arguments: Value,
		context: ToolContext,
	) -> AiFuture<'a, ToolOutput> {
		Box::pin(async move {
			Ok(ToolOutput {
				value: self.execute(arguments, context).await?,
				image: None,
			})
		})
	}
	/// Rehydrates authorized model-only attachments from a saved result without repeating the tool effect.
	fn model_attachments<'a>(
		&'a self,
		_arguments: Value,
		_result: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Vec<ModelAttachment>> {
		Box::pin(async { Ok(vec![]) })
	}
	/// Resolves an interrupted call from an application-owned durable checkpoint without rerunning effects.
	fn recover<'a>(
		&'a self,
		_arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async { Ok(None) })
	}
}
/// Carries the durable tool result and an optional model-only picture.
pub struct ToolOutput {
	pub value: Value,
	/// The active agent sends this to Responses without adding it to the checkpoint.
	pub image: Option<ModelImage>,
}

/// Trusted tool execution identity and progress publication for one stable model call ID.
#[derive(Clone)]
pub struct ToolContext {
	pub call_id: String,
	pub call: CallContext,
}
impl ToolContext {
	/// Publishes typed progress without persisting unbounded per-token logs.
	pub fn progress(&self, message: impl Into<String>) {
		self.call.emit(AiEvent::ToolProgress {
			id: self.call_id.clone(),
			message: message.into(),
		});
	}
}
/// Explicit tool and model-turn budgets for an agent run.
#[derive(Clone, Debug)]
pub struct AgentOptions {
	pub max_turns: Option<usize>,
	pub max_parallel_tools: usize,
	pub max_tools_per_turn: usize,
	pub tool_timeout: Duration,
	pub max_tool_result_bytes: usize,
	pub max_output_tokens: u32,
	pub stream: bool,
}
impl Default for AgentOptions {
	/// Matches db3's eight-turn ceiling and supplies bounded tool concurrency/results.
	fn default() -> Self {
		Self {
			max_turns: Some(8),
			max_parallel_tools: 4,
			max_tools_per_turn: 32,
			tool_timeout: Duration::from_secs(60),
			max_tool_result_bytes: 128 * 1024,
			max_output_tokens: 2048,
			stream: false,
		}
	}
}
/// Complete agent outcome with the latest request identity and provider usage per turn.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct AgentResult {
	pub text: String,
	pub provider: String,
	pub model: String,
	pub request_id: String,
	pub conversation_id: Option<String>,
	pub turns: usize,
	pub tool_calls: usize,
	pub usage: Vec<TokenUsage>,
	/// Hosted image results produced by the turn.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub hosted_images: Vec<HostedImageCall>,
	/// Provider source annotations carried by the final assistant message.
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub citations: Vec<super::UrlCitation>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub file_citations: Vec<super::FileCitation>,
	/// Settled credits for a paid run under its saved root receipt.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub credit_cost: Option<u32>,
	/// Owner-visible application references retained with an approved final response.
	#[serde(default, rename = "outputMetadata", skip_serializing_if = "Option::is_none")]
	pub output_metadata: Option<serde_json::Map<String, Value>>,
}

/// Reports committed input and available history to an active observer before provider work.
pub(super) type RunAdmission = dyn Fn(&store::RunLease, Option<&[InputItem]>) + Send + Sync;

/// Identifies a completed provider reply that cannot satisfy the agent's output contract.
pub(crate) const INVALID_AGENT_OUTPUT_CODE: &str = "invalid_agent_output";

/// Resolves request-owned additional instructions before the first model call.
pub type RunInstructions =
	Arc<dyn for<'a> Fn(&'a CallContext) -> AiFuture<'a, String> + Send + Sync>;

/// Approves new output using the admitted owner's scope and the stable root request.
pub type AfterFinalOutput = Arc<
	dyn for<'a> Fn(
			&'a CallContext,
			&'a AgentResult,
		) -> AiFuture<'a, Option<serde_json::Map<String, Value>>>
		+ Send
		+ Sync,
>;

/// A reusable application-defined agent with base instructions and registered tools.
#[derive(Clone)]
pub struct Agent {
	ai: Arc<Ai>,
	instructions: String,
	run_instructions: Option<RunInstructions>,
	input_builder: Option<super::AgentInputBuilder>,
	provider_argument_bytes: usize,
	tools: HashMap<String, Arc<dyn Tool>>,
	definitions: Vec<ToolDefinition>,
	options: AgentOptions,
	name: String,
	model: Option<String>,
	provider_selection: Option<super::ProviderSelection>,
	reasoning_effort: Option<ReasoningEffort>,
	output_schema: Option<StructuredSchema>,
	after_final_output: Option<AfterFinalOutput>,
	hosted_tools: Vec<HostedTool>,
	hosted_image_store: Option<HostedImageStore>,
	hosted_image_loader: Option<HostedImageLoader>,
	computer: Option<ComputerTool>,
	user_files: Option<super::user_files::FileResolver>,
	attached_rows: Option<Arc<dyn AttachedRowsReader>>,
	compact_after: Option<std::num::NonZeroU32>,
	past_conversations: Option<Arc<super::AgentPastConversations>>,
	credits: Option<Arc<AgentCredits>>,
}
impl Agent {
	/// Validates tool names/schemas before an agent can execute a model request.
	pub fn new(
		ai: Arc<Ai>,
		name: impl Into<String>,
		instructions: impl Into<String>,
		tools: Vec<Arc<dyn Tool>>,
		options: AgentOptions,
	) -> Result<Self, AiError> {
		if options.max_turns == Some(0)
			|| options.max_parallel_tools == 0
			|| options.max_tools_per_turn == 0
			|| options.tool_timeout.is_zero()
			|| options.max_tool_result_bytes == 0
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"agent budgets must be positive",
			));
		}
		let mut registry = HashMap::new();
		let mut definitions = vec![];
		let mut provider_argument_bytes = 0;
		let mut tools = tools;
		if tools.iter().any(|tool| tool.native_shell() && tool.supports_check_ins()) {
			tools.push(Arc::new(super::running_command::RunningCommand));
		}
		for tool in tools {
			let definition = tool.definition();
			let argument_bytes = tool.provider_argument_bytes().unwrap_or(0);
			if definition.name.is_empty()
				|| definition.name.len() > 64
				|| !definition
					.name
					.bytes()
					.all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
				|| jsonschema::validator_for(&definition.parameters).is_err()
				|| registry.contains_key(&definition.name)
				|| argument_bytes > 8 * 1024 * 1024
				|| (tool.native_file_editor() && definition.name != super::coding_file_editor::NAME)
				|| (tool.native_shell() && definition.name != super::coding_shell::NAME)
			{
				return Err(AiError::new(
					ErrorKind::Configuration,
					"agent tools require unique safe names and valid JSON schemas",
				));
			}
			registry.insert(definition.name.clone(), tool);
			definitions.push(definition);
			provider_argument_bytes = provider_argument_bytes.max(argument_bytes);
		}
		Ok(Self {
			ai,
			name: name.into(),
			model: None,
			provider_selection: None,
			reasoning_effort: None,
			output_schema: None,
			after_final_output: None,
			hosted_tools: vec![],
			hosted_image_store: None,
			hosted_image_loader: None,
			computer: None,
			user_files: None,
			attached_rows: None,
			compact_after: None,
			past_conversations: None,
			credits: None,
			instructions: instructions.into(),
			run_instructions: None,
			input_builder: None,
			provider_argument_bytes,
			tools: registry,
			definitions,
			options,
		})
	}
	/// Pins a trusted application model for every turn while retaining provider defaults when no named role is configured.
	pub fn with_model(mut self, model: Option<String>) -> Self {
		self.model = model;
		self
	}
	/// Adds instructions evaluated once with the admitted actor, scope and run context.
	pub fn with_run_instructions(mut self, instructions: RunInstructions) -> Self {
		self.run_instructions = Some(instructions);
		self
	}
	/// Builds ordered model input before a live or queued attempt and in request previews.
	pub fn with_input_builder(mut self, builder: super::AgentInputBuilder) -> Self {
		self.input_builder = Some(builder);
		self
	}
	/// Adds a trusted skill index and its optional bounded read tool to ordinary agent runs.
	pub fn with_skills(mut self, skills: &[super::AgentSkill]) -> Result<Self, AiError> {
		if skills.is_empty() {
			return Ok(self);
		}
		let skills = super::merge_skills([skills]);
		for tool in super::skill_tools(&skills)? {
			let definition = tool.definition();
			if self.tools.contains_key(super::agent_skills::SKILL_OPEN) {
				return Err(AiError::new(
					ErrorKind::Configuration,
					"agent skills reserve the skill_open tool",
				));
			}
			self.tools.insert(definition.name.clone(), tool);
			self.definitions.push(definition);
		}
		if !self.instructions.is_empty() {
			self.instructions.push_str("\n\n");
		}
		self.instructions
			.push_str(&super::skill_instructions(&skills));
		Ok(self)
	}
	/// Enables earlier conversation tools and post-turn summaries for this durable agent.
	pub fn with_past_conversations(
		mut self,
		options: super::AgentPastConversations,
	) -> Result<Self, AiError> {
		use super::agent_past_conversations::{READ_TOOL, SEARCH_TOOL};
		if options.recent > 0
			&& (self.tools.contains_key(READ_TOOL) || self.tools.contains_key(SEARCH_TOOL))
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"earlier conversations require two reserved tool names",
			));
		}
		self.past_conversations = (options.recent > 0).then(|| Arc::new(options));
		Ok(self)
	}
	/// Sets the application-owned provider choices for this agent's direct and queued runs.
	pub fn with_providers(mut self, selection: Option<super::ProviderSelection>) -> Self {
		self.provider_selection = selection;
		self
	}
	/// Applies the configured reasoning budget to each provider turn.
	pub fn with_reasoning_effort(mut self, effort: Option<ReasoningEffort>) -> Self {
		self.reasoning_effort = effort;
		self
	}
	/// Enables server-side context compaction on the configured Responses connection.
	pub fn with_compaction_threshold(mut self, threshold: std::num::NonZeroU32) -> Self {
		self.compact_after = Some(threshold);
		self
	}
	/// Enables a finite provider-owned capability without registering a fake executable function tool.
	pub fn with_hosted_tools(mut self, tools: Vec<HostedTool>) -> Result<Self, AiError> {
		let mut request =
			ProviderRequest::text(TextInput::new("validate hosted capabilities", "validation"));
		request.hosted_tools = tools;
		request.validate_images()?;
		self.hosted_tools = request.hosted_tools;
		Ok(self)
	}
	/// Stores completed hosted images using the application's authorized private storage.
	pub fn with_hosted_image_store(mut self, store: HostedImageStore) -> Self {
		self.hosted_image_store = Some(store);
		self
	}
	/// Enables exact private image replay after an interruption of the current turn.
	pub fn with_hosted_image_loader(mut self, loader: HostedImageLoader) -> Self {
		self.hosted_image_loader = Some(loader);
		self
	}
	/// Enables native computer use on a browser allocated and closed by the application.
	pub fn with_computer(mut self, computer: ComputerTool) -> Result<Self, AiError> {
		computer.config.validate()?;
		self.computer = Some(computer);
		Ok(self)
	}
	/// Selects a valid immutable final-output contract while retaining normal tools for research and other intermediate turns.
	pub fn with_output_schema(mut self, schema: StructuredSchema) -> Result<Self, AiError> {
		jsonschema::validator_for(&schema.schema).map_err(|_| {
			AiError::new(
				ErrorKind::Configuration,
				"agent final output requires a valid JSON schema",
			)
		})?;
		self.output_schema = Some(schema);
		Ok(self)
	}
	/// Validates both live and recovered final model output before application settlement can accept it.
	pub(crate) fn validate_output(&self, text: &str) -> Result<(), AiError> {
		if let Some(schema) = &self.output_schema {
			let value: Value = serde_json::from_str(text).map_err(|_| {
				let mut error = AiError::new(
					ErrorKind::InvalidOutput,
					"agent final output is not valid JSON",
				);
				error.code = Some(INVALID_AGENT_OUTPUT_CODE.into());
				error
			})?;
			let validator = jsonschema::validator_for(&schema.schema).map_err(|_| {
				AiError::new(
					ErrorKind::Configuration,
					"agent final output schema is invalid",
				)
			})?;
			if !validator.is_valid(&value) {
				let mut error = AiError::new(
					ErrorKind::InvalidOutput,
					"agent final output does not match its required schema",
				);
				error.code = Some(INVALID_AGENT_OUTPUT_CODE.into());
				return Err(error);
			}
		}
		Ok(())
	}

	/// Adds app approval after measuring provider usage and before persisting assistant success.
	pub fn with_after_final_output(mut self, callback: AfterFinalOutput) -> Self {
		self.after_final_output = Some(callback);
		self
	}

	/// Checks the final contract and saves bounded, application-owned metadata for this root.
	pub(super) async fn approve_final_output(
		&self,
		context: &CallContext,
		result: &mut AgentResult,
	) -> Result<(), AiError> {
		self.validate_output(&result.text)?;
		let Some(callback) = &self.after_final_output else {
			return Ok(());
		};
		let rejected = || {
			let mut error = AiError::new(ErrorKind::InvalidOutput, "The application did not approve this AI result.");
			error.code = Some(INVALID_AGENT_OUTPUT_CODE.into());
			error
		};
		let metadata = tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => {
				return Err(AiError::new(ErrorKind::Cancelled, "agent output approval cancelled"));
			}
			value = callback(context, result) => value.map_err(|_| rejected())?,
		};
		if let Some(metadata) = &metadata {
			if serde_json::to_vec(metadata).map_err(|_| rejected())?.len() > 32 << 10 {
				return Err(rejected());
			}
		}
		result.output_metadata = metadata;
		Ok(())
	}

	/// Returns the stable application-owned agent identity used in saved conversations.
	pub fn name(&self) -> &str {
		&self.name
	}
	/// Installs the application's current-ownership policy for managed user images.
	pub fn with_user_images(mut self, resolver: Arc<dyn super::UserImageResolver>) -> Self {
		self.user_files = Some(super::user_files::FileResolver::Images(resolver));
		self
	}

	/// Installs a scoped resolver for raster images and provider-uploaded documents.
	pub fn with_user_files(mut self, resolver: Arc<dyn super::UserFileResolver>) -> Self {
		self.user_files = Some(super::user_files::FileResolver::Files(resolver));
		self
	}

	/// Enables prepaid credits for this agent's direct runs through a durable store.
	pub fn with_credits(mut self, credits: impl Into<Arc<AgentCredits>>) -> Result<Self, AiError> {
		if self.ai.store().is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"agent credits require a durable conversation run",
			));
		}
		self.credits = Some(credits.into());
		Ok(self)
	}
	/// Runs with durable ownership/history when a store is configured, or ephemeral state otherwise.
	pub async fn run(
		&self,
		input: impl Into<String>,
		context: CallContext,
	) -> Result<AgentResult, AiError> {
		self.run_observed(input.into(), context, None).await
	}

	/// Prepares a fresh streaming OpenAI Responses request from trusted application context.
	/// Resolves registered tools and authorized family descriptions without admitting a run or contacting a provider.
	pub async fn preview_request(
		&self,
		input: impl Into<String>,
		mut context: CallContext,
	) -> Result<Value, AiError> {
		let input = input.into();
		if input.trim().is_empty() || input.len() > 128 * 1024 {
			return Err(AiError::new(ErrorKind::Request, "agent preview requires bounded, nonempty input"));
		}
		if context.cancellation.is_cancelled() {
			return Err(AiError::new(ErrorKind::Cancelled, "agent request preview cancelled"));
		}
		context.conversation_id = None;
		context.parent_request_id = None;
		context.root_request_id = None;
		context.request_id = None;
		context.writer_fence = None;
		context.model_compaction = None;
		context.model_context = None;
		let selection = context.provider_selection.as_ref().or(self.provider_selection.as_ref());
		let targets = self.ai.provider_targets_for(selection, self.model.as_deref())?;
		let model = targets.iter().find(|(provider, _)| provider == "openai").map(|(_, model)| model.as_str())
			.or(self.model.as_deref())
			.or_else(|| targets.first().map(|(_, model)| model.as_str()))
			.filter(|model| !model.trim().is_empty())
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "agent preview requires a model"))?;
		let agent = self.preview_tools(&context).await?;
		let instructions = agent.request_instructions(&context).await?;
		let prompt = super::user_files::user_message(input, &[]);
		let built = agent.build_model_input(&[], &prompt, false, &context).await?;
		let mut request = agent.provider_request(agent.model_input(&built.messages, &context).await?, instructions);
		request.model = Some(model.into());
		let mut wire_context = agent.request_context(&context, agent.callback_validated_tools());
		let target = self.ai.compaction_target(selection, self.model.as_deref())?
			.filter(|(target, _)| target.model == model);
		if self.compact_after.is_some() && target.is_none() {
			return Err(AiError::new(ErrorKind::Configuration, "AI compaction requires a Responses provider"));
		}
		wire_context.model_compaction = target.and_then(|(target, threshold)| {
			self.compact_after.or(threshold).map(|threshold| {
				Arc::new(CompactionCall::new(target, Some(threshold.get()), None, &[]))
			})
		});
		HttpProvider::preview_responses(&request, &wire_context, model)
	}

	/// Adds the same conversation tools as a new run using only read access or schemas.
	async fn preview_tools(&self, context: &CallContext) -> Result<Self, AiError> {
		use super::conversation_attention::{notice_definition, NOTIFY_USER, NOTIFY_USER_INSTRUCTIONS};
		let mut agent = self.clone();
		if self.ai.store().is_some_and(|store| store.attention_delivery.get().is_some()) {
			if self.tools.contains_key(NOTIFY_USER) {
				return Err(AiError::new(ErrorKind::Configuration, "AI conversation attention requires the reserved notify_user tool"));
			}
			agent.instructions.push_str("\n\n");
			agent.instructions.push_str(NOTIFY_USER_INSTRUCTIONS);
			agent.definitions.push(notice_definition());
		}
		if let Some(options) = self.past_conversations.as_deref() {
			let store = self.ai.store().ok_or_else(|| {
				AiError::new(ErrorKind::Configuration, "earlier conversations require a durable agent run")
			})?;
			let (instructions, tools) =
				super::agent_past_conversations::AgentHistory::preview(Arc::clone(store), &self.name, context, options).await?;
			agent.instructions.push_str("\n\n");
			agent.instructions.push_str(&instructions);
			for tool in tools {
				let definition = tool.definition();
				agent.tools.insert(definition.name.clone(), tool);
				agent.definitions.push(definition);
			}
		}
		Ok(agent)
	}

	/// Preserves the admitted conversation and root request IDs for a workflow's log event.
	pub(crate) async fn run_with_receipt(
		&self,
		input: String,
		context: CallContext,
	) -> (Result<AgentResult, AiError>, Option<(String, String)>) {
		let receipt = Arc::new(OnceLock::new());
		let admitted = Arc::clone(&receipt);
		let observe = move |lease: &store::RunLease, _: Option<&[InputItem]>| {
			let _ = admitted.set((lease.conversation_id.clone(), lease.request_id.clone()));
		};
		let result = self.run_observed(input, context, Some(&observe)).await;
		(result, receipt.get().cloned())
	}

	/// Enables the managed spreadsheet tool for conversations that start with attachments.
	pub fn with_attached_rows(
		mut self,
		reader: Arc<dyn AttachedRowsReader>,
	) -> Result<Self, AiError> {
		if self.tools.contains_key(super::attached_rows::NAME) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"attached spreadsheet rows require a reserved tool name",
			));
		}
		self.attached_rows = Some(reader);
		Ok(self)
	}

	/// Runs a user turn with managed file IDs already authorized by the application.
	pub async fn run_with_files(
		&self,
		input: impl Into<String>,
		files: &[String],
		context: CallContext,
	) -> Result<AgentResult, AiError> {
		self.run_question(input.into(), files, context, None).await
	}

	/// Runs the normal conversation, exposing admission and durable settlement to streaming callers.
	pub(super) async fn run_observed(
		&self,
		input: String,
		context: CallContext,
		observer: Option<&RunAdmission>,
	) -> Result<AgentResult, AiError> {
		self.run_question(input, &[], context, observer).await
	}

	/// Saves the user input representation before resolving any file for the current call.
	async fn run_question(
		&self,
		input: String,
		files: &[String],
		mut context: CallContext,
		observer: Option<&RunAdmission>,
	) -> Result<AgentResult, AiError> {
		if input.trim().is_empty() {
			return Err(AiError::new(
				ErrorKind::Request,
				"agent input must not be empty",
			));
		}
		super::validate_user_files(files)?;
		let payer = self
			.credits
			.as_deref()
			.filter(|_| context.parent_request_id.is_none())
			.and_then(|policy| {
				let user = context.user.as_deref()?;
				let scope = context.scope.as_deref();
				let wallet = policy.wallet(&self.name, user, scope)?;
				Some((
					policy,
					wallet,
					!policy.starts_without_credits(&self.name, user, scope),
				))
			});
		let prepaid = payer
			.as_ref()
			.filter(|(_, _, requires_credits)| *requires_credits);
		let (history, lease) = if let Some(store) = self.ai.store() {
			let credit_wallet = prepaid.map(|(policy, wallet, _)| (*policy, wallet));
			let acquired = store
				.begin_run(&self.name, &input, files, &context, credit_wallet)
				.await?;
			context.conversation_id = Some(acquired.conversation_id.clone());
			context.parent_request_id = Some(acquired.request_id.clone());
			context.root_request_id = Some(acquired.request_id.clone());
			context.writer_fence = Some(acquired.fence);
			let history = store.history(&acquired, &context).await;
			if let Some(admitted) = observer {
				admitted(
					&acquired,
					history
						.as_ref()
						.ok()
						.map(|history| history.plain.as_slice()),
				);
			}
			(history, Some(acquired))
		} else {
			(
				Ok(ModelHistory {
					plain: vec![super::user_files::user_message(input, files)],
						plain_turn: Some(0),
					..ModelHistory::default()
				}),
				None,
			)
		};
		let outcome = match history {
			Ok(history) => {
				let execution = self.execute_run(history, context.clone(), lease.as_ref());
				if let Some(((policy, wallet, _), (store, lease))) =
					prepaid.zip(self.ai.store().zip(lease.as_ref()))
				{
					let budget =
						policy.provider_budget(store, wallet.clone(), &lease.request_id, &context);
					AGENT_CREDIT_BUDGET.scope(budget, execution).await
				} else {
					execution.await
				}
			}
			Err(error) => Err(error),
		};
		let (mut result, checkpoint) = match outcome {
			Ok(mut completed) => {
				let approved = self.approve_final_output(&context, &mut completed.result).await;
				(approved.map(|()| completed.result), completed.checkpoint)
			}
			Err(error) => (Err(error), None),
		};
		if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
			let saved = store.finish_run(&lease, &result, checkpoint.as_ref()).await;
			if let Some((policy, wallet, _)) = payer {
				let charge =
					policy.settle_saved(store, &wallet, &self.name, &lease.request_id, &context);
				match tokio::time::timeout(Duration::from_secs(3), charge).await {
					Ok(Ok(credits)) => {
						if let Ok(result) = &mut result {
							result.credit_cost = Some(credits);
						}
					}
					_ => {
						context.emit(AiEvent::SettlementDeferred {
							request_id: lease.request_id.clone(),
						});
						eprintln!(
							"Direct AI credit settlement deferred for {}",
							lease.request_id
						);
					}
				}
			}
			match saved {
				Ok(()) if result.is_ok() => self.summarize_after_turn(&lease, &context).await,
				Ok(()) => {}
				Err(error) if error.kind == ErrorKind::Cancelled => {
					// A late provider reply cannot report success after another writer took over.
					result = Err(store.check_run(&lease).await.err().unwrap_or(error));
				}
				Err(error) => {
					context.emit(AiEvent::SettlementDeferred {
						request_id: lease.request_id.clone(),
					});
					if observer.is_some() && result.is_ok() {
						result = Err(error);
					}
				}
			}
		}
		match &result {
			Ok(result) => context.emit(AiEvent::Completed {
				request_id: result.request_id.clone(),
				text: result.text.clone(),
			}),
			Err(error) => context.emit(AiEvent::Error {
				error: error.clone(),
			}),
		}
		result
	}

	/// Runs optional summary work after the direct or queued writer commits its terminal result.
	pub(super) async fn summarize_after_turn(
		&self,
		lease: &store::RunLease,
		context: &CallContext,
	) {
		if let Some((options, store)) = self.past_conversations.as_deref().zip(self.ai.store()) {
			super::agent_past_conversations::summarize_completed(
				&self.ai, store, &self.name, lease, context, options,
			)
			.await;
		}
	}

	/// Selects live provider output for the owned console runner.
	pub(super) fn enable_console_stream(&mut self) {
		self.options.stream = true;
	}

	/// Supplies the console with the same validated tools and effective prompt as the runner.
	pub(super) fn console_metadata(&self) -> (String, Option<String>, HashMap<String, Value>) {
		let tools = self
			.definitions
			.iter()
			.map(|tool| {
				let title = self.tools[&tool.name].title().unwrap_or(&tool.name);
				(
					tool.name.clone(),
					serde_json::json!({"name":tool.name,"title":title,"description":tool.description}),
				)
			})
			.collect();
		let model = self
			.ai
			.provider_targets_for(self.provider_selection.as_ref(), self.model.as_deref())
			.unwrap_or_default()
			.into_iter()
			.next()
			.map(|(_, model)| model);
		(self.instructions.clone(), model, tools)
	}
	/// Runs model/tool work while checking durable stop fences during silent waits.
	pub(super) async fn execute_run(
		&self,
		history: ModelHistory,
		mut context: CallContext,
		lease: Option<&store::RunLease>,
	) -> Result<CompletedRun, AiError> {
		if history.plain.iter().any(super::computer::is_computer_item) {
			return Err(super::computer::interrupted());
		}
		context.writer_fence = lease.map(|lease| lease.fence);
		if context.provider_selection.is_none() {
			context.provider_selection = self.provider_selection.clone();
		}
		let provider_run = std::sync::OnceLock::new();
		if let Some(saved) = &history.hosted_continuation {
			let eligible = self
				.ai
				.provider_routes(context.provider_selection.as_ref(), self.model.as_deref())?
				.into_iter()
				.any(|(provider, model)| {
					provider.supports_hosted_tools()
						&& provider.id() == saved.provider
						&& model == saved.model
						&& provider.capacity_key() == saved.account
				});
			if !eligible {
				return Err(AiError::new(
					ErrorKind::Configuration,
					"AI hosted tool continuation requires its original provider account and model",
				));
			}
			let _ = provider_run.set((saved.provider.clone(), saved.model.clone()));
		}
		context.provider_run = Some(Arc::new(provider_run));
		context.allowance_approvals = self.ai.options.allowance.as_ref().map(|_| Arc::default());
		let attached = self.attached_rows.as_ref().and_then(|reader| {
			super::attached_rows::AttachedRows::for_history(
				Arc::clone(reader),
				&history.plain,
				self.options.max_tool_result_bytes,
			)
			.map(Arc::new)
		});
		let mut configured = None;
		if let Some((store, lease)) = self
			.ai
			.store()
			.zip(lease)
			.filter(|(store, _)| store.attention_delivery.get().is_some())
		{
			use super::conversation_attention::{
				NotifyUser, NOTIFY_USER, NOTIFY_USER_INSTRUCTIONS,
			};
			if self.tools.contains_key(NOTIFY_USER) {
				return Err(AiError::new(
					ErrorKind::Configuration,
					"AI conversation attention requires the reserved notify_user tool",
				));
			}
			let tool = Arc::new(NotifyUser {
				store: Arc::clone(store),
				lease: lease.clone(),
			});
			let agent = configured.insert(self.clone());
			agent.instructions.push_str("\n\n");
			agent.instructions.push_str(NOTIFY_USER_INSTRUCTIONS);
			agent.definitions.push(tool.definition());
			agent.tools.insert(NOTIFY_USER.into(), tool);
		}
		if let Some(options) = self.past_conversations.as_deref() {
			let (store, lease) = self.ai.store().zip(lease).ok_or_else(|| {
				AiError::new(
					ErrorKind::Configuration,
					"earlier conversations require a durable agent run",
				)
			})?;
			let (instructions, tools) = super::agent_past_conversations::AgentHistory::prepare(
				Arc::clone(store),
				&self.name,
				lease,
				&context,
				options,
			)
			.await?;
			let agent = configured.get_or_insert_with(|| self.clone());
			agent.instructions.push_str("\n\n");
			agent.instructions.push_str(&instructions);
			for tool in tools {
				let definition = tool.definition();
				agent.tools.insert(definition.name.clone(), tool);
				agent.definitions.push(definition);
			}
		}
		if let Some(tool) = attached.as_ref() {
			let agent = configured.get_or_insert_with(|| self.clone());
			agent.definitions.push(tool.definition());
			agent
				.tools
				.insert(super::attached_rows::NAME.into(), tool.clone());
		}
		let agent = configured.as_ref().unwrap_or(self);
		let (target, provider_threshold) = self
			.ai
			.compaction_target(context.provider_selection.as_ref(), self.model.as_deref())?
			.map(|(target, threshold)| (Some(target), threshold))
			.unwrap_or_default();
		let threshold = self
			.compact_after
			.or(provider_threshold)
			.map(std::num::NonZeroU32::get);
		if threshold.is_some() && target.is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI compaction requires a Responses provider",
			));
		}
		let mut checkpoint = history
			.saved
			.filter(|saved| target.as_ref() == Some(&saved.target));
		let target = target
			.filter(|_| threshold.is_some() || checkpoint.is_some())
			.map(|target| (target, threshold));
		let mut seen = HashSet::new();
		let (mut input, turn) = if let Some(saved) = checkpoint.as_mut() {
			seen.extend(history.plain.into_iter().filter_map(|item| match item {
				InputItem::ToolCall { id, .. }
				| InputItem::ApplyPatchCall { id, .. }
				| InputItem::ShellCall { id, .. } => Some(id),
				_ => None,
			}));
			let mut tail = std::mem::take(&mut saved.tail);
			let turn = history.later_turn.map(|index| tail.len() + index);
			tail.extend(history.later);
			(tail, turn)
		} else {
			(history.plain, history.plain_turn)
		};
		let run = async {
			if agent.input_builder.is_some() {
				let turn = turn.ok_or_else(|| AiError::new(ErrorKind::Persistence, "admitted model input is unavailable"))?;
				let built = agent.build_model_input(&input[..turn], &input[turn], checkpoint.is_some(), &context).await?;
				if !built.use_compacted_history {
					checkpoint = None;
				}
				let remainder = input.split_off(turn + 1);
				input = built.messages;
				input.extend(remainder);
			}
			let history = agent.recover_history(input, &context, lease).await?;
			agent
				.run_turns(
					history,
					context.clone(),
					lease,
					attached.as_deref(),
						target.filter(|(_, threshold)| threshold.is_some() || checkpoint.is_some()),
					checkpoint,
					seen,
				)
				.await
		};
		// Subscribe before the first ownership check to cover interrupts during admission.
		let run = super::running_command::scoped(Box::pin(run));
		let (Some(store), Some(lease)) = (self.ai.store(), lease) else {
			return run.await;
		};
		let mut interrupts = store.interrupts.subscribe();
		store.check_run(lease).await?;
		let period = Duration::from_secs(5);
		let mut poll = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
		poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		tokio::pin!(run);
		loop {
			tokio::select! {
				_ = poll.tick() => {}
				message = interrupts.recv() => {
					if matches!(message, Ok(id) if id != lease.request_id) {
						continue;
					}
				}
				result = &mut run => return result,
			}
			// Wakeups are hints. Only the durable writer fence can stop a run.
			if let Err(error) = store.check_run(lease).await {
				context.cancellation.cancel();
				let _ = tokio::time::timeout(Duration::from_secs(6), &mut run).await;
				return Err(error);
			}
		}
	}

	/// Supplies a result for interrupted historical calls before asking the model to continue.
	async fn recover_history(
		&self,
		mut history: Vec<InputItem>,
		context: &CallContext,
		lease: Option<&store::RunLease>,
	) -> Result<Vec<InputItem>, AiError> {
		let completed: HashSet<String> = history
			.iter()
			.filter_map(|item| match item {
				InputItem::ToolResult { id, .. } | InputItem::ToolTextResult { id, .. } => {
					Some(id.clone())
				}
				_ => None,
			})
			.collect();
		let interrupted: Vec<_> = history
			.iter()
			.filter_map(|item| match item {
				InputItem::ToolCall {
					id,
					name,
					arguments,
				} if !completed.contains(id) => Some((
					id.clone(),
					name.clone(),
					arguments.clone(),
					WorkspaceToolKind::Function,
				)),
				InputItem::ApplyPatchCall { id, operation } if !completed.contains(id) => Some((
					id.clone(),
					super::coding_file_editor::NAME.into(),
					operation.clone(),
					WorkspaceToolKind::ApplyPatch,
				)),
				InputItem::ShellCall { id, action } if !completed.contains(id) => Some((
					id.clone(),
					super::coding_shell::NAME.into(),
					action.clone(),
					WorkspaceToolKind::Shell,
				)),
				_ => None,
			})
			.collect();
		let mut dependency_wait = None;
		for (id, name, arguments, kind) in interrupted {
			let recovered = if let Some(tool) = self
				.tools
				.get(&name)
				.filter(|tool| kind.matches(tool.as_ref()))
			{
				let arguments = prepare_tool_arguments(
					tool.as_ref(),
					arguments,
					"interrupted tool arguments failed local validation",
				)?;
				let recovered = tokio::time::timeout(
					context.timeout(self.options.tool_timeout),
					tool.recover(
						arguments,
						ToolContext {
							call_id: id.clone(),
							call: context.clone(),
						},
					),
				)
				.await
				.map_err(|_| {
					AiError::new(
						ErrorKind::Timeout,
						"interrupted tool recovery deadline exceeded",
					)
				})?;
				match recovered {
					Ok(result) => result,
					Err(error) if error.kind == ErrorKind::Waiting => {
						dependency_wait.get_or_insert(error);
						continue;
					}
					Err(error) => return Err(error),
				}
			} else {
				None
			};
			let output = recovered.unwrap_or_else(|| serde_json::json!({"error":{"code":"interrupted_tool","message":"The earlier tool did not save a result; external effects were not replayed."}}));
			if serde_json::to_vec(&output)
				.map_err(|_| {
					AiError::new(ErrorKind::Tool, "recovered tool result is not serializable")
				})?
				.len() > self.options.max_tool_result_bytes
			{
				return Err(AiError::new(
					ErrorKind::Tool,
					"recovered tool result exceeds its byte budget",
				));
			}
			let item = tool_result_item(
				id,
				output,
				self.tools.get(&name).is_some_and(|tool| tool.text_result()),
			);
			if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
				store.append_run_item(lease, &item).await?;
			}
			history.push(item);
		}
		match dependency_wait {
			Some(error) => Err(error),
			None => Ok(history),
		}
	}

	/// Returns the shared AI service used by queue registration and application composition.
	pub fn ai(&self) -> &Arc<Ai> {
		&self.ai
	}
	/// Rebuilds images for each model call, prioritizing recent user images while preserving history order.
	async fn model_input(
		&self,
		history: &[InputItem],
		context: &CallContext,
	) -> Result<Vec<InputItem>, AiError> {
		let calls: HashMap<_, _> = history
			.iter()
			.filter_map(|item| match item {
				InputItem::ToolCall {
					id,
					name,
					arguments,
				} => Some((id.as_str(), (name, arguments))),
				_ => None,
			})
			.collect();
		let mut input = history.to_vec();
		let mut images = vec![];
		let mut count = 0usize;
		let mut bytes = 0usize;
		let mut user_files = super::user_files::UserFileHydration::default();
		for item in input.iter_mut().rev() {
			if let InputItem::UserFiles { content, files, .. } = item {
				*item = user_files
					.resolve(
						self.user_files.as_ref(),
						content,
						files,
						context,
						self.options.tool_timeout,
					)
					.await?;
			}
		}
		let mut hosted_bytes = 0;
		for item in &mut input {
			let InputItem::HostedToolCall {
				call: HostedToolCall::ImageGeneration { image },
			} = item
			else {
				continue;
			};
			if image.status != HostedToolStatus::Completed {
				continue;
			}
			hosted_bytes += image
				.byte_count
				.min(super::hosted_image::MAX_IMAGE_BYTES + 1);
			if hosted_bytes > 2 * super::hosted_image::MAX_IMAGE_BYTES {
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"hosted image continuation exceeds its byte limit",
				));
			}
			if image.bytes.is_empty() {
				let load = self.hosted_image_loader.as_ref().ok_or_else(|| {
					AiError::new(
						ErrorKind::InvalidOutput,
						"saved hosted image cannot be reopened",
					)
				})?;
				let tool = ToolContext {
					call_id: image.id.clone(),
					call: context.clone(),
				};
				let timeout = context.timeout(self.options.tool_timeout);
				let bytes = tokio::time::timeout(timeout, load(&tool, image))
					.await
					.map_err(|_| {
						AiError::new(
							ErrorKind::InvalidOutput,
							"saved hosted image read exceeded its deadline",
						)
					})??;
				image.validate_bytes(&bytes)?;
				image.bytes = bytes;
			}
		}
		for item in history {
			if matches!(item, InputItem::Image { .. }) {
				return Err(AiError::new(
					ErrorKind::Persistence,
					"model-only images must not be loaded from conversation history",
				));
			}
			let InputItem::ToolResult { id, output } = item else {
				continue;
			};
			if !output.get("error").is_none_or(Value::is_null) {
				continue;
			}
			let Some((name, arguments)) = calls.get(id.as_str()) else {
				continue;
			};
			let Some(tool) = self.tools.get(name.as_str()) else {
				continue;
			};
			let attachments = tokio::select! {biased;_=context.cancellation.cancelled()=>return Err(AiError::new(ErrorKind::Cancelled,"model attachment hydration cancelled")),result=tokio::time::timeout(context.timeout(self.options.tool_timeout),tool.model_attachments((*arguments).clone(),output.clone(),ToolContext{call_id:id.clone(),call:context.clone()}))=>result.map_err(|_|AiError::new(ErrorKind::Timeout,"model attachment hydration deadline exceeded"))??};
			for attachment in attachments {
				match attachment {
					ModelAttachment::Image(image) => {
						image.validate()?;
						count += 1;
						bytes = bytes.saturating_add(image.byte_length);
						if count > 8 || bytes > 16 * 1024 * 1024 {
							return Err(AiError::new(
								ErrorKind::Request,
								"model image input exceeds its aggregate count or byte budget",
							));
						}
						images.push(InputItem::Image {
							source: ModelImageSource::ToolCall { id: id.clone() },
							image,
						});
					}
				}
			}
		}
		input.extend(images);
		Ok(input)
	}

	/// Resolves the application-owned instructions shared by live runs and request previews.
	async fn request_instructions(&self, context: &CallContext) -> Result<String, AiError> {
		Ok(match &self.run_instructions {
			None => self.instructions.clone(),
			Some(resolve) => format!("{}\n\n{}", self.instructions, resolve(context).await?),
		})
	}

	/// Assembles the complete provider input while the app can still authorize its source material.
	async fn build_model_input(
		&self,
		previous_messages: &[InputItem],
		message: &InputItem,
		compacted: bool,
		context: &CallContext,
	) -> Result<super::AgentModelInput, AiError> {
		if let Some(builder) = &self.input_builder {
			return tokio::select! {
				biased;
				_ = context.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "model input preparation cancelled")),
				built = tokio::time::timeout(context.timeout(self.options.tool_timeout), builder(context, super::AgentInputContext {
					previous_messages, message, compacted,
				})) => built.map_err(|_| AiError::new(ErrorKind::Timeout, "model input preparation deadline exceeded"))?,
			};
		}
		let mut messages = previous_messages.to_vec();
		messages.push(message.clone());
		Ok(super::AgentModelInput { messages, use_compacted_history: compacted })
	}

	/// Identifies registered tools whose host callbacks validate their own arguments.
	fn callback_validated_tools(&self) -> Option<Arc<BTreeSet<String>>> {
		let callback_validated: BTreeSet<_> = self
			.tools
			.iter()
			.filter(|(_, tool)| tool.validates_own_arguments())
			.map(|(name, _)| name.clone())
			.collect();
		(!callback_validated.is_empty()).then(|| Arc::new(callback_validated))
	}

	/// Applies registered model-facing tool options to the application's trusted context.
	fn request_context(&self, context: &CallContext, callback_validated_tools: Option<Arc<BTreeSet<String>>>) -> CallContext {
		let mut model_context = context.clone();
		model_context.callback_validated_tools = callback_validated_tools;
		if self.provider_argument_bytes > 0 {
			// Streaming providers can escape arguments inside an event's JSON envelope.
			model_context.stream_event_bytes = 2 * self.provider_argument_bytes + 128 * 1024;
		}
		model_context.operation = "agents.run.model".into();
		model_context.hosted_image_store = self.hosted_image_store.clone();
		model_context.compact_hosted_images = self.hosted_image_loader.is_some();
		model_context.computer = self.computer.as_ref().map(|computer| computer.config);
		model_context.native_file_editor = self
			.tools
			.get(super::coding_file_editor::NAME)
			.is_some_and(|tool| tool.native_file_editor());
		model_context.native_shell = self
			.tools
			.get(super::coding_shell::NAME)
			.is_some_and(|tool| tool.native_shell());
		model_context.tool_images = self.tools.values().any(|tool| tool.model_image_output());
		model_context
	}

	/// Builds the model settings shared by a preview and each actual provider turn.
	fn provider_request(&self, input: Vec<InputItem>, instructions: String) -> ProviderRequest {
		ProviderRequest {
			hosted_tools: self.hosted_tools.clone(),
			instructions,
			input,
			model: self.model.clone(),
			reasoning_effort: self.reasoning_effort,
			max_output_tokens: self.options.max_output_tokens,
			tools: self.definitions.clone(),
			schema: self.output_schema.clone(),
			stream: self.options.stream,
		}
	}

	/// Executes model turns while preserving exact completed tools in subsequent input.
	async fn run_turns(
		&self,
		mut input: Vec<InputItem>,
		mut context: CallContext,
		lease: Option<&store::RunLease>,
		attached: Option<&super::attached_rows::AttachedRows>,
		target: Option<(ModelTarget, Option<u32>)>,
		mut checkpoint: Option<ModelCheckpoint>,
		mut seen: HashSet<String>,
	) -> Result<CompletedRun, AiError> {
		let mut usage = vec![];
		let instructions = self.request_instructions(&context).await?;
		let context_reporter = self
			.ai
			.store()
			.zip(lease)
			.map(|(store, lease)| Arc::new(ContextReporter::new(Arc::clone(store), lease)));
		let mut responses = checkpoint
			.as_mut()
			.map(|saved| std::mem::take(&mut saved.responses))
			.unwrap_or_default();
		let mut tool_count = 0;
		let mut tool_images = Vec::new();
		let mut computer = self
			.computer
			.as_ref()
			.map(super::computer::ComputerRun::new);
		let mut computer_used = false;
		seen.extend(input.iter().filter_map(|item| match item {
			InputItem::ToolCall { id, .. }
			| InputItem::ApplyPatchCall { id, .. }
			| InputItem::ShellCall { id, .. } => Some(id.clone()),
			_ => None,
		}));
		let mut turn = 0;
		let callback_validated_tools = self.callback_validated_tools();
		loop {
			if self.options.max_turns.is_some_and(|limit| turn >= limit) {
				return Err(AiError::new(
					ErrorKind::TurnLimit,
					"agent reached its model-turn limit",
				));
			}
			if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
				let (steering, taken) = store.take_steering(lease, context.queued_attempt_scope.is_some()).await?;
				if let Some(attached) = attached {
					attached.add_steering(&steering);
				}
				input.extend(steering);
				if !taken.is_empty() {
					context.observe_queued(QueuedAgentEvent::Steered(&taken)).await;
				}
			}
			turn += 1;
			let mut model_context = self.request_context(&context, callback_validated_tools.clone());
			model_context.model_context = context_reporter.clone();
			let compaction = target.as_ref().map(|(target, threshold)| {
				Arc::new(CompactionCall::new(
					target.clone(),
					*threshold,
					checkpoint.as_ref(),
					&responses,
				))
			});
			model_context.model_compaction = compaction.clone();
			let mut model_input = self.model_input(&input, &context).await?;
			model_input.extend(tool_images.iter().cloned());
			let execution = self
				.ai
				.execute(
					self.provider_request(model_input, instructions.clone()),
					model_context,
				)
				.await?;
			let mut response_items = vec![];
			if let Some(observed) = compaction.and_then(|compaction| compaction.take()) {
				response_items = observed.output;
				if observed.checkpoint.is_some() {
					checkpoint = observed.checkpoint;
					responses.clear();
					input.clear();
					tool_images.clear();
				}
			}
			let output_start = input.len();
			context.parent_request_id = Some(execution.request_id.clone());
			usage.push(execution.response.usage.clone());
			if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
				let continuation = if !execution.response.hosted_calls.is_empty()
					&& !execution.response.tool_calls.is_empty()
				{
					let (provider, model) = context
						.provider_run
						.as_ref()
						.and_then(|selected| selected.get())
						.ok_or_else(|| {
							AiError::new(
								ErrorKind::Configuration,
								"AI hosted tool response has no owning provider",
							)
						})?;
					let connection = self
						.ai
						.options
						.providers
						.iter()
						.find(|connection| connection.id() == provider)
						.ok_or_else(|| {
							AiError::new(
								ErrorKind::Configuration,
								"AI hosted tool connection is unavailable",
							)
						})?;
					Some(HostedContinuation {
						provider: provider.clone(),
						model: model.clone(),
						account: connection.capacity_key(),
					})
				} else {
					None
				};
				store
					.append_hosted_observations(
						lease,
						&execution.request_id,
						&execution.response,
						continuation.as_ref(),
					)
					.await?;
			}
			for call in &execution.response.hosted_calls {
				let arguments = call.arguments();
				context.report_queued_tool(AiEvent::ToolCalling {
					id: call.id().into(),
					name: call.name().into(),
					arguments: arguments.clone(),
				}, &arguments).await;
				if call.result()["status"] == "success" {
					context.report_queued_tool(AiEvent::ToolSuccess {
						id: call.id().into(),
						name: call.name().into(),
						result: call.result(),
					}, &arguments).await;
				} else {
					context.report_queued_tool(AiEvent::ToolError {
						id: call.id().into(),
						name: call.name().into(),
						error: "The provider's hosted tool did not complete.".into(),
					}, &arguments).await;
				}
				input.push(InputItem::HostedToolCall { call: call.clone() });
			}
			if execution.response.tool_calls.is_empty() {
				let checkpoint =
					checkpoint
						.filter(|_| !computer_used)
						.and_then(|mut checkpoint| {
							input.push(InputItem::Message {
								role: "assistant".into(),
								content: execution.response.text.clone(),
							});
							if !response_items.is_empty() {
								responses.push(ResponsesSpan {
									start: output_start,
									end: input.len(),
									items: response_items,
								});
							}
							// Keep the checkpoint indices and readable text without retaining private bytes.
							for item in &mut input {
								if let InputItem::UserContent { parts } = item {
									let content = super::agent_input::retained_user_content(parts);
									*item = InputItem::Message { role: "user".into(), content };
								}
							}
							checkpoint.tail = input;
							checkpoint.responses = responses;
							checkpoint.fits().then_some(checkpoint)
						});
				let hosted_images = execution
					.response
					.hosted_calls
					.into_iter()
					.filter_map(|call| match call {
						HostedToolCall::ImageGeneration { mut image } => {
							if image.stored.is_some() {
								image.bytes = Arc::default();
							}
							Some(image)
						}
						_ => None,
					})
					.collect();
				return Ok(CompletedRun {
					checkpoint,
					result: AgentResult {
						text: execution.response.text,
						provider: execution.provider,
						model: execution.response.model,
						request_id: execution.request_id,
						conversation_id: context.conversation_id.clone(),
						turns: turn,
						tool_calls: tool_count,
						usage,
						hosted_images,
						citations: execution.response.citations,
						file_citations: execution.response.file_citations,
						credit_cost: None,
						output_metadata: None,
					},
				});
			}
			if target.is_some() && !execution.response.text.is_empty() {
				input.push(InputItem::Message {
					role: "assistant".into(),
					content: execution.response.text.clone(),
				});
			}
			if execution.response.tool_calls.len() > self.options.max_tools_per_turn {
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"agent requested too many tools in one turn",
				));
			}
			let mut jobs = vec![];
			let mut workspace_changes = false;
			let mut computer_jobs = vec![];
			let mut computer_validation = computer.clone();
			for mut call in execution.response.tool_calls {
				if !seen.insert(call.id.clone()) {
					return Err(AiError::new(
						ErrorKind::InvalidOutput,
						"agent provider repeated a tool-call identity",
					));
				}
				if call.name == super::computer::NATIVE_CALL {
					let plan = computer_validation
						.as_mut()
						.ok_or_else(super::computer::interrupted)?
						.admit(call)?;
					let checkpoint = InputItem::Computer {
						id: plan.id.clone(),
						wire: ComputerInput::Recorded,
					};
					if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
						store.append_run_item(lease, &checkpoint).await?;
					}
					context.report_queued_tool(AiEvent::ToolCalling {
						id: plan.id.clone(),
						name: "computer".into(),
						arguments: Value::Null,
					}, &Value::Null).await;
					input.push(InputItem::Computer {
						id: plan.id.clone(),
						wire: ComputerInput::Call(plan.item.clone()),
					});
					computer_jobs.push(plan);
					continue;
				}
				let kind = match call.name.as_str() {
					super::coding_file_editor::NATIVE_CALL => {
						call.name = super::coding_file_editor::NAME.into();
						WorkspaceToolKind::ApplyPatch
					}
					super::coding_shell::NATIVE_CALL => {
						call.name = super::coding_shell::NAME.into();
						WorkspaceToolKind::Shell
					}
					_ => WorkspaceToolKind::Function,
				};
				workspace_changes |= kind != WorkspaceToolKind::Function || call.name == super::running_command::NAME;
				let tool = self
					.tools
					.get(&call.name)
					.filter(|tool| kind.matches(tool.as_ref()))
					.ok_or_else(|| {
						AiError::new(ErrorKind::Tool, "agent requested an unregistered tool")
					})?
					.clone();
				call.arguments = prepare_tool_arguments(
					tool.as_ref(),
					call.arguments,
					"agent tool arguments failed local validation",
				)?;
				let item = match kind {
					WorkspaceToolKind::ApplyPatch => InputItem::ApplyPatchCall {
						id: call.id.clone(),
						operation: call.arguments.clone(),
					},
					WorkspaceToolKind::Shell => InputItem::ShellCall {
						id: call.id.clone(),
						action: call.arguments.clone(),
					},
					WorkspaceToolKind::Function => InputItem::ToolCall {
						id: call.id.clone(),
						name: call.name.clone(),
						arguments: call.arguments.clone(),
					},
				};
				if let (Some(store), Some(lease)) = (self.ai.store(), lease) {
					store.append_run_item(lease, &item).await?;
				}
				input.push(item);
				context.report_queued_tool(AiEvent::ToolCalling {
					id: call.id.clone(),
					name: call.name.clone(),
					arguments: call.arguments.clone(),
				}, &call.arguments).await;
				jobs.push((call, tool, kind));
			}
			if !response_items.is_empty() {
				responses.push(ResponsesSpan {
					start: output_start,
					end: input.len(),
					items: response_items,
				});
			}
			if let Some(working) = &mut computer {
				for plan in computer_jobs {
					let id = plan.id.clone();
					let (item, receipt) = match working
						.execute(plan, &context, self.options.tool_timeout)
						.await
					{
						Ok(output) => output,
						Err(error) => {
							context.report_queued_tool(AiEvent::ToolError {
								id,
								name: "computer".into(),
								error: error.message.clone(),
							}, &Value::Null).await;
							return Err(error);
						}
					};
					context.report_queued_tool(AiEvent::ToolSuccess {
						id,
						name: "computer".into(),
						result: receipt,
					}, &Value::Null).await;
					input.push(item);
					tool_count += 1;
					computer_used = true;
				}
				computer = computer_validation.map(|mut validation| {
					validation.copy_screenshot_budget(working);
					validation
				});
			}
			let mut futures: Vec<ToolResultFuture<'_>> = Vec::with_capacity(jobs.len());
			for (call, tool, kind) in jobs {
				let context = context.clone();
				futures.push(Box::pin(async move {
					let result = self.execute_tool(tool.as_ref(), &call, &context).await;
					(call, result, tool.text_result(), kind)
				}));
			}
			// Edits and commands can depend on changes made by the previous operation.
			let parallel = if workspace_changes {
				1
			} else {
				self.options.max_parallel_tools
			};
			let mut results = stream::iter(futures).buffer_unordered(parallel);
			let mut completed: std::collections::VecDeque<(InputItem, Option<(AiEvent, Value)>)> =
				std::collections::VecDeque::new();
			let mut checkpoint: Option<AiFuture<'_, ()>> = None;
			let mut checkpoint_item = None;
			let mut tools_finished = false;
			let mut dependency_wait = None;
			loop {
				if checkpoint.is_none() {
					if let Some((item, activity)) = completed.pop_front() {
						let stored = item.clone();
						let store = self.ai.store();
						let observer = &context;
						checkpoint = Some(Box::pin(async move {
							if let (Some(store), Some(lease)) = (store, lease) {
								store.append_run_item(lease, &stored).await?;
							}
							if let Some((event, arguments)) = activity {
								observer.observe_queued(QueuedAgentEvent::Tool { event: &event, arguments: &arguments }).await;
							}
							Ok(())
						}));
						checkpoint_item = Some(item);
					}
				}
				if tools_finished && checkpoint.is_none() {
					if let Some(error) = dependency_wait {
						return Err(error);
					}
					break;
				}
				// Tool futures must keep progressing while a canonical checkpoint waits
				// for a row held by another tool. One ordered checkpoint remains the writer.
				tokio::select! {
					stored=async{checkpoint.as_mut().expect("checkpoint branch is enabled").await},if checkpoint.is_some()=>{
						stored?;
						input.push(checkpoint_item.take().expect("active checkpoint owns one item"));
						checkpoint=None;
					},
					completion=results.next(),if !tools_finished=>{
						let Some((call,result,text_result,kind))=completion else{tools_finished=true;continue;};
						tool_count+=1;
						let result = result.map(|output| {
							if let Some(image) = output.image {
								tool_images.push(InputItem::Image {
									source: ModelImageSource::ToolOutput { id: call.id.clone() },
									image,
								});
							}
							output.value
						});
						match completed_tool_item(call,result,text_result,kind){
							Ok((item,event,arguments))=>{
								let activity=if context.queued_attempt_scope.is_some(){
									if context.events.is_some(){context.emit(event.clone());}
									Some((event,arguments))
								}else{
									context.emit(event);
									None
								};
								completed.push_back((item,activity));
							}
							Err(error)if error.kind==ErrorKind::Waiting=>{dependency_wait.get_or_insert(error);},
							Err(error)=>{
								// Dropping unfinished futures releases their SQL rows before
								// already completed canonical results are flushed.
								drop(results);
								if let Some(pending)=checkpoint.take(){pending.await?;}
								if let(Some(store),Some(lease))=(self.ai.store(),lease){
									while let Some((item,activity))=completed.pop_front(){
										store.append_run_item(lease,&item).await?;
										if let Some((event,arguments))=activity{
											context.observe_queued(QueuedAgentEvent::Tool { event:&event, arguments:&arguments }).await;
										}
									}
								}
								return Err(error);
							}
						}
					}
				}
			}
		}
	}
	/// Bounds one tool's duration and result while dropping async work on cancellation.
	async fn execute_tool(
		&self,
		tool: &dyn Tool,
		call: &ToolCall,
		context: &CallContext,
	) -> Result<ToolOutput, AiError> {
		let tool_context = ToolContext {
			call_id: call.id.clone(),
			call: context.clone(),
		};
		let execute = async {
			let work = tool.execute_with_output(call.arguments.clone(), tool_context);
			let command_control = call.name == super::running_command::NAME
				&& self.tools.get(super::coding_shell::NAME).is_some_and(|shell| shell.supports_check_ins());
			if tool.native_shell() || command_control {
				// The shell runner applies a deadline to each command and returns any partial output.
				return work.await;
			}
			tokio::time::timeout(context.timeout(self.options.tool_timeout), work)
				.await
				.map_err(|_| AiError::new(ErrorKind::Timeout, "agent tool deadline exceeded"))?
		};
		let result = tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => return Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled")),
			result = execute => result?,
		};
		let bytes = serde_json::to_vec(&result.value)
			.map_err(|_| AiError::new(ErrorKind::Tool, "agent tool result is not serializable"))?;
		if bytes.len() > self.options.max_tool_result_bytes {
			return Err(AiError::new(
				ErrorKind::Tool,
				"agent tool result exceeded its byte budget",
			));
		}
		Ok(result)
	}
}
