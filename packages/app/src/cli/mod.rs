//! Inspectable typed service commands, lazy host execution and an explicit async console.

pub mod agent_guide;
mod options;
mod repl;
mod script_repl;
mod runner;
pub use options::*;
pub use repl::*;
pub use script_repl::{launch_script_repl, ScriptConsole, ScriptMethod};
pub use runner::*;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use crate::queue::Cancellation;
use crate::App;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Failure in command declaration, pre-startup input validation or service execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CommandError {
	Definition(String),
	UnknownCommand(String),
	Arguments(String),
	Execution(String),
}
impl std::fmt::Display for CommandError {
	/// Formats validation/operation failures without retaining literal positional values.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Definition(message) => write!(formatter, "invalid command: {message}"),
			Self::UnknownCommand(name) => write!(formatter, "unknown command: {name}"),
			Self::Arguments(message) => write!(formatter, "invalid arguments: {message}"),
			Self::Execution(message) => write!(formatter, "command failed: {message}"),
		}
	}
}
impl std::error::Error for CommandError {}

/// Positional declaration shared by help, validation and programmatic invocation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CommandArgument {
	pub name: String,
	pub required: bool,
}
/// Distinguishes finite operations from cooperative workers and terminal sessions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommandExecution {
	#[default]
	Once,
	Worker,
	Interactive,
}
/// Detached command metadata never includes executable handlers or application configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommandInfo {
	pub name: String,
	pub aliases: Vec<String>,
	pub description: String,
	pub arguments: Vec<CommandArgument>,
	pub options: Vec<CommandOption>,
	pub execution: CommandExecution,
	pub interactive: bool,
}

/// Shared once-per-invocation operational preparation, including a memoized failure.
struct Preparation {
	factory: Option<PrepareFactory>,
	result: tokio::sync::OnceCell<Result<(), CommandError>>,
}
/// Host-bound validated invocation context, preserving the original programmatic API.
pub struct CommandContext {
	pub app: Arc<App>,
	pub arguments: BTreeMap<String, String>,
	pub options: BTreeMap<String, CommandOptionValue>,
	pub signal: Cancellation,
	pub directory: PathBuf,
	preparation: Arc<Preparation>,
}
impl CommandContext {
	/// Boots operational contributions once without coupling ordinary maintenance commands to app activation.
	pub async fn prepare_app(&self) -> Result<Arc<App>, CommandError> {
		let result = self
			.preparation
			.result
			.get_or_init(|| async {
				if let Some(prepare) = &self.preparation.factory {
					prepare(Arc::clone(&self.app)).await
				} else {
					Ok(())
				}
			})
			.await;
		result.clone()?;
		Ok(Arc::clone(&self.app))
	}
}
/// Standalone invocation context exposes no implicit application or database connection.
pub struct StandaloneCommandContext {
	pub arguments: BTreeMap<String, String>,
	pub options: BTreeMap<String, CommandOptionValue>,
	pub signal: Cancellation,
	pub directory: PathBuf,
}
/// Domain output and exit status; terminal printing remains an adapter responsibility.
#[derive(Clone, Debug, PartialEq)]
pub struct CommandOutput {
	pub exit_code: u8,
	pub value: Value,
}
impl CommandOutput {
	/// Returns a successful structured operation result without process output side effects.
	pub fn success(value: impl Into<Value>) -> Self {
		Self {
			exit_code: 0,
			value: value.into(),
		}
	}
}
/// Sendable service command future.
type CommandFuture = Pin<Box<dyn Future<Output = Result<CommandOutput, CommandError>> + Send>>;
/// Existing host-bound handler contract.
type CommandHandler = Arc<dyn Fn(CommandContext) -> CommandFuture + Send + Sync>;
/// Source-generation/inspection handler that cannot accidentally resolve an app.
type StandaloneHandler = Arc<dyn Fn(StandaloneCommandContext) -> CommandFuture + Send + Sync>;
/// One canonical executable operation, with an explicit host-ownership boundary.
#[derive(Clone)]
enum Handler {
	App(CommandHandler),
	Standalone(StandaloneHandler),
}
/// Reusable command definition with validated metadata and optional aliases/options.
#[derive(Clone)]
pub struct CommandDefinition {
	pub(crate) info: CommandInfo,
	handler: Handler,
}
impl CommandDefinition {
	/// Declares a host-bound command without invoking its callback or opening services.
	pub fn new<F, Fut>(
		name: impl Into<String>,
		description: impl Into<String>,
		handler: F,
	) -> Result<Self, CommandError>
	where
		F: Fn(CommandContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<CommandOutput, CommandError>> + Send + 'static,
	{
		Self::definition(
			name.into(),
			description.into(),
			Handler::App(Arc::new(move |context| Box::pin(handler(context)))),
		)
	}
	/// Declares an operation whose context has no application, suitable for source generation.
	pub fn standalone<F, Fut>(
		name: impl Into<String>,
		description: impl Into<String>,
		handler: F,
	) -> Result<Self, CommandError>
	where
		F: Fn(StandaloneCommandContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<CommandOutput, CommandError>> + Send + 'static,
	{
		Self::definition(
			name.into(),
			description.into(),
			Handler::Standalone(Arc::new(move |context| Box::pin(handler(context)))),
		)
	}
	/// Validates canonical identity and prepares detached defaults for either handler kind.
	fn definition(
		name: String,
		description: String,
		handler: Handler,
	) -> Result<Self, CommandError> {
		if !command_name(&name) || description.trim().is_empty() {
			return Err(CommandError::Definition(
				"a canonical name and nonempty description are required".into(),
			));
		}
		Ok(Self {
			info: CommandInfo {
				name,
				aliases: vec![],
				description,
				arguments: vec![],
				options: vec![],
				execution: CommandExecution::Once,
				interactive: false,
			},
			handler,
		})
	}
	/// Adds one unique positional value, with required values before optional ones.
	pub fn argument(
		mut self,
		name: impl Into<String>,
		required: bool,
	) -> Result<Self, CommandError> {
		let name = name.into();
		if !name_segment(&name)
			|| self
				.info
				.arguments
				.iter()
				.any(|argument| argument.name == name)
			|| (required
				&& self
					.info
					.arguments
					.iter()
					.any(|argument| !argument.required))
		{
			return Err(CommandError::Definition(
				"arguments require unique names and required values before optionals".into(),
			));
		}
		self.info.arguments.push(CommandArgument { name, required });
		Ok(self)
	}
	/// Adds one alternate invocation name that shares this exact handler and lifecycle.
	pub fn alias(mut self, name: impl Into<String>) -> Result<Self, CommandError> {
		let name = name.into();
		if !command_name(&name) || name == self.info.name || self.info.aliases.contains(&name) {
			return Err(CommandError::Definition(
				"invalid or duplicate command alias".into(),
			));
		}
		self.info.aliases.push(name);
		Ok(self)
	}
	/// Declares a validated long option shared by parsing, discovery and help.
	pub fn option(mut self, option: CommandOption) -> Result<Self, CommandError> {
		option.validate()?;
		if self
			.info
			.options
			.iter()
			.any(|existing| existing.name == option.name)
		{
			return Err(CommandError::Definition("duplicate command option".into()));
		}
		self.info.options.push(option);
		Ok(self)
	}
	/// Marks a worker or interactive command so visual one-shot runners can exclude it.
	pub fn execution(mut self, execution: CommandExecution) -> Self {
		self.info.execution = execution;
		self.info.interactive = execution != CommandExecution::Once;
		self
	}
	/// Returns the stable canonical command name without exposing callback state.
	pub fn name(&self) -> &str {
		&self.info.name
	}
	/// Returns detached metadata whose mutation cannot affect executable registration.
	pub fn describe(&self) -> CommandInfo {
		self.info.clone()
	}
	/// Namespaces canonical and alias names while preserving the reusable original definition.
	pub fn scoped(&self, prefix: &str) -> Result<Self, CommandError> {
		if !command_name(prefix) {
			return Err(CommandError::Definition("invalid command namespace".into()));
		}
		let mut scoped = self.clone();
		scoped.info.name = format!("{prefix}:{}", self.info.name);
		scoped.info.aliases = self
			.info
			.aliases
			.iter()
			.map(|alias| format!("{prefix}:{alias}"))
			.collect();
		Ok(scoped)
	}
	/// Reports whether an owned runner must lazily construct a host for this operation.
	pub fn needs_app(&self) -> bool {
		matches!(self.handler, Handler::App(_))
	}
	/// Invokes fully validated input with explicit host, cancellation and preparation ownership.
	pub(crate) async fn invoke(
		&self,
		parsed: ParsedCommand,
		app: Option<Arc<App>>,
		directory: PathBuf,
		signal: Cancellation,
		prepare: Option<PrepareFactory>,
	) -> Result<CommandOutput, CommandError> {
		match &self.handler {
			Handler::Standalone(handler) => {
				handler(StandaloneCommandContext {
					arguments: parsed.arguments,
					options: parsed.options,
					signal,
					directory,
				})
				.await
			}
			Handler::App(handler) => {
				let app = app.ok_or_else(|| {
					CommandError::Execution("command requires an application".into())
				})?;
				let context = CommandContext {
					app: Arc::clone(&app),
					arguments: parsed.arguments,
					options: parsed.options,
					signal,
					directory,
					preparation: Arc::new(Preparation {
						factory: prepare,
						result: tokio::sync::OnceCell::new(),
					}),
				};
				let authentication = app.provided::<crate::auth::Auth>();
				let action = async move { handler(context).await };
				app.request_context()
					.run(async move {
						match authentication {
							Some(auth) => auth.run(action).await,
							None => crate::auth::run_empty_auth_scope(action).await,
						}
					})
					.await
			}
		}
	}
}

/// Deterministic catalogue with atomic canonical/alias collision checks.
#[derive(Clone, Default)]
pub struct CommandRegistry {
	commands: BTreeMap<String, CommandDefinition>,
	aliases: BTreeMap<String, String>,
}
impl CommandRegistry {
	/// Creates an empty registry without constructing a host or evaluating a callback.
	pub fn new() -> Self {
		Self::default()
	}
	/// Registers all invocation names atomically while preserving prior owners on a collision.
	pub fn register(&mut self, command: CommandDefinition) -> Result<(), CommandError> {
		for name in std::iter::once(&command.info.name).chain(&command.info.aliases) {
			if self.contains(name) {
				return Err(CommandError::Definition(format!(
					"duplicate command {name}"
				)));
			}
		}
		for alias in &command.info.aliases {
			self.aliases
				.insert(alias.clone(), command.info.name.clone());
		}
		self.commands.insert(command.info.name.clone(), command);
		Ok(())
	}
	/// Checks canonical and alias names without invoking any application code.
	pub fn contains(&self, name: &str) -> bool {
		self.commands.contains_key(name) || self.aliases.contains_key(name)
	}
	/// Returns a stable detached catalogue rather than one duplicated entry per alias.
	pub fn describe(&self) -> Vec<CommandInfo> {
		self.commands
			.values()
			.map(CommandDefinition::describe)
			.collect()
	}
	/// Resolves a canonical command or alias through the same validated registry.
	pub fn definition(&self, name: &str) -> Result<&CommandDefinition, CommandError> {
		let canonical = self.aliases.get(name).map_or(name, String::as_str);
		self.commands
			.get(canonical)
			.ok_or_else(|| CommandError::UnknownCommand(name.into()))
	}
	/// Executes on a caller-owned host and never closes that shared application.
	pub async fn execute(
		&self,
		name: &str,
		arguments: &[String],
		app: Arc<App>,
	) -> Result<CommandOutput, CommandError> {
		let command = self.definition(name)?;
		let parsed = parse_command_arguments(&command.info, arguments)?;
		let directory = app.directory().to_owned();
		command
			.invoke(parsed, Some(app), directory, Cancellation::new(), None)
			.await
	}
}

/// Accepts colon-delimited ASCII command namespaces without shell expansion.
fn command_name(value: &str) -> bool {
	value.split(':').all(name_segment)
}
/// Accepts nonempty lowercase command/argument names, preserving existing Rust registration syntax.
fn name_segment(value: &str) -> bool {
	let mut bytes = value.bytes();
	bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
		&& bytes.all(|byte| {
			byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
		})
}

#[cfg(test)]
#[path = "tests/repl.rs"]
mod repl_tests;
#[cfg(test)]
#[path = "tests/runner.rs"]
mod runner_tests;
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
