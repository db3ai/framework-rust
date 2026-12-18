//! Lazy owned-host command execution, inspection and cooperative cancellation.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use super::*;
use crate::queue::Cancellation;
use crate::App;
use futures_util::FutureExt;
use serde::Serialize;

/// Lazy host factory, invoked only after complete command validation.
pub type AppFactory = Arc<
	dyn Fn() -> Pin<Box<dyn Future<Output = Result<Arc<App>, CommandError>> + Send>> + Send + Sync,
>;
/// Operational bootstrap distinct from ordinary host construction and maintenance commands.
pub type PrepareFactory = Arc<
	dyn Fn(Arc<App>) -> Pin<Box<dyn Future<Output = Result<(), CommandError>> + Send>>
		+ Send
		+ Sync,
>;

/// Detached invocation output; process adapters own actual printing and process exit.
#[derive(Clone, Debug, Serialize)]
pub struct CliResult {
	pub exit_code: u8,
	pub output: Vec<String>,
	pub errors: Vec<String>,
}
impl CliResult {
	/// Creates one successful inspection or command-output result.
	fn success(output: Vec<String>) -> Self {
		Self {
			exit_code: 0,
			output,
			errors: vec![],
		}
	}
	/// Creates one safe diagnostic result without terminating the embedding process.
	fn failure(error: CommandError) -> Self {
		Self {
			exit_code: 1,
			output: vec![],
			errors: vec![error.to_string()],
		}
	}
}

/// Owned CLI adapter over the same registry used by programmatic application commands.
#[derive(Clone)]
pub struct Cli {
	pub(crate) registry: CommandRegistry,
	pub(crate) factory: Option<AppFactory>,
	pub(crate) prepare: Option<PrepareFactory>,
	pub(crate) directory: Option<PathBuf>,
}
impl Cli {
	/// Creates a runner without constructing an app or opening services.
	pub fn new(registry: CommandRegistry) -> Self {
		Self {
			registry,
			factory: None,
			prepare: None,
			directory: None,
		}
	}
	/// Registers a lazy application constructor for commands requiring a host.
	pub fn create_app<F, Fut>(mut self, factory: F) -> Self
	where
		F: Fn() -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Arc<App>, CommandError>> + Send + 'static,
	{
		self.factory = Some(Arc::new(move || Box::pin(factory())));
		self
	}
	/// Registers explicit operational bootstrap shared once within each invocation.
	pub fn prepare_app<F, Fut>(mut self, prepare: F) -> Self
	where
		F: Fn(Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), CommandError>> + Send + 'static,
	{
		self.prepare = Some(Arc::new(move |app| Box::pin(prepare(app))));
		self
	}
	/// Supplies an application root without reading configuration or invoking the app factory.
	pub fn directory(mut self, directory: impl Into<PathBuf>) -> Self {
		self.directory = Some(directory.into());
		self
	}
	/// Returns detached authoritative command metadata without evaluating handlers.
	pub fn commands(&self) -> Vec<CommandInfo> {
		let mut commands = self.registry.describe();
		if !self.registry.contains("list") {
			commands.push(CommandInfo {
				name: "list".into(),
				aliases: vec![],
				description: "Inspect registered command metadata without starting the app".into(),
				arguments: vec![],
				options: vec![CommandOption::boolean(
					"json",
					"Write the versioned command catalogue",
				)],
				execution: CommandExecution::Once,
				interactive: false,
			});
		}
		if !self.registry.contains("repl") {
			commands.push(CommandInfo {
				name: "repl".into(),
				aliases: vec![],
				description: "Run the interactive command and model console".into(),
				arguments: vec![],
				options: vec![],
				execution: CommandExecution::Interactive,
				interactive: true,
			});
		}
		commands.sort_by(|left, right| left.name.cmp(&right.name));
		commands
	}
	/// Returns a versioned serializable catalogue without app configuration or executable callbacks.
	pub fn catalogue(&self) -> serde_json::Value {
		serde_json::json!({"formatVersion":1,"commands":self.commands()})
	}
	/// Executes one finite or cooperative worker invocation without process-global signal handlers.
	pub async fn run(&self, arguments: &[String]) -> CliResult {
		self.run_with_signal(arguments, Cancellation::new()).await
	}
	/// Executes with caller-owned cancellation, awaiting service drain before closing its owned host.
	pub async fn run_with_signal(&self, arguments: &[String], signal: Cancellation) -> CliResult {
		if arguments.is_empty()
			|| (arguments.len() == 1 && matches!(arguments[0].as_str(), "--help" | "-h"))
		{
			return CliResult::success(vec![self.help()]);
		}
		if arguments[0] == "list" && !self.registry.contains("list") {
			return if arguments.len() == 2 && arguments[1] == "--json" {
				CliResult::success(vec![self.catalogue().to_string()])
			} else if arguments.len() == 1 {
				CliResult::success(vec![self.help()])
			} else {
				CliResult::failure(CommandError::Arguments("Usage: db3 list [--json]".into()))
			};
		}
		if arguments[0] == "repl" && !self.registry.contains("repl") {
			return if arguments.len() == 2 && matches!(arguments[1].as_str(), "--help" | "-h") {
				CliResult::success(vec!["db3 repl
Interactive command/model console; use the terminal stream adapter."
					.into()])
			} else {
				CliResult::failure(CommandError::Execution(
					"interactive console requires run_terminal with input/output streams".into(),
				))
			};
		}
		let command = match self.registry.definition(&arguments[0]) {
			Ok(command) => command,
			Err(error) => return CliResult::failure(error),
		};
		let values = &arguments[1..];
		let end = values
			.iter()
			.position(|value| value == "--")
			.unwrap_or(values.len());
		if values[..end]
			.iter()
			.any(|value| matches!(value.as_str(), "--help" | "-h"))
		{
			return CliResult::success(vec![command_help(&command.info, &arguments[0])]);
		}
		let parsed = match parse_command_arguments(&command.info, values) {
			Ok(parsed) => parsed,
			Err(error) => return CliResult::failure(error),
		};
		if signal.is_cancelled() {
			return CliResult {
				exit_code: if command.info.execution == CommandExecution::Worker {
					0
				} else {
					130
				},
				output: vec![],
				errors: vec![],
			};
		}
		let directory = match self.absolute_directory() {
			Ok(directory) => directory,
			Err(error) => return CliResult::failure(error),
		};
		let mut app = None;
		let result = AssertUnwindSafe(async {
			if command.needs_app() {
				let factory = self.factory.as_ref().ok_or_else(|| {
					CommandError::Execution("this command requires an application factory".into())
				})?;
				app = Some(factory().await?);
			}
			command
				.invoke(parsed, app.clone(), directory, signal, self.prepare.clone())
				.await
		})
		.catch_unwind()
		.await;
		let mut result = match result {
			Ok(Ok(result)) => CliResult {
				exit_code: result.exit_code,
				output: vec![result.value.to_string()],
				errors: vec![],
			},
			Ok(Err(error)) => CliResult::failure(error),
			Err(_) => CliResult::failure(CommandError::Execution("command panicked".into())),
		};
		if let Some(app) = app {
			if !matches!(
				AssertUnwindSafe(app.close()).catch_unwind().await,
				Ok(Ok(()))
			) {
				result.exit_code = 1;
				result.errors.push("application shutdown failed".into());
			}
		}
		result
	}
	/// Formats a stable command listing from detached authoritative metadata.
	pub fn help(&self) -> String {
		let mut lines = vec!["Usage: db3 <command> [arguments] [options]".into()];
		for info in self.commands() {
			lines.push(format!(
				"{}\n  {}{}",
				usage(&info, &info.name),
				info.description,
				if info.aliases.is_empty() {
					String::new()
				} else {
					format!(" (aliases: {})", info.aliases.join(", "))
				}
			));
		}
		lines.join("\n")
	}
	/// Resolves the explicit/default root once for an actual invocation.
	pub(crate) fn absolute_directory(&self) -> Result<PathBuf, CommandError> {
		let directory = self.directory.clone().unwrap_or_else(|| PathBuf::from("."));
		if directory.is_absolute() {
			Ok(directory)
		} else {
			std::env::current_dir()
				.map(|current| current.join(directory))
				.map_err(|_| CommandError::Execution("current directory is unavailable".into()))
		}
	}
}

/// Formats one usage line without interpreting positional content as shell code.
fn usage(info: &CommandInfo, name: &str) -> String {
	let mut parts = vec![format!("db3 {name}")];
	parts.extend(info.arguments.iter().map(|argument| {
		if argument.required {
			format!("<{}>", argument.name)
		} else {
			format!("[{}]", argument.name)
		}
	}));
	if !info.options.is_empty() {
		parts.push("[options]".into());
	}
	parts.join(" ")
}
/// Formats command help using the same option constraints as execution and discovery.
fn command_help(info: &CommandInfo, name: &str) -> String {
	let mut lines = vec![usage(info, name), info.description.clone()];
	for option in &info.options {
		lines.push(format!(
			"  --{}{}  {}{}",
			option.name,
			match option.kind {
				CommandOptionKind::Boolean => "",
				CommandOptionKind::String { .. } => "=<string>",
				CommandOptionKind::Number { .. } => "=<number>",
			},
			option.description,
			option
				.default
				.as_ref()
				.map_or(String::new(), |value| format!(
					" (default: {})",
					serde_json::to_string(value).unwrap_or_default()
				))
		));
	}
	lines.join("\n")
}
