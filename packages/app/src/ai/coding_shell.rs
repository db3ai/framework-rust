//! Native Responses shell actions bound to an application-owned workspace runner.

use std::{sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
	AiError, AiFuture, CallContext, ErrorKind, InputItem, ProviderRequest, Tool, ToolCall,
	ToolContext, ToolDefinition,
};

pub(super) const NAME: &str = "shell";
pub(super) const NATIVE_CALL: &str = "@db3/shell";

/// Terminal result of one command whose streams were bounded by its workspace runner.
pub struct CodingCommandResult {
	pub stdout: String,
	pub stderr: String,
	pub exit_code: Option<i32>,
	pub timed_out: bool,
}

/// Executes a command in the application's authorized workspace.
pub trait CodingCommandRunner: Send + Sync {
	/// Runs one command with the supplied deadline and cleans up its work on cancellation.
	fn run<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		context: &'a CallContext,
	) -> AiFuture<'a, CodingCommandResult>;

	/// Streams optional progress. Existing terminal-only runners keep their original behaviour.
	fn run_with_output<'a>(
		&'a self,
		command: &'a str,
		timeout: Duration,
		context: &'a CallContext,
		_output: super::CommandOutput,
	) -> AiFuture<'a, CodingCommandResult> {
		self.run(command, timeout, context)
	}
}

/// Sets the default and maximum time per command and the per-stream display budget.
#[derive(Clone, Copy)]
pub struct CodingShellOptions {
	pub default_timeout: Duration,
	pub max_timeout: Duration,
	pub max_output_length: usize,
}

impl Default for CodingShellOptions {
	/// Supplies the same command limits as the TypeScript coding tool.
	fn default() -> Self {
		Self {
			default_timeout: Duration::from_secs(600),
			max_timeout: Duration::from_secs(1800),
			max_output_length: 20_000,
		}
	}
}

/// Executes provider shell actions through one authorized command runner.
pub struct CodingShell {
	runner: Arc<dyn CodingCommandRunner>,
	options: CodingShellOptions,
	check_in: Duration,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ShellAction {
	commands: Vec<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	timeout_ms: Option<u64>,
	#[serde(skip_serializing_if = "Option::is_none")]
	max_output_length: Option<usize>,
}

impl CodingShell {
	/// Binds Responses shell to the runner and per-command limits selected by the application.
	pub fn new(
		runner: Arc<dyn CodingCommandRunner>,
		options: CodingShellOptions,
	) -> Result<Self, AiError> {
		if options.default_timeout.is_zero() || options.max_timeout.is_zero() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"native shell requires positive command deadlines",
			));
		}
		Ok(Self {
			runner,
			options,
			check_in: Duration::from_secs(30),
		})
	}

	/// Selects how long shell waits before returning a still-running command to this turn.
	pub fn with_check_in(mut self, window: Duration) -> Self {
		self.check_in = window.max(Duration::from_millis(1));
		self
	}

	/// Executes a single action in order, ending the batch at its first timeout.
	async fn run(&self, action: ShellAction, watcher: &ToolContext) -> Result<Value, AiError> {
		let context = &watcher.call;
		let duration = action
			.timeout_ms
			.map(Duration::from_millis)
			.unwrap_or(self.options.default_timeout)
			.max(Duration::from_secs(1))
			.min(self.options.max_timeout);
		let limit = action
			.max_output_length
			.map_or(self.options.max_output_length, |requested| {
				requested.min(self.options.max_output_length)
			});
		let mut outputs = Vec::with_capacity(action.commands.len());
		let count = action.commands.len();
		for (index, command) in action.commands.into_iter().enumerate() {
			if context.cancellation.is_cancelled() {
				return Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled"));
			}
			let timeout = context.timeout(duration);
			if timeout.is_zero() {
				outputs.push(json!({"stdout":"","stderr":"","outcome":{"type":"timeout"}}));
				break;
			}
			let mut active = super::running_command::Command::start(
				self.runner.clone(),
				command,
				timeout,
				watcher.clone(),
				limit,
			)?;
			let Some(result) = active.wait(self.check_in).await else {
				let stdout = active.unseen(None);
				let stderr = active.retain(count - index - 1);
				outputs.push(json!({"stdout":stdout,"stderr":stderr,"outcome":{"type":"timeout"}}));
				break;
			};
			if context.cancellation.is_cancelled() {
				return Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled"));
			}
			let result = match result {
				Ok(result) => result,
				Err(error) if error.kind == ErrorKind::Cancelled => return Err(error),
				Err(error) if error.kind == ErrorKind::Timeout => CodingCommandResult {
					stdout: active.unseen(None),
					stderr: String::new(),
					exit_code: None,
					timed_out: true,
				},
				Err(_) => {
					outputs.push(failed_output(
						"The workspace runner could not complete the command.",
					));
					break;
				}
			};
			let outcome = if result.timed_out {
				json!({"type":"timeout"})
			} else {
				json!({"type":"exit","exitCode":result.exit_code})
			};
			outputs.push(json!({"stdout":bound_shell_text(&result.stdout, limit),"stderr":bound_shell_text(&result.stderr, limit),"outcome":outcome}));
			if result.timed_out {
				break;
			}
		}
		let mut receipt = json!({"output":outputs});
		if let Some(requested) = action.max_output_length {
			receipt["maxOutputLength"] = json!(requested);
		}
		Ok(receipt)
	}
}

impl Tool for CodingShell {
	/// Describes the native tool in application catalogues.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: NAME.into(),
			description: "Run shell commands in the workspace.".into(),
			parameters: json!({"type":"object"}),
		}
	}

	/// Names the command in agent activity.
	fn title(&self) -> Option<&str> {
		Some("Run command")
	}

	/// Selects the Responses native shell declaration.
	fn native_shell(&self) -> bool {
		true
	}

	/// Requests the turn-scoped wait and stop tool.
	fn supports_check_ins(&self) -> bool {
		true
	}

	/// Applies the command action without granting a provider additional workspace privileges.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let Ok(action) = serde_json::from_value(arguments) else {
				return Ok(
					json!({"output":[failed_output("Invalid workspace command arguments.")]}),
				);
			};
			self.run(action, &context).await
		})
	}

	/// Reports an unknown earlier outcome without repeating a command after an interruption.
	fn recover<'a>(
		&'a self,
		arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move {
			let mut receipt = json!({"output":[failed_output("The earlier command has no saved result. Inspect the workspace before retrying.")]});
			if let Some(requested) = arguments["maxOutputLength"].as_u64() {
				receipt["maxOutputLength"] = json!(requested);
			}
			Ok(Some(receipt))
		})
	}
}

/// Keeps the first and last characters using the existing coding tool's UTF-16 budget.
pub(super) fn bound_shell_text(value: &str, limit: usize) -> String {
	if limit == 0 {
		return String::new();
	}
	let units = value.encode_utf16().count();
	if units <= limit {
		return value.into();
	}
	// Match the provider's two equal halves. Never let a zero-width tail expand to the
	// whole string. Retain only the ends so a verbose build needs no full UTF-16 copy.
	let half = limit / 2;
	let head: Vec<_> = value.encode_utf16().take(half.max(1)).collect();
	let tail: Vec<_> = value.encode_utf16().skip(units - half).collect();
	format!(
		"{}\n… {} characters omitted …\n{}",
		String::from_utf16_lossy(&head),
		units - limit,
		String::from_utf16_lossy(&tail)
	)
}

/// Creates a failed command receipt for a refusal or interrupted operation.
fn failed_output(message: &str) -> Value {
	json!({"stdout":"","stderr":message,"outcome":{"type":"exit","exitCode":1}})
}

/// Reads a native action and stores its original command order and limits with the call.
pub(super) fn read_shell_call(item: &Value) -> Result<ToolCall, AiError> {
	let invalid = || {
		AiError::new(
			ErrorKind::InvalidOutput,
			"AI provider returned an incomplete shell action",
		)
	};
	let id = item["call_id"]
		.as_str()
		.filter(|id| !id.is_empty() && id.len() <= 200)
		.ok_or_else(invalid)?;
	let action = &item["action"];
	if item["status"] != "completed" || !action["commands"].is_array() {
		return Err(invalid());
	}
	let action: ShellAction = serde_json::from_value(json!({
		"commands":action["commands"],"timeoutMs":action["timeout_ms"],"maxOutputLength":action["max_output_length"],
	})).map_err(|_| invalid())?;
	Ok(ToolCall {
		id: id.into(),
		name: NATIVE_CALL.into(),
		arguments: serde_json::to_value(action).map_err(|_| invalid())?,
	})
}

/// Restores the provider's snake-case action field names from the saved command receipt.
pub(super) fn shell_call_wire(id: &str, action: &Value) -> Value {
	let mut wire = json!({"type":"shell_call","call_id":id,"status":"completed","action":{"commands":action["commands"]}});
	for (saved, key) in [
		("timeoutMs", "timeout_ms"),
		("maxOutputLength", "max_output_length"),
	] {
		if let Some(value) = action[saved].as_u64() {
			wire["action"][key] = json!(value);
		}
	}
	wire
}

/// Restores command outcomes and the output budget as native Responses input.
pub(super) fn shell_output_wire(id: &str, result: &Value) -> Value {
	let fallback = [failed_output(
		"The earlier command has no saved result. Inspect the workspace before retrying.",
	)];
	let output: Vec<_> = result["output"]
		.as_array()
		.map_or(fallback.as_slice(), Vec::as_slice)
		.iter()
		.map(|item| {
			let outcome = if item["outcome"]["type"] == "timeout" {
				json!({"type":"timeout"})
			} else {
				json!({"type":"exit","exit_code":item["outcome"]["exitCode"].as_i64().unwrap_or_default()})
			};
			json!({"stdout":item["stdout"],"stderr":item["stderr"],"outcome":outcome})
		})
		.collect();
	let mut wire = json!({"type":"shell_call_output","call_id":id,"output":output});
	if let Some(limit) = result["maxOutputLength"].as_u64() {
		wire["max_output_length"] = json!(limit);
	}
	wire
}

impl ProviderRequest {
	/// Retains Responses when a prior turn contains a native workspace command.
	pub(super) fn has_shell_history(&self) -> bool {
		self.input
			.iter()
			.any(|item| matches!(item, InputItem::ShellCall { .. }))
	}
}
