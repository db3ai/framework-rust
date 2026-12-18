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
			default_timeout: Duration::from_secs(120),
			max_timeout: Duration::from_secs(600),
			max_output_length: 20_000,
		}
	}
}

/// Executes provider shell actions through one authorized command runner.
pub struct CodingShell {
	runner: Arc<dyn CodingCommandRunner>,
	options: CodingShellOptions,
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
		Ok(Self { runner, options })
	}

	/// Executes a single action in order, ending the batch at its first timeout.
	async fn run(&self, action: ShellAction, context: &CallContext) -> Result<Value, AiError> {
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
		for command in action.commands {
			if context.cancellation.is_cancelled() {
				return Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled"));
			}
			let timeout = context.timeout(duration);
			if timeout.is_zero() {
				outputs.push(json!({"stdout":"","stderr":"","outcome":{"type":"timeout"}}));
				break;
			}
			let result = self.runner.run(&command, timeout, context).await;
			if context.cancellation.is_cancelled() {
				return Err(AiError::new(ErrorKind::Cancelled, "agent tool cancelled"));
			}
			let result = match result {
				Ok(result) => result,
				Err(error) if error.kind == ErrorKind::Cancelled => return Err(error),
				Err(error) if error.kind == ErrorKind::Timeout => CodingCommandResult {
					stdout: String::new(),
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
		Ok(json!({"output":outputs,"maxOutputLength":limit}))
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

	/// Applies the command action without granting a provider additional workspace privileges.
	fn execute<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let Ok(action) = serde_json::from_value(arguments) else {
				return Ok(
					json!({"output":[failed_output("Invalid workspace command arguments.")]}),
				);
			};
			self.run(action, &context.call).await
		})
	}

	/// Reports an unknown earlier outcome without repeating a command after an interruption.
	fn recover<'a>(
		&'a self,
		_arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async {
			Ok(Some(
				json!({"output":[failed_output("The earlier command has no saved result. Inspect the workspace before retrying.")]}),
			))
		})
	}
}

/// Keeps the first and last characters using the existing coding tool's UTF-16 budget.
fn bound_shell_text(value: &str, limit: usize) -> String {
	if limit == 0 {
		return String::new();
	}
	let text: Vec<_> = value.encode_utf16().collect();
	if text.len() <= limit {
		return value.into();
	}
	let tail = limit / 2;
	format!(
		"{}\n… {} characters omitted …\n{}",
		String::from_utf16_lossy(&text[..limit - tail]),
		text.len() - limit,
		String::from_utf16_lossy(&text[text.len() - tail..])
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
	json!({"type":"shell_call","call_id":id,"status":"completed","action":{
		"commands":action["commands"],"timeout_ms":action["timeoutMs"],"max_output_length":action["maxOutputLength"],
	}})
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
