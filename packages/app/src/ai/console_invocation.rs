//! Application-owned command arguments for the shared agent console stream.

use super::{AiError, CallContext, ErrorKind};
use crate::cli::{
	parse_command_arguments, CommandArgument, CommandExecution, CommandInfo, CommandOption,
	CommandOptionValue,
};
use crate::queue::Cancellation;
use serde_json::{Map, Value};

/// Validated arguments for an app's `agents:run` command.
pub struct ConsoleInvocation {
	pub name: String,
	pub message: String,
	pub conversation_id: Option<String>,
	pub values: Map<String, Value>,
}

impl ConsoleInvocation {
	/// Parses the shared options and merges trusted actor, scope and conversation values.
	pub fn parse(args: &[String]) -> Result<Self, AiError> {
		let info = CommandInfo {
			name: "agents:run".into(),
			description: "Run an agent and stream JSON events.".into(),
			aliases: vec![],
			execution: CommandExecution::Once,
			interactive: false,
			arguments: vec![CommandArgument {
				name: "agent".into(),
				required: true,
			}],
			options: vec![
				CommandOption::string("message", "Message to the agent").required(),
				CommandOption::string("context", "Trusted context as JSON"),
				CommandOption::string("conversation", "Continue a saved conversation"),
			],
		};
		let mut parsed = parse_command_arguments(&info, args).map_err(|_| {
			argument_error(
				"invalid_input",
				"Supply the agent name and --message, with optional --context or --conversation.",
			)
		})?;
		let name = parsed
			.arguments
			.remove("agent")
			.expect("validated agent argument");
		let mut option = |name| match parsed.options.remove(name) {
			Some(CommandOptionValue::String(value)) => Some(value),
			_ => None,
		};
		let message = option("message").expect("validated message option");
		let mut values = Map::from_iter([
			("user".into(), "console".into()),
			("scope".into(), "console".into()),
		]);
		if let Some(raw) = option("context") {
			let value: Value = serde_json::from_str(&raw)
				.map_err(|_| argument_error("invalid_context", "--context must be JSON."))?;
			if let Value::Object(values_from_caller) = value {
				values.extend(values_from_caller);
			}
		}
		let conversation_id = if let Some(id) = option("conversation") {
			values.insert("conversationId".into(), Value::String(id.clone()));
			Some(id)
		} else {
			values
				.get("conversationId")
				.and_then(Value::as_str)
				.filter(|id| !id.is_empty())
				.map(str::to_owned)
		};
		Ok(Self {
			name,
			message,
			conversation_id,
			values,
		})
	}

	/// Builds the CLI operator's durable scope. HTTP callers supply their own authenticated identity.
	pub fn call_context(&self, cancellation: Cancellation) -> CallContext {
		CallContext {
			user: Some(context_identity(self.values.get("user"))),
			scope: Some(context_identity(self.values.get("scope"))),
			conversation_id: self.conversation_id.clone(),
			cancellation,
			..Default::default()
		}
	}
}

/// Identifies a rejected command argument without retaining the supplied argument contents.
fn argument_error(code: &str, message: &str) -> AiError {
	AiError {
		code: Some(code.into()),
		..AiError::new(ErrorKind::Request, message)
	}
}

/// Reads a string or the ID in a typed application record reference.
fn context_identity(value: Option<&Value>) -> String {
	let Some(value) = value else {
		return String::new();
	};
	if let Some(text) = value.as_str() {
		return text.into();
	}
	match value.get("id").filter(|id| !id.is_null()) {
		Some(Value::String(id)) => id.clone(),
		Some(id) => id.to_string(),
		None => String::new(),
	}
}
