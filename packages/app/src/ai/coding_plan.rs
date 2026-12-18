//! The coding agent's replayable plan function.

use serde_json::{json, Value};

use super::{AiError, AiFuture, ErrorKind, Tool, ToolContext, ToolDefinition};

/// Presents a bounded plan through the agent's tool activity and saved history.
pub struct CodingPlan;

impl Tool for CodingPlan {
	/// Declares the plan list and the nullable explanation accepted on the wire.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "update_plan".into(),
			description: "Show the steps of the current task.".into(),
			parameters: json!({
				"type":"object",
				"properties":{
					"explanation":{"type":["string","null"],"maxLength":2000,"description":"Optional explanation for this plan update."},
					"plan":{"type":"array","maxItems":50,"description":"The list of steps.","items":{
						"type":"object",
						"properties":{
							"step":{"type":"string","minLength":1,"maxLength":500},
							"status":{"type":"string","enum":["pending","in_progress","completed"]}
						},
						"required":["step","status"],"additionalProperties":false
					}}
				},
				"required":["explanation","plan"],"additionalProperties":false
			}),
		}
	}

	/// Labels updates in the agent's tool activity.
	fn title(&self) -> Option<&str> {
		Some("Update plan")
	}

	/// Allows a fully populated plan even when every character needs JSON escaping.
	fn provider_argument_bytes(&self) -> Option<usize> {
		Some(192 * 1024)
	}

	/// Keeps the acknowledgement as plain provider text.
	fn text_result(&self) -> bool {
		true
	}

	/// Matches the TypeScript tool's UTF-16 length limits after schema validation.
	fn execute<'a>(&'a self, args: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			if exceeds_length(&args["explanation"], 2_000)
				|| args["plan"].as_array().is_some_and(|steps| {
					steps.iter().any(|step| exceeds_length(&step["step"], 500))
				}) {
				return Err(AiError::new(ErrorKind::Tool, "invalid coding plan"));
			}
			Ok(Value::String("Plan updated".into()))
		})
	}
}

/// Detects a string that exceeds the model-facing UTF-16 bound.
fn exceeds_length(value: &Value, limit: usize) -> bool {
	value
		.as_str()
		.is_some_and(|text| text.encode_utf16().count() > limit)
}
