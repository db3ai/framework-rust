//! Explicit no-cost provider simulator; the framework AI pipeline remains real.

use db3_app::ai::*;
use serde_json::{json, Value};

/// Deterministic external-provider substitute used only by the demonstration application.
pub struct DemoProvider;
impl Provider for DemoProvider {
	/// Identifies simulated provider activity independently from live connections.
	fn id(&self) -> &str {
		"demo"
	}
	/// Names the deterministic model so the UI cannot mistake it for a live LLM.
	fn model(&self) -> &str {
		"demo-summary-v1"
	}
	/// Keeps hosted search on the configured Responses provider.
	fn supports_hosted_tools(&self) -> bool {
		false
	}
	/// Returns a real tool-call envelope followed by a deterministic summary of supplied content.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			tokio::time::sleep(std::time::Duration::from_millis(200)).await;
			let scoped = request
				.tools
				.iter()
				.any(|tool| tool.name == "read_saved_note");
			let after = if scoped {
				request
					.input
					.iter()
					.rposition(|item| matches!(item,InputItem::Message {role,..} if role=="user"))
					.map_or(0, |index| index + 1)
			} else {
				0
			};
			let result = request.input[after..]
				.iter()
				.rev()
				.find_map(|item| match item {
					InputItem::ToolResult { output, .. } => Some(output),
					_ => None,
				});
			let calls = if !request.tools.is_empty() && result.is_none() {
				vec![ToolCall {
					id: ulid::Ulid::new().to_string(),
					name: request.tools[0].name.clone(),
					arguments: json!({}),
				}]
			} else {
				vec![]
			};
			let text = if !calls.is_empty() {
				String::new()
			} else if let Some(result) = result {
				if scoped {
					format!(
						"Demo note answer from {}. {}",
						result["title"].as_str().unwrap_or("the selected note"),
						result["body"]
							.as_str()
							.unwrap_or("")
							.split_whitespace()
							.take(36)
							.collect::<Vec<_>>()
							.join(" ")
					)
				} else {
					let notes = result.as_array().cloned().unwrap_or_default();
					if notes.is_empty() {
						"Your workspace is ready. Create a note, then queue an AI summary to see durable background work.".into()
					} else {
						format!("Your workspace contains {} note(s):\n\n{}\n\nThis response used the authorized workspace_notes tool. Demo mode is deterministic; configure an explicit live provider to use a language model.",notes.len(),notes.iter().take(5).map(|note|format!("• {}",note["title"].as_str().unwrap_or("Untitled"))).collect::<Vec<_>>().join("\n"))
					}
				}
			} else {
				let input = request
					.input
					.iter()
					.rev()
					.find_map(|item| match item {
						InputItem::Message { content, .. } => Some(content.as_str()),
						_ => None,
					})
					.unwrap_or("");
				format!(
					"Demo summary: {}",
					input
						.split_whitespace()
						.take(36)
						.collect::<Vec<_>>()
						.join(" ")
				)
			};
			let text = if request.schema.as_ref().is_some_and(|schema| schema.name == "note_summary") {
				json!({ "summary": text, "nextSteps": [] }).to_string()
			} else {
				text
			};
			Ok(ProviderResponse {
				hosted_calls: vec![],
				citations: vec![],
				file_citations: vec![],
				text,
				tool_calls: calls,
				model: self.model().into(),
				usage: TokenUsage {
					input_tokens: Some(48),
					output_tokens: Some(32),
					total_tokens: Some(80),
					..Default::default()
				},
				provider_response_id: Some(ulid::Ulid::new().to_string()),
			})
		})
	}
}
/// An authorized real application tool backed by the field-composed note model.
pub struct NotesTool {
	pub model: std::sync::Arc<db3_app::db::Model>,
	pub database: db3_app::db::Database,
}
impl Tool for NotesTool {
	/// Declares the allowlisted read-only workspace operation and strict argument schema.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "workspace_notes".into(),
			description: "List notes owned by the authenticated workspace user.".into(),
			parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
		}
	}
	/// Resolves ownership from trusted agent context, never from model-supplied arguments.
	fn execute<'a>(&'a self, _arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let user = context
				.call
				.user
				.ok_or_else(|| AiError::new(ErrorKind::Ownership, "workspace identity required"))?;
			let records = self
				.model
				.query(&self.database)
				.where_eq("owner", db3_app::db::Value::Text(user))
				.map_err(|_| AiError::new(ErrorKind::Tool, "note query failed"))?
				.limit(20)
				.all()
				.await
				.map_err(|_| AiError::new(ErrorKind::Tool, "note query failed"))?;
			Ok(Value::Array(
				records.iter().map(|record| record.to_json()).collect(),
			))
		})
	}
}
