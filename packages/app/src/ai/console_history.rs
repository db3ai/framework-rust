//! Read-only agent history projections for a trusted local project console.

use super::store::persistence;
use super::{AiError, AiStore, ErrorKind, InputItem, ProviderRequest};
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::HashMap;

impl AiStore {
	/// Reads one history projection for the local application operator.
	/// Application HTTP routes continue to use the authenticated conversation methods.
	pub async fn console_history(
		&self,
		operation: &str,
		subject: &str,
		limit: u32,
	) -> Result<Value, AiError> {
		if subject.is_empty() || subject.len() > 255 {
			return Err(AiError::new(
				ErrorKind::Request,
				"agent history requires a valid name or conversation ID",
			));
		}
		match operation {
			"conversations" => Ok(
				json!({"conversations":self.console_conversations(subject, limit.clamp(1, 100)).await?}),
			),
			"messages" => Ok(json!({"messages":self.console_messages(subject).await?})),
			"last-run" => Ok(json!({"lastRun":self.console_last_run(subject).await?})),
			_ => Err(AiError::new(
				ErrorKind::Request,
				"select conversations, messages or last-run",
			)),
		}
	}

	/// Lists recent conversations, reports persisted message totals and sums known request costs.
	async fn console_conversations(&self, agent: &str, limit: u32) -> Result<Vec<Value>, AiError> {
		// MariaDB flags JSON function output as binary until the projection casts it to text.
		let rows = sqlx::query("SELECT c.id,c.user_id,c.updated_at_ms,
			(SELECT CAST(COUNT(*) AS UNSIGNED) FROM db3_ai_messages m WHERE m.conversation_id=c.id) AS message_count,
			(SELECT 0e0 + SUM(CAST(COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.response,'$.usage.known_cost_usd')), 'null'),
				NULLIF(JSON_UNQUOTE(JSON_EXTRACT(r.response,'$.usage.cost_usd')), 'null')) AS DECIMAL(20,8)))
			 FROM db3_ai_requests r WHERE r.conversation_id=c.id AND r.parent_request_id IS NOT NULL AND r.operation<>'agents.run') AS cost,
			(SELECT CAST(LEFT(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.content')),72) AS CHAR CHARACTER SET utf8mb4)
			 FROM db3_ai_messages m WHERE m.conversation_id=c.id ORDER BY m.sequence_number LIMIT 1) AS title
			FROM db3_ai_conversations c WHERE BINARY c.agent=? ORDER BY c.updated_at_ms DESC,c.id DESC LIMIT ?")
			.bind(agent).bind(limit).fetch_all(self.database.executor()).await.map_err(persistence)?;
		rows.into_iter().map(|row| {
			let id: String = row.try_get("id").map_err(persistence)?;
			Ok(json!({"createdAt":id_timestamp(&id),"id":id,"title":row.try_get::<Option<String>,_>("title").map_err(persistence)?,
				"user":row.try_get::<Option<String>,_>("user_id").map_err(persistence)?,"messages":row.try_get::<u64,_>("message_count").map_err(persistence)?,
				"costUSD":row.try_get::<Option<f64>,_>("cost").map_err(persistence)?,"updatedAt":timestamp(row.try_get("updated_at_ms").map_err(persistence)?)}))
		}).collect()
	}

	/// Preserves the stored order and pairs tool results with their authorized function names.
	async fn console_messages(&self, id: &str) -> Result<Vec<Value>, AiError> {
		if id.parse::<ulid::Ulid>().is_err() {
			return Ok(vec![]);
		}
		let rows = sqlx::query("SELECT id,item FROM db3_ai_messages WHERE conversation_id=? ORDER BY sequence_number LIMIT 500")
			.bind(id).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let mut names = HashMap::new();
		let mut patch_calls = std::collections::HashSet::new();
		let mut messages = vec![];
		for row in rows {
			let id: String = row.try_get("id").map_err(persistence)?;
			let item: InputItem =
				serde_json::from_str(&row.try_get::<String, _>("item").map_err(persistence)?)
					.map_err(|_| {
						AiError::new(ErrorKind::Persistence, "saved AI message is invalid")
					})?;
			let (role, content, name, state) = match item {
				InputItem::Message { role, content }
				| InputItem::AttributedMessage { role, content, .. } => (role, content, None, None),
				InputItem::UserFiles { content, .. } => ("user".into(), content, None, None),
				InputItem::UserContent { parts } => ("user".into(), super::agent_input::retained_user_content(&parts), None, None),
				InputItem::ToolCall {
					id: call,
					name,
					arguments,
				} => {
					names.insert(call, name.clone());
					(
						"tool".into(),
						arguments.to_string(),
						Some(name),
						Some("calling"),
					)
				}
				InputItem::ApplyPatchCall { id: call, operation } => {
					let name = super::coding_file_editor::NAME.to_owned();
					patch_calls.insert(call.clone());
					names.insert(call, name.clone());
					("tool".into(), operation.to_string(), Some(name), Some("calling"))
				}
				InputItem::ShellCall { id: call, action } => {
					let name = super::coding_shell::NAME.to_owned();
					names.insert(call, name.clone());
					("tool".into(), action.to_string(), Some(name), Some("calling"))
				}
				InputItem::ToolResult { id: call, output } => {
					let patch = patch_calls.remove(&call);
					let state = if output.get("error").is_some_and(Value::is_object) || patch && output["status"] == "failed" {
						"error"
					} else {
						"success"
					};
					(
						"tool".into(),
						if patch {
							output["output"].as_str().unwrap_or_default().to_owned()
						} else {
							output.to_string()
						},
						names.remove(&call),
						Some(state),
					)
				}
				InputItem::ToolTextResult { id: call, text } => {
					("tool".into(), text, names.remove(&call), Some("success"))
				}
				InputItem::HostedToolCall { call } => {
					let output = call.result();
					let state = if output["status"] == "success" {
						"success"
					} else {
						"error"
					};
					(
						"tool".into(),
						output.to_string(),
						Some(call.name().into()),
						Some(state),
					)
				}
				InputItem::Image { .. } => ("user".into(), "[Image attachment]".into(), None, None),
				InputItem::Computer { .. } => ("tool".into(), "Computer call".into(), Some("computer".into()), None),
			};
			messages.push(
				json!({"createdAt":id_timestamp(&id),"id":id,"role":role,"content":content,
				"toolName":name,"toolState":state,"model":null}),
			);
		}
		Ok(messages)
	}

	/// Returns the effective model, prompt and named functions from the actual provider request record.
	async fn console_last_run(&self, agent: &str) -> Result<Value, AiError> {
		let row = sqlx::query(
			"SELECT r.id,r.model,r.input,r.created_at_ms FROM db3_ai_requests r
			JOIN db3_ai_conversations c ON c.id=r.conversation_id WHERE BINARY c.agent=?
			AND r.parent_request_id IS NOT NULL AND r.operation<>'agents.run' AND r.model IS NOT NULL
			ORDER BY r.created_at_ms DESC,r.id DESC LIMIT 1",
		)
		.bind(agent)
		.fetch_optional(self.database.executor())
		.await
		.map_err(persistence)?;
		let Some(row) = row else {
			return Ok(Value::Null);
		};
		let envelope: ProviderRequest =
			serde_json::from_str(&row.try_get::<String, _>("input").map_err(persistence)?)
				.map_err(|_| {
					AiError::new(ErrorKind::Persistence, "saved provider request is invalid")
				})?;
		Ok(
			json!({"aiRequestId":row.try_get::<String,_>("id").map_err(persistence)?,"model":row.try_get::<String,_>("model").map_err(persistence)?,
			"instructions":envelope.instructions,"tools":envelope.tools.into_iter().map(|tool|tool.name).collect::<Vec<_>>(),
			"createdAt":timestamp(row.try_get("created_at_ms").map_err(persistence)?)}),
		)
	}
}

/// Reads the creation time embedded in the identifier generated when the record was saved.
fn id_timestamp(id: &str) -> String {
	id.parse::<ulid::Ulid>()
		.map(|id| timestamp(id.timestamp_ms()))
		.unwrap_or_default()
}

/// Formats a persisted timestamp in the shared UTC representation.
fn timestamp(value: u64) -> String {
	i64::try_from(value)
		.ok()
		.and_then(chrono::DateTime::from_timestamp_millis)
		.map(|value| value.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
		.unwrap_or_default()
}
