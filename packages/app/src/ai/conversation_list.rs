//! Bounded conversation discovery under the same ownership boundary as a snapshot.

use super::store::persistence;
use super::{AiError, AiStore, CallContext, ErrorKind};
use chrono::{DateTime, SecondsFormat};
use serde::Serialize;
use sqlx::Row;

/// Uses the saved title or the first visible message for the list and notifications.
pub(super) const CONVERSATION_TITLE: &str = "COALESCE(c.title,(SELECT CAST(LEFT(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.content')),72) AS CHAR CHARACTER SET utf8mb4)
	FROM db3_ai_messages m WHERE m.conversation_id=c.id AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.role')),'') <> 'system'
	ORDER BY m.sequence_number LIMIT 1))";

/// A recent conversation's identity and display title within one trusted scope.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationListItem {
	pub id: String,
	pub title: Option<String>,
	pub updated_at: Option<String>,
}

impl AiStore {
	/// Lists at most 50 conversations for the trusted caller, scope and named agent.
	pub async fn list_conversations(
		&self,
		agent: &str,
		context: &CallContext,
		limit: u32,
	) -> Result<Vec<ConversationListItem>, AiError> {
		let owner = context
			.user
			.as_deref()
			.filter(|id| !id.is_empty())
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let query = format!(
			"SELECT c.id,c.updated_at_ms,{CONVERSATION_TITLE} AS title
			 FROM db3_ai_conversations c WHERE c.user_id=? AND c.scope_id <=> ?
			 AND BINARY c.user_id=? AND BINARY c.scope_id <=> ? AND BINARY c.agent=?
			 ORDER BY c.updated_at_ms DESC,c.id DESC LIMIT ?",
		);
		let rows = sqlx::query(&query)
			.bind(owner)
			.bind(context.scope.as_deref())
			.bind(owner)
			.bind(context.scope.as_deref())
			.bind(agent)
			.bind(if limit == 0 { 20 } else { limit.min(50) })
			.fetch_all(self.database.executor())
			.await
			.map_err(persistence)?;
		rows.into_iter()
			.map(|row| {
				let milliseconds: u64 = row.try_get("updated_at_ms").map_err(persistence)?;
				let updated_at = i64::try_from(milliseconds)
					.ok()
					.and_then(DateTime::from_timestamp_millis)
					.map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true));
				Ok(ConversationListItem {
					id: row.try_get("id").map_err(persistence)?,
					title: row.try_get("title").map_err(persistence)?,
					updated_at,
				})
			})
			.collect()
	}
}
