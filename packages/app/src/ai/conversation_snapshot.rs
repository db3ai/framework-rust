//! Owner-scoped, consistent conversation snapshots for viewers that attach or reconnect.

use super::store::{persistence, serialization};
use super::{
	AiError, AiStore, CONTEXT_LIMIT_EXCEEDED_CODE, CallContext, ContextState, ErrorKind, InputItem,
	AttentionSummary, FileCitation, UrlCitation,
};
use chrono::{DateTime, SecondsFormat};
use futures_util::TryStreamExt;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Row, mysql::MySqlRow};

const MAX_SEQUENCE: u64 = (1 << 53) - 1;
const PAGE_BYTES: usize = 1024 * 1024;

/// Selects the active writer or the same queued and settled records for any viewer.
pub(super) const SELECTED_CONVERSATION_RUN: &str = "COALESCE(c.active_request,
	(SELECT q.id FROM db3_ai_queued_runs q WHERE q.conversation_id=c.id AND q.status IN ('queued','provider_finalized')
	 ORDER BY q.sequence_number,q.id LIMIT 1),
	(SELECT latest.id FROM db3_ai_requests latest WHERE latest.conversation_id=c.id
	 AND latest.operation IN ('agents.run','agents.queue')
	 ORDER BY COALESCE(latest.finished_at_ms,latest.created_at_ms) DESC,latest.id DESC LIMIT 1))";

/// A display projection after the application's resource access check.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversationView {
	/// Shows saved user and assistant messages.
	#[default]
	Conversation,
	/// Shows lifecycle and context with an empty timeline.
	Status,
}

/// A bounded page selected by the stable database sequence cursor.
#[derive(Clone, Default, Debug)]
pub struct ConversationPage {
	pub view: ConversationView,
	pub before: Option<u64>,
	pub limit: Option<u32>,
}

/// A durable baseline the browser can safely use after missing live events.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationSnapshot {
	pub conversation_id: String,
	pub view: ConversationView,
	pub timeline: Vec<ConversationMessage>,
	pub run: Option<ConversationRun>,
	pub activity: Option<ConversationActivity>,
	pub context: Option<ContextState>,
	pub older: Option<u64>,
	pub queued: u64,
	pub attention: Option<AttentionSummary>,
}

/// A canonical transcript entry built only from displayable saved message types.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationMessage {
	pub kind: &'static str,
	pub id: String,
	pub role: String,
	pub content: String,
	pub citations: Vec<Value>,
	pub created_at: String,
}

/// Display lifecycle for the active or last selected durable turn.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationRun {
	pub ai_request_id: String,
	pub status: String,
	pub attempt: u32,
	pub started_at: Option<String>,
	pub completed_at: Option<String>,
	pub error: Option<ConversationRunError>,
}

/// A short, display-safe explanation without underlying provider or tool diagnostics.
#[derive(Clone, Debug, Serialize)]
pub struct ConversationRunError {
	pub code: &'static str,
	pub message: &'static str,
}

/// An activity label derived from durable run state.
#[derive(Clone, Debug, Serialize)]
pub struct ConversationActivity {
	pub code: &'static str,
	pub label: &'static str,
}

impl AiStore {
	/// Reads one paged view, consistently selecting the writer and transcript in a single statement.
	/// The caller supplies the same trusted owner, scope and agent used to admit the turn.
	pub async fn snapshot(
		&self,
		agent: &str,
		id: &str,
		context: &CallContext,
		page: ConversationPage,
	) -> Result<ConversationSnapshot, AiError> {
		let user = context.user.as_deref().ok_or_else(unavailable)?;
		if page.before.is_some_and(|before| before > MAX_SEQUENCE) || page.limit == Some(0) {
			return Err(AiError::new(
				ErrorKind::Request,
				"Invalid conversation history page.",
			));
		}
		let limit = page.limit.unwrap_or(40).min(100);
		let query = format!(
			"SELECT c.context_state,c.attention,r.id AS request_id,r.status,r.run_attempt,r.started_at_ms,r.finished_at_ms,r.error,
			 IF(c.active_request=r.id AND c.status='running',1,0) AS is_running,
			 (SELECT COUNT(*) FROM db3_ai_queued_runs pending WHERE pending.conversation_id=c.id
			  AND pending.status='queued' AND pending.id<>r.id) AS pending_count,
			 m.id AS message_id,m.sequence_number,m.item
			 FROM db3_ai_conversations c
			 LEFT JOIN db3_ai_requests r ON r.id={SELECTED_CONVERSATION_RUN}
			 LEFT JOIN db3_ai_messages m ON m.conversation_id=c.id AND m.sequence_number<? AND ?
			 WHERE c.id=? AND BINARY c.user_id=? AND BINARY c.scope_id <=> ? AND BINARY c.agent=?
			 ORDER BY m.sequence_number DESC LIMIT ?",
		);
		let mut rows = sqlx::query(&query)
			.bind(page.before.unwrap_or(MAX_SEQUENCE + 1))
			.bind(page.view == ConversationView::Conversation)
			.bind(id)
			.bind(user)
			.bind(context.scope.as_deref())
			.bind(agent)
			.bind(limit + 1)
			.fetch(self.database.executor());
		let first = rows
			.try_next()
			.await
			.map_err(persistence)?
			.ok_or_else(unavailable)?;
		let run = project_run(&first)?;
		let mut snapshot = ConversationSnapshot {
			conversation_id: id.into(),
			view: page.view,
			timeline: Vec::new(),
			activity: run.as_ref().and_then(|run| activity(&run.status)),
			run,
			context: super::context_state::decode(
				first.try_get("context_state").map_err(persistence)?,
			)?,
			older: None,
			attention: super::conversation_attention::public_attention(
				first.try_get("attention").map_err(persistence)?,
			)?,
			queued: first
				.try_get::<i64, _>("pending_count")
				.map_err(persistence)? as u64,
		};
		let mut remaining = PAGE_BYTES;
		let mut oldest = None;
		let mut row = Some(first);
		for index in 0..=limit {
			let Some(current) = row else { break };
			let Some(sequence) = current
				.try_get::<Option<u64>, _>("sequence_number")
				.map_err(persistence)?
			else {
				break;
			};
			let item = current.try_get::<&str, _>("item").map_err(persistence)?;
			if index == limit || (index > 0 && item.len() > remaining) {
				snapshot.older = oldest;
				break;
			}
			oldest = Some(sequence);
			remaining = remaining.saturating_sub(item.len());
			let message = serde_json::from_str(item).map_err(serialization)?;
			if let Some(entry) =
				project_message(current.try_get("message_id").map_err(persistence)?, message)
			{
				snapshot.timeline.push(entry);
			}
			row = rows.try_next().await.map_err(persistence)?;
		}
		snapshot.timeline.reverse();
		Ok(snapshot)
	}
}

/// Keeps missing and unavailable conversations indistinguishable to callers.
fn unavailable() -> AiError {
	AiError::new(ErrorKind::Ownership, "AI conversation is unavailable")
}

/// Translates internal run status and replaces any provider diagnostics with safe text.
fn project_run(row: &MySqlRow) -> Result<Option<ConversationRun>, AiError> {
	let Some(id) = row
		.try_get::<Option<String>, _>("request_id")
		.map_err(persistence)?
	else {
		return Ok(None);
	};
	let mut status: String = row.try_get("status").map_err(persistence)?;
	let mut attempt: u32 = row.try_get("run_attempt").map_err(persistence)?;
	if row.try_get::<i32, _>("is_running").map_err(persistence)? != 0 {
		status = "running".into();
		attempt = attempt.max(1);
	}
	let error = if status == "failed" {
		let stored: Option<String> = row.try_get("error").map_err(persistence)?;
		let context_limit = stored
			.as_deref()
			.and_then(|error| serde_json::from_str::<AiError>(error).ok())
			.is_some_and(|error| error.is_context_limit_exceeded());
		Some(ConversationRunError {
			code: if context_limit {
				CONTEXT_LIMIT_EXCEEDED_CODE
			} else {
				"agent_run_failed"
			},
			message: "The agent could not complete this run.",
		})
	} else {
		None
	};
	Ok(Some(ConversationRun {
		ai_request_id: id,
		status,
		attempt,
		started_at: row
			.try_get::<Option<u64>, _>("started_at_ms")
			.map_err(persistence)?
			.and_then(timestamp),
		completed_at: row
			.try_get::<Option<u64>, _>("finished_at_ms")
			.map_err(persistence)?
			.and_then(timestamp),
		error,
	}))
}

/// Projects canonical messages without provider prompts, tool inputs or internal checkpoints.
fn project_message(id: String, item: InputItem) -> Option<ConversationMessage> {
	let (role, content, citations, files) = match item {
		InputItem::Message { role, content } => (role, content, Vec::new(), Vec::new()),
		InputItem::UserFiles { content, .. } => ("user".into(), content, Vec::new(), Vec::new()),
		InputItem::AttributedMessage {
			role,
			content,
			citations,
			file_citations,
		} => (role, content, citations, file_citations),
		_ => return None,
	};
	if role != "user" && role != "assistant" {
		return None;
	}
	let created_at = id
		.parse::<ulid::Ulid>()
		.ok()
		.and_then(|id| timestamp(id.timestamp_ms()))
		.unwrap_or_default();
	let citations = display_citations(&id, &citations, &files);
	Some(ConversationMessage { kind: "message", id, role, content, citations, created_at })
}

/// Projects the same source type and occurrence ID in live and restored assistant messages.
pub(super) fn display_citations(id: &str, citations: &[UrlCitation], files: &[FileCitation]) -> Vec<Value> {
	let mut citations: Vec<_> = citations.iter().enumerate().map(|(index, citation)| {
		json!({"type":"url","id":format!("{id}:citation:{index}"),"url":citation.url,"title":citation.title,
			"startIndex":citation.start_index,"endIndex":citation.end_index})
	}).collect();
	citations.extend(files.iter().enumerate().map(|(index, citation)| {
		json!({"type":"file","id":format!("{id}:file-citation:{index}"),"fileId":citation.file_id,
			"title":citation.title,"index":citation.index})
	}));
	citations
}

/// Converts saved UTC milliseconds to the portable wire timestamp.
pub(super) fn timestamp(value: u64) -> Option<String> {
	DateTime::from_timestamp_millis(value.try_into().ok()?)
		.map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true))
}

/// Labels an authoritative run even if the web host missed all transient output.
fn activity(status: &str) -> Option<ConversationActivity> {
	let (code, label) = match status {
		"queued" => ("queued", "Queued"),
		"running" => ("thinking", "Thinking…"),
		"waiting" => ("waiting", "Waiting to retry"),
		"completed" => ("completed", "Completed"),
		"failed" => ("failed", "Failed"),
		"cancelled" => ("cancelled", "Stopped"),
		_ => return None,
	};
	Some(ConversationActivity { code, label })
}
