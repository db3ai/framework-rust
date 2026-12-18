//! Authorized family discovery and text-only transcript paging.

use super::conversation_snapshot::{timestamp, SELECTED_CONVERSATION_RUN};
use super::store::{persistence, serialization};
use super::{AiError, AiFuture, AiStore, ErrorKind};
use chrono::DateTime;
use futures_util::TryStreamExt;
use serde::Serialize;
use serde_json::{Map, Value};
use sqlx::{MySql, QueryBuilder, Row};
use std::collections::BTreeMap;
use ulid::Ulid;

const MAX_SEQUENCE: u64 = (1 << 53) - 1;

/// Conversations with the same scope, owner, agent family and optional metadata.
#[derive(Clone, Debug, Default)]
pub struct ConversationFamily {
	pub scope: String,
	/// None selects conversations shared within the scope.
	pub user: Option<String>,
	pub agents: Vec<String>,
	pub metadata: BTreeMap<String, Option<String>>,
}

/// A trusted authenticated reader with an optional narrower scope restriction.
#[derive(Clone, Debug, Default)]
pub struct ConversationReader {
	pub user_id: String,
	pub scope_id: Option<String>,
}

/// An application decision about transcript access to one member of a family.
pub trait ConversationReadPolicy: Send + Sync {
	/// Returns whether this actor can view conversation text and its descriptive metadata.
	fn authorize<'a>(
		&'a self,
		reader: &'a ConversationReader,
		conversation: &'a PastConversation,
	) -> AiFuture<'a, bool>;
}

/// A saved display record without provider or tool internals.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PastConversation {
	pub id: String,
	pub title: Option<String>,
	pub summary: Option<String>,
	pub icon: Option<String>,
	pub user: Option<String>,
	pub agent: String,
	pub metadata: Map<String, Value>,
	pub status: Option<String>,
	pub created_at: Option<String>,
	pub updated_at: Option<String>,
	pub cursor: String,
}

/// Literal search, exclusion and the newest-first cursor for the next family page.
#[derive(Clone, Debug, Default)]
pub struct PastConversationPage {
	pub search: String,
	pub before: Option<String>,
	pub exclude: Option<String>,
	pub limit: Option<i32>,
}

/// An exclusive sequence cursor into the user and assistant text history.
#[derive(Clone, Debug, Default)]
pub struct PastTranscriptPage {
	pub before: Option<u64>,
	pub limit: Option<i32>,
}

/// The text and timestamp of a user or assistant message.
#[derive(Clone, Debug, Serialize)]
pub struct PastTranscriptMessage {
	pub role: String,
	pub content: String,
	pub at: Option<String>,
}

/// One page of display text in chronological order and the cursor to older text.
#[derive(Clone, Debug, Serialize)]
pub struct PastTranscript {
	pub id: String,
	pub title: Option<String>,
	pub messages: Vec<PastTranscriptMessage>,
	pub older: Option<u64>,
}

impl AiStore {
	/// Finds a family for trusted application or agent code that already established access.
	pub async fn find_past_conversations(
		&self,
		family: &ConversationFamily,
		page: &PastConversationPage,
	) -> Result<Vec<PastConversation>, AiError> {
		self.past_conversations(family, page, None).await
	}

	/// Lists one page under the application's conversation-view policy for each candidate.
	pub async fn list_past_conversations(
		&self,
		reader: &ConversationReader,
		family: &ConversationFamily,
		page: &PastConversationPage,
		policy: Option<&dyn ConversationReadPolicy>,
	) -> Result<Vec<PastConversation>, AiError> {
		let Some(policy) = policy.filter(|_| eligible(reader, family)) else {
			return Ok(Vec::new());
		};
		let mut allowed = Vec::new();
		for conversation in self.find_past_conversations(family, page).await? {
			if policy.authorize(reader, &conversation).await? {
				allowed.push(conversation);
			}
		}
		Ok(allowed)
	}

	/// Checks family and reader access before retrieving text from a saved conversation.
	pub async fn read_past_conversation(
		&self,
		reader: &ConversationReader,
		family: &ConversationFamily,
		id: &str,
		page: &PastTranscriptPage,
		policy: Option<&dyn ConversationReadPolicy>,
	) -> Result<PastTranscript, AiError> {
		let policy = policy
			.filter(|_| eligible(reader, family) && canonical_id(id))
			.ok_or_else(unavailable)?;
		let item = self
			.past_conversations(family, &PastConversationPage::default(), Some(id))
			.await?
			.into_iter()
			.next()
			.ok_or_else(unavailable)?;
		if !policy.authorize(reader, &item).await? {
			return Err(unavailable());
		}
		self.past_transcript(family, item, page).await
	}

	/// Binds search terms and identity filters before scanning at most 500 metadata candidates.
	pub(super) async fn past_conversations(
		&self,
		family: &ConversationFamily,
		page: &PastConversationPage,
		id: Option<&str>,
	) -> Result<Vec<PastConversation>, AiError> {
		let cursor = page.before.as_deref().map(parse_cursor).transpose()?;
		if family.agents.is_empty() {
			return Ok(Vec::new());
		}
		let limit = page.limit.unwrap_or(20).clamp(1, 50);
		let mut query = QueryBuilder::<MySql>::new(format!(
			"SELECT c.id,c.title,c.summary,c.icon,c.user_id,c.agent,c.metadata,c.updated_at_ms,r.status
			 FROM db3_ai_conversations c LEFT JOIN db3_ai_requests r ON r.id={SELECTED_CONVERSATION_RUN}
			 WHERE c.scope_id <=> "
		));
		query
			.push_bind(family_scope(family))
			.push(" AND c.user_id <=> ")
			.push_bind(family.user.as_deref())
			.push(" AND BINARY c.scope_id <=> ")
			.push_bind(family_scope(family))
			.push(" AND BINARY c.user_id <=> ")
			.push_bind(family.user.as_deref())
			.push(" AND BINARY c.agent IN (");
		let mut agents = query.separated(",");
		for agent in &family.agents {
			agents.push_bind(agent);
		}
		agents.push_unseparated(")");
		if let Some(id) = id {
			query.push(" AND c.id=").push_bind(id);
		}
		if let Some(id) = &page.exclude {
			query.push(" AND BINARY c.id<>").push_bind(id);
		}
		if let Some((updated, after)) = cursor {
			query
				.push(" AND (c.updated_at_ms<")
				.push_bind(updated)
				.push(" OR (c.updated_at_ms=")
				.push_bind(updated)
				.push(" AND BINARY c.id<")
				.push_bind(after)
				.push("))");
		}
		for word in page.search.to_lowercase().split_whitespace().take(8) {
			let pattern = format!(
				"%{}%",
				word.replace('=', "==")
					.replace('%', "=%")
					.replace('_', "=_")
			);
			query
				.push(" AND (LOWER(COALESCE(c.title,'')) LIKE ")
				.push_bind(pattern.clone())
				.push(" ESCAPE '=' OR LOWER(COALESCE(c.summary,'')) LIKE ")
				.push_bind(pattern)
				.push(" ESCAPE '=')");
		}
		let scan = if family.metadata.is_empty() || id.is_some() {
			limit
		} else {
			500
		};
		query
			.push(" ORDER BY c.updated_at_ms DESC,BINARY c.id DESC LIMIT ")
			.push_bind(scan);
		let mut rows = query.build().fetch(self.database.executor());
		let mut items = Vec::new();
		while items.len() < limit as usize {
			let Some(row) = rows.try_next().await.map_err(persistence)? else {
				break;
			};
			let text: Option<String> = row.try_get("metadata").map_err(persistence)?;
			let metadata = text
				.as_deref()
				.map(serde_json::from_str::<Option<Map<String, Value>>>)
				.transpose()
				.map_err(serialization)?
				.flatten()
				.unwrap_or_default();
			if !metadata_matches(&metadata, &family.metadata) {
				continue;
			}
			let id: String = row.try_get("id").map_err(persistence)?;
			let created_at = id
				.parse::<Ulid>()
				.ok()
				.and_then(|id| timestamp(id.timestamp_ms()));
			let updated_at = row
				.try_get::<u64, _>("updated_at_ms")
				.map_err(persistence)?;
			let updated_at = timestamp(updated_at);
			let cursor = format!("{}|{id}", updated_at.as_deref().unwrap_or_default());
			items.push(PastConversation {
				id,
				created_at,
				updated_at,
				cursor,
				metadata,
				title: row.try_get("title").map_err(persistence)?,
				summary: row.try_get("summary").map_err(persistence)?,
				icon: row.try_get("icon").map_err(persistence)?,
				user: row.try_get("user_id").map_err(persistence)?,
				agent: row.try_get("agent").map_err(persistence)?,
				status: row.try_get("status").map_err(persistence)?,
			});
		}
		Ok(items)
	}

	/// Uses visible roles for sequence paging and omits blank text from the resulting page.
	pub(super) async fn past_transcript(
		&self,
		family: &ConversationFamily,
		item: PastConversation,
		page: &PastTranscriptPage,
	) -> Result<PastTranscript, AiError> {
		if page.before.is_some_and(|value| value > MAX_SEQUENCE) {
			return Err(invalid_page());
		}
		let limit = page.limit.unwrap_or(30).clamp(1, 60) as usize;
		let mut rows = sqlx::query(
			"SELECT m.id,m.sequence_number,
			 CAST(CASE WHEN JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.kind'))='user_files' THEN 'user'
			 ELSE JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.role')) END AS CHAR CHARACTER SET utf8mb4) AS item_role,
			 CAST(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.content')) AS CHAR CHARACTER SET utf8mb4) AS item_text
			 FROM db3_ai_messages m JOIN db3_ai_conversations c ON c.id=m.conversation_id
			 WHERE c.id=? AND BINARY c.scope_id <=> ? AND BINARY c.user_id <=> ? AND BINARY c.agent=?
			 AND m.sequence_number<? AND (JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.kind'))='user_files'
			 OR (JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.kind')) IN ('message','attributed_message')
			 AND JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.role')) IN ('user','assistant')))
			 ORDER BY m.sequence_number DESC LIMIT ?",
		)
		.bind(&item.id)
		.bind(family_scope(family))
		.bind(family.user.as_deref())
		.bind(&item.agent)
		.bind(page.before.unwrap_or(MAX_SEQUENCE + 1))
		.bind((limit + 1) as u32)
		.fetch(self.database.executor());
		let mut messages = Vec::new();
		let mut oldest = None;
		let mut older = None;
		for index in 0..=limit {
			let Some(row) = rows.try_next().await.map_err(persistence)? else {
				break;
			};
			if index == limit {
				older = oldest;
				break;
			}
			oldest = Some(row.try_get("sequence_number").map_err(persistence)?);
			let content: Option<String> = row.try_get("item_text").map_err(persistence)?;
			if let Some(content) = content.filter(|text| !text.trim().is_empty()) {
				let id: String = row.try_get("id").map_err(persistence)?;
				messages.push(PastTranscriptMessage {
					role: row.try_get("item_role").map_err(persistence)?,
					content,
					at: id
						.parse::<Ulid>()
						.ok()
						.and_then(|id| timestamp(id.timestamp_ms())),
				});
			}
		}
		messages.reverse();
		drop(rows);
		Ok(PastTranscript {
			id: item.id,
			title: item.title,
			messages,
			older,
		})
	}
}

/// Keeps unauthenticated and differently scoped actors away from candidate rows.
fn eligible(reader: &ConversationReader, family: &ConversationFamily) -> bool {
	!reader.user_id.is_empty()
		&& reader
			.scope_id
			.as_ref()
			.is_none_or(|scope| scope == &family.scope)
}

/// Interprets missing metadata as null and compares strings exactly.
pub(super) fn metadata_matches(
	saved: &Map<String, Value>,
	expected: &BTreeMap<String, Option<String>>,
) -> bool {
	expected.iter().all(|(key, expected)| match expected {
		Some(text) => saved.get(key).and_then(Value::as_str) == Some(text),
		None => saved.get(key).is_none_or(Value::is_null),
	})
}

/// Decodes the opaque two-part cursor using the database's millisecond precision.
fn parse_cursor(cursor: &str) -> Result<(u64, &str), AiError> {
	let (stamp, id) = cursor.split_once('|').ok_or_else(invalid_page)?;
	let updated = DateTime::parse_from_rfc3339(stamp)
		.map_err(|_| invalid_page())?
		.timestamp_millis();
	if !canonical_id(id) || updated < 0 {
		return Err(invalid_page());
	}
	Ok((updated as u64, id))
}

/// Prefers the stored canonical ULID spelling at authorization boundaries.
pub(super) fn canonical_id(id: &str) -> bool {
	id.parse::<Ulid>()
		.is_ok_and(|parsed| parsed.to_string() == id)
}

/// Matches the null binding of a saved conversation without an external scope.
fn family_scope(family: &ConversationFamily) -> Option<&str> {
	(!family.scope.is_empty()).then_some(&family.scope)
}

/// Returns a validation failure without database field details.
fn invalid_page() -> AiError {
	AiError::new(ErrorKind::Request, "Invalid conversation history page.")
}

/// Gives missing and refused transcripts the same public category.
fn unavailable() -> AiError {
	AiError::new(ErrorKind::Ownership, "AI conversation is unavailable")
}
