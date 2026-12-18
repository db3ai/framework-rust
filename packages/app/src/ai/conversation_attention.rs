//! Saved conversation attention and the fenced model tool that supplies a turn's notice.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{SecondsFormat, Utc};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{MySql, Row, Transaction};

use super::conversation_list::CONVERSATION_TITLE;
use super::store::{
	authorize, authorize_conversation_metadata, conversation_row, persistence, serialization,
	RunLease,
};
use super::{
	AiError, AiFuture, AiStore, CallContext, ErrorKind, Tool, ToolContext, ToolDefinition,
};

pub(super) const NOTIFY_USER: &str = "notify_user";
pub(super) const NOTIFY_USER_INSTRUCTIONS: &str = "If the user needs to answer or decide something, call notify_user just before finishing. Use urgent only when waiting would cause harm or cost. A normal completed turn already gets a quiet notice.";

/// Why a saved conversation needs the user's attention.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttentionKind {
	Completed,
	Failed,
	Blocked,
	Approval,
	Input,
}

impl AttentionKind {
	/// The stable suffix used in a run's occurrence ID.
	fn name(self) -> &'static str {
		match self {
			Self::Completed => "completed",
			Self::Failed => "failed",
			Self::Blocked => "blocked",
			Self::Approval => "approval",
			Self::Input => "input",
		}
	}
}

/// Selects the normal or expedited delivery hold.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttentionUrgency {
	#[default]
	Normal,
	Urgent,
}

/// The attention visible to an authorized conversation reader.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AttentionSummary {
	pub id: String,
	pub kind: AttentionKind,
	#[serde(default)]
	pub urgency: AttentionUrgency,
	pub note: Option<String>,
}

/// A trusted producer's occurrence and named recipients, such as a pending approval.
pub struct AttentionRequest {
	pub id: String,
	pub kind: AttentionKind,
	pub recipients: Vec<String>,
	pub urgency: AttentionUrgency,
	pub note: Option<String>,
}

/// A committed occurrence and the persisted conversation identity for delivery.
pub struct AttentionEvent {
	pub conversation_id: String,
	pub user: Option<String>,
	pub scope: Option<String>,
	pub agent: String,
	pub title: Option<String>,
	pub icon: Option<String>,
	pub attention: ConversationAttention,
}

/// The persisted occurrence before projection to an authorized viewer.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationAttention {
	#[serde(flatten)]
	pub summary: AttentionSummary,
	pub recipients: Vec<String>,
	pub created_at: String,
	readers: Vec<String>,
}

/// Delivers committed attention using the host's notification policy.
pub trait AttentionDelivery: Send + Sync {
	/// Resolves the approved destination and handles one occurrence after commit.
	fn deliver(&self, event: AttentionEvent) -> AiFuture<'_, ()>;
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RunNotice {
	note: String,
	needs_input: bool,
	urgency: AttentionUrgency,
}

impl AiStore {
	/// Enables optional notifications and the notify_user tool for this runtime's durable turns.
	pub fn set_attention_delivery(
		&self,
		delivery: Arc<dyn AttentionDelivery>,
	) -> Result<(), AiError> {
		self.attention_delivery.set(delivery).map_err(|_| {
			AiError::new(
				ErrorKind::Configuration,
				"AI attention delivery is already configured",
			)
		})
	}

	/// Adds a trusted occurrence without changing the conversation's run or approvals.
	/// A repeated current ID keeps the original occurrence and recipients.
	pub async fn request_attention(
		&self,
		id: &str,
		context: &CallContext,
		input: AttentionRequest,
	) -> Result<(), AiError> {
		if input.id.is_empty()
			|| input.id.encode_utf16().count() > 160
			|| input.recipients.len() > 100
			|| input
				.recipients
				.iter()
				.any(|recipient| recipient.is_empty() || recipient.len() > 255)
			|| input
				.note
				.as_ref()
				.is_some_and(|note| note.encode_utf16().count() > 500)
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"Invalid attention occurrence.",
			));
		}
		let mut recipients = Vec::new();
		for recipient in input.recipients {
			if !recipients.contains(&recipient) {
				recipients.push(recipient);
			}
		}
		let summary = AttentionSummary {
			id: input.id,
			kind: input.kind,
			urgency: input.urgency,
			note: input.note,
		};
		// Serialize checking the occurrence ID and replacing it alongside other
		// conversation writers, so retries cannot schedule a duplicate notice.
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let query = format!("SELECT c.*,{CONVERSATION_TITLE} AS display_title FROM db3_ai_conversations c WHERE c.id=? FOR UPDATE");
		let row = sqlx::query(&query)
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		authorize_conversation_metadata(&row, context)?;
		let event = update_attention(&mut transaction, &row, id, summary, recipients).await?;
		transaction.commit().await.map_err(persistence)?;
		if event.is_some() {
			self.publish_attention(event).await;
			self.notify_committed(id).await;
		}
		Ok(())
	}

	/// Records terminal attention inside the caller's existing conversation and writer fence.
	pub(super) async fn record_run_attention(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		conversation: &str,
		request: &str,
		mut kind: AttentionKind,
	) -> Result<Option<AttentionEvent>, AiError> {
		let query = format!(
			"SELECT c.user_id,c.scope_id,c.agent,c.attention,r.attention_notice,c.icon,{CONVERSATION_TITLE} AS display_title
			FROM db3_ai_conversations c JOIN db3_ai_requests r ON r.conversation_id=c.id
			WHERE c.id=? AND r.id=?",
		);
		let row = sqlx::query(&query)
			.bind(conversation)
			.bind(request)
			.fetch_one(&mut **transaction)
			.await
			.map_err(persistence)?;
		let notice = row
			.try_get::<Option<String>, _>("attention_notice")
			.map_err(persistence)?
			.as_deref()
			.map(serde_json::from_str::<RunNotice>)
			.transpose()
			.map_err(serialization)?;
		if let Some(notice) = &notice {
			if notice.needs_input && kind == AttentionKind::Completed {
				kind = AttentionKind::Input;
			}
			sqlx::query("UPDATE db3_ai_requests SET attention_notice=NULL WHERE id=?")
				.bind(request)
				.execute(&mut **transaction)
				.await
				.map_err(persistence)?;
		}
		let summary = AttentionSummary {
			id: format!("{request}:{}", kind.name()),
			kind,
			urgency: notice
				.as_ref()
				.map_or(AttentionUrgency::Normal, |item| item.urgency),
			note: notice.map(|item| item.note),
		};
		let recipients = row
			.try_get::<Option<String>, _>("user_id")
			.map_err(persistence)?
			.filter(|user| !user.is_empty())
			.into_iter()
			.collect();
		update_attention(transaction, &row, conversation, summary, recipients).await
	}

	/// Runs optional delivery outside the committed SQL transaction under a bounded deadline.
	pub(super) async fn publish_attention(&self, event: Option<AttentionEvent>) {
		let (Some(delivery), Some(event)) = (self.attention_delivery.get(), event) else {
			return;
		};
		if !event.attention.recipients.is_empty() {
			let _ = tokio::time::timeout(
				Duration::from_secs(3),
				AssertUnwindSafe(async { delivery.deliver(event).await }).catch_unwind(),
			)
			.await;
		}
	}
}

/// Updates the exact occurrence while retaining read acknowledgements for duplicate IDs.
async fn update_attention(
	transaction: &mut Transaction<'_, MySql>,
	row: &sqlx::mysql::MySqlRow,
	id: &str,
	summary: AttentionSummary,
	recipients: Vec<String>,
) -> Result<Option<AttentionEvent>, AiError> {
	let previous = public_attention(row.try_get("attention").map_err(persistence)?)?;
	if previous.is_some_and(|previous| previous.id == summary.id) {
		return Ok(None);
	}
	let attention = ConversationAttention {
		summary,
		recipients,
		created_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
		readers: Vec::new(),
	};
	sqlx::query("UPDATE db3_ai_conversations SET attention=? WHERE id=?")
		.bind(serde_json::to_string(&attention).map_err(serialization)?)
		.bind(id)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	Ok(Some(AttentionEvent {
		conversation_id: id.to_owned(),
		user: row.try_get("user_id").map_err(persistence)?,
		scope: row.try_get("scope_id").map_err(persistence)?,
		agent: row.try_get("agent").map_err(persistence)?,
		title: row.try_get("display_title").map_err(persistence)?,
		icon: row.try_get("icon").map_err(persistence)?,
		attention,
	}))
}

/// Reads the display fields, supplying default urgency for older native attention rows.
pub(super) fn public_attention(value: Option<String>) -> Result<Option<AttentionSummary>, AiError> {
	value
		.as_deref()
		.map(serde_json::from_str)
		.transpose()
		.map_err(serialization)
}

/// The optional model tool is bound to the active writer and can safely recover a saved call.
pub(super) struct NotifyUser {
	pub store: Arc<AiStore>,
	pub lease: RunLease,
}

impl NotifyUser {
	/// Validates and saves the notice while the conversation and queue fences both hold.
	async fn save(&self, args: Value) -> Result<Value, AiError> {
		let notice: RunNotice = serde_json::from_value(args)
			.map_err(|_| AiError::new(ErrorKind::Tool, "Invalid notify_user arguments."))?;
		if notice.note.is_empty() || notice.note.encode_utf16().count() > 300 {
			return Err(AiError::new(
				ErrorKind::Tool,
				"Invalid notify_user arguments.",
			));
		}
		// Protect this notice from a stopped or replaced writer before updating the root.
		let mut transaction = self
			.store
			.database
			.pool()
			.begin()
			.await
			.map_err(persistence)?;
		self.lease.lock_writer(&mut transaction).await?;
		sqlx::query(
			"UPDATE db3_ai_requests SET attention_notice=? WHERE id=? AND conversation_id=?",
		)
		.bind(serde_json::to_string(&notice).map_err(serialization)?)
		.bind(&self.lease.request_id)
		.bind(&self.lease.conversation_id)
		.execute(&mut *transaction)
		.await
		.map_err(persistence)?;
		self.lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		Ok(json!({ "saved": true }))
	}
}

/// Describes notice content and urgency without creating a runtime tool or access to a writer.
pub(super) fn notice_definition() -> ToolDefinition {
	ToolDefinition {
		name: NOTIFY_USER.into(),
		description: "Choose the one-sentence notice for the user when this turn ends.".into(),
		parameters: json!({
			"type": "object",
			"properties": {
				"note": { "type": "string", "minLength": 1, "maxLength": 300 },
				"needs_input": { "type": "boolean" },
				"urgency": { "type": "string", "enum": ["normal", "urgent"] }
			},
			"required": ["note", "needs_input", "urgency"],
			"additionalProperties": false
		}),
	}
}

impl Tool for NotifyUser {
	/// Shares the provider schema with a request preview.
	fn definition(&self) -> ToolDefinition {
		notice_definition()
	}

	/// Labels the action in the projected tool activity.
	fn title(&self) -> Option<&str> {
		Some("Notify the user")
	}

	/// Saves the notice for this turn's terminal transition.
	fn execute(&self, arguments: Value, _context: ToolContext) -> AiFuture<'_, Value> {
		Box::pin(self.save(arguments))
	}

	/// Replaces the same pending notice if its tool receipt was interrupted.
	fn recover(&self, arguments: Value, _context: ToolContext) -> AiFuture<'_, Option<Value>> {
		Box::pin(async move { self.save(arguments).await.map(Some) })
	}
}
