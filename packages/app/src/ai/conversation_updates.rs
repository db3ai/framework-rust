//! Display-only live frames. The application's authenticated socket owns delivery.

use super::conversation_snapshot::SELECTED_CONVERSATION_RUN;
use super::store::{RunLease, persistence, retained_item_id};
use super::{AiError, AiEvent, AiStore, ContextState, ConversationView, ErrorKind};
use serde::Serialize;
use sqlx::Row;
use std::sync::Arc;

/// One transient or committed update associated with a durable conversation and attempt.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationUpdate {
	pub conversation_id: String,
	pub view: ConversationView,
	pub ai_request_id: String,
	pub attempt: u32,
	pub item_id: Option<String>,
	pub event: ConversationUpdateEvent,
}

/// The native browser projection excludes provider prompts and tool diagnostics.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type")]
pub enum ConversationUpdateEvent {
	#[serde(rename = "history.changed")]
	HistoryChanged,
	#[serde(rename = "context.changed")]
	ContextChanged { context: ContextState },
	#[serde(rename = "text.delta")]
	TextDelta { delta: String },
}

/// Accepts ordered observations quickly. Implementations own their socket and buffering.
pub type ConversationObserver = Arc<dyn Fn(ConversationUpdate) + Send + Sync>;

pub(super) struct ModelObserver {
	observe: ConversationObserver,
	conversation: String,
	request: String,
	item: String,
	attempt: u32,
}

impl AiStore {
	/// Resolves a saved scope for the exact trusted actor and agent. The application still checks current access.
	pub async fn owned_scope(
		&self,
		id: &str,
		user: &str,
		agent: &str,
	) -> Result<Option<String>, AiError> {
		sqlx::query_scalar(
			"SELECT scope_id FROM db3_ai_conversations
		 WHERE id=? AND BINARY user_id=? AND BINARY agent=?",
		)
		.bind(id)
		.bind(user)
		.bind(agent)
		.fetch_optional(self.database.executor())
		.await
		.map_err(persistence)?
		.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))
	}

	/// Binds live provider output to the same deterministic identity used for saved assistant text.
	pub(super) fn model_observer(&self, lease: &RunLease, id: &str) -> Option<ModelObserver> {
		let observer = self.observer.as_ref()?;
		let item = retained_item_id(&lease.request_id, &format!("provider:{id}:assistant")).ok()?;
		Some(ModelObserver {
			observe: Arc::clone(observer),
			conversation: lease.conversation_id.clone(),
			request: lease.request_id.clone(),
			item,
			attempt: lease
				.delivery
				.as_ref()
				.map_or(1, |delivery| delivery.record.attempts),
		})
	}

	/// Signals the authoritative snapshot after a commit. Observation cannot change the write outcome.
	pub(super) async fn observe_committed(&self, id: &str) {
		let Some(observer) = &self.observer else {
			return;
		};
		let query = format!(
			"SELECT r.id,r.run_attempt FROM db3_ai_conversations c
			JOIN db3_ai_requests r ON r.id={SELECTED_CONVERSATION_RUN} WHERE c.id=?"
		);
		let row = tokio::time::timeout(
			std::time::Duration::from_secs(1),
			sqlx::query(&query)
				.bind(id)
				.fetch_optional(self.database.executor()),
		)
		.await;
		if let Ok(Ok(Some(row))) = row {
			if let (Ok(request), Ok(attempt)) = (row.try_get("id"), row.try_get("run_attempt")) {
				deliver(
					observer,
					ConversationUpdate {
						conversation_id: id.into(),
						view: ConversationView::Conversation,
						ai_request_id: request,
						attempt,
						item_id: None,
						event: ConversationUpdateEvent::HistoryChanged,
					},
				);
			}
		}
	}
}

impl ModelObserver {
	/// Projects actual provider text and committed context, leaving private execution events inside the worker.
	pub(super) fn event(&self, event: &AiEvent) {
		let (event, item_id) = match event {
			AiEvent::TextDelta { delta } if delta.is_empty() => return,
			AiEvent::TextDelta { delta } if delta.len() > 16 * 1024 => {
				(ConversationUpdateEvent::HistoryChanged, None)
			}
			AiEvent::TextDelta { delta } => (
				ConversationUpdateEvent::TextDelta {
					delta: delta.clone(),
				},
				Some(self.item.clone()),
			),
			AiEvent::ContextChanged { context } => (
				ConversationUpdateEvent::ContextChanged {
					context: context.clone(),
				},
				None,
			),
			_ => return,
		};
		deliver(
			&self.observe,
			ConversationUpdate {
				conversation_id: self.conversation.clone(),
				view: ConversationView::Conversation,
				ai_request_id: self.request.clone(),
				attempt: self.attempt,
				item_id,
				event,
			},
		);
	}
}

/// Protects model and durable operations from failures in an optional host callback.
fn deliver(observer: &ConversationObserver, update: ConversationUpdate) {
	let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer(update)));
}
