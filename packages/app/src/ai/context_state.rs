//! Display-safe context state under the same writer and delivery fences as saved agent output.

use super::store::{persistence, serialization, RunLease};
use super::{AiError, AiEvent, AiStore, CallContext};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::num::NonZeroU32;
use std::sync::Arc;

/// The latest provider context activity or completed measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextStatus {
	Measured,
	Compacting,
	Compacted,
}

/// Public context measurement limited to one model call and the completed compaction count.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextState {
	pub model: String,
	/// Trusted capacity for the exact selected model.
	pub window_tokens: Option<u32>,
	/// The provider's latest input count. Unknown values stay null.
	pub input_tokens: Option<u64>,
	pub status: ContextStatus,
	pub compactions: u64,
}

/// Internal per-turn publisher populated only by a durably admitted agent.
#[doc(hidden)]
pub struct ContextReporter {
	store: Arc<AiStore>,
	lease: RunLease,
}

impl ContextReporter {
	/// Retains the actual run generation and optional worker lease for each update.
	pub(super) fn new(store: Arc<AiStore>, lease: &RunLease) -> Self {
		Self { store, lease: lease.clone() }
	}

	/// Associates provider events with the fenced turn without passing writer details to the viewer.
	pub(super) fn model_observer(&self, request_id: &str) -> Option<super::conversation_updates::ModelObserver> {
		self.store.model_observer(&self.lease, request_id)
	}

	/// Prefers streaming when an authorized conversation adapter can consume the provider's events.
	pub(super) fn observes_updates(&self) -> bool {
		self.store.observer.is_some()
	}

	/// Commits one safe observation before publishing it to the run observer.
	pub(super) async fn record(
		&self,
		call: &CallContext,
		model: &str,
		window: Option<NonZeroU32>,
		status: ContextStatus,
		input: Option<u64>,
	) -> Result<(), AiError> {
		let mut state = ContextState {
			model: model.to_owned(),
			window_tokens: window.map(NonZeroU32::get),
			input_tokens: input.filter(|count| *count <= (1 << 53) - 1),
			status,
			compactions: 0,
		};
		// Keep the previous count, the new measurement and the writer checks in one commit.
		let mut transaction = self.store.database.pool().begin().await.map_err(persistence)?;
		self.lease.lock_writer(&mut transaction).await?;
		let row = sqlx::query("SELECT context_state FROM db3_ai_conversations WHERE id=?")
			.bind(&self.lease.conversation_id)
			.fetch_one(&mut *transaction).await.map_err(persistence)?;
		if let Some(prior) = decode(row.try_get("context_state").map_err(persistence)?)? {
			state.compactions = prior.compactions;
		}
		if status == ContextStatus::Compacted {
			state.compactions += 1;
		}
		sqlx::query("UPDATE db3_ai_conversations SET context_state=? WHERE id=?")
			.bind(serde_json::to_string(&state).map_err(serialization)?)
			.bind(&self.lease.conversation_id)
			.execute(&mut *transaction).await.map_err(persistence)?;
		self.lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		call.emit(AiEvent::ContextChanged { context: state });
		self.store.notify_committed(&self.lease.conversation_id).await;
		Ok(())
	}
}

/// Decodes a nullable context snapshot using only the fields of the public contract.
pub(super) fn decode(value: Option<String>) -> Result<Option<ContextState>, AiError> {
	value.map(|value| serde_json::from_str(&value)).transpose().map_err(serialization)
}
