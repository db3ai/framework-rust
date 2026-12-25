//! Application callbacks scoped to one leased agent delivery.

use super::{AgentResult, AiError, AiEvent, AiFuture, CallContext};
use serde_json::Value;

/// Caller-owned steering recorded in the agent's input under its writer fence.
pub struct TakenSteering {
	pub idempotency_key: String,
	pub message: String,
	pub files: Vec<String>,
}

/// Ordered operation evidence emitted during or after the admitted attempt.
pub enum QueuedAgentEvent<'a> {
	/// Tool activity with the corresponding validated argument payload.
	Tool { event: &'a AiEvent, arguments: &'a Value },
	/// Steering messages the current writer committed to its input.
	Steered(&'a [TakenSteering]),
	/// Final assistant text stored in the conversation under a repeatable ID.
	MessageCompleted { id: &'a str, text: &'a str },
	/// Committed success and measured provider usage.
	Completed(&'a AgentResult),
	/// A committed terminal failure or cancellation.
	Failed(&'a AiError),
}

/// Application resources and callbacks owned by one queued delivery.
/// Use the scope's Drop implementation to release the resources on every exit.
pub trait QueuedAttemptScope: Send + Sync {
	/// Observes durable worker activity without changing the job outcome.
	fn observe<'a>(&'a self, _event: QueuedAgentEvent<'a>) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}

	/// Reports messages committed to successor jobs, in submission order, before the terminal event.
	/// These messages were never delivered through the current turn's Steered event.
	fn followups<'a>(&'a self, _messages: &'a [TakenSteering]) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}

	/// Runs app checks against the finalized result before the worker commits success.
	/// A failed check can retry against the same output using the queue's retry policy.
	fn complete<'a>(&'a self, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}
}

impl CallContext {
	/// Delivers bounded activity while the owning attempt still has authority.
	pub(super) async fn observe_queued(&self, event: QueuedAgentEvent<'_>) {
		if let Some(scope) = &self.queued_attempt_scope {
			tokio::select! {
				biased;
				_ = self.cancellation.cancelled() => {}
				_ = scope.observe(event) => {}
			}
		}
	}

	/// Shares the validated tool event with the application and existing live observers.
	pub(super) async fn report_queued_tool(&self, event: AiEvent, arguments: &Value) {
		self.observe_queued(QueuedAgentEvent::Tool { event: &event, arguments }).await;
		self.emit(event);
	}
}
