//! App-owned allowance and settlement at the JSON provider transport boundary.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::{
	AiError, AiEvent, AiFuture, CallContext, ErrorKind, EventSink, Provider,
	PROVIDER_BUDGET_DENIED_CODE,
};

/// The selected account and exact JSON request, with trusted application attribution.
/// Request data may include private prompts or attachments.
pub struct HttpBudgetInput<'a> {
	pub endpoint: &'a str,
	pub provider: &'a str,
	pub model: &'a str,
	pub operation: &'a str,
	pub context: &'a CallContext,
	pub request: &'a Value,
}

/// Provider evidence for idempotent settlement, including measured usage on failure.
pub struct HttpBudgetResult {
	pub status: Option<u16>,
	/// Complete JSON object, terminal Responses object, or last Chat usage event.
	pub payload: Option<Arc<Value>>,
	/// The request may have incurred charges that could not be confirmed from its response.
	pub uncertain: bool,
	/// Confirms the HTTP transport was never invoked, independent of its status.
	pub before_dispatch: bool,
}

/// Application-owned durable hold with optional JSON replacement and a tighter deadline.
pub struct HttpBudgetReservation {
	pub request: Option<Value>,
	pub deadline: Option<Instant>,
	pub hold: Arc<dyn HttpBudgetHold>,
}

/// An idempotent settlement callback for one actual HTTP request.
pub trait HttpBudgetHold: Send + Sync {
	/// Records the evidence or retains an uncertain hold for later reconciliation.
	fn settle<'a>(&'a self, result: HttpBudgetResult) -> AiFuture<'a, ()>;
}

/// Opt-in budget policy for a configured HTTP account.
pub trait HttpProviderBudget: Send + Sync {
	/// Returns an app-owned hold, allows unbudgeted dispatch with `None`, or denies before HTTP.
	fn reserve<'a>(
		&'a self,
		input: HttpBudgetInput<'a>,
	) -> AiFuture<'a, Option<HttpBudgetReservation>>;
}

tokio::task_local! {
	static HTTP_BUDGET_CLEANUP: HttpBudgetCleanup;
}

/// Budget work that must finish outside a framework provider call's deadline.
#[derive(Clone, Default)]
pub(super) struct HttpBudgetCleanup(Arc<Mutex<Vec<JoinHandle<()>>>>);

impl HttpBudgetCleanup {
	/// Allocates a settlement scope only for an adapter with a configured HTTP budget.
	pub(super) fn for_provider(provider: &dyn Provider) -> Option<Self> {
		provider.uses_http_provider_budget().then(Self::default)
	}

	/// Exposes this call's cleanup to the transport while its provider future is polled.
	pub(super) async fn within<T>(scope: Option<&Self>, operation: impl Future<Output = T>) -> T {
		match scope {
			Some(scope) => HTTP_BUDGET_CLEANUP.scope(scope.clone(), operation).await,
			None => operation.await,
		}
	}

	/// Retains the join handle so accounting can finish before a retry, fallback or the next model turn.
	fn add(&self, task: JoinHandle<()>) {
		self.0
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
			.push(task);
	}

	/// Waits for bounded settlement without letting an accounting failure trigger paid replay.
	pub(super) async fn finish(&self) {
		let tasks = std::mem::take(
			&mut *self
				.0
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner),
		);
		for task in tasks {
			let _ = task.await;
		}
	}
}

/// Produces a safe terminal refusal regardless of the application's internal error category.
pub(super) fn budget_denied() -> AiError {
	let mut error = AiError::new(
		ErrorKind::Request,
		"The AI provider budget does not allow this request.",
	);
	error.code = Some(PROVIDER_BUDGET_DENIED_CODE.into());
	error
}

/// Carries the last usable provider observation through cancellation or early return.
pub(super) struct BudgetFlight {
	hold: Option<Arc<dyn HttpBudgetHold>>,
	result: HttpBudgetResult,
	cleanup: Option<HttpBudgetCleanup>,
	events: Option<EventSink>,
	request_id: Option<String>,
}

impl BudgetFlight {
	/// Starts with a definitely unused hold until the request is dispatched.
	pub(super) fn new(hold: Arc<dyn HttpBudgetHold>, context: &CallContext) -> Self {
		Self {
			hold: Some(hold),
			result: HttpBudgetResult {
				status: Some(499),
				payload: None,
				uncertain: false,
				before_dispatch: true,
			},
			cleanup: HTTP_BUDGET_CLEANUP.try_with(Clone::clone).ok(),
			events: context.events.clone(),
			request_id: context.request_id.clone(),
		}
	}

	/// Marks the point where a connection failure can hide paid provider work.
	pub(super) fn dispatched(&mut self) {
		self.result.status = None;
		self.result.uncertain = true;
		self.result.before_dispatch = false;
	}

	/// Keeps the HTTP status even if the response ends before a usable body arrives.
	pub(super) fn headers(&mut self, status: u16) {
		self.result.status = Some(status);
	}

	/// Shares the JSON object already parsed by the normal response decoder.
	pub(super) fn json(&mut self, value: &Arc<Value>) {
		if value.is_object() {
			self.result.payload = Some(value.clone());
			self.result.uncertain = false;
		}
	}

	/// Retains only the final Responses object or the most recent Chat usage frame.
	pub(super) fn event(&mut self, event: &Value) {
		if !self.result.uncertain {
			return;
		}
		match event.get("type").and_then(Value::as_str) {
			Some("response.completed" | "response.failed" | "response.incomplete") => {
				if let Some(response) = event.get("response").filter(|value| value.is_object()) {
					self.result.payload = Some(Arc::new(response.clone()));
					self.result.uncertain = false;
				}
			}
			_ if event.get("usage").is_some_and(Value::is_object) => {
				self.result.payload = Some(Arc::new(event.clone()));
			}
			_ => {}
		}
	}

	/// Confirms the Chat stream's terminal sentinel without discarding the preceding usage.
	pub(super) fn done(&mut self) {
		self.result.uncertain = false;
	}

	/// Runs the callback once and independently of the cancellation that ended the provider call.
	fn start(&mut self) -> Option<JoinHandle<()>> {
		let hold = self.hold.take()?;
		let mut result = HttpBudgetResult {
			status: self.result.status,
			payload: self.result.payload.take(),
			uncertain: self.result.uncertain,
			before_dispatch: self.result.before_dispatch,
		};
		if result.before_dispatch {
			result.payload = Some(Arc::new(
				json!({"error":"Cancelled before provider dispatch."}),
			));
		}
		let events = self.events.take();
		let request_id = self.request_id.take();
		let runtime = tokio::runtime::Handle::try_current().ok()?;
		let task = runtime.spawn(async move {
			if !matches!(
				tokio::time::timeout(Duration::from_secs(3), hold.settle(result)).await,
				Ok(Ok(()))
			) {
				if let (Some(sink), Some(request_id)) = (events, request_id) {
					sink(AiEvent::SettlementDeferred { request_id });
				} else {
					eprintln!("AI provider budget settlement deferred");
				}
			}
		});
		if let Some(cleanup) = &self.cleanup {
			cleanup.add(task);
			None
		} else {
			Some(task)
		}
	}

	/// Settles synchronously for standalone calls and delegates framework calls to their outer cleanup scope.
	pub(super) async fn finish(mut self) {
		if let Some(task) = self.start() {
			let _ = task.await;
		}
	}
}

impl Drop for BudgetFlight {
	/// Queues settlement when cancellation drops the HTTP future before normal completion.
	fn drop(&mut self) {
		drop(self.start());
	}
}
