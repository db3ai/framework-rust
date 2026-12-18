//! Versioned queue identities, executable handlers and durable observation types.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::apps::AppPath;
use crate::App;

use super::{BlockingLane, Cancellation, ChainStep, RetryBackoff};

/// Failure in queue configuration, persistence, runtime admission or deduplication.
#[derive(Debug)]
pub enum QueueError {
	/// A public declaration or option is invalid.
	Definition(String),
	/// An idempotency key already identifies a different request.
	IdempotencyConflict,
	/// The application's runtime no longer admits operations.
	Runtime(String),
	/// Persisted metadata cannot be interpreted under this queue contract.
	Corrupt(String),
	/// The saved run is unavailable for the requested tenant or delivery.
	JobRunNotFound,
	/// This run already has an accepted delivery or terminal state.
	JobRunDispatched,
	/// The recorded attempt no longer owns its delivery.
	JobRunLeaseLost,
	/// An operator requested cancellation of this run or an ancestor.
	JobRunCancelled,
	/// A broker redelivery can be acknowledged without executing the recorded job.
	BrokerRunConsumed,
	/// The database rejected an operation; details remain available to trusted diagnostics.
	Database(sqlx::Error),
}

impl QueueError {
	/// Distinguishes database connection loss from a rejected queue operation.
	pub(crate) fn connection_unavailable(&self) -> bool {
		matches!(self, Self::Database(error) if crate::db::connectivity::connection_unavailable(error))
	}
}

impl std::fmt::Display for QueueError {
	/// Formats operational errors without including payloads or connection credentials.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Definition(message) => write!(formatter, "invalid queue definition: {message}"),
			Self::IdempotencyConflict => {
				formatter.write_str("queue idempotency key conflicts with another request")
			}
			Self::Runtime(message) => write!(formatter, "queue runtime unavailable: {message}"),
			Self::Corrupt(message) => write!(formatter, "invalid persisted queue data: {message}"),
			Self::JobRunNotFound => formatter.write_str("job run not found"),
			Self::JobRunDispatched => formatter.write_str("job run has already been dispatched"),
			Self::JobRunLeaseLost => formatter.write_str("job run lease was lost"),
			Self::JobRunCancelled => formatter.write_str("cancelled by the operator"),
			Self::BrokerRunConsumed => formatter.write_str("the recorded broker delivery has already been consumed"),
			Self::Database(_) => formatter.write_str("queue database operation failed"),
		}
	}
}

impl std::error::Error for QueueError {
	/// Preserves SQL diagnostics for explicit server-side inspection.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Database(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for QueueError {
	/// Converts a backend failure without exposing its text in the public message.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

/// Durable enqueue request; a successful dispatch acknowledges acceptance only.
#[derive(Clone, Debug)]
pub struct DispatchRequest {
	/// Canonical app path owning this job.
	pub owner: AppPath,
	/// Fully qualified registered job name, such as `crm.reports.refresh`.
	pub job: String,
	/// Exact positive payload contract version.
	pub payload_version: u32,
	/// JSON-safe application data, never executable code.
	pub data: Value,
	/// Named delivery queue selected by worker pools.
	pub queue: String,
	/// Attempts counted before deciding whether a returned failure can retry.
	pub max_attempts: u32,
	/// Ends an abandoned final attempt without invoking the ordinary handler again.
	pub fail_on_expired_final_attempt: bool,
	/// Durable fixed delay when acceptance did not supply an adaptive policy.
	pub retry_delay: Duration,
	/// Durable adaptive policy for ordinary failures. A retry window or process setting selects the default when omitted.
	pub backoff: Option<RetryBackoff>,
	/// Window for ordinary retry scheduling, measured from acceptance. Zero omits the deadline.
	pub retry_for: Duration,
	/// Delay before the first claim, measured against database time.
	pub delay: Duration,
	/// Optional identity scoped to this owner; terminal rows retain it.
	pub idempotency_key: Option<String>,
	/// Ordered jobs to release one at a time after successful completion.
	pub chained: Vec<ChainStep>,
}

/// Operator overrides applied when replaying a retained queue failure.
#[derive(Clone, Debug, Default)]
pub struct RetryOptions {
	/// Destination queue. The default retains the source queue.
	pub queue: Option<String>,
	/// New attempt budget. The default retains the original budget.
	pub max_attempts: Option<u32>,
	/// Delay before the first attempt of the replacement.
	pub delay: Duration,
	/// Override for the source job's retained backoff.
	pub backoff: Option<RetryBackoff>,
	/// Fresh retry window for the replacement. Zero omits the source deadline.
	pub retry_for: Duration,
}

impl DispatchRequest {
	/// Creates a request with a default queue, three attempts and a one-second retry delay.
	pub fn new(owner: AppPath, job: impl Into<String>, payload_version: u32, data: Value) -> Self {
		Self {
			owner,
			job: job.into(),
			payload_version,
			data,
			queue: "default".into(),
			max_attempts: 3,
			fail_on_expired_final_attempt: false,
			retry_delay: Duration::from_secs(1),
			backoff: None,
			retry_for: Duration::ZERO,
			delay: Duration::ZERO,
			idempotency_key: None,
			chained: Vec::new(),
		}
	}
}

/// Persistent status kept independently of any worker's process lifetime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobStatus {
	/// Accepted or deferred work awaiting a future claim.
	Pending,
	/// An attempt holds a lease that may eventually expire.
	Running,
	/// The owning attempt committed successful completion.
	Succeeded,
	/// Retry budget, incompatible payload or permanent failure ended delivery.
	Failed,
}

impl JobStatus {
	/// Parses only states owned by this queue schema version.
	pub(crate) fn parse(value: &str) -> Result<Self, QueueError> {
		match value {
			"pending" => Ok(Self::Pending),
			"running" => Ok(Self::Running),
			"succeeded" => Ok(Self::Succeeded),
			"failed" => Ok(Self::Failed),
			_ => Err(QueueError::Corrupt("unknown delivery status".into())),
		}
	}
}

/// Detached persisted job inspection; completion is distinct from dispatch acceptance.
#[derive(Clone, Debug)]
pub struct JobRecord {
	/// Stable durable job identifier.
	pub id: String,
	/// Structured app ownership retained across uninstall/reinstall.
	pub owner: AppPath,
	/// Fully qualified handler identity.
	pub job: String,
	/// Persisted payload generation.
	pub payload_version: u32,
	/// Original JSON data.
	pub data: Value,
	/// Named delivery queue.
	pub queue: String,
	/// Durable lifecycle state.
	pub status: JobStatus,
	/// Number of consumed attempts; explicit deferrals do not consume a try.
	pub attempts: u32,
	/// Maximum ordinary attempts.
	pub max_attempts: u32,
	/// Adaptive retry backoff stored at acceptance.
	pub backoff: Option<RetryBackoff>,
	/// Absolute retry deadline in Unix seconds, measured from database acceptance.
	pub retry_until: Option<u64>,
	/// Expiry policy stored when this delivery was accepted.
	pub fail_on_expired_final_attempt: bool,
	/// Immediate terminal failure replayed to create this delivery, if any.
	pub retry_of: Option<String>,
	/// Latest operational diagnostic intended for trusted administration only.
	pub last_error: Option<String>,
	/// Retained run ID when this delivery owns recorded execution.
	pub run_id: Option<String>,
	/// Downstream jobs still held behind this delivery's successful outcome.
	pub chained: Vec<ChainStep>,
}

/// One leased attempt; every mutation must compare its fresh fencing token.
#[derive(Clone, Debug)]
pub struct ClaimedJob {
	/// Stable durable identity and payload snapshot.
	pub record: JobRecord,
	/// Unguessable attempt token, never reused by a replacement worker.
	pub lease_token: String,
	/// Fixed delay captured for legacy deliveries and explicit preparation deferrals.
	pub retry_delay: Duration,
	pub(super) has_successors: bool,
	pub(super) retain_receipt: bool,
	pub(super) retry_plan: Arc<tokio::sync::OnceCell<Option<super::retry_policy::PlannedRetry>>>,
}

/// Explicit domain outcome interpreted by the worker, not by the backend.
#[derive(Debug)]
pub enum JobOutcome {
	/// The application operation completed successfully.
	Success,
	/// Retry according to the accepted policy, consuming the current attempt.
	Retry(String),
	/// Retry later without consuming an ordinary attempt.
	Defer {
		/// Application-selected delay before another claim.
		delay: Duration,
		/// Trusted operational reason retained for administration.
		reason: String,
	},
	/// Permanently end delivery regardless of remaining attempts.
	Fail(String),
	/// Cooperatively stop and return the delivery without consuming a try.
	Cancelled,
}

/// Request-owned execution data shared with one async job handler.
#[derive(Clone)]
pub struct JobContext {
	/// Shared application host, including its existing services and pool ownership.
	pub app: Arc<App>,
	/// Detached current attempt and original payload.
	pub delivery: ClaimedJob,
	/// Cooperative cancellation on shutdown, deadline or lease loss.
	pub cancellation: Cancellation,
	/// Separately bounded lane for CPU-bound or synchronous work.
	pub blocking: BlockingLane,
}

pub(crate) type JobFuture = Pin<Box<dyn Future<Output = JobOutcome> + Send>>;
pub(crate) type JobHandler = Arc<dyn Fn(JobContext) -> JobFuture + Send + Sync>;

/// Executable work and optional settlement code for its exact installed version.
#[derive(Clone)]
pub(crate) struct RegisteredJobHandler {
	pub(crate) execute: JobHandler,
	pub(crate) recover_exhausted: Option<JobHandler>,
}

/// Explicit handler catalogue, frozen when moved into a worker.
#[derive(Clone, Default)]
pub struct HandlerRegistry {
	pub(crate) handlers: BTreeMap<(String, u32), RegisteredJobHandler>,
}

impl HandlerRegistry {
	/// Creates an empty catalogue without executing any application code.
	pub fn new() -> Self {
		Self::default()
	}

	/// Registers one exact name/version pair and refuses replacement or ambiguity.
	pub fn register<F, Fut>(
		&mut self,
		job: impl Into<String>,
		version: u32,
		handler: F,
	) -> Result<(), QueueError>
	where
		F: Fn(JobContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = JobOutcome> + Send + 'static,
	{
		self.register_bound(job.into(), version, RegisteredJobHandler {
			execute: Arc::new(move |context| Box::pin(handler(context))),
			recover_exhausted: None,
		})
	}

	/// Registers installed execution and recovery together under the same versioned name.
	pub(crate) fn register_bound(
		&mut self,
		job: String,
		version: u32,
		handler: RegisteredJobHandler,
	) -> Result<(), QueueError> {
		if version == 0
			|| job.is_empty()
			|| job.len() > 191
			|| !job
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
		{
			return Err(QueueError::Definition(
				"invalid handler identity/version".into(),
			));
		}
		let key = (job, version);
		if self.handlers.contains_key(&key) {
			return Err(QueueError::Definition(
				"duplicate handler identity/version".into(),
			));
		}
		self.handlers.insert(key, handler);
		Ok(())
	}
}
