//! Bounded Redis worker pools with an event-driven idle wait and leased attempts.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::FutureExt;
use serde_json::Value;
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

use super::{Envelope, Job, QueueError, RedisQueueDriver, Selection};
use crate::queue::worker_command::process_tick_limit;
use crate::queue::worker_slots::WorkerSlots;
use crate::queue::{Cancellation, JobRunExecution, ProcessStatus, Queue, RetryBackoff};

/// Bounds admission, lease renewal, retries and execution of one delivery.
pub struct WorkerOptions {
	/// Queues served by the pool, in round-robin order.
	pub selection: Selection,
	/// Number of handlers allowed to execute at the same time.
	pub concurrency: usize,
	/// Reservation lifetime, extended while the handler runs.
	pub lease_for: Duration,
	/// Deadline for an admitted handler before cancelling it.
	pub attempt_timeout: Duration,
	/// Retry delay for an envelope without a stored backoff policy.
	pub retry_after: Duration,
}

impl Default for WorkerOptions {
	/// Selects the default queue and budgets for a single worker slot.
	fn default() -> Self {
		Self {
			selection: Selection::default(),
			concurrency: 1,
			lease_for: Duration::from_secs(90),
			attempt_timeout: Duration::from_secs(120),
			retry_after: Duration::from_secs(1),
		}
	}
}

/// An optional expiring receipt published with successful completion.
pub struct Completion {
	/// Small application-owned JSON result.
	pub value: Value,
	/// Duration the receipt is available for retrieval.
	pub ttl: Duration,
}

/// The application handler's requested job transition.
pub enum Outcome {
	/// Completes the job with an optional receipt.
	Success(Option<Completion>),
	/// Reschedules a failed attempt under the envelope's retry policy.
	Retry(String),
	/// Records a terminal failure.
	Failed(String),
	/// Reschedules without consuming an attempt.
	Deferred(Duration),
}

/// An observed Redis delivery outcome without private data or reservation credentials.
pub struct Attempt {
	/// Stable identifier for the claimed delivery.
	pub id: String,
	/// Exact queue selected by the worker.
	pub queue: String,
	/// Registered job contract name.
	pub job: String,
	/// Outcome that the worker confirmed under the lease.
	pub status: ProcessStatus,
}

type Handler = Arc<dyn Fn(Arc<Job>) -> Pin<Box<dyn Future<Output = Outcome> + Send>> + Send + Sync>;
type ResultObserver =
	Arc<dyn Fn(Arc<Job>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
type AttemptObserver = Arc<dyn Fn(Attempt) + Send + Sync>;
type TickObserver = Arc<dyn Fn(usize) + Send + Sync>;

/// Identifies the handler and its optional retained MariaDB history.
#[derive(Clone)]
struct RegisteredHandler {
	handler: Handler,
	recorded: Option<Queue>,
	accepts_raw_data: bool,
}

/// Owns registration and runs independent Redis jobs on one asynchronous pool.
pub struct RedisWorker {
	driver: Arc<RedisQueueDriver>,
	options: Arc<WorkerOptions>,
	handlers: HashMap<String, RegisteredHandler>,
	result_observer: Option<ResultObserver>,
	attempt_observer: Option<AttemptObserver>,
	tick_observer: Option<TickObserver>,
	max_jobs_per_tick: usize,
	stagger: Option<Duration>,
}

impl RedisWorker {
	/// Checks worker capacity and deadlines before accepting registrations.
	pub fn new(driver: Arc<RedisQueueDriver>, options: WorkerOptions) -> Result<Self, QueueError> {
		if !(1..=1024).contains(&options.concurrency)
			|| options.lease_for < Duration::from_millis(3)
			|| options.lease_for > Duration::from_secs(86_400)
			|| options.attempt_timeout.is_zero()
		{
			return Err(QueueError::Definition(
				"invalid Redis worker capacity or deadlines".into(),
			));
		}
		Ok(Self {
			driver,
			options: Arc::new(options),
			handlers: HashMap::new(),
			result_observer: None,
			attempt_observer: None,
			tick_observer: None,
			max_jobs_per_tick: process_tick_limit(),
			stagger: None,
		})
	}

	/// Spreads initial slot admission over an interval while preserving the Redis idle wait.
	pub fn with_startup_spread(mut self, interval: Duration) -> Self {
		self.stagger = Some(interval);
		self
	}

	/// Bounds each slot's consecutive deliveries before checking Redis readiness again.
	/// Zero restores the process default.
	pub fn with_max_jobs_per_tick(mut self, count: usize) -> Self {
		self.max_jobs_per_tick = if count == 0 { process_tick_limit() } else { count };
		self
	}

	/// Observes a full batch without participating in work or settlement.
	pub fn with_tick_observer(mut self, observer: impl Fn(usize) + Send + Sync + 'static) -> Self {
		self.tick_observer = Some(Arc::new(observer));
		self
	}

	/// Registers the asynchronous handler for one durable queue job name.
	pub fn register<F, Task>(&mut self, name: &str, handler: F) -> Result<(), QueueError>
	where
		F: Fn(Arc<Job>) -> Task + Send + Sync + 'static,
		Task: Future<Output = Outcome> + Send + 'static,
	{
		self.register_handler(name, handler, None, false)
	}

	/// Registers a handler that validates original application data when it cannot fit a JSON value.
	pub fn register_raw_data<F, Task>(&mut self, name: &str, handler: F) -> Result<(), QueueError>
	where
		F: Fn(Arc<Job>) -> Task + Send + Sync + 'static,
		Task: Future<Output = Outcome> + Send + 'static,
	{
		self.register_handler(name, handler, None, true)
	}

	/// Registers a Redis handler whose result and diagnostics are retained in MariaDB.
	pub fn register_recorded<F, Task>(&mut self, name: &str, store: Queue, handler: F) -> Result<(), QueueError>
	where
		F: Fn(Arc<Job>) -> Task + Send + Sync + 'static,
		Task: Future<Output = Outcome> + Send + 'static,
	{
		self.register_handler(name, handler, Some(store), false)
	}

	/// Snapshots the handler and its optional ledger before admission begins.
	fn register_handler<F, Task>(
		&mut self, name: &str, handler: F, recorded: Option<Queue>, accepts_raw_data: bool,
	) -> Result<(), QueueError>
	where
		F: Fn(Arc<Job>) -> Task + Send + Sync + 'static,
		Task: Future<Output = Outcome> + Send + 'static,
	{
		if !super::valid_label(name) || self.handlers.contains_key(name) {
			return Err(QueueError::Definition(
				"invalid or duplicate Redis job registration".into(),
			));
		}
		self.handlers.insert(name.to_owned(), RegisteredHandler {
			handler: Arc::new(move |job| Box::pin(handler(job))),
			recorded,
			accepts_raw_data,
		});
		Ok(())
	}

	/// Observes successful retained receipts after the lease commits. The observer owns delivery errors.
	pub fn on_result_committed<F, Task>(&mut self, observer: F)
	where
		F: Fn(Arc<Job>) -> Task + Send + Sync + 'static,
		Task: Future<Output = ()> + Send + 'static,
	{
		self.result_observer = Some(Arc::new(move |job| Box::pin(observer(job))));
	}

	/// Observes the fenced completion of a delivery without exposing its payload.
	pub fn on_processed<F>(&mut self, observer: F)
	where
		F: Fn(Attempt) + Send + Sync + 'static,
	{
		self.attempt_observer = Some(Arc::new(observer));
	}

	/// Processes at most one eligible delivery without waiting. A started delivery can settle after shutdown.
	pub async fn run_once(&self, stop: &Cancellation) -> Result<Option<Attempt>, QueueError> {
		if stop.is_cancelled() {
			return Ok(None);
		}
		let Some(job) = self.claim(stop, "").await? else {
			return Ok(None);
		};
		let handler = self.handler(&job);
		let job = Arc::new(job);
		let status = process(
			Arc::clone(&self.driver),
			Arc::clone(&self.options),
			Arc::clone(&job),
			handler,
			self.result_observer.clone(),
		)
		.await?;
		if let Some(observer) = &self.attempt_observer {
			notify_attempt(observer, &job, status);
		}
		Ok(Some(attempt(&job, status)))
	}

	/// Runs until signalled, with one blocking wait for idle slots and a drain of active handlers.
	pub async fn run(&self, stop: &Cancellation) -> Result<(), QueueError> {
		let mut active = JoinSet::new();
		let result = self.admit(stop, &mut active).await;
		let mut drain = Ok(());
		while let Some(outcome) = active.join_next().await {
			drain = drain.and(joined(outcome));
		}
		result.and(drain)
	}

	/// Claims up to the configured capacity and waits on work or a released slot.
	async fn admit(
		&self,
		stop: &Cancellation,
		active: &mut JoinSet<Result<(), QueueError>>,
	) -> Result<(), QueueError> {
		let mut last_queue = String::new();
		let mut slots = WorkerSlots::new(self.options.concurrency, self.stagger, self.max_jobs_per_tick, Duration::ZERO);
		let mut check_readiness = false;
		while !stop.is_cancelled() {
			if let Some(outcome) = active.try_join_next_with_id() {
				check_readiness |= self.complete_slot(&mut slots, outcome)?;
				continue;
			}
			let (available, next_slot) = slots.next(Instant::now());
			if let Some(slot) = available.filter(|_| !check_readiness) {
				if let Some(job) = self.claim(stop, &last_queue).await? {
					last_queue.clear();
					last_queue.push_str(job.queue());
					let handler = self.handler(&job);
					let driver = Arc::clone(&self.driver);
					let options = Arc::clone(&self.options);
					let result_observer = self.result_observer.clone();
					let attempt_observer = self.attempt_observer.clone();
					let task = active.spawn(async move {
						let job = Arc::new(job);
						let status =
							process(driver, options, Arc::clone(&job), handler, result_observer)
								.await?;
						if let Some(observer) = &attempt_observer {
							notify_attempt(observer, &job, status);
						}
						Ok(())
					});
					slots.admit(slot, task.id());
					continue;
				}
				slots.reset_idle(Instant::now());
			}
			tokio::select! {
				_ = stop.cancelled() => break,
				Some(outcome) = active.join_next_with_id(), if !active.is_empty() => {
					check_readiness |= self.complete_slot(&mut slots, outcome)?;
				}
				result = self.driver.wait_for_work(&self.options.selection, None, stop), if available.is_some() => {
					result?;
					check_readiness = false;
				}
				_ = tokio::time::sleep_until(next_slot.unwrap_or_else(Instant::now)), if next_slot.is_some() => {},
			}
		}
		Ok(())
	}

	/// Reopens a completed slot and reports when it must pass the shared Redis readiness check.
	fn complete_slot(&self, slots: &mut WorkerSlots, outcome: Result<(Id, Result<(), QueueError>), JoinError>) -> Result<bool, QueueError> {
		let (task, result) = outcome.map_err(|_| QueueError::Runtime("Redis worker task ended unexpectedly".into()))?;
		result?;
		let full = slots.finish(task, Instant::now());
		if let (true, Some(observer)) = (full, &self.tick_observer) {
			let _ = std::panic::catch_unwind(AssertUnwindSafe(|| observer(self.max_jobs_per_tick)));
		}
		Ok(full)
	}

	/// Looks up the registered handler for this envelope's validated job name.
	fn handler(&self, job: &Job) -> Option<RegisteredHandler> {
		self.handlers.get(job_name(job)).cloned()
	}

	/// Rotates after the last selected name and observes shutdown before the next reservation.
	async fn claim(
		&self,
		stop: &Cancellation,
		last_queue: &str,
	) -> Result<Option<Job>, QueueError> {
		let names = self.driver.selected_names(&self.options.selection).await?;
		let start = if last_queue.is_empty() {
			0
		} else if let Some(previous) = names.iter().position(|name| name == last_queue) {
			(previous + 1) % names.len()
		} else {
			names
				.iter()
				.position(|name| name.as_str() > last_queue)
				.unwrap_or(0)
		};
		for queue in names[start..].iter().chain(&names[..start]) {
			if stop.is_cancelled() {
				break;
			}
			if let Some(job) = self.driver.claim(queue, self.options.lease_for).await? {
				return Ok(Some(job));
			}
		}
		Ok(None)
	}
}

/// Reads the existing job name without copying the envelope.
fn job_name(job: &Job) -> &str {
	job.payload().value()["job"].as_str().unwrap_or_default()
}

/// Copies only the delivery identity and result for the operator console.
fn attempt(job: &Job, status: ProcessStatus) -> Attempt {
	Attempt {
		id: job.id().into(),
		queue: job.queue().into(),
		job: job_name(job).into(),
		status,
	}
}

/// Supervises observers separately from the already-settled lease.
fn notify_attempt(observer: &AttemptObserver, job: &Job, status: ProcessStatus) {
	let _ = std::panic::catch_unwind(AssertUnwindSafe(|| observer(attempt(job, status))));
}

/// Converts a crashed handler task into a safe operational error.
fn joined(outcome: Result<Result<(), QueueError>, JoinError>) -> Result<(), QueueError> {
	outcome.map_err(|_| QueueError::Runtime("Redis worker task ended unexpectedly".into()))?
}

/// Holds the reservation while the handler executes, then applies one fenced transition.
async fn process(
	driver: Arc<RedisQueueDriver>,
	options: Arc<WorkerOptions>,
	job: Arc<Job>,
	handler: Option<RegisteredHandler>,
	result_observer: Option<ResultObserver>,
) -> Result<ProcessStatus, QueueError> {
	let Some(handler) = handler else {
		let committed = driver
			.fail(&job, "No handler registered for this queue job.")
			.await?;
		return Ok(observed(ProcessStatus::Failed, committed));
	};
	if job.payload().raw_data().is_some() && !handler.accepts_raw_data {
		let committed = driver.fail(&job, "Invalid queue job data.").await?;
		return Ok(observed(ProcessStatus::Failed, committed));
	}
	let recorded = if let Some(store) = handler.recorded {
		match store.begin_broker_job_run(Arc::clone(&driver), Arc::clone(&job), options.lease_for).await {
			Ok(run) => Some(run),
			Err(QueueError::BrokerRunConsumed) => {
				let successor = if has_successor(&job) && store.completed_broker_delivery(&job).await? {
					next_record(&job)?
				} else {
					None
				};
				let committed = driver.complete_delivery(&job, successor.as_deref(), None).await?;
				return Ok(observed(ProcessStatus::Succeeded, committed));
			}
			Err(QueueError::JobRunNotFound) => {
				return Ok(observed(ProcessStatus::Failed, driver.fail(&job, "Saved job run is unavailable.").await?));
			}
			Err(QueueError::JobRunLeaseLost) => return Ok(ProcessStatus::LeaseLost),
			Err(error) => return Err(error),
		}
	} else {
		None
	};
	let interval = options.lease_for / 3;
	let mut heartbeat = tokio::time::interval_at(Instant::now() + interval, interval);
	heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
	let task = AssertUnwindSafe(async {
		if let Some(run) = &recorded {
			match run.assert_active().await {
				Ok(()) => run.scope((handler.handler)(Arc::clone(&job))).await,
				Err(QueueError::JobRunCancelled) => Outcome::Success(None),
				Err(error) => Outcome::Retry(error.to_string()),
			}
		} else {
			(handler.handler)(Arc::clone(&job)).await
		}
	}).catch_unwind();
	let execution = tokio::time::timeout(options.attempt_timeout, task);
	tokio::pin!(execution);
	let mut outcome = loop {
		tokio::select! {
			result = &mut execution => break match result {
				Ok(Ok(outcome)) => outcome,
				Ok(Err(_)) => Outcome::Retry("Queue handler panicked.".into()),
				Err(_) => Outcome::Retry("Queue handler deadline exceeded.".into()),
			},
			_ = heartbeat.tick() => if !driver.renew(&job, options.lease_for).await? { return Ok(ProcessStatus::LeaseLost) },
		}
	};
	let successor = if matches!(outcome, Outcome::Success(_)) {
		match next_record(&job) {
			Ok(record) => record,
			Err(_) => {
				outcome = Outcome::Retry("The next queued job could not be stored.".into());
				None
			}
		}
	} else {
		None
	};
	if let Some(run) = &recorded {
		return finish_recorded(&driver, &job, run, options.retry_after, outcome, successor.as_deref()).await;
	}
	match outcome {
		Outcome::Success(receipt) => {
			let result = receipt.as_ref().map(|receipt| (&receipt.value, receipt.ttl));
			let committed = driver.complete_delivery(&job, successor.as_deref(), result).await?;
			if committed && receipt.is_some() {
				if let Some(observer) = result_observer {
					let _ = AssertUnwindSafe(async { observer(Arc::clone(&job)).await }).catch_unwind().await;
				}
			}
			Ok(observed(ProcessStatus::Succeeded, committed))
		}
		Outcome::Retry(reason) => retry(&driver, &job, options.retry_after, &reason).await,
		Outcome::Failed(reason) => Ok(observed(
			ProcessStatus::Failed,
			driver.fail(&job, &reason).await?,
		)),
		Outcome::Deferred(delay) => Ok(observed(
			ProcessStatus::Deferred,
			driver.defer(&job, delay).await?,
		)),
	}
}

/// Retains the selected outcome before settling the broker's reservation.
async fn finish_recorded(
	driver: &RedisQueueDriver, job: &Job, run: &JobRunExecution, fallback: Duration, outcome: Outcome, successor: Option<&[u8]>,
) -> Result<ProcessStatus, QueueError> {
	let (status, reason, delay) = match &outcome {
		Outcome::Success(_) => (ProcessStatus::Succeeded, None, Duration::ZERO),
		Outcome::Failed(reason) => (ProcessStatus::Failed, Some(reason.as_str()), Duration::ZERO),
		Outcome::Retry(reason) => match next_retry(job, fallback) {
			Some(delay) => (ProcessStatus::Retried, Some(reason.as_str()), delay),
			None => (ProcessStatus::Failed, Some(reason.as_str()), Duration::ZERO),
		},
		Outcome::Deferred(delay) => (ProcessStatus::Deferred, Some("The recorded job was deferred."), *delay),
	};
	let persisted = match status {
		ProcessStatus::Retried | ProcessStatus::Deferred => "pending",
		ProcessStatus::Failed => "failed",
		_ => "succeeded",
	};
	let stopped = match run.finish_broker_job_run(persisted, reason).await {
		Err(QueueError::JobRunLeaseLost) => return Ok(ProcessStatus::LeaseLost),
		result => result?,
	};
	if stopped {
		return Ok(observed(ProcessStatus::Succeeded, driver.complete(job).await?));
	}
	let committed = match status {
		ProcessStatus::Retried => driver.release(job, delay).await?,
		ProcessStatus::Deferred => driver.defer(job, delay).await?,
		ProcessStatus::Succeeded => driver.complete_delivery(job, successor, None).await?,
		_ => driver.complete(job).await?,
	};
	Ok(observed(status, committed))
}

/// Reports a recorded transition only while this attempt owns its lease.
fn observed(status: ProcessStatus, committed: bool) -> ProcessStatus {
	if committed {
		status
	} else {
		ProcessStatus::LeaseLost
	}
}

/// Checks for a held successor without decoding its job data.
fn has_successor(job: &Job) -> bool {
	job.payload().value().get("chained").and_then(Value::as_array).is_some_and(|jobs| !jobs.is_empty())
}

/// Prepares the next chain entry using the parent queue and retry policy without publishing it.
fn next_record(job: &Job) -> Result<Option<Vec<u8>>, QueueError> {
	let root = job.payload().value();
	let Some((next, tail)) = root
		.get("chained")
		.and_then(Value::as_array)
		.and_then(|jobs| jobs.split_first())
	else {
		return Ok(None);
	};
	let name = next
		.get("job")
		.and_then(Value::as_str)
		.ok_or_else(super::invalid_record)?;
	let data = next
		.get("data")
		.cloned()
		.ok_or_else(super::invalid_record)?;
	let limit = root
		.get("maxTries")
		.and_then(Value::as_u64)
		.and_then(|value| u32::try_from(value).ok())
		.unwrap_or(3);
	let mut envelope = Envelope::new(name, data, limit)?;
	if let Some(display) = next.get("displayName") {
		envelope.0["displayName"] = display.clone()
	}
	if let Some(backoff) = root.get("backoff") {
		envelope.0["backoff"] = backoff.clone()
	}
	if !tail.is_empty() {
		envelope.0["chained"] = Value::Array(tail.to_vec())
	}
	let (record, _) = super::dispatch_record(job.queue(), &envelope, Duration::ZERO, None)?;
	Ok(Some(record))
}

/// Selects terminal failure or a delayed retry under the persisted attempt policy.
async fn retry(
	driver: &RedisQueueDriver,
	job: &Job,
	fallback: Duration,
	reason: &str,
) -> Result<ProcessStatus, QueueError> {
	if let Some(delay) = next_retry(job, fallback) {
		Ok(observed(
			ProcessStatus::Retried,
			driver.release(job, delay).await?,
		))
	} else {
		Ok(observed(
			ProcessStatus::Failed,
			driver.fail(job, reason).await?,
		))
	}
}

/// Samples the retry delay once before settling either an ordinary or recorded attempt.
fn next_retry(job: &Job, fallback: Duration) -> Option<Duration> {
	let payload = job.payload().value();
	let delay = retry_delay(payload, job.attempts()).unwrap_or(fallback);
	let limit = payload.get("maxTries").and_then(Value::as_u64).unwrap_or(3);
	let now = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default()
		.as_secs_f64()
		.floor();
	let exhausted = payload
		.get("retryUntil")
		.and_then(Value::as_f64)
		.is_some_and(|deadline| now + delay.as_secs_f64() > deadline);
	(u64::from(job.attempts()) < limit && !exhausted).then_some(delay)
}

/// Calculates the canonical linear or exponential retry delay with optional equal jitter.
fn retry_delay(payload: &Value, attempt: u32) -> Option<Duration> {
	let policy: RetryBackoff = serde_json::from_value(payload.get("backoff")?.clone()).ok()?;
	(policy.valid() && policy.max_seconds >= policy.initial_seconds).then(|| policy.delay(attempt))
}
