//! Structured async job supervision with lease renewal and bounded concurrency.

use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::apps::RuntimeSession;
use crate::db::connectivity::ConnectionRetry;
use crate::App;

use super::contracts::JobHandler;
use super::store::{duration_ms, validate_queue_name, ClaimQueues, DeliveryTransition};
use super::worker_command::process_tick_limit;
use super::worker_slots::WorkerSlots;
use super::{
	Cancellation, ClaimedJob, HandlerRegistry, JobContext, JobOutcome, JobRecord, JobRunExecution, Queue,
	QueueError, WorkerPool,
};

const EXPIRED_FINAL_ATTEMPT: &str = "retry budget exhausted after an expired attempt";
type ClaimFuture =
	std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), QueueError>> + Send>>;
type ClaimHook = Arc<dyn Fn(JobRecord) -> ClaimFuture + Send + Sync>;
type AttemptObserver = Arc<dyn Fn(&JobRecord, ProcessStatus) + Send + Sync>;
type TickObserver = Arc<dyn Fn(usize) + Send + Sync>;

/// Explicit limits for one process; additional machines can use the same backend.
#[derive(Clone, Debug)]
pub struct WorkerOptions {
	/// Maximum simultaneously polled async job handlers in this process.
	pub concurrency: usize,
	/// Explicit named queues consumed by this worker pool.
	pub queues: Vec<String>,
	/// Database-clock ownership duration renewed while a handler awaits I/O.
	pub lease_duration: Duration,
	/// Renewal cadence, strictly shorter than half the lease duration.
	pub heartbeat_interval: Duration,
	/// Idle fallback and pause after a full batch, with immediate refills within the batch.
	pub poll_interval: Duration,
	/// Graceful completion window after stopping new claims.
	pub drain_timeout: Duration,
	/// Cooperative cancellation window before remaining async futures are dropped.
	pub cancellation_grace: Duration,
	/// Optional maximum elapsed time for one handler invocation.
	pub job_timeout: Option<Duration>,
	/// Separate bound for synchronous/CPU closures submitted through the job context.
	pub blocking_concurrency: usize,
}

impl Default for WorkerOptions {
	/// Chooses bounded I/O concurrency without one process or connection per job.
	fn default() -> Self {
		Self {
			concurrency: 16,
			queues: vec!["default".into()],
			lease_duration: Duration::from_secs(30),
			heartbeat_interval: Duration::from_secs(10),
			poll_interval: Duration::from_millis(50),
			drain_timeout: Duration::from_secs(30),
			cancellation_grace: Duration::from_secs(1),
			job_timeout: None,
			blocking_concurrency: 4,
		}
	}
}

impl WorkerOptions {
	/// Rejects zero/unbounded capacities and lease settings that cannot renew safely.
	fn validate(&self) -> Result<(), QueueError> {
		if !(1..=4096).contains(&self.concurrency)
			|| !(1..=256).contains(&self.blocking_concurrency)
			|| self.queues.is_empty()
			|| self.lease_duration.is_zero()
			|| self.heartbeat_interval.is_zero()
			|| self.heartbeat_interval.saturating_mul(2) >= self.lease_duration
			|| self.poll_interval.is_zero()
			|| self.drain_timeout.is_zero()
			|| self.cancellation_grace.is_zero()
			|| self.job_timeout.is_some_and(|timeout| timeout.is_zero())
		{
			return Err(QueueError::Definition(
				"invalid concurrency, lease, heartbeat or shutdown options".into(),
			));
		}
		let mut queues = HashSet::new();
		for queue in &self.queues {
			validate_queue_name(queue)?;
			if !queues.insert(queue) {
				return Err(QueueError::Definition("duplicate worker queue".into()));
			}
		}
		for duration in [
			self.lease_duration,
			self.heartbeat_interval,
			self.poll_interval,
			self.drain_timeout,
			self.cancellation_grace,
		] {
			duration_ms(duration)?;
		}
		if let Some(timeout) = self.job_timeout {
			duration_ms(timeout)?;
		}
		Ok(())
	}
}

/// Separately bounded lane for closures that would otherwise block Tokio threads.
///
/// A started native closure cannot be forcibly cancelled. It retains both its
/// semaphore slot and runtime permit until it finishes, even if its async caller
/// is dropped. The worker waits for this lane before returning; callers must use
/// bounded operations and check their cooperative cancellation signal in long CPU
/// loops. No job process or extra database pool is created.
#[derive(Clone)]
pub struct BlockingLane {
	slots: Arc<Semaphore>,
	capacity: u32,
	runtime: Arc<RuntimeSession>,
	activity: Arc<BlockingActivity>,
}

/// Tracks native closures belonging to one handler independently of other jobs.
#[derive(Default)]
struct BlockingActivity {
	running: AtomicUsize,
	changed: Notify,
}

/// Releases a native-work activity count even when a closure panics.
struct BlockingActivityGuard(Arc<BlockingActivity>);

impl Drop for BlockingActivityGuard {
	/// Signals that one started closure can no longer perform application work.
	fn drop(&mut self) {
		self.0.running.fetch_sub(1, Ordering::AcqRel);
		self.0.changed.notify_waiters();
	}
}

impl BlockingLane {
	/// Creates a bounded blocking lane shared by all jobs in one worker.
	fn new(runtime: Arc<RuntimeSession>, capacity: usize) -> Self {
		Self {
			slots: Arc::new(Semaphore::new(capacity)),
			capacity: capacity as u32,
			runtime,
			activity: Arc::new(BlockingActivity::default()),
		}
	}

	/// Shares worker-wide capacity while tracking only one handler's native closures.
	fn for_job(&self) -> Self {
		Self {
			slots: Arc::clone(&self.slots),
			capacity: self.capacity,
			runtime: Arc::clone(&self.runtime),
			activity: Arc::new(BlockingActivity::default()),
		}
	}

	/// Runs one synchronous operation outside async runtime threads with owned cleanup.
	pub async fn run<F, T>(&self, operation: F) -> Result<T, QueueError>
	where
		F: FnOnce() -> T + Send + 'static,
		T: Send + 'static,
	{
		let runtime_permit = self
			.runtime
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let slot = Arc::clone(&self.slots)
			.acquire_owned()
			.await
			.map_err(|_| QueueError::Runtime("blocking lane closed".into()))?;
		self.activity.running.fetch_add(1, Ordering::AcqRel);
		let activity = BlockingActivityGuard(Arc::clone(&self.activity));
		tokio::task::spawn_blocking(move || {
			let _activity = activity;
			let _slot = slot;
			let _runtime_permit = runtime_permit;
			operation()
		})
		.await
		.map_err(|_| QueueError::Runtime("blocking operation panicked".into()))
	}

	/// Waits for all started native closures rather than detaching uninterruptible work.
	async fn drain(&self) {
		let _all = self.slots.acquire_many(self.capacity).await;
	}

	/// Waits for this job's native closures, closing the notification registration race.
	async fn wait_idle(&self) {
		loop {
			let changed = self.activity.changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			if self.activity.running.load(Ordering::Acquire) == 0 {
				return;
			}
			changed.await;
		}
	}
}

/// Observable completion category for one claimed attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessStatus {
	/// Durable success committed under the attempt's lease.
	Succeeded,
	/// An ordinary retry consumed an attempt and was delayed.
	Retried,
	/// Application deferral restored the consumed attempt.
	Deferred,
	/// A permanent or exhausted failure was recorded.
	Failed,
	/// Cooperative shutdown returned the job without consuming a try.
	Cancelled,
	/// Ownership could not be proven; no outcome was committed.
	LeaseLost,
	/// An async handler exceeded shutdown grace; its consumed attempt was safely released or failed.
	Aborted,
}

/// Internal execution result separating forced future destruction from domain cancellation.
enum HandlerResult {
	Outcome(JobOutcome),
	LostLease,
	Aborted,
}

/// Result of one processing attempt, distinct from enqueue acceptance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessResult {
	/// Stable durable job identifier.
	pub job_id: String,
	/// Fenced outcome observed by this worker.
	pub status: ProcessStatus,
}

/// Summary of one worker lifetime, including forced asynchronous handler cancellation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WorkerReport {
	/// Total claimed deliveries during this run.
	pub claimed: u64,
	/// Successful outcomes committed by their owning attempts.
	pub succeeded: u64,
	/// Ordinary retries scheduled.
	pub retried: u64,
	/// Application deferrals scheduled without consuming tries.
	pub deferred: u64,
	/// Terminal failures recorded.
	pub failed: u64,
	/// Cooperatively cancelled attempts returned to pending.
	pub cancelled: u64,
	/// Attempts whose ownership expired or was replaced.
	pub lease_lost: u64,
	/// Async attempts interrupted before the worker could confirm their final outcome.
	pub aborted: u64,
}

impl WorkerReport {
	/// Adds an already-fenced attempt result to the process summary.
	fn observe(&mut self, result: ProcessResult) {
		match result.status {
			ProcessStatus::Succeeded => self.succeeded += 1,
			ProcessStatus::Retried => self.retried += 1,
			ProcessStatus::Deferred => self.deferred += 1,
			ProcessStatus::Failed => self.failed += 1,
			ProcessStatus::Cancelled => self.cancelled += 1,
			ProcessStatus::LeaseLost => self.lease_lost += 1,
			ProcessStatus::Aborted => self.aborted += 1,
		}
	}
}

/// A bounded async worker for the same compiled application used by web requests.
///
/// Free capacity is refilled as each job settles, without waiting for a whole
/// batch. Handler futures remain supervised in one task each and are not detached.
/// Multiple worker instances/pools/machines compete through atomic DB claims.
#[derive(Clone)]
pub struct Worker {
	queue: Queue,
	app: Arc<App>,
	handlers: Arc<HandlerRegistry>,
	options: WorkerOptions,
	blocking: BlockingLane,
	before_handler: Option<ClaimHook>,
	selection: Option<WorkerPool>,
	observer: Option<AttemptObserver>,
	tick_observer: Option<TickObserver>,
	max_jobs_per_tick: usize,
	name: Option<String>,
	push_wakeups: bool,
}

impl Worker {
	/// Validates an exact executable handler set for the runtime's installed jobs.
	pub fn new(
		queue: Queue,
		app: Arc<App>,
		handlers: HandlerRegistry,
		options: WorkerOptions,
	) -> Result<Self, QueueError> {
		options.validate()?;
		if handlers.handlers.len() != queue.declarations().len()
			|| queue.declarations().values().any(|job| {
				!handlers
					.handlers
					.contains_key(&(job.name.clone(), job.payload_version))
			}) {
			return Err(QueueError::Definition(
				"worker handlers must exactly match installed job names and payload versions"
					.into(),
			));
		}
		let blocking = BlockingLane::new(Arc::clone(queue.runtime()), options.blocking_concurrency);
		Ok(Self {
			queue,
			app,
			handlers: Arc::new(handlers),
			options,
			blocking,
			before_handler: None,
			selection: None,
			observer: None,
			tick_observer: None,
			max_jobs_per_tick: process_tick_limit(),
			name: None,
			push_wakeups: false,
		})
	}

	/// Applies console admission with exact exclusions or dynamic wildcard discovery.
	/// Existing workers created with `WorkerOptions` keep their original queue ordering.
	pub fn with_pool(mut self, mut pool: WorkerPool) -> Result<Self, QueueError> {
		for name in &pool.exclude {
			validate_queue_name(name)?;
		}
		if !pool.all {
			let queues = pool
				.queues
				.get_or_insert_with(|| self.options.queues.clone());
			for name in queues.iter() {
				validate_queue_name(name)?;
			}
			self.options.queues = queues.iter().filter(|name| !pool.exclude.contains(name)).cloned().collect();
		}
		if pool.concurrency > 0 {
			self.options.concurrency = pool.concurrency;
		}
		if pool.max_jobs_per_tick > 0 {
			self.max_jobs_per_tick = pool.max_jobs_per_tick;
		}
		if let Some(interval) = pool.interval {
			self.options.poll_interval = interval;
		}
		self.options.validate()?;
		self.selection = Some(pool);
		Ok(self)
	}

	/// Labels this pool in durable worker observations without changing its unique identity.
	pub fn with_name(mut self, name: impl Into<String>) -> Self {
		self.name = Some(name.into());
		self
	}

	/// Bounds each slot's consecutive deliveries before its next backend wait.
	/// Zero restores the process default.
	pub fn with_max_jobs_per_tick(mut self, count: usize) -> Self {
		self.max_jobs_per_tick = if count == 0 { process_tick_limit() } else { count };
		self
	}

	/// Observes a full batch before the slot waits for work again.
	pub fn with_tick_observer(mut self, observer: impl Fn(usize) + Send + Sync + 'static) -> Self {
		self.tick_observer = Some(Arc::new(observer));
		self
	}

	/// Uses committed notifications and stored deadlines when the host connects all producers.
	/// Hosts whose producers cannot signal can retain the interval-based idle recheck.
	pub fn with_push_wakeups(mut self) -> Self {
		self.push_wakeups = true;
		self
	}

	/// Observes an attempt after the worker confirms its fenced outcome.
	pub fn with_attempt_observer(
		mut self,
		observer: impl Fn(&JobRecord, ProcessStatus) + Send + Sync + 'static,
	) -> Self {
		self.observer = Some(Arc::new(observer));
		self
	}

	/// Prepares a claimed delivery in the handler's supervised, lease-renewed scope.
	/// A failed preparation defers the job without using an application attempt.
	pub fn with_claim_hook<F, Fut>(mut self, prepare: F) -> Self
	where
		F: Fn(JobRecord) -> Fut + Send + Sync + 'static,
		Fut: std::future::Future<Output = Result<(), QueueError>> + Send + 'static,
	{
		self.before_handler = Some(Arc::new(move |job| Box::pin(prepare(job))));
		self
	}

	/// Processes at most one currently available delivery with the full lease/outcome path.
	pub async fn run_once(&self) -> Result<Option<ProcessResult>, QueueError> {
		self.run_once_with_stop(&Cancellation::new()).await
	}

	/// Checks for one delivery unless shutdown has already stopped admission.
	pub async fn run_once_with_stop(
		&self,
		stop: &Cancellation,
	) -> Result<Option<ProcessResult>, QueueError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let Some(delivery) = self.claim(stop, None).await? else {
			return Ok(None);
		};
		let result = self
			.process(delivery, Cancellation::new(), Cancellation::new())
			.await;
		self.blocking.drain().await;
		result.map(Some)
	}

	/// Consumes jobs until stopped, then drains, cooperatively cancels and joins all work.
	///
	/// Async cancellation is bounded. Already-running native blocking closures
	/// must finish before this method can return; Rust cannot forcibly stop them.
	/// Forced async cancellation retains supervision of any started native closures.
	/// An already-started database claim is awaited before shutdown can drain it.
	/// Connection failures pause admission and retry through the same pool and lease fences.
	pub async fn run(&self, stop: Cancellation) -> Result<WorkerReport, QueueError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let mut presence = super::presence::Presence::new(&self.options, self.selection.as_ref(), self.name.as_deref());
		let mut report = WorkerReport::default();
		presence.heartbeat(&self.queue, &report, false, false).await;
		let stagger = self
			.selection
			.as_ref()
			.filter(|pool| pool.stagger)
			.map(|_| self.options.poll_interval);
		let mut slots = WorkerSlots::new(self.options.concurrency, stagger, self.max_jobs_per_tick, self.options.poll_interval);
		let mut observation = tokio::time::interval_at(
			Instant::now() + self.options.heartbeat_interval,
			self.options.heartbeat_interval,
		);
		observation.set_missed_tick_behavior(MissedTickBehavior::Delay);
		let mut tasks = JoinSet::new();
		let cancellation = Cancellation::new();
		let force_stop = Cancellation::new();
		let mut error = None;
		let mut stopping = false;
		let mut deadline = None;
		let mut last_queue = None;
		let mut wake = self.queue.runtime().queue_wakeups().subscribe();
		let mut check_at = Some(Instant::now());
		let mut reconnect = ConnectionRetry::default();
		loop {
			if stop.is_cancelled() && !stopping {
				stopping = true;
				deadline = Some(Instant::now() + self.options.drain_timeout);
				presence.heartbeat(&self.queue, &report, true, false).await;
			}
			let now = Instant::now();
			let (available, _) = slots.next(now);
			if !stopping && available.is_some() && check_at.is_some_and(|due| due <= now) {
				wake.borrow_and_update();
				// A successful claim leaves a due check for the next staggered or cooling slot.
				// Only an empty queue or connection failure establishes a new check deadline.
				while let Some(slot) = slots.next(Instant::now()).0 {
					if stop.is_cancelled() {
						stopping = true;
						deadline = Some(Instant::now() + self.options.drain_timeout);
						break;
					}
					// Dropping a query future does not prove MariaDB stopped executing
					// it. Observe an in-flight claim before ending runtime admission.
					let claim = match self.claim(&stop, last_queue.as_deref()).await {
						Ok(None) => self.next_check().await.map(|next| (None, next)),
						result => result.map(|delivery| (delivery, None)),
					};
					match claim {
						Ok((Some(delivery), _)) => {
							reconnect.restored("queue");
							if self.selection.is_some() {
								last_queue = Some(delivery.record.queue.clone());
							}
							report.claimed += 1;
							let active = presence.track(&delivery);
							let worker = self.clone();
							let cancellation = cancellation.clone();
							let force_stop = force_stop.clone();
							let task = tasks.spawn(async move {
								let _active = active;
								worker.process(delivery, cancellation, force_stop).await
							});
							slots.admit(slot, task.id());
						}
						Ok((None, next)) => {
							reconnect.restored("queue");
							slots.reset_idle(Instant::now());
							check_at = next;
							break;
						}
						Err(failure) if failure.connection_unavailable() => {
							check_at = Some(reconnect.failed("queue"));
							break;
						}
						Err(failure) => {
							error = Some(failure);
							stopping = true;
							deadline = Some(Instant::now() + self.options.drain_timeout);
							break;
						}
					}
				}
			}
			if stopping && tasks.is_empty() {
				break;
			}
			let (available, next_slot) = slots.next(Instant::now());
			let wait_until = if stopping {
				deadline
			} else if available.is_some() {
				check_at
			} else {
				check_at.zip(next_slot).map(|(due, slot)| due.max(slot))
			};
			tokio::select! {
				biased;
				_ = observation.tick() => {
					presence.heartbeat(&self.queue, &report, stopping, false).await;
				}
				result = tasks.join_next_with_id(), if !tasks.is_empty() => {
					if !reconnect.active() {
						check_at = Some(Instant::now());
					}
					if let Some(result) = &result {
						let task = match result { Ok((task, _)) => *task, Err(error) => error.id() };
						if slots.finish(task, Instant::now()) && !stopping {
							self.observe_tick();
						}
					}
					match result {
						Some(Ok((_, Ok(result)))) => {
							report.observe(result);
							presence.finished();
						}
						Some(Ok((_, Err(failure)))) if failure.connection_unavailable() => {
							// A failed settlement can have an unknown outcome. Its stored lease
							// controls recovery, so this worker starts no replacement attempt.
							report.aborted += 1;
							if !stopping {
								check_at = Some(reconnect.failed("queue"));
							}
						}
						Some(Ok((_, Err(failure)))) => {
							error.get_or_insert(failure);
							if !stopping { stopping = true; deadline = Some(Instant::now() + self.options.drain_timeout); }
						}
						Some(Err(_)) => { report.aborted += 1; }
						None => {}
					}
				}
				_ = stop.cancelled(), if !stopping => {
					stopping = true;
					deadline = Some(Instant::now() + self.options.drain_timeout);
					presence.heartbeat(&self.queue, &report, true, false).await;
				}
				_ = wake.changed(), if !stopping && !reconnect.active() => {
					check_at = Some(Instant::now());
				}
				_ = tokio::time::sleep_until(wait_until.unwrap_or_else(Instant::now)), if wait_until.is_some() => {
					if stopping {
						if cancellation.is_cancelled() {
							force_stop.cancel();
							deadline = None;
						} else {
							cancellation.cancel();
							deadline = Some(Instant::now() + self.options.cancellation_grace);
						}
					}
				}
			}
		}
		self.blocking.drain().await;
		presence.heartbeat(&self.queue, &report, true, true).await;
		match error {
			Some(error) => Err(error),
			None => Ok(report),
		}
	}

	/// Reports capacity diagnostics without allowing a console callback to interrupt the pool.
	fn observe_tick(&self) {
		if let Some(observer) = &self.tick_observer {
			let _ = std::panic::catch_unwind(AssertUnwindSafe(|| observer(self.max_jobs_per_tick)));
		}
	}

	/// Starts the legacy idle delay or measures the event-driven pool's next stored deadline.
	async fn next_check(&self) -> Result<Option<Instant>, QueueError> {
		if !self.push_wakeups {
			return Ok(Some(Instant::now() + self.options.poll_interval));
		}
		let queues = self.selection.as_ref().filter(|pool| pool.all).map_or(
			ClaimQueues::Oldest(&self.options.queues),
			|pool| ClaimQueues::All {
				exclude: &pool.exclude,
				after: None,
			},
		);
		let delay = self.queue.next_attempt_delay(queues).await?;
		Ok(delay.map(|delay| {
			// Allow another claimant to finish if an already-due row remained after our claim.
			Instant::now()
				+ if delay.is_zero() {
					self.options.poll_interval
				} else {
					delay
				}
		}))
	}

	/// Reuses the database fences and rotates the console's selected queues after each admission.
	async fn claim(
		&self,
		stop: &Cancellation,
		last_queue: Option<&str>,
	) -> Result<Option<ClaimedJob>, QueueError> {
		if stop.is_cancelled() {
			return Ok(None);
		}
		let Some(selection) = &self.selection else {
			return self
				.queue
				.claim(&self.options.queues, self.options.lease_duration)
				.await;
		};
		if selection.all {
			return self
				.queue
				.claim_selected(
					ClaimQueues::All {
						exclude: &selection.exclude,
						after: last_queue,
					},
					self.options.lease_duration,
				)
				.await;
		}
		let mut ordered = self.options.queues.clone();
		if let Some(previous) =
			last_queue.and_then(|name| ordered.iter().position(|queue| queue == name))
		{
			let start = (previous + 1) % ordered.len();
			ordered.rotate_left(start);
		}
		self.queue
			.claim_selected(ClaimQueues::Ordered(&ordered), self.options.lease_duration)
			.await
	}

	/// Executes one leased handler and commits only an outcome owned by its fencing token.
	async fn process(
		&self,
		delivery: ClaimedJob,
		cancellation: Cancellation,
		force_stop: Cancellation,
	) -> Result<ProcessResult, QueueError> {
		// The task retains admission if its supervisor is cancelled before Tokio
		// has finished dropping every aborted handler future.
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let recorded = if delivery.record.run_id.is_some() {
			match self.queue.begin_job_run_execution(&delivery).await {
				Ok(run) => Some(run),
				Err(QueueError::JobRunLeaseLost) => return Ok(self.observed(delivery.record, ProcessStatus::LeaseLost)),
				Err(QueueError::JobRunNotFound) => {
					let changed = self.queue.transition_owned(&delivery, "failed", Duration::ZERO, false, Some("saved job run is unavailable"), None).await?;
					let status = if changed { ProcessStatus::Failed } else { ProcessStatus::LeaseLost };
					return Ok(self.observed(delivery.record, status));
				}
				Err(error) => return Err(error),
			}
		} else {
			None
		};
		let handler = self
			.handlers
			.handlers
			.get(&(delivery.record.job.clone(), delivery.record.payload_version));
		let exhausted = delivery.record.fail_on_expired_final_attempt
			&& delivery.record.attempts > delivery.record.max_attempts;
		let execute = handler.and_then(|handler| {
			if exhausted {
				if recorded.is_some() { None } else { handler.recover_exhausted.clone() }
			} else {
				Some(Arc::clone(&handler.execute))
			}
		});
		let recovering = exhausted && execute.is_some();
		let handled = match execute {
			Some(handler) => {
				self.execute_handler(&delivery, handler, cancellation, force_stop, recorded.clone())
					.await?
			}
			None if exhausted => {
				HandlerResult::Outcome(JobOutcome::Fail(EXPIRED_FINAL_ATTEMPT.into()))
			}
			None => HandlerResult::Outcome(JobOutcome::Fail(
				"job name or payload version is incompatible with this application".into(),
			)),
		};
		let (outcome, aborted) = match handled {
			HandlerResult::Outcome(outcome) => (outcome, false),
			HandlerResult::Aborted => (
				JobOutcome::Retry("async handler cancelled after shutdown grace".into()),
				true,
			),
			HandlerResult::LostLease => {
				return Ok(self.observed(delivery.record, ProcessStatus::LeaseLost))
			}
		};
		let outcome = if recovering {
			match outcome {
				JobOutcome::Success => JobOutcome::Fail(EXPIRED_FINAL_ATTEMPT.into()),
				JobOutcome::Retry(reason) | JobOutcome::Fail(reason) => JobOutcome::Defer {
					delay: delivery.retry_delay.max(Duration::from_millis(100)),
					reason,
				},
				outcome => outcome,
			}
		} else {
			outcome
		};
		let mut retry_available_at = None;
		let (status, delay, defer, reason, result) = match outcome {
			JobOutcome::Success => (
				"succeeded",
				Duration::ZERO,
				false,
				None,
				ProcessStatus::Succeeded,
			),
			JobOutcome::Retry(reason) => {
				let retry = tokio::time::timeout(
					self.options.heartbeat_interval,
					delivery.plan_retry(self.queue.database().pool()),
				).await.map_err(|_| QueueError::Runtime("retry scheduling timed out; lease recovery is required".into()))??;
				match retry {
					Some(retry) => {
						retry_available_at = retry.available_at_ms;
						("pending", retry.delay, false, Some(reason), ProcessStatus::Retried)
					}
					None => ("failed", Duration::ZERO, false, Some(reason), ProcessStatus::Failed),
				}
			}
			JobOutcome::Fail(reason) => (
				"failed",
				Duration::ZERO,
				false,
				Some(reason),
				ProcessStatus::Failed,
			),
			JobOutcome::Defer { delay, reason } => {
				if duration_ms(delay).is_err() {
					(
						"failed",
						Duration::ZERO,
						false,
						Some("invalid job deferral duration".into()),
						ProcessStatus::Failed,
					)
				} else {
					(
						"pending",
						delay,
						true,
						Some(reason),
						ProcessStatus::Deferred,
					)
				}
			}
			JobOutcome::Cancelled => (
				"pending",
				Duration::ZERO,
				true,
				Some("worker cancellation".into()),
				ProcessStatus::Cancelled,
			),
		};
		let committed = tokio::time::timeout(self.options.heartbeat_interval, async {
			if let Some(run) = &recorded {
				self.queue.transition_recorded(&delivery, run, DeliveryTransition {
					status, delay, defer, reason: reason.as_deref(), available_at_ms: retry_available_at,
				}).await
			} else {
				self.queue.transition_owned(&delivery, status, delay, defer, reason.as_deref(), retry_available_at)
					.await.map(|changed| changed.then_some(false))
			}
		})
		.await
		.map_err(|_| {
			QueueError::Runtime(
				"delivery outcome persistence timed out; lease recovery is required".into(),
			)
		})??;
		let status = match committed {
			Some(true) => ProcessStatus::Succeeded,
			Some(false) if aborted => ProcessStatus::Aborted,
			Some(false) => result,
			None => ProcessStatus::LeaseLost,
		};
		Ok(self.observed(delivery.record, status))
	}

	/// Reports after settlement without letting a console observer interrupt worker supervision.
	fn observed(&self, record: JobRecord, status: ProcessStatus) -> ProcessResult {
		if let Some(observer) = &self.observer {
			let _ = std::panic::catch_unwind(AssertUnwindSafe(|| observer(&record, status)));
		}
		ProcessResult {
			job_id: record.id,
			status,
		}
	}

	/// Polls one isolated handler concurrently with its renewal and cancellation deadlines.
	async fn execute_handler(
		&self,
		delivery: &ClaimedJob,
		handler: JobHandler,
		stop: Cancellation,
		force_stop: Cancellation,
		recorded: Option<JobRunExecution>,
	) -> Result<HandlerResult, QueueError> {
		let cancellation = Cancellation::new();
		let blocking = self.blocking.for_job();
		let context = JobContext {
			app: Arc::clone(&self.app),
			delivery: delivery.clone(),
			cancellation: cancellation.clone(),
			blocking: blocking.clone(),
		};
		let before_handler = self.before_handler.clone();
		let preparation_retry = delivery.retry_delay.max(Duration::from_secs(1));
		let mut execution = Box::pin(
			AssertUnwindSafe(self.app.request_context().run(async move {
				if let Some(prepare) = before_handler {
					if let Err(error) = prepare(context.delivery.record.clone()).await {
						return JobOutcome::Defer {
							delay: preparation_retry,
							reason: error.to_string(),
						};
					}
				}
				if let Some(run) = recorded {
					match run.assert_active().await {
						Ok(()) => run.scope(handler(context)).await,
						Err(QueueError::JobRunCancelled) => JobOutcome::Success,
						Err(error) => JobOutcome::Retry(error.to_string()),
					}
				} else {
					handler(context).await
				}
			}))
			.catch_unwind(),
		);
		let mut heartbeat = tokio::time::interval(self.options.heartbeat_interval);
		heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
		heartbeat.tick().await;
		// Renewal must remain a polled sibling of the handler. Awaiting SQL inside
		// a selected tick branch can suspend the very handler that owns the row
		// or pooled connection required by that renewal.
		let mut renewal = Box::pin(async {
			loop {
				heartbeat.tick().await;
				if !matches!(
					tokio::time::timeout(
						self.options.heartbeat_interval,
						self.queue
							.renew_owned(delivery, self.options.lease_duration),
					)
					.await,
					Ok(Ok(true))
				) {
					return;
				}
			}
		});
		let deadline = self
			.options
			.job_timeout
			.map(|duration| Instant::now() + duration);
		let mut cancelling = false;
		loop {
			tokio::select! {
				biased;
				result = &mut execution => {
					drop(execution);
					drop(renewal);
					if !self.wait_native_work(delivery, &blocking).await { return Ok(HandlerResult::LostLease); }
					return Ok(HandlerResult::Outcome(match result { Ok(outcome) => outcome, Err(_) => JobOutcome::Fail("job handler panicked".into()) }));
				}
				_ = force_stop.cancelled() => {
					cancellation.cancel();
					drop(execution);
					drop(renewal);
					if !self.wait_native_work(delivery, &blocking).await { return Ok(HandlerResult::LostLease); }
					return Ok(HandlerResult::Aborted);
				}
				_ = stop.cancelled(), if !cancelling => {
					cancelling = true;
					cancellation.cancel();
				}
				_ = &mut renewal => {
					cancellation.cancel();
					return Ok(HandlerResult::LostLease);
				}
				_ = async { if let Some(deadline) = deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } } => {
					cancellation.cancel();
					drop(execution);
					drop(renewal);
					// Native closures cannot be killed. Keep this lease until their
					// side effects stop rather than knowingly requeue overlapping work.
					if !self.wait_native_work(delivery, &blocking).await {
						return Ok(HandlerResult::LostLease);
					}
					return Ok(HandlerResult::Outcome(JobOutcome::Retry("job execution deadline exceeded".into())));
				}
			}
		}
	}

	/// Renews a finishing handler's lease until its already-started native work finishes.
	async fn wait_native_work(&self, delivery: &ClaimedJob, blocking: &BlockingLane) -> bool {
		let idle = blocking.wait_idle();
		tokio::pin!(idle);
		let mut heartbeat = tokio::time::interval(self.options.heartbeat_interval);
		heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
		let renewal = async {
			loop {
				heartbeat.tick().await;
				if !matches!(
					tokio::time::timeout(
						self.options.heartbeat_interval,
						self.queue
							.renew_owned(delivery, self.options.lease_duration)
					)
					.await,
					Ok(Ok(true))
				) {
					return;
				}
			}
		};
		tokio::pin!(renewal);
		tokio::select! {
			biased;
			_ = &mut idle => true,
			_ = &mut renewal => false,
		}
	}
}
