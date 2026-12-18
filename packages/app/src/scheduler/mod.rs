//! Durable UTC interval scheduling over the application's shared queue.
//!
//! A scheduler records occurrences and dispatches accepted jobs. It never runs
//! the job handler itself. Retained idempotency keys bridge interruption between
//! queue acceptance and occurrence acknowledgement without duplicate dispatch.

mod store;
mod calendar;
mod local_time;
mod queued;
mod operations;
mod commands;
pub use calendar::DailySchedule;
pub use local_time::{calendar_date_in_timezone, resolve_local_datetime, TimeDisambiguation};
pub use commands::{create_scheduler_commands, create_scheduler_commands_for, create_scheduler_commands_with_source, ScheduleCommandSource};
pub use queued::QueuedScheduler;
pub use operations::{ScheduledDefinition, ScheduledRun};
pub(crate) use calendar::schedule_timing;
pub(crate) use operations::{DELAYED_RECEIPT, UNSTARTED_JOB, STATUS as QUEUE_OCCURRENCE_STATUS, validate_history};

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::apps::{AppManagementError, AppPath, RegisteredSchedule, RuntimeSession};
use crate::db::connectivity::{connection_unavailable, ConnectionRetry};
use crate::db::Database;
use crate::queue::{Cancellation, DispatchRequest, Queue, QueueError};

/// Scheduler declaration, persistence or dispatch failure.
#[derive(Debug)]
pub enum SchedulerError {
	/// A schedule has invalid input or disagrees with its active app's public declaration.
	Definition(String),
	/// Persisted coverage belongs to a different immutable schedule configuration.
	DefinitionChanged(String),
	/// Persisted occurrence identity or state is inconsistent and needs inspection.
	History(String),
	/// A requested UTC time is invalid or exceeds supported arithmetic bounds.
	InvalidTime,
	/// Runtime admission has closed or maintenance could not be acquired.
	Runtime(AppManagementError),
	/// MariaDB rejected an operation; diagnostic details remain server-side.
	Database(sqlx::Error),
	/// A durable queue dispatch was rejected and the occurrence remains pending.
	Dispatch(QueueError),
}

impl SchedulerError {
	/// Identifies connection loss during occurrence reconciliation or queue acceptance.
	fn connection_unavailable(&self) -> bool {
		match self {
			Self::Database(error) => connection_unavailable(error),
			Self::Dispatch(error) => error.connection_unavailable(),
			_ => false,
		}
	}
}

impl std::fmt::Display for SchedulerError {
	/// Describes scheduler failures without printing payloads or database credentials.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Definition(message) => write!(formatter, "invalid schedule: {message}"),
			Self::DefinitionChanged(name) => {
				write!(formatter, "schedule configuration changed: {name}")
			}
			Self::History(name) => write!(formatter, "invalid schedule history: {name}"),
			Self::InvalidTime => formatter.write_str("invalid scheduler UTC time"),
			Self::Runtime(_) => formatter.write_str("scheduler runtime admission failed"),
			Self::Database(_) => formatter.write_str("scheduler database operation failed"),
			Self::Dispatch(_) => formatter.write_str("scheduled queue dispatch failed"),
		}
	}
}

impl std::error::Error for SchedulerError {
	/// Preserves underlying failures for trusted diagnostics without exposing page data.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Runtime(error) => Some(error),
			Self::Database(error) => Some(error),
			Self::Dispatch(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for SchedulerError {
	/// Converts a database failure while retaining it for private diagnostics.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

impl From<AppManagementError> for SchedulerError {
	/// Converts runtime admission and infrastructure-maintenance failures.
	fn from(error: AppManagementError) -> Self {
		Self::Runtime(error)
	}
}

impl From<QueueError> for SchedulerError {
	/// Preserves a rejected queue acceptance without marking its occurrence enqueued.
	fn from(error: QueueError) -> Self {
		Self::Dispatch(error)
	}
}

/// App-owned payload and queue policy for one declared recurring schedule.
#[derive(Clone, Debug)]
pub struct ScheduleBinding {
	/// Fully qualified schedule identity, such as `crm.reports.hourly`.
	pub schedule: String,
	/// JSON data supplied to every occurrence of this immutable configuration.
	pub data: Value,
	/// Named queue selected for this work, shared with compatible workers.
	pub queue: String,
	/// Maximum ordinary attempts recorded in the durable queue envelope.
	pub max_attempts: u32,
	/// Delay applied by the queue after an ordinary retryable failure.
	pub retry_delay: Duration,
}

impl ScheduleBinding {
	/// Binds an active schedule to JSON payload and the default durable queue policy.
	pub fn new(schedule: impl Into<String>, data: Value) -> Self {
		Self {
			schedule: schedule.into(),
			data,
			queue: "default".into(),
			max_attempts: 3,
			retry_delay: Duration::from_secs(1),
		}
	}
}

/// Bounded scheduler work and process-loop polling configuration.
#[derive(Clone, Debug)]
pub struct SchedulerOptions {
	/// Maximum occurrences considered per tick across all configured schedules.
	pub max_occurrences_per_tick: usize,
	/// Delay between process-loop ticks, including bounded backlog catch-up.
	pub poll_interval: Duration,
}

impl Default for SchedulerOptions {
	/// Selects a bounded batch and a one-second timer without spawning a process.
	fn default() -> Self {
		Self {
			max_occurrences_per_tick: 100,
			poll_interval: Duration::from_secs(1),
		}
	}
}

/// Observable work acknowledged during one tick, independent of job completion.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TickReport {
	/// Occurrences confirmed enqueued, including a recovered earlier acceptance.
	pub enqueued: usize,
	/// Whether bounded work left at least one due occurrence for another tick.
	pub has_backlog: bool,
}

/// One durable occurrence's public inspection record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleOccurrence {
	/// Stable durable occurrence identity.
	pub id: String,
	/// App owning this occurrence and its job payload.
	pub owner: AppPath,
	/// Fully qualified schedule identity.
	pub schedule: String,
	/// Absolute due instant in whole Unix UTC seconds.
	pub due_at: i64,
	/// Whether dispatch still needs reconciliation or has been acknowledged.
	pub status: OccurrenceStatus,
	/// Stable accepted queue ID, present after acknowledgement.
	pub job_id: Option<String>,
}

/// Durable lifecycle of dispatch, rather than the execution status of its job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OccurrenceStatus {
	/// Intent is durable but queue acceptance has not been acknowledged here.
	Pending,
	/// The queue accepted a stable job ID; execution may still be outstanding.
	Enqueued,
}

/// Validated runtime schedule and its immutable ownership and payload identity.
struct BoundSchedule {
	declaration: RegisteredSchedule,
	binding: ScheduleBinding,
	identity: String,
	fingerprint: String,
	interval: i64,
}

impl BoundSchedule {
	/// Isolates a manual run from the aligned slots already used by catch-up releases.
	fn manual_identity(&self) -> String {
		let mut digest = Sha256::new();
		digest.update(b"db3-schedule-manual-v1\0");
		digest.update(self.identity.as_bytes());
		format!("{:x}", digest.finalize())
	}

	/// Computes a recurrence strictly after the durable UTC coverage checkpoint.
	fn next_due(&self,checkpoint:i64)->Option<i64> {
		match &self.declaration.daily {
			Some(daily)=>daily.next_after(checkpoint),
			None=>next_due(checkpoint,self.interval),
		}
	}
	/// Creates the exact queue request used on every replay of an occurrence.
	fn request(&self, due_at: i64) -> DispatchRequest {
		let mut request = DispatchRequest::new(
			self.declaration.owner.clone(),
			self.declaration.job.clone(),
			self.declaration.payload_version,
			self.binding.data.clone(),
		);
		request.queue = self.binding.queue.clone();
		request.max_attempts = self.binding.max_attempts;
		request.retry_delay = self.binding.retry_delay;
		request.idempotency_key = Some(occurrence_key(&self.identity, due_at));
		request
	}
}

/// Durable interval scheduler sharing the same admitted host runtime as its queue.
///
/// Each schedule has its own monotonic checkpoint. Competing schedulers may
/// replay coverage concurrently; unique occurrences and retained queue keys
/// prevent duplicate accepted jobs before either advances that coverage.
pub struct Scheduler {
	runtime: Arc<RuntimeSession>,
	queue: Arc<Queue>,
	schedules: Vec<BoundSchedule>,
	options: SchedulerOptions,
	start_cursor: AtomicUsize,
}

impl Scheduler {
	/// Creates only framework scheduler metadata while all runtimes are stopped.
	pub async fn initialize(database: &Database) -> Result<(), SchedulerError> {
		store::initialize(database).await
	}

	/// Validates complete bindings against the installed app snapshot without touching SQL.
	pub fn new(
		runtime: Arc<RuntimeSession>,
		queue: Arc<Queue>,
		bindings: Vec<ScheduleBinding>,
		options: SchedulerOptions,
	) -> Result<Self, SchedulerError> {
		Self::with_bindings(runtime, queue, bindings, options, true)
	}

	/// Validates an explicit subset for hosts that assign distinct scheduling policies.
	pub fn for_bindings(
		runtime: Arc<RuntimeSession>,
		queue: Arc<Queue>,
		bindings: Vec<ScheduleBinding>,
		options: SchedulerOptions,
	) -> Result<Self, SchedulerError> {
		Self::with_bindings(runtime, queue, bindings, options, false)
	}

	/// Validates selected definitions before creating any queue work or writing SQL.
	fn with_bindings(
		runtime: Arc<RuntimeSession>,
		queue: Arc<Queue>,
		bindings: Vec<ScheduleBinding>,
		options: SchedulerOptions,
		require_complete: bool,
	) -> Result<Self, SchedulerError> {
		if !Arc::ptr_eq(&runtime, queue.runtime()) {
			return Err(SchedulerError::Definition(
				"queue must use the same runtime session".into(),
			));
		}
		if options.max_occurrences_per_tick == 0 || options.poll_interval.is_zero() {
			return Err(SchedulerError::Definition(
				"work budget and poll interval must be positive".into(),
			));
		}
		let declarations: BTreeMap<_, _> = runtime
			.active_apps()
			.schedules()
			.into_iter()
			.map(|schedule| (schedule.name.clone(), schedule))
			.collect();
		let mut names = HashSet::new();
		let mut schedules = Vec::new();
		for binding in bindings {
			let declaration = declarations
				.get(&binding.schedule)
				.ok_or_else(|| {
					SchedulerError::Definition(format!(
						"unknown active schedule {}",
						binding.schedule
					))
				})?
				.clone();
			if !names.insert(binding.schedule.clone())
				|| declaration.owner.as_str().len() > 255
				|| declaration.name.len() > 255
				|| (declaration.interval_seconds == 0) != declaration.daily.is_some()
				|| declaration.interval_seconds > i64::MAX as u64
				|| binding.queue.is_empty()
				|| binding.queue.len() > 64
				|| !binding
					.queue
					.bytes()
					.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
				|| binding.max_attempts == 0
			{
				return Err(SchedulerError::Definition(format!(
					"invalid binding {}",
					binding.schedule
				)));
			}
			let identity = schedule_identity(&declaration.owner, &declaration.name);
			let fingerprint = binding_fingerprint(&declaration, &binding);
			let interval = declaration.interval_seconds as i64;
			let bound = BoundSchedule {
				declaration,
				binding,
				identity,
				fingerprint,
				interval,
			};
			queue.validate_dispatch(&bound.request(0))?;
			schedules.push(bound);
		}
		if require_complete && names.len() != declarations.len() {
			return Err(SchedulerError::Definition(
				"every active schedule needs exactly one payload binding".into(),
			));
		}
		schedules.sort_by(|left, right| left.declaration.name.cmp(&right.declaration.name));
		Ok(Self {
			runtime,
			queue,
			schedules,
			options,
			start_cursor: AtomicUsize::new(0),
		})
	}

	/// Evaluates due intervals through an explicit UTC instant with bounded fair catch-up.
	///
	/// First use starts at the interval containing `now_seconds`, never the epoch.
	/// A checkpoint advances only after every due occurrence in its covered range
	/// has a durable queue acceptance. Errors leave coverage replayable.
	pub async fn tick_at(&self, now_seconds: i64) -> Result<TickReport, SchedulerError> {
		let _permit = self.runtime.enter()?;
		if now_seconds < 0 || (self.schedules.iter().any(|schedule|schedule.declaration.daily.is_some()) && chrono::DateTime::from_timestamp(now_seconds,0).is_none()) {
			return Err(SchedulerError::InvalidTime);
		}
		let mut checkpoints = Vec::with_capacity(self.schedules.len());
		for schedule in &self.schedules {
			checkpoints.push(
				store::load_checkpoint(self.runtime.database(), schedule, now_seconds).await?,
			);
		}
		let mut report = TickReport::default();
		if self.schedules.is_empty() {
			return Ok(report);
		}
		let start = self.start_cursor.fetch_add(1, Ordering::Relaxed) % self.schedules.len();
		loop {
			let mut progressed = false;
			for offset in 0..self.schedules.len() {
				let index = (start + offset) % self.schedules.len();
				let schedule = &self.schedules[index];
				let Some(due_at) = schedule.next_due(checkpoints[index]) else {
					continue;
				};
				if due_at > now_seconds {
					continue;
				}
				if report.enqueued == self.options.max_occurrences_per_tick {
					report.has_backlog = true;
					continue;
				}
				self.enqueue_occurrence(schedule, due_at).await?;
				store::advance_checkpoint(self.runtime.database(), schedule, due_at).await?;
				checkpoints[index] = due_at;
				report.enqueued += 1;
				progressed = true;
			}
			if report.enqueued == self.options.max_occurrences_per_tick || !progressed {
				break;
			}
		}
		for (schedule, checkpoint) in self.schedules.iter().zip(checkpoints) {
			if schedule.next_due(checkpoint).is_some_and(|due| due <= now_seconds) {
				report.has_backlog = true;
			} else {
				store::advance_checkpoint(self.runtime.database(), schedule, now_seconds).await?;
			}
		}
		Ok(report)
	}

	/// Reads a bounded page of retained occurrence history for one registered schedule.
	pub async fn occurrences(
		&self,
		name: &str,
		limit: u32,
	) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		let _permit = self.runtime.enter()?;
		let schedule = self
			.schedules
			.iter()
			.find(|schedule| schedule.declaration.name == name)
			.ok_or_else(|| SchedulerError::Definition("unknown schedule".into()))?;
		store::occurrences(self.runtime.database(), schedule, limit.min(1_000)).await
	}

	/// Runs cancellable ticks using database time without executing application jobs.
	///
	/// Cancellation stops new ticks and waits for the current bounded tick to settle.
	/// Abrupt process loss leaves pending occurrences for a replacement scheduler.
	/// Connection failures back off and resume from durable occurrence checkpoints.
	pub async fn run(&self, cancellation: Cancellation) -> Result<(), SchedulerError> {
		if self.schedules.is_empty() {
			cancellation.cancelled().await;
			return Ok(());
		}
		let mut reconnect = ConnectionRetry::default();
		while !cancellation.is_cancelled() {
			let started = tokio::time::Instant::now();
			let check_at = match self.tick_with_clock().await {
				Ok((now, report)) => {
					reconnect.restored("scheduler");
					tokio::time::Instant::now() + self.next_delay(now, &report, started.elapsed())
				}
				Err(error) if error.connection_unavailable() => reconnect.failed("scheduler"),
				Err(error) => return Err(error),
			};
			tokio::select! {
				biased;
				_ = cancellation.cancelled() => return Ok(()),
				_ = tokio::time::sleep_until(check_at) => {}
			}
		}
		Ok(())
	}

	/// Reads database time with sub-second precision before reconciling occurrences.
	async fn tick_with_clock(&self) -> Result<(i64, TickReport), SchedulerError> {
		let now: i64 = {
			let _permit = self.runtime.enter()?;
			sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(NOW(3))*1000 AS SIGNED)")
				.fetch_one(self.runtime.database().pool())
				.await?
		};
		Ok((now, self.tick_at(now / 1000).await?))
	}

	/// Keeps the existing next-due schedule and bounded catch-up cadence.
	fn next_delay(&self, now: i64, report: &TickReport, elapsed: Duration) -> Duration {
		if report.has_backlog {
			return self.options.poll_interval.min(Duration::from_millis(10));
		}
		self.schedules
			.iter()
			.filter_map(|schedule| schedule.next_due(now / 1000))
			.filter_map(|due| due.checked_mul(1000)?.checked_sub(now))
			.filter_map(|milliseconds| u64::try_from(milliseconds).ok())
			.map(Duration::from_millis)
			.min()
			.unwrap_or(self.options.poll_interval)
			.min(self.options.poll_interval)
			.saturating_sub(elapsed)
			.max(Duration::from_millis(1))
	}

	/// Evaluates a bounded tick using database time rather than a worker machine's clock.
	pub async fn tick(&self) -> Result<TickReport, SchedulerError> {
		let _permit = self.runtime.enter()?;
		let now: i64 = sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)")
			.fetch_one(self.runtime.database().pool())
			.await?;
		self.tick_at(now).await
	}

	/// Reconciles a durable occurrence with exactly one retained queue acceptance.
	async fn enqueue_occurrence(
		&self,
		schedule: &BoundSchedule,
		due_at: i64,
	) -> Result<(), SchedulerError> {
		if store::begin_occurrence(self.runtime.database(), schedule, due_at).await? {
			return Ok(());
		}
		let job_id = self.queue.dispatch(schedule.request(due_at)).await?;
		store::acknowledge_occurrence(self.runtime.database(), schedule, due_at, &job_id).await
	}
}

/// Computes the first aligned UTC occurrence strictly after a validated checkpoint.
fn next_due(checkpoint: i64, interval: i64) -> Option<i64> {
	if checkpoint < 0 {
		Some(0)
	} else {
		checkpoint
			.checked_div(interval)?
			.checked_add(1)?
			.checked_mul(interval)
	}
}

/// Derives a stable namespace key without flattening slash-separated app ownership.
fn schedule_identity(owner: &AppPath, name: &str) -> String {
	let mut digest = Sha256::new();
	digest.update(b"db3-schedule-identity-v1\0");
	hash_part(&mut digest, owner.as_str().as_bytes());
	hash_part(&mut digest, name.as_bytes());
	format!("{:x}", digest.finalize())
}

/// Commits occurrence history to every input that can change accepted work.
fn binding_fingerprint(schedule: &RegisteredSchedule, binding: &ScheduleBinding) -> String {
	let mut digest = Sha256::new();
	digest.update(b"db3-schedule-binding-v1\0");
	for part in [
		schedule.owner.as_str(),
		&schedule.name,
		&schedule.job,
		&binding.queue,
	] {
		hash_part(&mut digest, part.as_bytes());
	}
	digest.update(schedule.payload_version.to_be_bytes());
	digest.update(schedule.interval_seconds.to_be_bytes());
	if let Some(daily)=&schedule.daily {
		digest.update(b"daily-calendar-v1\0");
		let (time,timezone)=daily.definition();
		hash_part(&mut digest,time.as_bytes());
		hash_part(&mut digest,timezone.as_bytes());
	}
	digest.update(binding.max_attempts.to_be_bytes());
	digest.update(binding.retry_delay.as_nanos().to_be_bytes());
	hash_part(&mut digest, canonical_json(&binding.data).as_bytes());
	format!("{:x}", digest.finalize())
}

/// Produces order-independent JSON object encoding for durable identity checks.
fn canonical_json(value: &Value) -> String {
	match value {
		Value::Object(object) => {
			let ordered: BTreeMap<_, _> = object.iter().collect();
			let entries: Vec<_> = ordered
				.into_iter()
				.map(|(key, value)| {
					format!(
						"{}:{}",
						serde_json::to_string(key).expect("JSON object keys are serializable"),
						canonical_json(value)
					)
				})
				.collect();
			format!("{{{}}}", entries.join(","))
		}
		Value::Array(values) => format!(
			"[{}]",
			values
				.iter()
				.map(canonical_json)
				.collect::<Vec<_>>()
				.join(",")
		),
		_ => value.to_string(),
	}
}

/// Creates a durable enqueue key retained even after its scheduled job has completed.
fn occurrence_key(identity: &str, due_at: i64) -> String {
	let mut digest = Sha256::new();
	digest.update(b"db3-schedule-occurrence-v1\0");
	hash_part(&mut digest, identity.as_bytes());
	digest.update(due_at.to_be_bytes());
	format!("schedule:{:x}", digest.finalize())
}

/// Adds exact bytes with a fixed-width boundary to avoid concatenation ambiguity.
fn hash_part(digest: &mut Sha256, bytes: &[u8]) {
	digest.update((bytes.len() as u64).to_be_bytes());
	digest.update(bytes);
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
