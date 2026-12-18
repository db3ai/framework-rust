//! Recurring work scheduled through delayed delivery and the normal worker claim.

use sqlx::Row;

use super::{
	occurrence_key, store, BoundSchedule, OccurrenceStatus, ScheduleBinding, ScheduleOccurrence,
	Scheduler, SchedulerError, SchedulerOptions,
};
use crate::apps::RuntimeSession;
use crate::queue::{JobRecord, Queue, QueueError, Worker};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

const DATABASE_MILLISECONDS: &str =
	"SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)";

/// A scheduler that queues one future slot and advances it when a worker claims a run.
/// Each durable schedule identity uses one scheduling policy for its lifetime.
pub struct QueuedScheduler {
	pub(super) inner: Scheduler,
}

impl QueuedScheduler {
	/// Validates active definitions and gives their delayed policy a distinct storage fingerprint.
	pub fn new(
		runtime: Arc<RuntimeSession>,
		queue: Arc<Queue>,
		bindings: Vec<ScheduleBinding>,
	) -> Result<Self, SchedulerError> {
		Scheduler::new(runtime, queue, bindings, SchedulerOptions::default()).map(Self::with_policy)
	}

	/// Binds an explicitly selected subset while other definitions can use catch-up.
	pub fn for_bindings(
		runtime: Arc<RuntimeSession>,
		queue: Arc<Queue>,
		bindings: Vec<ScheduleBinding>,
	) -> Result<Self, SchedulerError> {
		Scheduler::for_bindings(runtime, queue, bindings, SchedulerOptions::default())
			.map(Self::with_policy)
	}

	/// Records the scheduling policy in fingerprints without changing historical catch-up identities.
	fn with_policy(mut inner: Scheduler) -> Self {
		for schedule in &mut inner.schedules {
			let mut fingerprint = Sha256::new();
			fingerprint.update(b"db3-queued-scheduler-v1\0");
			fingerprint.update(schedule.fingerprint.as_bytes());
			schedule.fingerprint = format!("{:x}", fingerprint.finalize());
		}
		Self { inner }
	}

	/// Queues the next future slot for each registered schedule at worker startup.
	pub async fn keep(&self) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		let _permit = self.inner.runtime.enter()?;
		self.keep_matching(self.inner.now().await?, "").await
	}

	/// Keeps schedules from a caller-supplied UTC instant while the queue uses database time.
	pub async fn keep_at(&self, after: i64) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		let _permit = self.inner.runtime.enter()?;
		self.keep_matching(after, "").await
	}

	/// Restores future occurrences for a job or schedule prefix after a refused change.
	pub async fn queue_next_runs(
		&self,
		prefix: &str,
	) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		let prefix = prefix.trim();
		if prefix.is_empty() {
			return Err(SchedulerError::Definition(
				"a nonempty job prefix is required".into(),
			));
		}
		let _permit = self.inner.runtime.enter()?;
		self.keep_matching(self.inner.now().await?, prefix).await
	}

	/// Reconciles due slots for the selected declarations under the caller's permit.
	async fn keep_matching(
		&self,
		after: i64,
		prefix: &str,
	) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		let mut runs = Vec::with_capacity(self.inner.schedules.len());
		for schedule in &self.inner.schedules {
			if !schedule.declaration.job.starts_with(prefix)
				&& !schedule.declaration.name.starts_with(prefix)
			{
				continue;
			}
			runs.push(self.keep_one(schedule, after).await?);
		}
		Ok(runs)
	}

	/// Queues a manual delivery beside the regular schedule.
	pub async fn run_now(&self, name: &str) -> Result<ScheduleOccurrence, SchedulerError> {
		let _permit = self.inner.runtime.enter()?;
		self.inner
			.run_now_in(name, self.inner.now().await?, |schedule| {
				schedule.identity.clone()
			})
			.await
	}

	/// Queues immediate work under the first free labeled second starting with `second`.
	pub async fn run_now_at(
		&self,
		name: &str,
		second: i64,
	) -> Result<ScheduleOccurrence, SchedulerError> {
		let _permit = self.inner.runtime.enter()?;
		self.inner
			.run_now_in(name, second, |schedule| schedule.identity.clone())
			.await
	}

	/// Attaches recurrence advancement to the worker's existing supervised lease lifecycle.
	pub fn bind_worker(self: &Arc<Self>, worker: Worker) -> Worker {
		let scheduler = Arc::clone(self);
		worker.with_claim_hook(move |job| {
			let scheduler = Arc::clone(&scheduler);
			async move {
				scheduler
					.on_claim(&job)
					.await
					.map_err(|error| QueueError::Runtime(error.to_string()))
			}
		})
	}

	/// Reads retained schedule receipts. Inspect the referenced queue job for execution status.
	pub async fn occurrences(
		&self,
		name: &str,
		limit: u32,
	) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
		self.inner.occurrences(name, limit).await
	}

	/// Enqueues the first future slot after a claimed run, including a delivery that is late.
	async fn on_claim(&self, job: &JobRecord) -> Result<(), SchedulerError> {
		let _permit = self.inner.runtime.enter()?;
		let row = sqlx::query(
			"SELECT CAST(schedule_id AS CHAR CHARACTER SET utf8mb4) AS schedule_id, due_at
			FROM db3_schedule_occurrences WHERE owner=? AND job_id=?",
		)
		.bind(job.owner.as_str())
		.bind(&job.id)
		.fetch_optional(self.inner.runtime.database().pool())
		.await?;
		if let Some(row) = row {
			let identity: String = row.try_get("schedule_id")?;
			if let Some(schedule) = self
				.inner
				.schedules
				.iter()
				.find(|item| item.identity == identity)
			{
				let due: i64 = row.try_get("due_at")?;
				self.keep_one(schedule, due.max(self.inner.now().await?))
					.await?;
			}
		}
		Ok(())
	}

	/// Computes and admits the single recurring slot that follows this instant.
	async fn keep_one(
		&self,
		schedule: &BoundSchedule,
		after: i64,
	) -> Result<ScheduleOccurrence, SchedulerError> {
		if after < 0 {
			return Err(SchedulerError::InvalidTime);
		}
		let due = schedule
			.next_due(after)
			.ok_or(SchedulerError::InvalidTime)?;
		self.inner
			.accept_queued_occurrence(schedule, due, None)
			.await?
			.ok_or_else(|| SchedulerError::History(schedule.declaration.name.clone()))
	}
}

impl Scheduler {
	/// Queues an immediate delivery without advancing a recurring catch-up checkpoint.
	pub async fn run_now(&self, name: &str) -> Result<ScheduleOccurrence, SchedulerError> {
		let _permit = self.runtime.enter()?;
		self.run_now_in(name, self.now().await?, BoundSchedule::manual_identity)
			.await
	}

	/// Queues an immediate delivery with the first free manual label at or after this second.
	pub async fn run_now_at(
		&self,
		name: &str,
		second: i64,
	) -> Result<ScheduleOccurrence, SchedulerError> {
		let _permit = self.runtime.enter()?;
		self.run_now_in(name, second, BoundSchedule::manual_identity)
			.await
	}

	/// Uses the queue's database clock for manual admission and recurrence preparation.
	async fn now(&self) -> Result<i64, SchedulerError> {
		let milliseconds: i64 = sqlx::query_scalar(DATABASE_MILLISECONDS)
			.fetch_one(self.runtime.database().pool())
			.await?;
		Ok(milliseconds / 1000)
	}

	/// Searches bounded labeled seconds while retaining the caller's admitted runtime.
	async fn run_now_in(
		&self,
		name: &str,
		second: i64,
		identity_for: impl FnOnce(&BoundSchedule) -> String,
	) -> Result<ScheduleOccurrence, SchedulerError> {
		let schedule = self
			.schedules
			.iter()
			.find(|item| item.declaration.name == name)
			.ok_or_else(|| SchedulerError::Definition("unknown schedule".into()))?;
		let identity = identity_for(schedule);
		for offset in 0..60 {
			let slot = second
				.checked_add(offset)
				.ok_or(SchedulerError::InvalidTime)?;
			if let Some(run) = self
				.accept_queued_occurrence(schedule, slot, Some(&identity))
				.await?
			{
				return Ok(run);
			}
		}
		Err(SchedulerError::Definition(
			"the schedule has a run for each second of the next minute".into(),
		))
	}

	/// Commits the occurrence and job in one transaction, reusing a winning recurring admission.
	async fn accept_queued_occurrence(
		&self,
		schedule: &BoundSchedule,
		due: i64,
		manual_identity: Option<&str>,
	) -> Result<Option<ScheduleOccurrence>, SchedulerError> {
		let due_ms = due
			.checked_mul(1_000)
			.filter(|milliseconds| *milliseconds >= 0)
			.ok_or(SchedulerError::InvalidTime)?;
		let identity = manual_identity.unwrap_or(&schedule.identity);
		let manual = manual_identity.is_some();
		let database = self.runtime.database();
		store::load_checkpoint(database, schedule, due).await?;
		let id = ulid::Ulid::new().to_string();
		let mut transaction = database.pool().begin().await?;
		sqlx::query("INSERT INTO db3_schedule_occurrences (id,schedule_id,owner,name,due_at,fingerprint,status)
			VALUES (?,?,?,?,?,?,'pending') ON DUPLICATE KEY UPDATE id=id")
			.bind(&id).bind(identity).bind(schedule.declaration.owner.as_str())
			.bind(&schedule.declaration.name).bind(due).bind(&schedule.fingerprint)
			.execute(&mut *transaction).await?;
		let row = sqlx::query(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id,
			CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
			CAST(fingerprint AS CHAR CHARACTER SET utf8mb4) AS fingerprint
			FROM db3_schedule_occurrences WHERE schedule_id=? AND due_at=? FOR UPDATE",
		)
		.bind(identity)
		.bind(due)
		.fetch_one(&mut *transaction)
		.await?;
		let existing_id: String = row.try_get("id")?;
		if manual && existing_id != id {
			transaction.rollback().await?;
			return Ok(None);
		}
		if row.try_get::<String, _>("fingerprint")? != schedule.fingerprint {
			return Err(SchedulerError::DefinitionChanged(
				schedule.declaration.name.clone(),
			));
		}
		let mut job_id: Option<String> = row.try_get("job_id")?;
		if let Some(job) = job_id.as_deref() {
			let exists: bool = sqlx::query_scalar(
				"SELECT EXISTS(SELECT 1 FROM db3_queue_jobs WHERE id=? AND owner=?)",
			)
			.bind(job)
			.bind(schedule.declaration.owner.as_str())
			.fetch_one(&mut *transaction)
			.await?;
			if !exists {
				job_id = None;
			}
		}
		let enqueued = job_id.is_none();
		let job_id = if let Some(job_id) = job_id {
			job_id
		} else {
			let mut request = schedule.request(due);
			if identity != schedule.identity.as_str() {
				request.idempotency_key = Some(occurrence_key(identity, due));
			}
			if !manual {
				let now: i64 = sqlx::query_scalar(DATABASE_MILLISECONDS)
					.fetch_one(&mut *transaction)
					.await?;
				request.delay = Duration::from_millis(due_ms.saturating_sub(now).max(0) as u64);
			}
			let job = self
				.queue
				.dispatch_in_transaction(&mut transaction, request)
				.await?;
			sqlx::query("UPDATE db3_schedule_occurrences SET status='enqueued',job_id=?,updated_at=CURRENT_TIMESTAMP(6) WHERE id=?")
				.bind(&job).bind(&existing_id).execute(&mut *transaction).await?;
			job
		};
		transaction.commit().await?;
		if enqueued {
			self.queue.notify_committed().await;
		}
		Ok(Some(ScheduleOccurrence {
			id: existing_id,
			owner: schedule.declaration.owner.clone(),
			schedule: schedule.declaration.name.clone(),
			due_at: due,
			status: OccurrenceStatus::Enqueued,
			job_id: Some(job_id),
		}))
	}
}
