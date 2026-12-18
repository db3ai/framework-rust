//! An attempt keeps the queue's lease for checkpoint, cancellation, and settlement.

use std::future::Future;
use std::sync::{Arc, OnceLock};
#[cfg(feature = "redis-queue")]
use std::time::Duration;

use serde_json::{json, Value};
use sqlx::{MySql, Row, Transaction};
use ulid::Ulid;

#[cfg(feature = "redis-queue")]
use crate::queue::redis_backend::{Job as RedisJob, RedisQueueDriver};
use crate::queue::{ClaimedJob, JobOutcome, Queue, QueueError};

use super::{
	admission, bounded_object, decode_progress, progress_json, JobRun, JobRunProgress, RunDelivery,
};

tokio::task_local! {
	static CURRENT_RUN: JobRunExecution;
}

/// Returns the recorded run active in the current asynchronous handler.
pub fn current_job_run() -> Option<JobRunExecution> {
	CURRENT_RUN.try_with(Clone::clone).ok()
}

/// Access to one execution under the owning queue lease.
#[derive(Clone)]
pub struct JobRunExecution {
	pub(super) queue: Queue,
	pub(super) id: String,
	pub(super) tenant_id: String,
	parent: Option<String>,
	attempt: i32,
	delivery: RunLease,
	blocked: Arc<OnceLock<String>>,
}

/// The current delivery fence. MariaDB can share the locked transaction with the run.
#[derive(Clone)]
enum RunLease {
	Database(ClaimedJob),
	#[cfg(feature = "redis-queue")]
	Broker {
		driver: Arc<RedisQueueDriver>,
		job: Arc<RedisJob>,
		lease_for: Duration,
	},
}

impl RunLease {
	/// Returns the durable broker or database receipt.
	fn id(&self) -> &str {
		match self {
			Self::Database(delivery) => &delivery.record.id,
			#[cfg(feature = "redis-queue")]
			Self::Broker { job, .. } => job.id(),
		}
	}

	/// Returns the selected delivery lane.
	fn queue(&self) -> &str {
		match self {
			Self::Database(delivery) => &delivery.record.queue,
			#[cfg(feature = "redis-queue")]
			Self::Broker { job, .. } => job.queue(),
		}
	}

	/// Returns the job contract named by the live delivery.
	fn job_type(&self) -> &str {
		match self {
			Self::Database(delivery) => &delivery.record.job,
			#[cfg(feature = "redis-queue")]
			Self::Broker { job, .. } => job.payload().value()["job"].as_str().unwrap_or_default(),
		}
	}

	/// Binds the SQL projection to the current queue lease.
	fn token(&self) -> &str {
		match self {
			Self::Database(delivery) => &delivery.lease_token,
			#[cfg(feature = "redis-queue")]
			Self::Broker { job, .. } => job.reservation_token(),
		}
	}

	/// Identifies reservations whose ownership is verified on a separate store.
	fn uses_broker(&self) -> bool {
		!matches!(self, Self::Database(_))
	}

	/// Checks lease ownership while the caller holds the run fence for a broker delivery.
	async fn verify(&self, transaction: &mut Transaction<'_, MySql>) -> Result<(), QueueError> {
		let owned = match self {
			Self::Database(delivery) => {
				Queue::guard_transaction_lease(transaction, delivery).await?
			}
			#[cfg(feature = "redis-queue")]
			Self::Broker {
				driver,
				job,
				lease_for,
			} => tokio::time::timeout(
				(*lease_for / 3).min(Duration::from_secs(3)),
				driver.renew(job, *lease_for),
			)
			.await
			.map_err(|_| {
				QueueError::Runtime("Redis reservation verification timed out".into())
			})??,
		};
		if owned {
			Ok(())
		} else {
			Err(QueueError::JobRunLeaseLost)
		}
	}
}

impl JobRunExecution {
	/// Returns the immutable run identity.
	pub fn id(&self) -> &str {
		&self.id
	}

	/// Loads the current saved input and progress under the run's tenant.
	pub async fn run(&self) -> Result<JobRun, QueueError> {
		self.queue.find_job_run(&self.tenant_id, &self.id).await
	}

	/// Checks the current lease and ancestor cancellation before more application work.
	pub async fn assert_active(&self) -> Result<(), QueueError> {
		let _permit = self.queue.runtime().enter().map_err(admission)?;
		self.active_transaction().await?.commit().await?;
		Ok(())
	}

	/// Updates the newest saved checkpoint. The callback runs under the row lock and only mutates progress.
	pub async fn checkpoint(
		&self,
		update: impl FnOnce(&mut JobRunProgress),
	) -> Result<(), QueueError> {
		let _permit = self.queue.runtime().enter().map_err(admission)?;
		// Lease loss must roll back an application update along with its progress timestamp.
		let mut transaction = self.active_transaction().await?;
		let row = sqlx::query("SELECT CONVERT(state USING utf8mb4) AS state,CONVERT(result USING utf8mb4) AS result,stage,completed,total,failures FROM job_runs WHERE id=?")
			.bind(&self.id).fetch_one(&mut *transaction).await?;
		let mut progress = decode_progress(&row)?;
		update(&mut progress);
		let (state, result) = progress_json(&progress)?;
		sqlx::query("UPDATE job_runs SET state=?,result=?,stage=?,completed=?,total=?,failures=?,heartbeat_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=?")
			.bind(state).bind(result).bind(progress.stage).bind(progress.completed).bind(progress.total).bind(progress.failures)
			.bind(&self.id).execute(&mut *transaction).await?;
		self.commit_checkpoint(transaction).await
	}

	/// Appends bounded structured diagnostics. Supply info, warning or error and omit confidential data.
	pub async fn log(&self, level: &str, message: &str, data: Value) -> Result<(), QueueError> {
		let _permit = self.queue.runtime().enter().map_err(admission)?;
		if !matches!(level, "info" | "warning" | "error") {
			return Err(QueueError::Definition("invalid job run event level".into()));
		}
		// Appending under the fence prevents an expired attempt from writing to a replacement's history.
		let mut transaction = self.active_transaction().await?;
		self.append_event(&mut transaction, level, message, data)
			.await?;
		self.commit_checkpoint(transaction).await
	}

	/// Stops this run for explicit operator recovery. Return this outcome directly from the application handler.
	pub fn block(&self, reason: impl Into<String>) -> JobOutcome {
		let _ = self.blocked.set(reason.into());
		JobOutcome::Success
	}

	/// Binds a recorded run to the execution future and its nested dispatches.
	pub(crate) async fn scope<T>(&self, work: impl Future<Output = T>) -> T {
		CURRENT_RUN.scope(self.clone(), work).await
	}

	/// Starts a short transaction for a fenced progress or diagnostic update.
	async fn active_transaction(&self) -> Result<Transaction<'static, MySql>, QueueError> {
		let mut transaction = self.queue.database().pool().begin().await?;
		if self.lock(&mut transaction).await? {
			return Err(QueueError::JobRunCancelled);
		}
		Ok(transaction)
	}

	/// Rechecks the database deadline at the end of a successful application write.
	async fn commit_checkpoint(
		&self,
		mut transaction: Transaction<'_, MySql>,
	) -> Result<(), QueueError> {
		self.delivery.verify(&mut transaction).await?;
		transaction.commit().await?;
		Ok(())
	}

	/// Locks the same record used by retention and checks cancellation through the bounded ancestry.
	pub(super) async fn lock(
		&self,
		transaction: &mut Transaction<'_, MySql>,
	) -> Result<bool, QueueError> {
		if !self.delivery.uses_broker() {
			self.delivery.verify(transaction).await?;
		}
		let cancelled: bool = sqlx::query_scalar("SELECT cancel_requested_at IS NOT NULL FROM job_runs WHERE id=? AND lease_token=? AND status='running' FOR UPDATE")
			.bind(&self.id).bind(self.delivery.token()).fetch_optional(&mut **transaction).await?
			.ok_or(QueueError::JobRunLeaseLost)?;
		if self.delivery.uses_broker() {
			self.delivery.verify(transaction).await?;
		}
		if cancelled {
			return Ok(true);
		}
		let mut parent = self.parent.clone();
		let mut visited = std::collections::BTreeSet::new();
		while let Some(id) = parent {
			if visited.len() == 32 || !visited.insert(id.clone()) {
				return Err(QueueError::Corrupt("invalid job run ancestry".into()));
			}
			let row = sqlx::query("SELECT CONVERT(parent_run_id USING utf8mb4) AS parent, cancel_requested_at IS NOT NULL AS cancelled
				FROM job_runs WHERE id=? AND BINARY tenant_id=?")
				.bind(id).bind(&self.tenant_id).fetch_optional(&mut **transaction).await?;
			let Some(row) = row else { break };
			if row.try_get("cancelled")? {
				return Ok(true);
			}
			parent = row.try_get("parent")?;
		}
		Ok(false)
	}

	/// Adds evidence in the transaction that protects the attempt or its settlement.
	async fn append_event(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		level: &str,
		message: &str,
		data: Value,
	) -> Result<(), QueueError> {
		sqlx::query(
			"INSERT INTO job_run_events (id,run_id,tenant_id,attempt,level,message,data,created_at)
			VALUES (?,?,?,?,?,?,?,UTC_TIMESTAMP(3))",
		)
		.bind(Ulid::new().to_string())
		.bind(&self.id)
		.bind(&self.tenant_id)
		.bind(self.attempt)
		.bind(level)
		.bind(message.chars().take(1024).collect::<String>())
		.bind(bounded_object(&data, 16_000)?)
		.execute(&mut **transaction)
		.await?;
		Ok(())
	}

	/// Records the real retry or terminal status before committing the delivery transition.
	/// Returns whether an application stop requires acknowledging the delivery.
	pub(crate) async fn settle_in(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		delivery_status: &str,
		diagnostic: Option<&str>,
	) -> Result<bool, QueueError> {
		let cancelled = self.lock(transaction).await?;
		let (status, reason) = if cancelled {
			("cancelled", Some("cancelled by the operator"))
		} else if let Some(blocked) = self.blocked.get() {
			("blocked", Some(blocked.as_str()))
		} else {
			(
				match delivery_status {
					"pending" => "waiting",
					"failed" => "failed",
					_ => "completed",
				},
				diagnostic,
			)
		};
		let reason = reason.map(|value| value.chars().take(2048).collect::<String>());
		let attempt_status = if status == "waiting" {
			"retrying"
		} else {
			status
		};
		let attempt = sqlx::query(
			"UPDATE job_run_attempts SET status=?,error=?,completed_at=UTC_TIMESTAMP(3)
			WHERE run_id=? AND attempt=? AND status='running'",
		)
		.bind(attempt_status)
		.bind(&reason)
		.bind(&self.id)
		.bind(self.attempt)
		.execute(&mut **transaction)
		.await?;
		if attempt.rows_affected() != 1 {
			return Err(QueueError::JobRunLeaseLost);
		}
		sqlx::query(
			"UPDATE job_runs SET status=?,lease_token=NULL,error=?,heartbeat_at=UTC_TIMESTAMP(3),
			completed_at=IF(?='waiting',NULL,UTC_TIMESTAMP(3)),updated_at=UTC_TIMESTAMP(3) WHERE id=?",
		)
		.bind(status)
		.bind(&reason)
		.bind(status)
		.bind(&self.id)
		.execute(&mut **transaction)
		.await?;
		let level = if status == "failed" {
			"error"
		} else if reason.is_some() {
			"warning"
		} else {
			"info"
		};
		self.append_event(
			transaction,
			level,
			reason.as_deref().unwrap_or("Run completed"),
			json!({ "status": status, "queue": self.delivery.queue(), "deliveryId": self.delivery.id() }),
		)
		.await?;
		Ok(matches!(status, "blocked" | "cancelled"))
	}
}

impl Queue {
	/// Binds the current leased delivery to its retained attempt, interrupting any previous attempt.
	pub(crate) async fn begin_job_run_execution(
		&self,
		delivery: &ClaimedJob,
	) -> Result<JobRunExecution, QueueError> {
		let reference: RunDelivery = serde_json::from_value(delivery.record.data.clone())
			.map_err(|_| QueueError::JobRunNotFound)?;
		if delivery.record.run_id.as_deref() != Some(&reference.run_id)
			|| reference.delivery_key != delivery.record.id
		{
			return Err(QueueError::JobRunNotFound);
		}
		self.begin_recorded_execution(reference, RunLease::Database(delivery.clone()))
			.await
	}

	/// Records the new attempt while its lease owns the delivery and its run projection holds the SQL fence.
	async fn begin_recorded_execution(
		&self,
		reference: RunDelivery,
		delivery: RunLease,
	) -> Result<JobRunExecution, QueueError> {
		// Starting a replacement must preserve the previous checkpoint and record the expired attempt in the same commit.
		let mut transaction = self.database().pool().begin().await?;
		if !delivery.uses_broker() {
			delivery.verify(&mut transaction).await?;
		}
		let row = sqlx::query("SELECT tenant_id,job_type,status,CONVERT(parent_run_id USING utf8mb4) AS parent,attempt_count,lease_token
			FROM job_runs WHERE id=? AND delivery_key=? FOR UPDATE")
			.bind(&reference.run_id).bind(&reference.delivery_key).fetch_optional(&mut *transaction).await?
			.ok_or(QueueError::JobRunNotFound)?;
		let status: String = row.try_get("status")?;
		if row.try_get::<String, _>("job_type")? != delivery.job_type() {
			return Err(QueueError::JobRunNotFound);
		}
		if !matches!(status.as_str(), "waiting" | "running") {
			return Err(if delivery.uses_broker() {
				QueueError::BrokerRunConsumed
			} else {
				QueueError::JobRunNotFound
			});
		}
		let previous: i32 = row.try_get("attempt_count")?;
		if delivery.uses_broker() {
			if previous > 0 {
				let receipt: String = sqlx::query_scalar("SELECT delivery_id FROM job_run_attempts WHERE run_id=? ORDER BY attempt,id LIMIT 1")
					.bind(&reference.run_id).fetch_one(&mut *transaction).await?;
				if receipt != delivery.id() {
					return Err(QueueError::BrokerRunConsumed);
				}
			}
			delivery.verify(&mut transaction).await?;
		}
		if status == "running" {
			if row.try_get::<Option<String>, _>("lease_token")?.as_deref() == Some(delivery.token())
			{
				return Err(QueueError::JobRunLeaseLost);
			}
			sqlx::query("UPDATE job_run_attempts SET status='interrupted',error='Worker reservation expired before completion.',completed_at=UTC_TIMESTAMP(3)
				WHERE run_id=? AND attempt=? AND status='running'")
				.bind(&reference.run_id).bind(previous).execute(&mut *transaction).await?;
		}
		let attempt = previous
			.checked_add(1)
			.ok_or_else(|| QueueError::Corrupt("invalid run attempt count".into()))?;
		let execution = JobRunExecution {
			queue: self.clone(),
			id: reference.run_id,
			tenant_id: row.try_get("tenant_id")?,
			parent: row.try_get("parent")?,
			attempt,
			delivery,
			blocked: Arc::new(OnceLock::new()),
		};
		sqlx::query("UPDATE job_runs SET status='running',attempt_count=?,lease_token=?,started_at=COALESCE(started_at,UTC_TIMESTAMP(3)),
			heartbeat_at=UTC_TIMESTAMP(3),completed_at=NULL,error=NULL,updated_at=UTC_TIMESTAMP(3) WHERE id=?")
			.bind(attempt).bind(execution.delivery.token()).bind(&execution.id).execute(&mut *transaction).await?;
		sqlx::query("INSERT INTO job_run_attempts (id,run_id,tenant_id,attempt,delivery_id,status,started_at)
			VALUES (?,?,?,?,?,'running',UTC_TIMESTAMP(3))")
			.bind(Ulid::new().to_string()).bind(&execution.id).bind(&execution.tenant_id).bind(attempt).bind(execution.delivery.id())
			.execute(&mut *transaction).await?;
		execution
			.append_event(&mut transaction, "info", "Attempt started", json!({}))
			.await?;
		execution.commit_checkpoint(transaction).await?;
		Ok(execution)
	}

	/// Claims the retained attempt for a Redis broker reference.
	#[cfg(feature = "redis-queue")]
	pub(crate) async fn begin_broker_job_run(
		&self,
		driver: Arc<RedisQueueDriver>,
		job: Arc<RedisJob>,
		lease_for: Duration,
	) -> Result<JobRunExecution, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		let reference: RunDelivery = serde_json::from_value(job.payload().value()["data"].clone())
			.map_err(|_| QueueError::JobRunNotFound)?;
		self.begin_recorded_execution(
			reference,
			RunLease::Broker {
				driver,
				job,
				lease_for,
			},
		)
		.await
	}

	/// Matches a successful SQL outcome to the broker delivery still holding its successor.
	#[cfg(feature = "redis-queue")]
	pub(crate) async fn completed_broker_delivery(&self, job: &RedisJob) -> Result<bool, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		let reference: RunDelivery = serde_json::from_value(job.payload().value()["data"].clone())
			.map_err(|_| QueueError::JobRunNotFound)?;
		let completed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_runs AS run
			JOIN job_run_attempts AS attempt ON attempt.run_id=run.id AND attempt.attempt=run.attempt_count
			WHERE run.id=? AND run.delivery_key=? AND run.status='completed'
			AND attempt.status='completed' AND BINARY attempt.delivery_id=?")
			.bind(&reference.run_id).bind(&reference.delivery_key).bind(job.id())
			.fetch_one(self.database().pool()).await?;
		Ok(completed == 1)
	}
}

#[cfg(feature = "redis-queue")]
impl JobRunExecution {
	/// Stops a recorded Redis handler for explicit operator recovery.
	pub fn block_broker(&self, reason: impl Into<String>) -> crate::queue::redis_backend::Outcome {
		let _ = self.blocked.set(reason.into());
		crate::queue::redis_backend::Outcome::Success(None)
	}

	/// Persists the run and its diagnostic before the Redis worker acknowledges the delivery.
	pub(crate) async fn finish_broker_job_run(
		&self,
		status: &str,
		reason: Option<&str>,
	) -> Result<bool, QueueError> {
		let _permit = self.queue.runtime().enter().map_err(admission)?;
		// A terminal record can be acknowledged on redelivery without executing application code again.
		let mut transaction = self.queue.database().pool().begin().await?;
		let stopped = self.settle_in(&mut transaction, status, reason).await?;
		self.commit_checkpoint(transaction).await?;
		Ok(stopped)
	}
}
