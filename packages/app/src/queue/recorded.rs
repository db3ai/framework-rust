//! Retained job input, progress, and queue publication for MariaDB.

mod execution;
mod history;

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{mysql::MySqlRow, MySql, Row, Transaction};
use ulid::Ulid;

use super::{DispatchRequest, Queue, QueueError};

pub use execution::{current_job_run, JobRunExecution};
pub use history::{JobRunAttempt, JobRunEvent};

/// Prepares saved work from a trusted producer's ordinary dispatch arguments.
pub(crate) type RecordedJobFactory =
	Arc<dyn Fn(&Value) -> Result<NewJobRun, QueueError> + Send + Sync>;

/// Application fields that may change while a recorded attempt owns its lease.
#[derive(Clone, Debug, Serialize)]
pub struct JobRunProgress {
	/// Mutable checkpoint loaded by retry and recovery.
	pub state: Value,
	/// Final or intermediate application result.
	pub result: Option<Value>,
	/// Optional name of the current application phase.
	pub stage: Option<String>,
	/// Units processed by the application.
	pub completed: i32,
	/// Planned units when known.
	pub total: Option<i32>,
	/// Failed work units, independent of the delivery outcome.
	pub failures: i32,
}

impl Default for JobRunProgress {
	/// Starts with empty state and unknown total work.
	fn default() -> Self {
		Self {
			state: json!({}),
			result: None,
			stage: None,
			completed: 0,
			total: None,
			failures: 0,
		}
	}
}

/// Immutable input and scope for a run that has yet to be scheduled.
#[derive(Debug)]
pub struct NewJobRun {
	/// Canonical installed job name.
	pub job_type: String,
	/// Application-selected tenant, authorized by the caller.
	pub tenant_id: String,
	/// Optional subject within the tenant.
	pub subject_id: Option<String>,
	/// Optional actor who requested this run.
	pub actor_id: Option<String>,
	/// Explicit parent, or the active parent inherited from a worker.
	pub parent_run_id: Option<String>,
	/// Source of the request, such as manual or schedule.
	pub trigger: String,
	/// Saved object supplied to every attempt.
	pub input: Value,
	/// Initial progress for a new or explicitly resumed run.
	pub progress: JobRunProgress,
}

impl NewJobRun {
	/// Creates a manual run request with empty initial progress.
	pub fn new(job_type: impl Into<String>, tenant_id: impl Into<String>, input: Value) -> Self {
		Self {
			job_type: job_type.into(),
			tenant_id: tenant_id.into(),
			subject_id: None,
			actor_id: None,
			parent_run_id: None,
			trigger: "manual".into(),
			input,
			progress: JobRunProgress::default(),
		}
	}
}

/// Tenant-scoped snapshot of recorded execution, with the private lease excluded.
#[derive(Clone, Debug)]
pub struct JobRun {
	/// Stable run identity.
	pub id: String,
	/// Canonical registered job type.
	pub job_type: String,
	/// Tenant that owns the record.
	pub tenant_id: String,
	/// Optional application subject.
	pub subject_id: Option<String>,
	/// Optional initiating actor.
	pub actor_id: Option<String>,
	/// Correlation to a parent run when present.
	pub parent_run_id: Option<String>,
	/// Source of the original launch.
	pub trigger: String,
	/// Retained state of the run, from waiting through a terminal or blocked outcome.
	pub status: String,
	/// Immutable original input.
	pub input: Value,
	/// Latest durable application checkpoint.
	pub progress: JobRunProgress,
	/// Diagnostic from the latest attempt outcome.
	pub error: Option<String>,
	/// Number of recorded attempts, including deferrals and interrupted attempts.
	pub attempt_count: i32,
	/// Generation bound to the queue delivery.
	pub delivery_key: Option<String>,
	/// UTC time of the operator cancellation request, in Unix milliseconds.
	pub cancel_requested_at_ms: Option<i64>,
	/// UTC time the delivery was accepted, in Unix milliseconds.
	pub queued_at_ms: Option<i64>,
	/// UTC time the first attempt started, in Unix milliseconds.
	pub started_at_ms: Option<i64>,
	/// UTC time of the last durable execution progress, in Unix milliseconds.
	pub heartbeat_at_ms: Option<i64>,
	/// UTC completion time, in Unix milliseconds.
	pub completed_at_ms: Option<i64>,
	/// UTC time the record was created, in Unix milliseconds.
	pub created_at_ms: Option<i64>,
}

/// The entire queued payload for a recorded delivery.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RunDelivery {
	pub run_id: String,
	pub delivery_key: String,
}

impl Queue {
	/// Saves the immutable ownership and input before queue publication.
	pub async fn create_job_run(&self, run: NewJobRun) -> Result<String, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		let id = Ulid::new().to_string();
		let mut transaction = self.database().pool().begin().await?;
		self.insert_job_run(&mut transaction, run, &id, None).await?;
		transaction.commit().await?;
		Ok(id)
	}

	/// Saves a prepared run on the same connection as any enclosing acceptance.
	pub(super) async fn insert_job_run(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		mut run: NewJobRun,
		id: &str,
		key: Option<&str>,
	) -> Result<(), QueueError> {
		if let Some(parent) = current_job_run() {
			if !std::sync::Arc::ptr_eq(self.runtime(), parent.queue.runtime())
				|| run.tenant_id != parent.tenant_id
			{
				return Err(QueueError::Definition(
					"child run belongs to another runtime or tenant".into(),
				));
			}
			if parent.lock(transaction).await? {
				return Err(QueueError::JobRunCancelled);
			}
			run.parent_run_id.get_or_insert(parent.id);
		}
		if !self.declarations().contains_key(&run.job_type)
			|| run.tenant_id.is_empty()
			|| run.tenant_id.chars().count() > 100
			|| run.trigger.is_empty()
			|| run.trigger.chars().count() > 40
			|| run
				.subject_id
				.as_ref()
				.is_some_and(|id| id.chars().count() > 100)
			|| run
				.actor_id
				.as_ref()
				.is_some_and(|id| id.chars().count() > 100)
		{
			return Err(QueueError::Definition("invalid job run identity".into()));
		}
		if let Some(parent) = &run.parent_run_id {
			let exists: Option<i32> = sqlx::query_scalar("SELECT 1 FROM job_runs WHERE id=? AND BINARY tenant_id=?")
				.bind(parent).bind(&run.tenant_id).fetch_optional(&mut **transaction).await?;
			if exists.is_none() {
				return Err(QueueError::JobRunNotFound);
			}
		}
		let input = bounded_object(&run.input, 1_000_000)?;
		let (state, result) = progress_json(&run.progress)?;
		sqlx::query("INSERT INTO job_runs (id,job_type,tenant_id,subject_id,actor_id,parent_run_id,`trigger`,input,state,result,stage,completed,total,failures,delivery_key,queued_at,created_at,updated_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,IF(? IS NULL,NULL,UTC_TIMESTAMP(3)),UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))")
			.bind(id).bind(run.job_type).bind(run.tenant_id).bind(run.subject_id).bind(run.actor_id)
			.bind(run.parent_run_id).bind(run.trigger).bind(input).bind(state).bind(result)
			.bind(run.progress.stage).bind(run.progress.completed).bind(run.progress.total).bind(run.progress.failures)
			.bind(key).bind(key).execute(&mut **transaction).await?;
		Ok(())
	}

	/// Publishes one saved run through the installed queue declaration. The
	/// dispatch request supplies routing and retry policy while storage owns its payload.
	pub async fn enqueue_job_run(
		&self,
		tenant: &str,
		id: &str,
		mut request: DispatchRequest,
	) -> Result<String, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		validate_lookup(tenant, id)?;
		// The run's generation and the queued reference must become visible together.
		let mut transaction = self.database().pool().begin().await?;
		let row = sqlx::query("SELECT job_type,status,delivery_key FROM job_runs WHERE id=? AND BINARY tenant_id=? FOR UPDATE")
			.bind(id).bind(tenant).fetch_optional(&mut *transaction).await?
			.ok_or(QueueError::JobRunNotFound)?;
		if row.try_get::<String, _>("status")? != "waiting"
			|| row.try_get::<Option<String>, _>("delivery_key")?.is_some()
		{
			return Err(QueueError::JobRunDispatched);
		}
		if row.try_get::<String, _>("job_type")? != request.job {
			return Err(QueueError::JobRunNotFound);
		}
		let reference = RunDelivery {
			run_id: id.to_owned(),
			delivery_key: Ulid::new().to_string(),
		};
		request.data = serde_json::to_value(&reference)
			.map_err(|error| QueueError::Definition(error.to_string()))?;
		let receipt = match self.validate_dispatch(&request) {
			Ok(()) => {
				Self::insert_in_transaction(&mut transaction, request, Some(&reference)).await
			}
			Err(error) => Err(error),
		};
		let receipt = match receipt {
			Ok(receipt) if receipt == reference.delivery_key => receipt,
			Ok(_) => return Err(QueueError::IdempotencyConflict),
			Err(error) => {
				transaction.rollback().await?;
				// A concurrent publication may succeed after rollback. Leave that run intact.
				sqlx::query("UPDATE job_runs SET status='failed',error=?,completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
					WHERE id=? AND status='waiting' AND delivery_key IS NULL")
					.bind(format!("dispatch failed: {error}")).bind(id).execute(self.database().executor()).await?;
				return Err(error);
			}
		};
		sqlx::query("UPDATE job_runs SET delivery_key=?,queued_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=?")
			.bind(&receipt).bind(id).execute(&mut *transaction).await?;
		transaction.commit().await?;
		self.notify_committed().await;
		Ok(receipt)
	}

	/// Commits the external delivery generation so the reference is resolvable before broker publication.
	#[cfg(feature = "redis-queue")]
	pub(in crate::queue) async fn reserve_broker_run(
		&self,
		tenant: &str,
		id: &str,
	) -> Result<(String, RunDelivery), QueueError> {
		validate_lookup(tenant, id)?;
		let kind =
			sqlx::query_scalar("SELECT job_type FROM job_runs WHERE id=? AND BINARY tenant_id=?")
				.bind(id)
				.bind(tenant)
				.fetch_optional(self.database().executor())
				.await?
				.ok_or(QueueError::JobRunNotFound)?;
		let key = Ulid::new().to_string();
		let updated = sqlx::query("UPDATE job_runs SET delivery_key=?,queued_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
			WHERE id=? AND BINARY tenant_id=? AND status='waiting' AND delivery_key IS NULL")
			.bind(&key).bind(id).bind(tenant).execute(self.database().executor()).await?.rows_affected();
		if updated != 1 {
			return Err(QueueError::JobRunDispatched);
		}
		Ok((
			kind,
			RunDelivery {
				run_id: id.to_owned(),
				delivery_key: key,
			},
		))
	}

	/// Retains a failed broker publication unless an unacknowledged delivery already claimed the run.
	#[cfg(feature = "redis-queue")]
	pub(in crate::queue) async fn fail_broker_publish(
		&self,
		reference: &RunDelivery,
		error: &QueueError,
	) -> Result<(), QueueError> {
		sqlx::query("UPDATE job_runs SET status='failed',error=?,completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
			WHERE id=? AND delivery_key=? AND status='waiting' AND attempt_count=0")
			.bind(format!("dispatch failed: {error}")).bind(&reference.run_id).bind(&reference.delivery_key)
			.execute(self.database().executor()).await?;
		Ok(())
	}

	/// Reads a run by its immutable tenant and ID.
	pub async fn find_job_run(&self, tenant: &str, id: &str) -> Result<JobRun, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		validate_lookup(tenant, id)?;
		let row = sqlx::query("SELECT CONVERT(id USING utf8mb4) AS id,job_type,tenant_id,subject_id,actor_id,
			CONVERT(parent_run_id USING utf8mb4) AS parent_run_id,`trigger`,status,CONVERT(input USING utf8mb4) AS input,
			CONVERT(state USING utf8mb4) AS state,CONVERT(result USING utf8mb4) AS result,stage,completed,total,failures,error,attempt_count,delivery_key,
			CAST(UNIX_TIMESTAMP(cancel_requested_at)*1000 AS SIGNED) AS cancel_requested_at_ms,
			CAST(UNIX_TIMESTAMP(queued_at)*1000 AS SIGNED) AS queued_at_ms,
			CAST(UNIX_TIMESTAMP(started_at)*1000 AS SIGNED) AS started_at_ms,
			CAST(UNIX_TIMESTAMP(heartbeat_at)*1000 AS SIGNED) AS heartbeat_at_ms,
			CAST(UNIX_TIMESTAMP(completed_at)*1000 AS SIGNED) AS completed_at_ms,
			CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) AS created_at_ms
			FROM job_runs WHERE id=? AND BINARY tenant_id=?")
			.bind(id).bind(tenant).fetch_optional(self.database().executor()).await?
			.ok_or(QueueError::JobRunNotFound)?;
		Ok(JobRun {
			id: row.try_get("id")?,
			job_type: row.try_get("job_type")?,
			tenant_id: row.try_get("tenant_id")?,
			subject_id: row.try_get("subject_id")?,
			actor_id: row.try_get("actor_id")?,
			parent_run_id: row.try_get("parent_run_id")?,
			trigger: row.try_get("trigger")?,
			status: row.try_get("status")?,
			input: decode_object(row.try_get("input")?)?,
			progress: decode_progress(&row)?,
			error: row.try_get("error")?,
			attempt_count: row.try_get("attempt_count")?,
			delivery_key: row.try_get("delivery_key")?,
			cancel_requested_at_ms: row.try_get("cancel_requested_at_ms")?,
			queued_at_ms: row.try_get("queued_at_ms")?,
			started_at_ms: row.try_get("started_at_ms")?,
			heartbeat_at_ms: row.try_get("heartbeat_at_ms")?,
			completed_at_ms: row.try_get("completed_at_ms")?,
			created_at_ms: row.try_get("created_at_ms")?,
		})
	}

	/// Requests cooperative cancellation of a waiting or running record.
	pub async fn request_job_run_cancellation(
		&self,
		tenant: &str,
		id: &str,
	) -> Result<bool, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		validate_lookup(tenant, id)?;
		Ok(sqlx::query("UPDATE job_runs SET cancel_requested_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
			WHERE id=? AND BINARY tenant_id=? AND status IN ('waiting','running') AND cancel_requested_at IS NULL")
			.bind(id).bind(tenant).execute(self.database().executor()).await?.rows_affected() == 1)
	}
}

/// Validates an exact tenant and ULID lookup before querying saved data.
fn validate_lookup(tenant: &str, id: &str) -> Result<(), QueueError> {
	if tenant.is_empty() || Ulid::from_string(id).is_err() {
		return Err(QueueError::JobRunNotFound);
	}
	Ok(())
}

/// Converts an admitted runtime failure without disclosing connection details.
fn admission(error: impl std::fmt::Display) -> QueueError {
	QueueError::Runtime(error.to_string())
}

/// Encodes an application object within the retained evidence budget.
fn bounded_object(value: &Value, max: usize) -> Result<String, QueueError> {
	let encoded = value.to_string();
	if !value.is_object() || encoded.len() > max {
		return Err(QueueError::Definition(format!(
			"job run data must be an object of at most {max} bytes"
		)));
	}
	Ok(encoded)
}

/// Validates the progress projection before a fenced write.
fn progress_json(progress: &JobRunProgress) -> Result<(String, Option<String>), QueueError> {
	if progress
		.stage
		.as_ref()
		.is_some_and(|stage| stage.chars().count() > 200)
		|| serde_json::to_vec(progress)
			.map_err(|error| QueueError::Definition(error.to_string()))?
			.len() > 1_000_000
	{
		return Err(QueueError::Definition("invalid job run checkpoint".into()));
	}
	Ok((
		bounded_object(&progress.state, 1_000_000)?,
		progress
			.result
			.as_ref()
			.map(|result| bounded_object(result, 1_000_000))
			.transpose()?,
	))
}

/// Decodes a persisted object without exposing its raw contents on a malformed record.
fn decode_object(encoded: String) -> Result<Value, QueueError> {
	let value: Value = serde_json::from_str(&encoded)
		.map_err(|_| QueueError::Corrupt("invalid job run object".into()))?;
	if !value.is_object() {
		return Err(QueueError::Corrupt("invalid job run object".into()));
	}
	Ok(value)
}

/// Restores the application checkpoint both for inspection and a serialized update.
fn decode_progress(row: &MySqlRow) -> Result<JobRunProgress, QueueError> {
	Ok(JobRunProgress {
		state: decode_object(row.try_get("state")?)?,
		result: row
			.try_get::<Option<String>, _>("result")?
			.map(decode_object)
			.transpose()?,
		stage: row.try_get("stage")?,
		completed: row.try_get("completed")?,
		total: row.try_get("total")?,
		failures: row.try_get("failures")?,
	})
}
