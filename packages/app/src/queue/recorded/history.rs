//! Tenant-scoped pages of retained attempts and diagnostic events.

use serde_json::Value;
use sqlx::Row;
use ulid::Ulid;

use crate::queue::{Queue, QueueError};

use super::{admission, decode_object, validate_lookup};

/// Evidence of one tracked attempt, including recovery after an expired delivery.
#[derive(Clone, Debug)]
pub struct JobRunAttempt {
	/// Stable attempt record identity.
	pub id: String,
	/// Attempt sequence from the run, independent of the delivery retry budget.
	pub attempt: i32,
	/// Original accepted queue delivery.
	pub delivery_id: String,
	/// Latest attempt outcome.
	pub status: String,
	/// Bounded diagnostic for the attempt.
	pub error: Option<String>,
	/// UTC execution start, in Unix milliseconds.
	pub started_at_ms: i64,
	/// UTC attempt end, in Unix milliseconds.
	pub completed_at_ms: Option<i64>,
}

/// Structured diagnostics saved during a tracked attempt.
#[derive(Clone, Debug)]
pub struct JobRunEvent {
	/// Stable event identity and page cursor.
	pub id: String,
	/// Sequence of the attempt that produced this event.
	pub attempt: i32,
	/// Classification chosen by the application or worker.
	pub level: String,
	/// Bounded diagnostic text.
	pub message: String,
	/// Optional diagnostic object.
	pub data: Option<Value>,
	/// UTC recording time, in Unix milliseconds.
	pub created_at_ms: Option<i64>,
}

impl Queue {
	/// Returns up to 100 attempts after the supplied sequence, ordered from oldest to newest.
	pub async fn job_run_attempts(
		&self,
		tenant: &str,
		id: &str,
		after: i32,
	) -> Result<Vec<JobRunAttempt>, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		validate_lookup(tenant, id)?;
		let rows = sqlx::query("SELECT CONVERT(id USING utf8mb4) AS id,attempt,delivery_id,status,error,
			CAST(UNIX_TIMESTAMP(started_at)*1000 AS SIGNED) AS started_at_ms,CAST(UNIX_TIMESTAMP(completed_at)*1000 AS SIGNED) AS completed_at_ms
			FROM job_run_attempts WHERE run_id=? AND BINARY tenant_id=? AND attempt>? ORDER BY attempt,id LIMIT 100")
			.bind(id).bind(tenant).bind(after).fetch_all(self.database().executor()).await?;
		rows.into_iter()
			.map(|row| {
				Ok(JobRunAttempt {
					id: row.try_get("id")?,
					attempt: row.try_get("attempt")?,
					delivery_id: row.try_get("delivery_id")?,
					status: row.try_get("status")?,
					error: row.try_get("error")?,
					started_at_ms: row.try_get("started_at_ms")?,
					completed_at_ms: row.try_get("completed_at_ms")?,
				})
			})
			.collect()
	}

	/// Returns up to 100 events in ID order after the supplied event cursor.
	pub async fn job_run_events(
		&self,
		tenant: &str,
		id: &str,
		after: &str,
	) -> Result<Vec<JobRunEvent>, QueueError> {
		let _permit = self.runtime().enter().map_err(admission)?;
		validate_lookup(tenant, id)?;
		if !after.is_empty() && Ulid::from_string(after).is_err() {
			return Err(QueueError::JobRunNotFound);
		}
		let rows = sqlx::query("SELECT CONVERT(id USING utf8mb4) AS id,attempt,level,message,CONVERT(data USING utf8mb4) AS data,
			CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) AS created_at_ms
			FROM job_run_events WHERE run_id=? AND BINARY tenant_id=? AND id>? ORDER BY id LIMIT 100")
			.bind(id).bind(tenant).bind(after).fetch_all(self.database().executor()).await?;
		rows.into_iter()
			.map(|row| {
				Ok(JobRunEvent {
					id: row.try_get("id")?,
					attempt: row.try_get("attempt")?,
					level: row.try_get("level")?,
					message: row.try_get("message")?,
					data: row
						.try_get::<Option<String>, _>("data")?
						.map(decode_object)
						.transpose()?,
					created_at_ms: row.try_get("created_at_ms")?,
				})
			})
			.collect()
	}
}
