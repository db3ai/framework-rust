//! Retained terminal deliveries and bounded queue console diagnostics.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use sqlx::{Row, mysql::MySqlRow};

use crate::apps::AppPath;
use crate::db::with_query_monitor_category;

use super::store::{RECORD_COLUMNS, record, runtime_error};
use super::{JobRecord, Queue, QueueError};

const RECENT_FAILURES: &str = "FROM db3_queue_jobs WHERE status='failed'
	ORDER BY updated_at_ms DESC, id DESC LIMIT ?";
const SUMMARY_COLUMNS: &str = "CAST(id AS CHAR CHARACTER SET utf8mb4) AS id,
	CAST(queue AS CHAR CHARACTER SET utf8mb4) AS queue, CAST(job AS CHAR CHARACTER SET utf8mb4) AS job,
	max_attempts, last_error, updated_at_ms";

/// The original MariaDB delivery and the time its terminal state was recorded.
pub struct FailedJob {
	/// Retained delivery, including the original payload and persisted diagnostic.
	pub record: JobRecord,
	/// Terminal transition time from the database clock.
	pub failed_at: DateTime<Utc>,
}

/// Portable failure metadata intended for an authorized operator console.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureSummary {
	/// Opaque failure identifier accepted by queue replay.
	pub id: String,
	/// Configured queue connection that recorded the failure.
	pub connection: String,
	/// Queue that processed the delivery.
	pub queue: String,
	/// Registered job name.
	pub job: String,
	/// Attempt limit attached to the original delivery.
	pub max_tries: u32,
	/// First line of the terminal diagnostic, limited to 300 characters.
	pub exception: String,
	/// Terminal transition time in UTC with millisecond precision.
	pub failed_at: String,
}

impl FailureSummary {
	/// Projects metadata into the shared operator response while bounding the diagnostic.
	pub(super) fn new(
		id: String,
		connection: String,
		queue: String,
		job: String,
		max_tries: u32,
		diagnostic: &str,
		failed_at: String,
	) -> Self {
		let exception = diagnostic
			.split('\n')
			.next()
			.unwrap_or_default()
			.trim()
			.chars()
			.take(300)
			.collect();
		Self {
			id,
			connection,
			queue,
			job,
			max_tries,
			exception,
			failed_at,
		}
	}
}

impl Queue {
	/// Lists this store's recent failures for authorized operators, newest first.
	/// Use the summary view when callers only need operational metadata.
	pub async fn failed_jobs(&self, limit: usize) -> Result<Vec<FailedJob>, QueueError> {
		let _permit = self.runtime().enter().map_err(runtime_error)?;
		let rows = with_query_monitor_category("queue", async {
			sqlx::query(&format!(
				"SELECT {RECORD_COLUMNS}, updated_at_ms {RECENT_FAILURES}"
			))
			.bind(failure_limit(limit))
			.fetch_all(self.database().executor())
			.await
		})
		.await?;
		rows.iter().map(read_failure).collect()
	}

	/// Reads a terminal delivery only within the caller-authorized application owner.
	pub async fn failed_job(
		&self,
		owner: &AppPath,
		id: &str,
	) -> Result<Option<FailedJob>, QueueError> {
		if ulid::Ulid::from_string(id).is_err() {
			return Ok(None);
		}
		let _permit = self.runtime().enter().map_err(runtime_error)?;
		let row = with_query_monitor_category("queue", async {
			sqlx::query(&format!(
				"SELECT {RECORD_COLUMNS}, updated_at_ms FROM db3_queue_jobs
				WHERE id=? AND owner=? AND status='failed'"
			))
			.bind(id)
			.bind(owner.as_str())
			.fetch_optional(self.database().executor())
			.await
		})
		.await?;
		row.as_ref().map(read_failure).transpose()
	}

	/// Lists failure metadata using a SQL projection that omits job payloads.
	pub async fn failure_summaries(&self, limit: usize) -> Result<Vec<FailureSummary>, QueueError> {
		let _permit = self.runtime().enter().map_err(runtime_error)?;
		let rows = with_query_monitor_category("queue", async {
			sqlx::query(&format!("SELECT {SUMMARY_COLUMNS} {RECENT_FAILURES}"))
				.bind(failure_limit(limit))
				.fetch_all(self.database().executor())
				.await
		})
		.await?;
		rows.iter()
			.map(|row| {
				let diagnostic: Option<String> = row.try_get("last_error")?;
				Ok(FailureSummary::new(
					row.try_get("id")?,
					"database".into(),
					row.try_get("queue")?,
					row.try_get("job")?,
					row.try_get("max_attempts")?,
					diagnostic.as_deref().unwrap_or_default(),
					read_failed_at(row)?.to_rfc3339_opts(SecondsFormat::Millis, true),
				))
			})
			.collect()
	}
}

/// Uses the queue contract's default and maximum list sizes.
fn failure_limit(limit: usize) -> u32 {
	if limit == 0 {
		100
	} else {
		limit.min(500) as u32
	}
}

/// Decodes an original terminal delivery through the queue's normal stored record adapter.
fn read_failure(row: &MySqlRow) -> Result<FailedJob, QueueError> {
	Ok(FailedJob {
		record: record(row)?,
		failed_at: read_failed_at(row)?,
	})
}

/// Reads a terminal row's last transition time, which replay leaves untouched.
fn read_failed_at(row: &MySqlRow) -> Result<DateTime<Utc>, QueueError> {
	let millis: u64 = row.try_get("updated_at_ms")?;
	i64::try_from(millis)
		.ok()
		.and_then(DateTime::from_timestamp_millis)
		.ok_or_else(|| QueueError::Corrupt("invalid terminal queue timestamp".into()))
}
