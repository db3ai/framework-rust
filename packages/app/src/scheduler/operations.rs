//! Durable schedule inspection and cancellation for app operators.

use sqlx::Row;

use crate::queue::cancel_waiting_delivery;
use super::{QueuedScheduler, Scheduler, SchedulerError, schedule_timing};

pub(crate) const STATUS: &str = "CASE
	WHEN j.id IS NULL THEN 'claimed'
	WHEN j.status='pending' AND COALESCE(j.deferred, j.attempts=0 AND j.last_error IS NOT NULL) THEN 'deferred'
	WHEN j.status='pending' AND j.attempts>0 THEN 'retrying'
	WHEN j.status='pending' THEN 'queued'
	ELSE j.status END";

/// A reserved or deferred attempt always has a nonzero attempt count or a stored diagnostic.
/// Reading the diagnostic also supports receipts from before the deferred marker was added.
pub(crate) const UNSTARTED_JOB: &str =
	"j.status='pending' AND j.attempts=0 AND j.last_error IS NULL";

/// Delayed receipts use an independent ULID. Catch-up receipts retain their 64-character
/// recovery hash. This distinction includes delayed receipts created by earlier releases.
pub(crate) const DELAYED_RECEIPT: &str = "o.status='enqueued' AND CHAR_LENGTH(RTRIM(o.id))=26";

pub(super) const STATUSES: &[&str] = &[
	"claimed",
	"queued",
	"running",
	"retrying",
	"deferred",
	"succeeded",
	"failed",
];

/// Applies the same history limits to every service in the scheduler console.
pub(crate) fn validate_history(status: Option<&str>, limit: u32) -> Result<(), SchedulerError> {
	if let Some(status) = status.filter(|status| !status.is_empty()) {
		if !STATUSES.contains(&status) {
			return Err(SchedulerError::Definition(format!("unknown scheduler status {status:?}")));
		}
	}
	if !(1..=200).contains(&limit) {
		return Err(SchedulerError::Definition("history limit must be between 1 and 200".into()));
	}
	Ok(())
}

/// Application declaration projected for trusted console and monitoring use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduledDefinition {
	/// Canonical schedule name.
	pub name: String,
	/// Human-readable calendar declaration.
	pub timing: String,
	/// Fully qualified queue job name.
	pub job_name: String,
}

/// One retained occurrence and the current state of its durable queue job.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduledRun {
	/// Stable occurrence ID.
	pub id: String,
	/// Canonical schedule name.
	pub name: String,
	/// Occurrence time in whole Unix seconds.
	pub due_at: i64,
	/// Queue job ID retained with the occurrence.
	pub job_id: Option<String>,
	/// Portable scheduler state derived from the queue ownership and outcome.
	pub status: String,
	/// Attempts charged to the application handler.
	pub attempts: u32,
	/// Latest queue diagnostic for trusted operators.
	pub last_error: Option<String>,
}

impl Scheduler {
	/// Reads active declarations without admitting an occurrence.
	pub fn definitions(&self) -> Vec<ScheduledDefinition> {
		self.schedules
			.iter()
			.map(|schedule| {
				let declaration = &schedule.declaration;
				let timing = schedule_timing(declaration.daily.as_ref(), declaration.interval_seconds);
				ScheduledDefinition {
					name: declaration.name.clone(),
					timing,
					job_name: declaration.job.clone(),
				}
			})
			.collect()
	}

	/// Reads a bounded newest-first history without loading job payloads.
	pub async fn history(
		&self,
		status: Option<&str>,
		limit: u32,
	) -> Result<Vec<ScheduledRun>, SchedulerError> {
		let status = status.filter(|status| !status.is_empty());
		validate_history(status, limit)?;
		let _permit = self.runtime.enter()?;
		let sql = format!(
			"SELECT CAST(o.id AS CHAR CHARACTER SET utf8mb4) AS id,
				CAST(o.name AS CHAR CHARACTER SET utf8mb4) AS name, o.due_at,
				CAST(o.job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
				CAST({STATUS} AS CHAR CHARACTER SET utf8mb4) AS status,
				CAST(COALESCE(j.attempts,0) AS UNSIGNED) AS attempts, j.last_error
			FROM db3_schedule_occurrences o
			LEFT JOIN db3_queue_jobs j ON j.owner=o.owner AND j.id=o.job_id
			WHERE (? IS NULL OR {STATUS}=?)
			ORDER BY o.due_at DESC,o.id DESC LIMIT ?",
		);
		let rows = sqlx::query(&sql)
			.bind(status)
			.bind(status)
			.bind(limit)
			.fetch_all(self.runtime.database().pool())
			.await?;
		rows.into_iter()
			.map(|row| {
				Ok(ScheduledRun {
					id: row.try_get("id")?,
					name: row.try_get("name")?,
					due_at: row.try_get("due_at")?,
					job_id: row.try_get("job_id")?,
					status: row.try_get("status")?,
					attempts: row.try_get("attempts")?,
					last_error: row.try_get("last_error")?,
				})
			})
			.collect()
	}
}

impl QueuedScheduler {
	/// Reads active declarations without admitting an occurrence.
	pub fn definitions(&self) -> Vec<ScheduledDefinition> {
		self.inner.definitions()
	}

	/// Reads a bounded newest-first history without loading job payloads.
	pub async fn history(
		&self,
		status: Option<&str>,
		limit: u32,
	) -> Result<Vec<ScheduledRun>, SchedulerError> {
		self.inner.history(status, limit).await
	}

	/// Removes waiting occurrences of active delayed definitions for the literal
	/// job prefix. Keep the producer quiescent during the surrounding maintenance.
	pub async fn cancel_waiting(
		&self,
		job_prefix: &str,
		except: &[&str],
	) -> Result<usize, SchedulerError> {
		let prefix = job_prefix.trim();
		if prefix.is_empty() {
			return Err(SchedulerError::Definition(
				"a nonempty job prefix is required".into(),
			));
		}
		let _permit = self.inner.runtime.enter()?;
		// Lock each occurrence and its queue row until both deletes commit. A
		// concurrent claim either wins before these locks or observes the removal.
		let mut tx = self.inner.runtime.database().pool().begin().await?;
		let mut removed = 0;
		for schedule in &self.inner.schedules {
			let job = schedule.declaration.job.as_str();
			if !job.starts_with(prefix) || except.contains(&job) {
				continue;
			}
			let statement = format!(
				"SELECT CAST(o.id AS CHAR CHARACTER SET utf8mb4), CAST(j.id AS CHAR CHARACTER SET utf8mb4)
				FROM db3_schedule_occurrences o
				LEFT JOIN db3_queue_jobs j ON j.owner=o.owner AND j.id=o.job_id
				WHERE o.schedule_id=? AND o.fingerprint=?
				AND (j.id IS NULL OR ({UNSTARTED_JOB}))
				ORDER BY o.due_at FOR UPDATE",
			);
			let waiting: Vec<(String, Option<String>)> = sqlx::query_as(&statement)
				.bind(&schedule.identity)
				.bind(&schedule.fingerprint)
				.fetch_all(&mut *tx)
				.await?;
			for (occurrence, job) in waiting {
				if let Some(job) = job {
					if !cancel_waiting_delivery(&mut tx, schedule.declaration.owner.as_str(), &job).await? {
						continue;
					}
				}
				sqlx::query("DELETE FROM db3_schedule_occurrences WHERE id=?")
					.bind(occurrence)
					.execute(&mut *tx)
					.await?;
				removed += 1;
			}
		}
		tx.commit().await?;
		Ok(removed)
	}
}
