//! MariaDB persistence for immutable schedule bindings and accepted occurrences.

use sqlx::Row;

use crate::apps::MaintenanceGuard;
use crate::db::Database;

use super::{BoundSchedule, OccurrenceStatus, ScheduleOccurrence, SchedulerError};

/// Creates scheduler-owned metadata only while runtime admission is quiescent.
pub(super) async fn initialize(database: &Database) -> Result<(), SchedulerError> {
	let mut guard = MaintenanceGuard::acquire(database).await?;
	let result = async {
		guard.ensure_quiescent().await?;
		sqlx::query(
			"CREATE TABLE IF NOT EXISTS db3_schedule_definitions (
			id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			name VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			checkpoint BIGINT NOT NULL,
			created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY schedule_owner_name (owner, name)
		) ENGINE=InnoDB",
		)
		.execute(&mut *guard.connection())
		.await?;
		sqlx::query(
			"CREATE TABLE IF NOT EXISTS db3_schedule_occurrences (
			id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			schedule_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			name VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			due_at BIGINT NOT NULL,
			fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			job_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
			created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY schedule_due (schedule_id, due_at),
			KEY schedule_owner_status (owner, status),
			CONSTRAINT schedule_occurrence_status CHECK (status IN ('pending', 'enqueued'))
		) ENGINE=InnoDB",
		)
		.execute(&mut *guard.connection())
		.await?;
		sqlx::query(
			"ALTER TABLE db3_schedule_occurrences ADD INDEX IF NOT EXISTS schedule_owner_job (owner,job_id)",
		)
		.execute(&mut *guard.connection())
		.await?;
		Ok::<(), SchedulerError>(())
	}
	.await;
	let cleanup = guard.close().await;
	result?;
	cleanup?;
	Ok(())
}

/// Atomically establishes initial coverage and refuses configuration drift on reuse.
pub(super) async fn load_checkpoint(
	database: &Database,
	schedule: &BoundSchedule,
	now: i64,
) -> Result<i64, SchedulerError> {
	let first_due = if schedule.declaration.daily.is_some() { now/60*60 } else { now / schedule.interval * schedule.interval };
	let initial_checkpoint = first_due - 1;
	sqlx::query(
		"INSERT INTO db3_schedule_definitions (id, owner, name, fingerprint, checkpoint)
		 VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = id",
	)
	.bind(&schedule.identity)
	.bind(schedule.declaration.owner.as_str())
	.bind(&schedule.declaration.name)
	.bind(&schedule.fingerprint)
	.bind(initial_checkpoint)
	.execute(database.executor())
	.await?;
	let row = sqlx::query(
		"SELECT CAST(owner AS CHAR CHARACTER SET utf8mb4) AS owner, CAST(name AS CHAR CHARACTER SET utf8mb4) AS name, CAST(fingerprint AS CHAR CHARACTER SET utf8mb4) AS fingerprint, checkpoint FROM db3_schedule_definitions WHERE id = ?",
	)
	.bind(&schedule.identity)
	.fetch_optional(database.executor())
	.await?
	.ok_or_else(|| SchedulerError::History(schedule.declaration.name.clone()))?;
	if row.try_get::<String, _>("owner")? != schedule.declaration.owner.as_str()
		|| row.try_get::<String, _>("name")? != schedule.declaration.name
	{
		return Err(SchedulerError::History(schedule.declaration.name.clone()));
	}
	if row.try_get::<String, _>("fingerprint")? != schedule.fingerprint {
		return Err(SchedulerError::DefinitionChanged(
			schedule.declaration.name.clone(),
		));
	}
	let checkpoint: i64 = row.try_get("checkpoint")?;
	if checkpoint < -1 {
		return Err(SchedulerError::History(schedule.declaration.name.clone()));
	}
	Ok(checkpoint)
}

/// Advances only acknowledged coverage and never moves another replica's cursor backward.
pub(super) async fn advance_checkpoint(
	database: &Database,
	schedule: &BoundSchedule,
	through: i64,
) -> Result<(), SchedulerError> {
	let result = sqlx::query(
		"UPDATE db3_schedule_definitions
		 SET checkpoint = GREATEST(checkpoint, ?), updated_at = CURRENT_TIMESTAMP(6)
		 WHERE id = ? AND fingerprint = ?",
	)
	.bind(through)
	.bind(&schedule.identity)
	.bind(&schedule.fingerprint)
	.execute(database.executor())
	.await?;
	if result.rows_affected() == 0 {
		let row = sqlx::query(
			"SELECT CAST(fingerprint AS CHAR CHARACTER SET utf8mb4) AS fingerprint, checkpoint FROM db3_schedule_definitions WHERE id = ?",
		)
		.bind(&schedule.identity)
		.fetch_optional(database.executor())
		.await?
		.ok_or_else(|| SchedulerError::History(schedule.declaration.name.clone()))?;
		if row.try_get::<String, _>("fingerprint")? != schedule.fingerprint {
			return Err(SchedulerError::DefinitionChanged(
				schedule.declaration.name.clone(),
			));
		}
		if row.try_get::<i64, _>("checkpoint")? < through {
			return Err(SchedulerError::History(schedule.declaration.name.clone()));
		}
	}
	Ok(())
}

/// Persists dispatch intent before enqueue and reports already acknowledged occurrences.
pub(super) async fn begin_occurrence(
	database: &Database,
	schedule: &BoundSchedule,
	due_at: i64,
) -> Result<bool, SchedulerError> {
	let id = occurrence_id(schedule, due_at);
	sqlx::query(
		"INSERT INTO db3_schedule_occurrences
		 (id, schedule_id, owner, name, due_at, fingerprint, status)
		 VALUES (?, ?, ?, ?, ?, ?, 'pending') ON DUPLICATE KEY UPDATE id = id",
	)
	.bind(&id)
	.bind(&schedule.identity)
	.bind(schedule.declaration.owner.as_str())
	.bind(&schedule.declaration.name)
	.bind(due_at)
	.bind(&schedule.fingerprint)
	.execute(database.executor())
	.await?;
	let row = sqlx::query(
		"SELECT CAST(schedule_id AS CHAR CHARACTER SET utf8mb4) AS schedule_id,
		 CAST(owner AS CHAR CHARACTER SET utf8mb4) AS owner,
		 CAST(name AS CHAR CHARACTER SET utf8mb4) AS name, due_at,
		 CAST(fingerprint AS CHAR CHARACTER SET utf8mb4) AS fingerprint,
		 CAST(status AS CHAR CHARACTER SET utf8mb4) AS status,
		 CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id
		 FROM db3_schedule_occurrences WHERE id = ?",
	)
	.bind(&id)
	.fetch_optional(database.executor())
	.await?
	.ok_or_else(|| SchedulerError::History(schedule.declaration.name.clone()))?;
	if row.try_get::<String, _>("schedule_id")? != schedule.identity
		|| row.try_get::<String, _>("owner")? != schedule.declaration.owner.as_str()
		|| row.try_get::<String, _>("name")? != schedule.declaration.name
		|| row.try_get::<i64, _>("due_at")? != due_at
		|| row.try_get::<String, _>("fingerprint")? != schedule.fingerprint
	{
		return Err(SchedulerError::History(schedule.declaration.name.clone()));
	}
	let status: String = row.try_get("status")?;
	let job_id: Option<String> = row.try_get("job_id")?;
	match (status.as_str(), job_id) {
		("pending", None) => Ok(false),
		("enqueued", Some(id)) if !id.is_empty() => Ok(true),
		_ => Err(SchedulerError::History(schedule.declaration.name.clone())),
	}
}

/// Acknowledges only the same immutable intent and validates competing acknowledgements.
pub(super) async fn acknowledge_occurrence(
	database: &Database,
	schedule: &BoundSchedule,
	due_at: i64,
	job_id: &str,
) -> Result<(), SchedulerError> {
	let id = occurrence_id(schedule, due_at);
	sqlx::query(
		"UPDATE db3_schedule_occurrences SET status = 'enqueued', job_id = ?, updated_at = CURRENT_TIMESTAMP(6)
		 WHERE id = ? AND fingerprint = ? AND status = 'pending' AND job_id IS NULL",
	).bind(job_id).bind(&id).bind(&schedule.fingerprint).execute(database.executor()).await?;
	let row = sqlx::query(
		"SELECT CAST(status AS CHAR CHARACTER SET utf8mb4) AS status, CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id, CAST(fingerprint AS CHAR CHARACTER SET utf8mb4) AS fingerprint FROM db3_schedule_occurrences WHERE id = ?",
	)
	.bind(&id)
	.fetch_optional(database.executor())
	.await?
	.ok_or_else(|| SchedulerError::History(schedule.declaration.name.clone()))?;
	if row.try_get::<String, _>("status")? != "enqueued"
		|| row.try_get::<Option<String>, _>("job_id")?.as_deref() != Some(job_id)
		|| row.try_get::<String, _>("fingerprint")? != schedule.fingerprint
	{
		return Err(SchedulerError::History(schedule.declaration.name.clone()));
	}
	Ok(())
}

/// Reads retained occurrence state without treating queue acceptance as job completion.
pub(super) async fn occurrences(
	database: &Database,
	schedule: &BoundSchedule,
	limit: u32,
) -> Result<Vec<ScheduleOccurrence>, SchedulerError> {
	let rows = sqlx::query(
		"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id, due_at, CAST(status AS CHAR CHARACTER SET utf8mb4) AS status, CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id FROM db3_schedule_occurrences
		 WHERE schedule_id IN (?, ?) ORDER BY due_at DESC, id DESC LIMIT ?",
	)
	.bind(&schedule.identity)
	.bind(schedule.manual_identity())
	.bind(limit)
	.fetch_all(database.executor())
	.await?;
	rows.into_iter()
		.map(|row| {
			let status = match row.try_get::<String, _>("status")?.as_str() {
				"pending" => OccurrenceStatus::Pending,
				"enqueued" => OccurrenceStatus::Enqueued,
				_ => return Err(SchedulerError::History(schedule.declaration.name.clone())),
			};
			Ok(ScheduleOccurrence {
				id: row.try_get("id")?,
				owner: schedule.declaration.owner.clone(),
				schedule: schedule.declaration.name.clone(),
				due_at: row.try_get("due_at")?,
				status,
				job_id: row.try_get("job_id")?,
			})
		})
		.collect()
}

/// Uses the same digest as the queue key while retaining a fixed-size SQL primary key.
fn occurrence_id(schedule: &BoundSchedule, due_at: i64) -> String {
	super::occurrence_key(&schedule.identity, due_at)
		.trim_start_matches("schedule:")
		.to_owned()
}
