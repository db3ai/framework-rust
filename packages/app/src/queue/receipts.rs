//! Delivery outcomes retained separately from live queue storage.

use serde_json::Value;
use sqlx::{MySql, Transaction};

use crate::db::Database;

use super::{Queue, QueueError};

pub(super) const RECEIPT_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS db3_queue_receipts (
	job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	owner VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	queue VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	job VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	payload_version INT UNSIGNED NOT NULL,
	metadata LONGTEXT NOT NULL,
	status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NULL,
	attempts INT UNSIGNED NULL,
	last_error TEXT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";

impl Queue {
	/// Adds storage for retained delivery outcomes during an explicit schema upgrade.
	pub async fn expand_receipt_schema(database: &Database) -> Result<(), QueueError> {
		sqlx::query(RECEIPT_SCHEMA)
			.execute(database.executor())
			.await?;
		Ok(())
	}

	/// Keeps application-supplied receipt metadata in the transaction that dispatched the job.
	pub(crate) async fn retain_receipt_in_transaction(
		transaction: &mut Transaction<'_, MySql>,
		job_id: &str,
		metadata: &Value,
	) -> Result<(), QueueError> {
		sqlx::query(
			"INSERT INTO db3_queue_receipts (job_id,owner,queue,job,payload_version,metadata,status,attempts,last_error)
			SELECT id,owner,queue,job,payload_version,?,IF(status IN ('succeeded','failed'),status,NULL),
				IF(status IN ('succeeded','failed'),attempts,NULL),IF(status IN ('succeeded','failed'),last_error,NULL)
			FROM db3_queue_jobs WHERE id=?
			ON DUPLICATE KEY UPDATE job_id=db3_queue_receipts.job_id",
		)
		.bind(metadata.to_string())
		.bind(job_id)
		.execute(&mut **transaction)
		.await?;
		Ok(())
	}
}

/// Saves the fenced terminal outcome before its transaction can release the job.
pub(super) async fn settle_receipt(
	transaction: &mut Transaction<'_, MySql>,
	job_id: &str,
) -> Result<(), QueueError> {
	sqlx::query(
		"UPDATE db3_queue_jobs j INNER JOIN db3_queue_receipts r ON r.job_id=j.id
		SET r.status=j.status,r.attempts=j.attempts,r.last_error=j.last_error
		WHERE j.id=? AND r.status IS NULL AND j.status IN ('succeeded','failed')",
	)
	.bind(job_id)
	.execute(&mut **transaction)
	.await?;
	Ok(())
}
