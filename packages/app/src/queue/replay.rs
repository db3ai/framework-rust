//! Operator replay of an audited terminal delivery.

use std::time::Duration;

use sqlx::Row;

use crate::apps::AppPath;
use crate::queue::RetryOptions;

use super::{record, runtime_error, DispatchRequest, Queue, QueueError, RECORD_COLUMNS};

impl Queue {
	/// Creates a fresh job from an installed owner's failed delivery.
	/// The replacement keeps its handler and payload generation, and its first
	/// attempt starts with a fresh budget. The caller authorizes the owner.
	pub async fn retry_failed(
		&self,
		owner: &AppPath,
		id: &str,
		options: RetryOptions,
	) -> Result<String, QueueError> {
		self.retry_failure(Some(owner), id, options).await
	}

	/// Replays only an active compiled job when a trusted queue console supplies the global failure ID.
	pub(in crate::queue) async fn retry_registered(
		&self,
		id: &str,
		options: RetryOptions,
	) -> Result<String, QueueError> {
		self.retry_failure(None, id, options).await
	}

	/// Reads the source and validates its owner/version under the same transaction as publication.
	async fn retry_failure(
		&self,
		owner: Option<&AppPath>,
		id: &str,
		options: RetryOptions,
	) -> Result<String, QueueError> {
		let _permit = self.runtime.enter().map_err(runtime_error)?;
		if ulid::Ulid::from_string(id).is_err() {
			return Err(failure_not_found());
		}
		// Publish the replacement and its lineage together, and keep the failed
		// row present until commit even if maintenance purges old receipts.
		let mut transaction = self.database().pool().begin().await?;
		let owner_path = owner.map(AppPath::as_str);
		let row = sqlx::query(&format!(
			"SELECT {RECORD_COLUMNS} FROM db3_queue_jobs
			WHERE id=? AND status='failed' AND (? IS NULL OR owner=?) FOR UPDATE"
		))
		.bind(id)
		.bind(owner_path)
		.bind(owner_path)
		.fetch_optional(&mut *transaction)
		.await?
		.ok_or_else(failure_not_found)?;
		let failed = record(&row)?;
		if failed.run_id.is_some() {
			return Err(failure_not_found());
		}
		if owner.is_none()
			&& !self.declarations().get(&failed.job).is_some_and(|job| {
				job.owner == failed.owner && job.payload_version == failed.payload_version
			}) {
			return Err(failure_not_found());
		}
		let retry_delay = Duration::from_millis(row.try_get("retry_delay_ms")?);
		let request = DispatchRequest {
			owner: failed.owner,
			job: failed.job,
			payload_version: failed.payload_version,
			data: failed.data,
			queue: options.queue.unwrap_or(failed.queue),
			max_attempts: options.max_attempts.unwrap_or(failed.max_attempts),
			fail_on_expired_final_attempt: failed.fail_on_expired_final_attempt,
			retry_delay,
			backoff: options.backoff.or(failed.backoff),
			retry_for: options.retry_for,
			delay: options.delay,
			idempotency_key: None,
			chained: failed.chained,
		};
		self.validate_dispatch(&request)?;
		let replacement = Self::insert_in_transaction(&mut transaction, request, None).await?;
		sqlx::query("UPDATE db3_queue_jobs SET retry_of=? WHERE id=?")
			.bind(id)
			.bind(&replacement)
			.execute(&mut *transaction)
			.await?;
		transaction.commit().await?;
		self.notify_committed().await;
		Ok(replacement)
	}
}

/// Reports unavailable receipts without distinguishing other owners' deliveries.
fn failure_not_found() -> QueueError {
	QueueError::Definition("failed queue job not found".into())
}
