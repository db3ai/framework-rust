//! Waiting delivery cancellation and retained run settlement.

use sqlx::MySqlConnection;

use super::recorded::RunDelivery;
use super::{store::runtime_error, Queue, QueueError};
use crate::apps::AppPath;

impl Queue {
	/// Removes a waiting delivery under its authorized owner. Recorded input
	/// and outcome stay available in the run history.
	pub async fn cancel(&self, owner: &AppPath, id: &str) -> Result<bool, QueueError> {
		let _permit = self.runtime().enter().map_err(runtime_error)?;
		let mut transaction = self.database().pool().begin().await?;
		let cancelled = cancel_waiting_delivery(&mut transaction, owner.as_str(), id).await?;
		transaction.commit().await?;
		Ok(cancelled)
	}

	/// Settles an authorized broker cancellation receipt under its original generation.
	#[cfg(feature = "redis-queue")]
	pub(in crate::queue) async fn cancel_broker_job_run(
		&self,
		kind: &str,
		id: String,
		generation: String,
	) -> Result<(), QueueError> {
		let _permit = self.runtime().enter().map_err(runtime_error)?;
		if kind.is_empty() || kind.len() > 200 || ulid::Ulid::from_string(&id).is_err()
			|| !matches!(generation.len(), 26 | 36)
		{
			return Err(QueueError::JobRunNotFound);
		}
		let reference = RunDelivery { run_id: id, delivery_key: generation };
		let mut connection = self.database().pool().acquire().await?;
		cancel_saved_run(&mut connection, kind, &reference).await?;
		Ok(())
	}
}

/// Removes a waiting delivery and settles its saved run under the caller's transaction.
/// A scheduler or app manager uses the same connection to retire the corresponding occurrence.
pub(crate) async fn cancel_waiting_delivery(
	connection: &mut MySqlConnection,
	owner: &str,
	id: &str,
) -> Result<bool, sqlx::Error> {
	let entry = sqlx::query_as::<_, (String, Option<String>)>(
		"SELECT CAST(job AS CHAR CHARACTER SET utf8mb4), CAST(recorded_run_id AS CHAR CHARACTER SET utf8mb4)
		FROM db3_queue_jobs WHERE id=? AND owner=? AND status='pending' AND lease_token IS NULL FOR UPDATE",
	)
	.bind(id).bind(owner).fetch_optional(&mut *connection).await?;
	let Some((kind, run)) = entry else { return Ok(false) };
	if let Some(run_id) = run {
		let reference = RunDelivery { run_id, delivery_key: id.to_owned() };
		cancel_saved_run(connection, &kind, &reference).await?;
	}
	sqlx::query("DELETE FROM db3_queue_jobs WHERE id=? AND owner=?")
		.bind(id).bind(owner).execute(connection).await?;
	Ok(true)
}

/// Updates only the waiting generation identified by the delivery being cancelled.
pub(super) async fn cancel_saved_run(
	connection: &mut MySqlConnection,
	kind: &str,
	reference: &RunDelivery,
) -> Result<(), sqlx::Error> {
	sqlx::query("UPDATE job_runs
		SET status='cancelled',error='Cancelled by the operator.',cancel_requested_at=COALESCE(cancel_requested_at,UTC_TIMESTAMP(3)),
			completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
		WHERE id=? AND BINARY job_type=? AND BINARY delivery_key=? AND status='waiting' AND lease_token IS NULL")
		.bind(&reference.run_id).bind(kind).bind(&reference.delivery_key)
		.execute(connection).await?;
	Ok(())
}
