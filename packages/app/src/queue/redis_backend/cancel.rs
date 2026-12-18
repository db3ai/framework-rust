//! Redis cancellation and acknowledgement of saved run outcomes.

use serde::{Deserialize, Serialize};

use super::{invalid_record, script, scripts, RedisQueueDriver, Stored};
use crate::queue::{Queue, QueueError};

/// Retains the minimum identity needed to retry a cancelled run's SQL settlement.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancellationReceipt {
	job_type: String,
	run_id: String,
	delivery_key: String,
}

impl CancellationReceipt {
	/// Recognizes the portable recorded-job reference without persisting other envelope data.
	fn from_job(job: &Stored) -> Option<Self> {
		let envelope = job.payload.value();
		let run_id = envelope["data"]["runId"].as_str()?;
		let delivery_key = envelope["data"]["deliveryKey"].as_str()?;
		if ulid::Ulid::from_string(run_id).is_err() || !matches!(delivery_key.len(), 26 | 36) {
			return None;
		}
		Some(Self {
			job_type: envelope["job"].as_str()?.to_owned(),
			run_id: run_id.to_owned(),
			delivery_key: delivery_key.to_owned(),
		})
	}
}

impl RedisQueueDriver {
	/// Removes an unreserved ordinary delivery using its authorized receipt.
	pub async fn cancel(&self, id: &str) -> Result<bool, QueueError> {
		self.cancel_delivery(id, None).await
	}

	/// Removes an unreserved delivery and settles its saved run. Retry with the
	/// same receipt if MariaDB is unavailable after Redis accepts cancellation.
	pub async fn cancel_with_run_store(&self, id: &str, runs: &Queue) -> Result<bool, QueueError> {
		self.cancel_delivery(id, Some(runs)).await
	}

	/// Chooses ordinary deletion or recorded cancellation with a durable Redis receipt.
	async fn cancel_delivery(&self, id: &str, runs: Option<&Queue>) -> Result<bool, QueueError> {
		let raw: Option<Vec<u8>> = self.command(redis::cmd("HGET").arg(self.key("jobs")).arg(id)).await?;
		let Some(raw) = raw else {
			let Some(runs) = runs else { return Ok(false) };
			let receipt = self.command(redis::cmd("HGET").arg(self.key("cancelled-runs")).arg(id)).await?;
			return self.complete_cancellation(id, runs, receipt).await;
		};
		let stored = Stored::read(&raw)?;
		let keys = [
			self.key("jobs"), self.queue_key(&stored.queue, "reserved"), self.queue_key(&stored.queue, "delayed"),
			self.queue_key(&stored.queue, "ready"), self.key("claims"),
		];
		if let Some((runs, reference)) = runs.zip(CancellationReceipt::from_job(&stored)) {
			let encoded = serde_json::to_vec(&reference).map_err(|_| invalid_record())?;
			let [jobs, reserved, delayed, ready, claims] = keys;
			let receipt = self.command(
				script(scripts::CANCEL_RECORDED, &[jobs, reserved, delayed, ready, claims, self.key("cancelled-runs")])
					.arg(id).arg(raw.as_slice()).arg(encoded.as_slice()),
			).await?;
			return self.complete_cancellation(id, runs, receipt).await;
		}
		self.command(script(scripts::CANCEL, &keys).arg(id)).await
	}

	/// Acknowledges the Redis receipt only after the retained outcome is durable in MariaDB.
	async fn complete_cancellation(
		&self,
		id: &str,
		runs: &Queue,
		receipt: Option<Vec<u8>>,
	) -> Result<bool, QueueError> {
		let Some(raw) = receipt else { return Ok(false) };
		let saved: CancellationReceipt = serde_json::from_slice(&raw).map_err(|_| invalid_record())?;
		runs.cancel_broker_job_run(&saved.job_type, saved.run_id, saved.delivery_key).await?;
		let _: i64 = self.command(redis::cmd("HDEL").arg(self.key("cancelled-runs")).arg(id)).await?;
		Ok(true)
	}
}
