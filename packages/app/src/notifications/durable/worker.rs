//! Atomic unread claims and queue-driven provider delivery.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;

use crate::apps::JobDefinition;
use crate::queue::{DispatchRequest, JobContext, JobOutcome, Queue};

use super::store::{self, NewRecord, TABLE};
use super::{
	ChannelDriver, DurableNotificationError, DurableNotifications, FOLLOW_UP_JOB, FOLLOW_UP_QUEUE,
};

/// Version one of the durable notification job payload.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FollowUp {
	notification_id: String,
	message: Value,
}

impl DurableNotifications {
	/// Registers delivery in the app's normal job catalogue.
	pub fn job(self: &Arc<Self>) -> JobDefinition {
		let service = self.clone();
		JobDefinition::new(FOLLOW_UP_JOB, 1).handle(move |context| {
			let service = service.clone();
			async move { service.handle_job(context).await }
		})
	}

	/// Handles the registered job using the driver configuration of the executing process.
	pub async fn handle_job(&self, context: JobContext) -> JobOutcome {
		let Ok(payload) = serde_json::from_value::<FollowUp>(context.delivery.record.data) else {
			return JobOutcome::Fail("invalid notification follow-up payload".into());
		};
		match self
			.deliver_held(&payload.notification_id, payload.message)
			.await
		{
			Ok(()) => JobOutcome::Success,
			Err(error) => JobOutcome::Retry(error.to_string()),
		}
	}

	/// Commits a channel history row and its pending job together on the same database.
	pub(super) async fn hold(
		&self,
		queue: &Queue,
		entry: &NewRecord<'_>,
		message: Value,
		delay: Duration,
	) -> Result<(), DurableNotificationError> {
		// Until dispatch commits, a fresh held record must stay invisible to history and workers.
		let mut transaction = self.database().pool().begin().await?;
		store::insert(&mut *transaction, entry).await?;
		let row = sqlx::query(&format!(
			"SELECT id FROM {TABLE} WHERE in_app_id=? AND channel=? FOR UPDATE"
		))
		.bind(entry.in_app_id)
		.bind(entry.channel)
		.fetch_one(&mut *transaction)
		.await?;
		let notification_id = row.try_get_unchecked("id")?;
		let data = serde_json::to_value(FollowUp {
			notification_id,
			message,
		})
		.map_err(|_| DurableNotificationError::Invalid)?;
		let mut request = DispatchRequest::new(
			self.owner.clone(),
			format!("{}.{FOLLOW_UP_JOB}", self.owner.as_str()),
			1,
			data,
		);
		request.queue = FOLLOW_UP_QUEUE.into();
		request.delay = delay;
		queue
			.dispatch_in_transaction(&mut transaction, request)
			.await?;
		transaction.commit().await?;
		queue.notify_committed().await;
		Ok(())
	}

	/// Claims a pending channel only once and skips it when the reader already consumed the inbox item.
	async fn deliver_held(&self, id: &str, message: Value) -> Result<(), DurableNotificationError> {
		if ulid::Ulid::from_string(id).is_err() {
			return Err(DurableNotificationError::Invalid);
		}
		let pool = self.database().pool();
		let Some(record) = sqlx::query(&format!(
			"SELECT channel,address,in_app_id FROM {TABLE}
			WHERE id=? AND status='held' AND in_app_id IS NOT NULL"
		))
		.bind(id)
		.fetch_optional(pool)
		.await?
		else {
			return Ok(());
		};
		let channel: String = record.try_get_unchecked("channel")?;
		let driver = self
			.options
			.drivers
			.get(channel.as_str())
			.ok_or(DurableNotificationError::Invalid)?;
		let inbox: String = record.try_get_unchecked("in_app_id")?;
		let claim = sqlx::query(&format!(
			"UPDATE {TABLE} SET status=CASE WHEN EXISTS(
			SELECT 1 FROM in_app_messages WHERE id=? AND read_at IS NULL AND archived_at IS NULL
			) THEN 'sending' ELSE 'skipped' END,updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='held'"
		))
		.bind(&inbox)
		.bind(id)
		.execute(pool)
		.await?;
		if claim.rows_affected() == 0 {
			return Ok(());
		}
		let row = sqlx::query(&format!("SELECT status FROM {TABLE} WHERE id=?"))
			.bind(id)
			.fetch_one(pool)
			.await?;
		if row.try_get_unchecked::<String, _>("status")? == "skipped" {
			return Ok(());
		}
		let address: String = record.try_get_unchecked("address")?;
		self.send_to_provider(id, true, driver.as_ref(), &address, message)
			.await?;
		Ok(())
	}

	/// Records the provider outcome and leaves a retryable pending row on a held delivery failure.
	pub(super) async fn send_to_provider(
		&self,
		id: &str,
		held: bool,
		driver: &dyn ChannelDriver,
		address: &str,
		message: Value,
	) -> Result<Value, DurableNotificationError> {
		let pool = self.database().pool();
		match driver.send(address, message).await {
			Ok(outcome) => {
				let reference = outcome.get("id").and_then(Value::as_str).map(|id| {
					let units: Vec<_> = id.encode_utf16().take(255).collect();
					String::from_utf16_lossy(&units)
				});
				sqlx::query(&format!(
					"UPDATE {TABLE} SET status='sent',reference=?,error=NULL,
					sent_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='sending'"
				))
				.bind(reference)
				.bind(id)
				.execute(pool)
				.await?;
				Ok(outcome)
			}
			Err(error) => {
				let status = if held { "held" } else { "failed" };
				sqlx::query(&format!(
					"UPDATE {TABLE} SET status=?,error='notification channel delivery failed',
					updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='sending'"
				))
				.bind(status)
				.bind(id)
				.execute(pool)
				.await?;
				Err(error)
			}
		}
	}
}
