//! Operator replay using the portable Redis queue envelope and existing producer.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use super::{invalid_record, valid_label, Envelope, QueueError, RedisQueueDriver};

/// Overrides for a retained Redis failure. An omitted field inherits its source setting.
#[derive(Clone, Debug, Default)]
pub struct RetryOptions {
	/// Destination worker queue. The source queue is the default.
	pub queue: Option<String>,
	/// Maximum attempts on the fresh delivery.
	pub max_tries: Option<u32>,
	/// Delay before the first claim.
	pub delay: Duration,
	/// Optional portable delay policy for ordinary retries.
	pub backoff: Option<Value>,
	/// Optional application-owned origin of the replacement delivery.
	pub origin: Option<Value>,
	/// Fresh duration during which ordinary retries can be scheduled. Zero clears the source deadline.
	pub retry_for: Duration,
}

impl RedisQueueDriver {
	/// Replays a retained terminal failure, preserving its audit record and job data.
	/// The caller authorizes access to this Redis prefix. Each successful call creates a delivery.
	pub async fn retry_failed(
		&self,
		id: &str,
		options: RetryOptions,
	) -> Result<String, QueueError> {
		if !valid_label(id) {
			return Err(failure_not_found());
		}
		if options.max_tries == Some(0)
			|| options.delay > Duration::from_secs(365 * 86_400)
			|| options
				.queue
				.as_deref()
				.is_some_and(|queue| !valid_label(queue))
		{
			return Err(QueueError::Definition(
				"invalid Redis queue replay options".into(),
			));
		}
		let failure = self.failed_job(id).await?.ok_or_else(failure_not_found)?;
		let source = failure.payload;
		source.validate().map_err(|_| invalid_record())?;
		let persisted = source.value();
		let now = SystemTime::now();
		let mut payload = json!({
			"uuid": super::token(),
			"job": persisted["job"],
			"displayName": persisted.get("displayName").and_then(Value::as_str).unwrap_or(persisted["job"].as_str().ok_or_else(invalid_record)?),
			"data": persisted["data"],
			"maxTries": options.max_tries.map(Value::from).unwrap_or_else(|| persisted["maxTries"].clone()),
			"retryOf": { "failedJobId": failure.id, "jobUuid": persisted["uuid"] },
		});
		if let Some(backoff) = options
			.backoff
			.or_else(|| persisted.get("backoff").cloned())
		{
			payload["backoff"] = backoff;
		}
		if let Some(origin) = options.origin.or_else(|| persisted.get("origin").cloned()) {
			payload["origin"] = origin;
		}
		if let Some(chained) = persisted.get("chained") {
			payload["chained"] = chained.clone();
		}
		if !options.retry_for.is_zero() {
			let elapsed = now
				.duration_since(UNIX_EPOCH)
				.map_err(|_| invalid_record())?;
			payload["retryUntil"] =
				json!(elapsed.as_secs() as f64 + options.retry_for.as_secs_f64().ceil());
		}
		let mut replacement = Envelope::from_json(payload)?;
		replacement.1 = source.1;
		self.push(
			options.queue.as_deref().unwrap_or(&failure.queue),
			&replacement,
			options.delay,
			Some(now),
		)
		.await
	}
}

/// Reports active, missing and expired failure identifiers through the same operator error.
fn failure_not_found() -> QueueError {
	QueueError::Definition("failed Redis queue job was not found".into())
}
