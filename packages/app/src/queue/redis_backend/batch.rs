//! Independent Redis submissions with ordered acknowledgement.

use std::time::{Duration, SystemTime};

use super::{Envelope, RedisQueueDriver};
use crate::queue::{BatchDispatchError, Queue};

/// An envelope and its delivery options for an independent Redis job.
pub struct BatchRequest {
	/// Destination queue.
	pub queue: String,
	/// Ordinary portable job envelope.
	pub envelope: Envelope,
	/// Time before the first claim.
	pub delay: Duration,
	/// Explicit acceptance timestamp, or the current time when omitted.
	pub created_at: Option<SystemTime>,
}

impl RedisQueueDriver {
	/// Publishes independent envelopes in request order. A supplied run store
	/// applies named retention. An error reports the already accepted prefix.
	pub async fn push_batch(
		&self,
		requests: Vec<BatchRequest>,
		runs: Option<&Queue>,
	) -> Result<Vec<String>, BatchDispatchError> {
		let mut accepted = Vec::with_capacity(requests.len());
		for request in requests {
			let result = if let Some(runs) = runs {
				self.push_named(runs, &request.queue, request.envelope, request.delay, request.created_at).await
			} else {
				self.push(&request.queue, &request.envelope, request.delay, request.created_at).await
			};
			match result {
				Ok(id) => accepted.push(id),
				Err(cause) => return Err(BatchDispatchError { accepted, cause }),
			}
		}
		Ok(accepted)
	}
}
