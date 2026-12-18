//! Ordered acceptance of independent jobs.

use std::fmt;

use super::{DispatchRequest, Queue, QueueError};

/// A failed submission together with the receipts acknowledged before it.
#[derive(Debug)]
pub struct BatchDispatchError {
	/// Committed receipts in the caller's input order.
	pub accepted: Vec<String>,
	/// The dispatch error for the first unsuccessful item.
	pub cause: QueueError,
}

impl fmt::Display for BatchDispatchError {
	/// Identifies the failed position without serializing job data or receipts.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(formatter, "dispatch batch item {} failed: {}", self.accepted.len() + 1, self.cause)
	}
}

impl std::error::Error for BatchDispatchError {
	/// Exposes the dispatch failure for callers that distinguish retry and validation errors.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		Some(&self.cause)
	}
}

impl Queue {
	/// Submits independent jobs in request order using ordinary dispatch and idempotency.
	/// An error retains the committed prefix and stops further submissions.
	pub async fn batch(&self, requests: Vec<DispatchRequest>) -> Result<Vec<String>, BatchDispatchError> {
		let mut accepted = Vec::with_capacity(requests.len());
		for request in requests {
			match self.dispatch(request).await {
				Ok(id) => accepted.push(id),
				Err(cause) => return Err(BatchDispatchError { accepted, cause }),
			}
		}
		Ok(accepted)
	}
}
