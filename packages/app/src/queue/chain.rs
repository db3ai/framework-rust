//! Success-dependent continuations stored beside a MariaDB delivery.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{MySql, Row, Transaction};
use std::time::Duration;

use crate::apps::AppPath;

use super::store::{record, RECORD_COLUMNS};
use super::{DispatchRequest, Queue, QueueError};

/// One installed job to submit after the preceding step succeeds.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainStep {
	/// Canonical app path owning this step.
	pub owner: String,
	/// Fully qualified job name.
	pub job: String,
	/// Exact installed generation that accepts the data.
	pub payload_version: u32,
	/// Application data for this step.
	pub data: Value,
}

impl ChainStep {
	/// Identifies a continuation through the same owner and job contract as an ordinary dispatch.
	pub fn new(owner: &AppPath, job: impl Into<String>, payload_version: u32, data: Value) -> Self {
		Self { owner: owner.as_str().to_owned(), job: job.into(), payload_version, data }
	}
}

impl Queue {
	/// Queues the first job and retains later jobs in order under its receipt.
	/// Successors inherit its queue, attempts and backoff. The delay and retry window apply to the first step.
	pub async fn chain(&self, mut first: DispatchRequest, remaining: Vec<ChainStep>) -> Result<String, QueueError> {
		first.chained = remaining;
		self.dispatch(first).await
	}

	/// Releases one successor in the same transaction as the fenced completion.
	pub(super) async fn advance_chain(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		id: &str,
	) -> Result<(), QueueError> {
		let row = sqlx::query(&format!("SELECT {RECORD_COLUMNS} FROM db3_queue_jobs WHERE id=?"))
			.bind(id).fetch_one(&mut **transaction).await?;
		let storage = record(&row)?;
		let mut tail = storage.chained.into_iter();
		let Some(next) = tail.next() else { return Ok(()) };
		let owner = AppPath::new(next.owner).map_err(|error| QueueError::Corrupt(error.to_string()))?;
		let mut request = DispatchRequest::new(owner, next.job, next.payload_version, next.data);
		request.queue = storage.queue;
		request.max_attempts = storage.max_attempts;
		request.retry_delay = Duration::from_millis(row.try_get("retry_delay_ms")?);
		request.backoff = storage.backoff;
		request.fail_on_expired_final_attempt = storage.fail_on_expired_final_attempt;
		request.chained = tail.collect();
		self.validate_dispatch(&request)?;
		if let Some(run) = self.prepare_named_run(&request.job, &request.data)? {
			self.insert_named_run(transaction, request, run).await?;
		} else {
			Self::insert_in_transaction(transaction, request, None).await?;
		}
		Ok(())
	}
}
