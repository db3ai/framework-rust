//! Event-driven wakeups and reconciliation of due delays and expired leases.

use std::collections::HashSet;
use std::time::Duration;

use super::{
	script, scripts,
	transport::{closed, unavailable},
	valid_label, QueueError, RedisQueueDriver,
};
use crate::queue::Cancellation;

/// Ordered queue names, or wildcard discovery of all nonexcluded queues.
#[derive(Default)]
pub struct Selection {
	/// Named queues in priority order. An empty list defaults to `default`.
	pub names: Vec<String>,
	/// Discovers every queue with pending work.
	pub all: bool,
	/// Queue names skipped by this worker.
	pub exclude: Vec<String>,
}

impl RedisQueueDriver {
	/// Waits for work or a due deadline without acquiring a job. A timeout is optional.
	pub async fn wait_for_work(
		&self,
		selection: &Selection,
		timeout: Option<Duration>,
		stop: &Cancellation,
	) -> Result<(), QueueError> {
		tokio::select! {
			biased;
			_ = self.closed.cancelled() => Err(closed()),
			_ = stop.cancelled() => Ok(()),
			result = self.wait(selection, timeout) => result,
		}
	}

	/// Captures the cursor before checking work and calculating the next stored deadline.
	async fn wait(
		&self,
		selection: &Selection,
		timeout: Option<Duration>,
	) -> Result<(), QueueError> {
		let stream = self.key("wake");
		let latest: Vec<(String, Vec<String>)> = self
			.command(
				redis::cmd("XREVRANGE")
					.arg(&stream)
					.arg("+")
					.arg("-")
					.arg("COUNT")
					.arg(1),
			)
			.await?;
		let cursor = latest.first().map_or("0-0", |entry| entry.0.as_str());
		let names = self.selected_names(selection).await?;
		let keys: Vec<_> = names
			.iter()
			.flat_map(|name| {
				[
					self.queue_key(name, "ready"),
					self.queue_key(name, "delayed"),
					self.queue_key(name, "reserved"),
				]
			})
			.collect();
		let millis: i64 = self.command(&script(scripts::WAIT_DEADLINE, &keys)).await?;
		if millis == 0 {
			return Ok(());
		}
		let deadline = u64::try_from(millis).ok().map(Duration::from_millis);
		let limit = match (deadline, timeout) {
			(Some(deadline), Some(timeout)) => Some(deadline.min(timeout)),
			(deadline, timeout) => deadline.or(timeout),
		};
		if let Some(limit) = limit {
			tokio::select! {
				_ = tokio::time::sleep(limit) => Ok(()),
				result = self.block(&stream, cursor) => result,
			}
		} else {
			self.block(&stream, cursor).await
		}
	}

	/// Uses one owned connection per wait and releases it when the wait is cancelled.
	async fn block(&self, stream: &str, cursor: &str) -> Result<(), QueueError> {
		let _wait = self.waits.acquire().await.map_err(|_| closed())?;
		let mut connection =
			tokio::time::timeout(self.timeout, self.client.get_multiplexed_async_connection())
				.await
				.map_err(|_| unavailable())?
				.map_err(|_| unavailable())?;
		let _: redis::Value = redis::cmd("XREAD")
			.arg("BLOCK")
			.arg(0)
			.arg("COUNT")
			.arg(1)
			.arg("STREAMS")
			.arg(stream)
			.arg(cursor)
			.query_async(&mut connection)
			.await
			.map_err(|_| unavailable())?;
		Ok(())
	}

	/// Returns the unique set of queues the worker considers in its original order.
	pub async fn selected_names(&self, selection: &Selection) -> Result<Vec<String>, QueueError> {
		let mut names = if selection.all {
			self.queue_names().await?
		} else if selection.names.is_empty() {
			vec!["default".into()]
		} else {
			selection.names.clone()
		};
		if names.iter().any(|name| !valid_label(name)) {
			return Err(QueueError::Definition(
				"invalid Redis queue selection".into(),
			));
		}
		let excluded: HashSet<_> = selection.exclude.iter().collect();
		let mut seen = HashSet::new();
		names.retain(|name| !excluded.contains(name) && seen.insert(name.clone()));
		Ok(names)
	}
}
