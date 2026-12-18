//! Bounded commands, owned idle readers and shutdown for the Redis queue.

use std::time::Duration;

use redis::{aio::ConnectionManager, Client, Cmd, FromRedisValue};
use tokio::sync::{Mutex, Semaphore};

use super::{valid_label, QueueError};
use crate::queue::Cancellation;

/// Bounds ordinary command time and the number of separate idle connections.
pub struct RedisQueueOptions {
	/// Timeout for a connection attempt or an ordinary queue command.
	pub timeout: Duration,
	/// Maximum simultaneous idle readers on this driver.
	pub max_blocking_waits: usize,
}

impl Default for RedisQueueOptions {
	/// Uses a two-second command budget and eight isolated idle readers.
	fn default() -> Self {
		Self {
			timeout: Duration::from_secs(2),
			max_blocking_waits: 8,
		}
	}
}

/// Opt-in Redis/Valkey storage sharing the db3 queue protocol with peer editions.
pub struct RedisQueueDriver {
	pub(super) prefix: String,
	pub(super) client: Client,
	pub(super) timeout: Duration,
	pub(super) waits: Semaphore,
	pub(super) closed: Cancellation,
	command: Mutex<Option<ConnectionManager>>,
}

impl RedisQueueDriver {
	/// Verifies a Redis endpoint and reserves a dedicated application namespace.
	pub async fn connect(
		url: &str,
		prefix: &str,
		options: RedisQueueOptions,
	) -> Result<Self, QueueError> {
		if !valid_label(prefix)
			|| options.timeout.is_zero()
			|| !(1..=1024).contains(&options.max_blocking_waits)
			|| !url::Url::parse(url).is_ok_and(|url| {
				url.scheme() == "redis"
					&& url.has_host()
					&& url.query().is_none()
					&& url.fragment().is_none()
			}) {
			return Err(QueueError::Definition(
				"invalid Redis queue URL, prefix or connection bounds".into(),
			));
		}
		let client = Client::open(url).map_err(|_| {
			QueueError::Definition("invalid Redis queue connection settings".into())
		})?;
		let command = tokio::time::timeout(options.timeout, client.get_connection_manager())
			.await
			.map_err(|_| unavailable())?
			.map_err(|_| unavailable())?;
		Ok(Self {
			prefix: prefix.into(),
			client,
			timeout: options.timeout,
			waits: Semaphore::new(options.max_blocking_waits),
			closed: Cancellation::new(),
			command: Mutex::new(Some(command)),
		})
	}

	/// Cancels owned waiters and releases the shared command connection.
	pub async fn close(&self) {
		self.closed.cancel();
		self.command.lock().await.take();
	}

	/// Applies one shared command without exposing credentials or payload logs.
	pub(super) async fn command<T: FromRedisValue>(&self, command: &Cmd) -> Result<T, QueueError> {
		let operation = async {
			let mut connection = self
				.command
				.lock()
				.await
				.as_ref()
				.cloned()
				.ok_or_else(closed)?;
			command
				.query_async(&mut connection)
				.await
				.map_err(|_| unavailable())
		};
		tokio::select! {
			biased;
			_ = self.closed.cancelled() => Err(closed()),
			result = tokio::time::timeout(self.timeout, operation) => result.map_err(|_| unavailable())?,
		}
	}
}

/// Reports explicitly shut-down queue ownership.
pub(super) fn closed() -> QueueError {
	QueueError::Runtime("Redis queue is closed".into())
}
/// Formats transport failures without echoing provider details.
pub(super) fn unavailable() -> QueueError {
	QueueError::Runtime("Redis queue operation failed".into())
}
