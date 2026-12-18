//! Namespaced Redis and Valkey cache with an optional portable failure policy.

use super::{CacheDriver, CacheError, CacheFuture, Entry, RedisFailurePolicy};
use crate::config::trim_ecmascript;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::Mutex;

struct RedisConnection {
	client: redis::Client,
	manager: Option<ConnectionManager>,
}

#[derive(Clone, Copy)]
enum Operation {
	Read,
	Write,
	Clear,
}

/// Redis-compatible cache with isolated keys and a single owned connection manager.
pub struct RedisDriver {
	connection: Mutex<Option<RedisConnection>>,
	prefix: String,
	timeout: Duration,
	clear_batch_size: usize,
	policy: Option<RedisFailurePolicy>,
}

impl RedisDriver {
	/// Verifies the server connection before returning the configured cache driver.
	pub async fn connect(
		url: &str,
		namespace: &str,
		timeout: Duration,
	) -> Result<Self, CacheError> {
		Self::open(url, namespace, timeout, 500, None).await
	}

	/// Validates the store and connects immediately when using the eager driver.
	pub(super) async fn open(
		url: &str,
		namespace: &str,
		timeout: Duration,
		clear_batch_size: usize,
		policy: Option<RedisFailurePolicy>,
	) -> Result<Self, CacheError> {
		let namespace = trim_ecmascript(namespace);
		if clear_batch_size == 0 || timeout.is_zero() {
			return Err(CacheError("invalid Redis cache resource bounds".into()));
		}
		if namespace.is_empty()
			|| namespace.len() > 200
			|| !namespace
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b':'))
		{
			return Err(CacheError(
				"cache namespace must be nonempty safe ASCII".into(),
			));
		}
		let client = redis::Client::open(trim_ecmascript(url))
			.map_err(|_| CacheError("invalid cache connection configuration".into()))?;
		let driver = Self {
			connection: Mutex::new(Some(RedisConnection {
				client,
				manager: None,
			})),
			prefix: format!("{namespace}:"),
			timeout,
			clear_batch_size,
			policy,
		};
		if policy.is_none() {
			driver.connection(Operation::Write).await?;
		}
		Ok(driver)
	}

	/// Coalesces the first successful connection and bounds time spent waiting for it.
	async fn connection(
		&self,
		operation: Operation,
	) -> Result<Option<ConnectionManager>, CacheError> {
		let result = tokio::time::timeout(self.timeout, async {
			let mut connection = self.connection.lock().await;
			let connection = connection
				.as_mut()
				.ok_or_else(|| CacheError("cache driver is closed".into()))?;
			if let Some(manager) = &connection.manager {
				return Ok(Some(manager.clone()));
			}
			let config = if self.policy.is_some() {
				ConnectionManagerConfig::new()
					.set_connection_timeout(self.timeout)
					.set_response_timeout(self.timeout)
					.set_number_of_retries(0)
			} else {
				ConnectionManagerConfig::new()
			};
			match connection
				.client
				.get_connection_manager_with_config(config)
				.await
			{
				Ok(manager) => {
					connection.manager = Some(manager.clone());
					Ok(Some(manager))
				}
				Err(_) => self.failure(operation, true, "cache connection failed"),
			}
		})
		.await;
		match result {
			Ok(result) => result,
			Err(_) => self.failure(operation, true, "cache connection timed out"),
		}
	}

	/// Encodes application keys so scan patterns cannot change their namespace.
	fn key(&self, key: &str) -> String {
		format!("{}{}", self.prefix, hex::encode(key.as_bytes()))
	}

	/// Recognizes exact owned keys and excludes any nested namespace.
	fn owns_key(&self, key: &str) -> bool {
		key.strip_prefix(&self.prefix).is_some_and(|suffix| {
			!suffix.is_empty()
				&& suffix.len().is_multiple_of(2)
				&& suffix
					.bytes()
					.all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
		})
	}

	/// Reports only cache-level errors and keeps connection details inside the driver.
	fn command_result<T>(
		&self,
		result: redis::RedisResult<T>,
		operation: Operation,
		message: &'static str,
	) -> Result<Option<T>, CacheError> {
		match result {
			Ok(value) => Ok(Some(value)),
			Err(error) => self.failure(
				operation,
				error.is_io_error() || error.is_timeout(),
				message,
			),
		}
	}

	/// Applies the selected outcome to one Redis failure, leaving local errors intact.
	fn failure<T>(
		&self,
		operation: Operation,
		connection: bool,
		message: &'static str,
	) -> Result<Option<T>, CacheError> {
		match self.policy {
			Some(policy) if matches!(operation, Operation::Write) => {
				if policy.throw_on_errors || (connection && policy.throw_on_connect_error) {
					Err(CacheError(message.into()))
				} else {
					Ok(None)
				}
			}
			Some(_) => Ok(None),
			None => Err(CacheError(message.into())),
		}
	}
}

impl CacheDriver for RedisDriver {
	/// Reads data and expiry atomically, preserving null-valued JSON hits.
	fn get<'a>(&'a self, key: &'a str) -> CacheFuture<'a, Option<Entry>> {
		Box::pin(async move {
			let Some(mut connection) = self.connection(Operation::Read).await? else {
				return Ok(None);
			};
			let key = self.key(key);
			let response = redis::pipe()
				.atomic()
				.cmd("GET")
				.arg(&key)
				.cmd("PTTL")
				.arg(&key)
				.query_async::<(Option<String>, i64)>(&mut connection)
				.await;
			let Some((Some(value), ttl)) =
				self.command_result(response, Operation::Read, "cache read failed")?
			else {
				return Ok(None);
			};
			match serde_json::from_str(&value) {
				Ok(value) => Ok(Some(Entry {
					value,
					remaining: u64::try_from(ttl).ok().map(Duration::from_millis),
				})),
				Err(_) => self.failure(Operation::Read, false, "cache payload is invalid JSON"),
			}
		})
	}

	/// Writes one JSON value with a validated optional millisecond expiry.
	fn set<'a>(&'a self, key: &'a str, value: Value, ttl: Option<Duration>) -> CacheFuture<'a, ()> {
		Box::pin(async move {
			let mut command = redis::cmd("SET");
			command.arg(self.key(key)).arg(value.to_string());
			if let Some(ttl) = ttl {
				command.arg("PX").arg(
					u64::try_from(ttl.as_millis())
						.map_err(|_| CacheError("cache TTL is too large".into()))?
						.max(1),
				);
			}
			let Some(mut connection) = self.connection(Operation::Write).await? else {
				return Ok(());
			};
			let response = command.query_async::<()>(&mut connection).await;
			self.command_result(response, Operation::Write, "cache write failed")?;
			Ok(())
		})
	}

	/// Deletes one encoded key, reporting whether Redis removed it.
	fn forget<'a>(&'a self, key: &'a str) -> CacheFuture<'a, bool> {
		Box::pin(async move {
			let Some(mut connection) = self.connection(Operation::Write).await? else {
				return Ok(false);
			};
			let response = redis::cmd("UNLINK")
				.arg(self.key(key))
				.query_async::<i64>(&mut connection)
				.await;
			Ok(self
				.command_result(response, Operation::Write, "cache delete failed")?
				.unwrap_or(0)
				> 0)
		})
	}

	/// Cleans only the owned namespace, using bounded SCAN and UNLINK batches.
	fn clear(&self) -> CacheFuture<'_, ()> {
		Box::pin(async move {
			let Some(mut connection) = self.connection(Operation::Clear).await? else {
				return Ok(());
			};
			let mut cursor = 0_u64;
			let pattern = format!("{}*", self.prefix);
			loop {
				let response = redis::cmd("SCAN")
					.arg(cursor)
					.arg("MATCH")
					.arg(&pattern)
					.arg("COUNT")
					.arg(self.clear_batch_size)
					.query_async::<(u64, Vec<String>)>(&mut connection)
					.await;
				let Some((next, keys)) =
					self.command_result(response, Operation::Clear, "cache scan failed")?
				else {
					return Ok(());
				};
				let keys: Vec<_> = keys.into_iter().filter(|key| self.owns_key(key)).collect();
				for batch in keys.chunks(self.clear_batch_size) {
					let response = redis::cmd("UNLINK")
						.arg(batch)
						.query_async::<i64>(&mut connection)
						.await;
					if self
						.command_result(response, Operation::Clear, "cache clear failed")?
						.is_none()
					{
						return Ok(());
					}
				}
				cursor = next;
				if cursor == 0 {
					return Ok(());
				}
			}
		})
	}

	/// Drops the driver's manager and prevents later callers from opening another connection.
	fn close(&self) -> CacheFuture<'_, ()> {
		Box::pin(async move {
			self.connection.lock().await.take();
			Ok(())
		})
	}
}
