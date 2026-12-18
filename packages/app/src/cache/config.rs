//! Selection and construction of one named application cache store.

use super::{Cache, CacheError};
use crate::config::trim_ecmascript;
use std::collections::BTreeMap;
#[cfg(feature = "redis-cache")]
use std::sync::Arc;
use std::time::Duration;

/// Names the one store the application will own for its lifetime.
///
/// Omit both fields for a bounded store named `memory`. Other definitions
/// are only inspected when the application selects them.
#[derive(Default)]
pub struct CacheConfig {
	/// Store name. The default name is `memory`.
	pub default: Option<String>,
	/// Named definitions allowed by the application.
	pub stores: Option<BTreeMap<String, CacheStoreConfig>>,
}

/// Declares one bounded process-local store or an optional Redis adapter.
pub enum CacheStoreConfig {
	/// Keeps expiring and least-recently-used values in the application process.
	Memory {
		/// Least-recently-used capacity. Omit to retain up to 1,000 values.
		max_entries: Option<usize>,
		/// Default lifetime for entries that supply no write TTL.
		ttl: Option<Duration>,
	},
	/// Shares expiring values across replicas with the same owned namespace.
	Redis {
		/// Redis connection URL, including credentials only when required.
		url: String,
		/// Key namespace owned by this store.
		namespace: String,
		/// Default lifetime for entries that supply no write TTL.
		ttl: Option<Duration>,
		/// Connection deadline. The default is two seconds.
		connect_timeout: Option<Duration>,
		/// Maximum number of owned keys passed to a single clear command.
		clear_batch_size: Option<usize>,
	},
}

/// Selects which Redis write failures the caller observes.
///
/// An explicit policy also selects on-demand connection, read misses during
/// Redis failures and best-effort namespace clearing. The default policy
/// bypasses connection and command errors.
#[derive(Clone, Copy, Debug, Default)]
pub struct RedisFailurePolicy {
	/// Reports connection failures during a write or key deletion.
	pub throw_on_connect_error: bool,
	/// Reports command errors and writes that cannot reach the server.
	pub throw_on_errors: bool,
}

impl Cache {
	/// Opens only the selected store and transfers its lifetime to the caller.
	pub async fn configured(config: CacheConfig) -> Result<Self, CacheError> {
		Self::open_configured(config, None, false).await
	}

	/// Opens the selected memory store with shareable process-local values.
	pub async fn configured_with_shared_values(config: CacheConfig) -> Result<Self, CacheError> {
		Self::open_configured(config, None, true).await
	}

	/// Applies a portable failure policy when the selected store uses Redis.
	pub async fn configured_with_redis_policy(
		config: CacheConfig,
		policy: RedisFailurePolicy,
	) -> Result<Self, CacheError> {
		Self::open_configured(config, Some(policy), false).await
	}

	/// Resolves the store once for both eager and on-demand Redis callers.
	async fn open_configured(
		config: CacheConfig,
		redis_policy: Option<RedisFailurePolicy>,
		share_values: bool,
	) -> Result<Self, CacheError> {
		#[cfg(not(feature = "redis-cache"))]
		let _ = redis_policy;
		let default = trim_ecmascript(config.default.as_deref().unwrap_or("memory"));
		if default.is_empty() {
			return Err(CacheError(
				"cache default store must be a nonempty string".into(),
			));
		}
		let store = match config.stores {
			None if default == "memory" => return Self::open_memory(1000, None, share_values),
			stores => stores
				.and_then(|mut stores| stores.remove(default))
				.ok_or_else(|| CacheError(format!("cache store {default:?} is not configured")))?,
		};
		match store {
			CacheStoreConfig::Memory { max_entries, ttl } => {
				Self::open_memory(max_entries.unwrap_or(1000), ttl, share_values)
			}
			CacheStoreConfig::Redis { .. } if share_values => Err(CacheError(
				"shared cache values require a memory store".into(),
			)),
			#[cfg(feature = "redis-cache")]
			CacheStoreConfig::Redis {
				url,
				namespace,
				ttl,
				connect_timeout,
				clear_batch_size,
			} => {
				let driver = super::RedisDriver::open(
					&url,
					&namespace,
					connect_timeout.unwrap_or(Duration::from_secs(2)),
					clear_batch_size.unwrap_or(500),
					redis_policy,
				)
				.await?;
				Ok(Self::new(Arc::new(driver), ttl))
			}
			#[cfg(not(feature = "redis-cache"))]
			CacheStoreConfig::Redis { .. } => Err(CacheError(
				"the application was built without the Redis cache adapter".into(),
			)),
		}
	}
}
