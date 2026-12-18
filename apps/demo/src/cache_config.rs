//! App-owned selection of the Notes count cache.

use db3_app::cache::{Cache, CacheConfig, CacheStoreConfig, RedisFailurePolicy};
use db3_demo::DemoResult;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Resolves the selected store before sharing it with Notes' host and request handlers.
pub(crate) async fn notes_cache() -> DemoResult<Arc<Cache>> {
	let url = std::env::var("DB3_NOTES_CACHE_URL").unwrap_or_default();
	let namespace = std::env::var("DB3_NOTES_CACHE_NAMESPACE").unwrap_or_default();
	let store = std::env::var("DB3_NOTES_CACHE_STORE").unwrap_or_default();
	let clone = std::env::var("DB3_NOTES_CACHE_CLONE").unwrap_or_default();
	let (url, namespace, store) = (url.trim(), namespace.trim(), store.trim());
	let selected = match (store, url, namespace) {
		("", "", "") => "memory",
		("", _, _) => "shared",
		(name, _, _) => name,
	};
	let ttl = Some(Duration::from_secs(30));
	let mut stores = BTreeMap::from([(
		"memory".into(),
		CacheStoreConfig::Memory {
			max_entries: None,
			ttl,
		},
	)]);
	match selected {
		"memory" => {}
		"shared" => {
			validate_shared(url, namespace)?;
			stores.insert(
				"shared".into(),
				CacheStoreConfig::Redis {
					url: url.into(),
					namespace: namespace.into(),
					ttl,
					connect_timeout: None,
					clear_batch_size: None,
				},
			);
		}
		_ => return Err("DB3_NOTES_CACHE_STORE must be memory or shared".into()),
	}
	let config = CacheConfig {
		default: Some(selected.into()),
		stores: Some(stores),
	};
	if selected == "memory" {
		let cache = match clone.trim() {
			"" | "true" => Cache::configured(config).await?,
			"false" => Cache::configured_with_shared_values(config).await?,
			_ => return Err("DB3_NOTES_CACHE_CLONE must be true or false".into()),
		};
		return Ok(Arc::new(cache.with_in_flight_writes()?));
	}
	let policy = std::env::var("DB3_NOTES_CACHE_FAILURE").unwrap_or_default();
	let cache = match policy.trim() {
		"" => Cache::configured(config).await?,
		"bypass" => {
			Cache::configured_with_redis_policy(config, RedisFailurePolicy::default()).await?
		}
		"strict" => {
			Cache::configured_with_redis_policy(
				config,
				RedisFailurePolicy {
					throw_on_connect_error: true,
					throw_on_errors: true,
				},
			)
			.await?
		}
		_ => return Err("DB3_NOTES_CACHE_FAILURE must be bypass or strict".into()),
	};
	Ok(Arc::new(cache.with_in_flight_writes()?))
}

/// Validates selected shared settings without echoing connection credentials.
fn validate_shared(url: &str, namespace: &str) -> DemoResult<()> {
	if url.is_empty()
		|| namespace.is_empty()
		|| namespace.len() > 200
		|| !namespace
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
	{
		return Err("the Notes cache requires a URL and a namespace of 1 to 200 letters, digits, underscores or hyphens".into());
	}
	if !url::Url::parse(url).is_ok_and(|endpoint| {
		matches!(endpoint.scheme(), "redis" | "rediss")
			&& endpoint.has_host()
			&& endpoint.query().is_none()
			&& endpoint.fragment().is_none()
	}) {
		return Err("the Notes cache requires a Redis connection URL".into());
	}
	Ok(())
}
