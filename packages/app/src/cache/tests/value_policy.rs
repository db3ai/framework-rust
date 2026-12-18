//! Shared value-derived cache lifetimes through the public memory and Redis stores.

#[path = "invalidation.rs"]
mod invalidation;
#[path = "keys.rs"]
mod keys;

use db3_app::cache::{Cache, CacheConfig, CacheError, CacheStoreConfig, ValueCacheOptions};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::oneshot;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Policy {
	value: Value,
	ttl_ms: u64,
	threshold_ms: u64,
}

#[derive(Deserialize)]
struct Entry {
	key: String,
	#[serde(flatten)]
	policy: Policy,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	default_ttl_ms: u64,
	expiration_check_ms: u64,
	retention_check_ms: u64,
	timeout_ms: u64,
	expiring: Entry,
	steady: Entry,
	stale: Entry,
	replacement: Policy,
}

impl Fixture {
	/// Loads the workspace's neutral cache value policy fixture.
	fn read() -> Arc<Self> {
		let root =
			PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
		let source = std::fs::read(root.join("fixtures/cache-value-policy-v1.json")).unwrap();
		Arc::new(serde_json::from_slice(&source).unwrap())
	}

	/// Resolves the policy from a hit or a freshly computed value.
	fn policy(&self, value: &Value) -> &Policy {
		[
			&self.expiring.policy,
			&self.steady.policy,
			&self.stale.policy,
			&self.replacement,
		]
		.into_iter()
		.find(|policy| policy.value == *value)
		.expect("value has a policy in the shared fixture")
	}
}

/// Selects a cache with the fixture's default lifetime and exercises its public operations.
async fn verify(store: CacheStoreConfig, fixture: Arc<Fixture>) -> Result<(), CacheError> {
	let cache = Cache::configured(CacheConfig {
		default: Some("selected".into()),
		stores: Some(BTreeMap::from([("selected".into(), store)])),
	})
	.await?;
	let deadline = Duration::from_millis(fixture.timeout_ms);
	let result = tokio::time::timeout(deadline, exercise(&cache, fixture)).await;
	let cleanup = cache.clear().await.and(cache.close().await);
	result.expect("cache refresh must return while its loader is blocked")?;
	cleanup
}

/// Checks computed expiry, coalescing and retention beyond the default TTL.
async fn exercise(cache: &Cache, fixture: Arc<Fixture>) -> Result<(), CacheError> {
	let lifetimes = Arc::clone(&fixture);
	let thresholds = Arc::clone(&fixture);
	let options = ValueCacheOptions {
		ttl: Some(Arc::new(move |value| {
			Duration::from_millis(lifetimes.policy(value).ttl_ms)
		})),
		refresh_threshold: Some(Arc::new(move |value| {
			Duration::from_millis(thresholds.policy(value).threshold_ms)
		})),
		..Default::default()
	};
	for entry in [&fixture.expiring, &fixture.steady, &fixture.stale] {
		let value = entry.policy.value.clone();
		assert_eq!(
			cache
				.get_or_set_with_policy(&entry.key, || async move { Ok(value) }, options.clone())
				.await?,
			entry.policy.value
		);
	}
	tokio::time::sleep(Duration::from_millis(fixture.expiration_check_ms)).await;
	assert_eq!(cache.get(&fixture.expiring.key).await?, None);
	let unexpected_loads = Arc::new(AtomicUsize::new(0));
	let loads = Arc::clone(&unexpected_loads);
	let unexpected = move || async move {
		loads.fetch_add(1, Ordering::Relaxed);
		Err(CacheError("cache hit must not start this loader".into()))
	};
	assert_eq!(
		cache
			.get_or_set_with_policy(&fixture.steady.key, unexpected.clone(), options.clone())
			.await?,
		fixture.steady.policy.value
	);
	let (started, start) = oneshot::channel();
	let (release, gate) = oneshot::channel();
	let replacement = fixture.replacement.value.clone();
	let stale = cache
		.get_or_set_with_policy(
			&fixture.stale.key,
			|| async move {
				let _ = started.send(());
				gate.await
					.map_err(|_| CacheError("test ended before release".into()))?;
				Ok(replacement)
			},
			options.clone(),
		)
		.await?;
	assert_eq!(stale, fixture.stale.policy.value);
	start.await.expect("near-expiry hit schedules a refresh");
	assert_eq!(
		cache
			.get_or_set_with_policy(&fixture.stale.key, unexpected.clone(), options.clone())
			.await?,
		fixture.stale.policy.value
	);
	release.send(()).expect("refresh loader is waiting");
	tokio::time::sleep(Duration::from_millis(fixture.retention_check_ms)).await;
	assert_eq!(
		cache.get(&fixture.steady.key).await?,
		Some(fixture.steady.policy.value.clone())
	);
	assert_eq!(
		cache.get(&fixture.stale.key).await?,
		Some(fixture.replacement.value.clone())
	);
	assert_eq!(
		cache
			.get_or_set_with_policy(&fixture.stale.key, unexpected, options)
			.await?,
		fixture.replacement.value
	);
	assert_eq!(unexpected_loads.load(Ordering::Relaxed), 0);
	Ok(())
}

/// Runs the common fixture with a bounded in-process store.
#[tokio::test]
#[ignore = "requires the workspace shared contract fixtures"]
async fn shared_memory_value_policy() -> Result<(), CacheError> {
	let fixture = Fixture::read();
	verify(
		CacheStoreConfig::Memory {
			max_entries: Some(10),
			ttl: Some(Duration::from_millis(fixture.default_ttl_ms)),
		},
		fixture,
	)
	.await
}

/// Runs the common fixture with its own namespace on a disposable loopback Redis.
#[cfg(feature = "redis-cache")]
#[tokio::test]
#[ignore = "requires the workspace fixtures and disposable Redis"]
async fn shared_redis_value_policy() -> Result<(), CacheError> {
	let fixture = Fixture::read();
	let url = std::env::var("DB3_TEST_REDIS_URL").expect("use the disposable Redis fixture runner");
	let parsed = url::Url::parse(&url).unwrap();
	assert_eq!(parsed.scheme(), "redis");
	assert!(matches!(
		parsed.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	verify(
		CacheStoreConfig::Redis {
			url,
			namespace: format!("db3_policy_{}", ulid::Ulid::new()),
			ttl: Some(Duration::from_millis(fixture.default_ttl_ms)),
			connect_timeout: Some(Duration::from_secs(2)),
			clear_batch_size: Some(1),
		},
		fixture,
	)
	.await
}
