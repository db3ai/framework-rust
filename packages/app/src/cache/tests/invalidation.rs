//! Cache Manager-compatible invalidation through real memory and Redis stores.

use db3_app::cache::{Cache, CacheError, CacheOptions};
use serde::Deserialize;
use serde_json::Value;
use std::{path::PathBuf, time::Duration};
use tokio::sync::oneshot;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	key: String,
	value: Value,
	acknowledged: bool,
	timeout_ms: u64,
	loads: Vec<Load>,
	refresh: Refresh,
}

#[derive(Deserialize)]
struct Load {
	key: String,
	operation: String,
	replacement: Option<Value>,
	published: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Refresh {
	key: String,
	cached: Value,
	replacement: Value,
	published: Value,
	ttl_ms: u64,
	threshold_ms: u64,
}

/// Checks the published value after mutations accepted by the cache service.
#[tokio::test]
#[ignore = "requires the shared cache fixtures"]
async fn shared_memory_cache_invalidation() -> Result<(), CacheError> {
	let cache = Cache::memory(16)?.with_in_flight_writes()?;
	verify(&cache, &cache).await
}

/// Applies peer invalidation through the same Redis namespace and separate connections.
#[cfg(feature = "redis-cache")]
#[tokio::test]
#[ignore = "requires a disposable loopback Redis and the shared cache fixtures"]
async fn shared_redis_cache_invalidation() -> Result<(), CacheError> {
	use db3_app::cache::{CacheConfig, CacheStoreConfig};
	use std::collections::BTreeMap;

	let endpoint = std::env::var("DB3_TEST_REDIS_URL").expect("set the disposable Redis endpoint");
	let url = url::Url::parse(&endpoint).expect("valid loopback Redis endpoint");
	assert_eq!(url.scheme(), "redis");
	assert!(matches!(
		url.host_str(),
		Some("127.0.0.1" | "[::1]" | "localhost")
	));
	let namespace = format!("db3_invalidation_{}", ulid::Ulid::new());
	let config = || CacheConfig {
		default: Some("shared".into()),
		stores: Some(BTreeMap::from([(
			"shared".into(),
			CacheStoreConfig::Redis {
				url: endpoint.clone(),
				namespace: namespace.clone(),
				ttl: None,
				connect_timeout: None,
				clear_batch_size: None,
			},
		)])),
	};
	let primary = Cache::configured(config()).await?.with_in_flight_writes()?;
	let peer = Cache::configured(config()).await?.with_in_flight_writes()?;
	let result = verify(&primary, &peer).await;
	let closed = peer.close().await;
	result.and(closed)
}

/// Applies a single fixture deadline and releases the owned store even on timeout.
async fn verify(cache: &Cache, peer: &Cache) -> Result<(), CacheError> {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let bytes =
		std::fs::read(root.join("fixtures/cache-invalidation-v1.json")).expect("read fixture");
	let fixture: Fixture =
		serde_json::from_slice(&bytes).expect("decode cache invalidation fixture");
	let result = tokio::time::timeout(
		Duration::from_millis(fixture.timeout_ms),
		exercise(cache, peer, fixture),
	)
	.await;
	let cleared = peer.clear().await;
	let closed = cache.close().await;
	result
		.expect("cache invalidation fixture failed to finish")
		.and(cleared)
		.and(closed)
}

/// Observes acknowledgement, lost values and new writes through the public service.
async fn exercise(cache: &Cache, peer: &Cache, fixture: Fixture) -> Result<(), CacheError> {
	assert_eq!(peer.forget(&fixture.key).await?, fixture.acknowledged);
	cache.set(&fixture.key, fixture.value.clone(), None).await?;
	assert_eq!(peer.get(&fixture.key).await?, Some(fixture.value));
	assert_eq!(peer.forget(&fixture.key).await?, fixture.acknowledged);
	assert_eq!(cache.get(&fixture.key).await?, None);
	assert_eq!(peer.forget(&fixture.key).await?, fixture.acknowledged);
	assert!(peer.forget(" ").await.is_err());
	for step in fixture.loads {
		let (started, admitted) = oneshot::channel();
		let (release, released) = oneshot::channel();
		let loader = cache.clone();
		let key = step.key.clone();
		let result = step.published.clone();
		let pending = tokio::spawn(async move {
			loader
				.get_or_set(
					&key,
					|| blocked_value(started, released, result),
					CacheOptions::default(),
				)
				.await
		});
		admitted.await.expect("begin load");
		match step.operation.as_str() {
			"forget" => assert_eq!(peer.forget(&step.key).await?, fixture.acknowledged),
			"clear" => peer.clear().await?,
			"set" => {
				peer.set(
					&step.key,
					step.replacement.clone().expect("replacement value"),
					None,
				)
				.await?
			}
			other => panic!("unknown cache fixture operation {other}"),
		}
		assert_eq!(peer.get(&step.key).await?, step.replacement);
		release.send(()).expect("release load");
		assert_eq!(pending.await.expect("load task finished")?, step.published);
		assert_eq!(peer.get(&step.key).await?, Some(step.published));
	}

	let refresh = fixture.refresh;
	let ttl = Some(Duration::from_millis(refresh.ttl_ms));
	cache.set(&refresh.key, refresh.cached.clone(), ttl).await?;
	let (started, admitted) = oneshot::channel();
	let (release, released) = oneshot::channel();
	let result = refresh.published.clone();
	let options = CacheOptions {
		ttl,
		refresh_threshold: Some(Duration::from_millis(refresh.threshold_ms)),
	};
	assert_eq!(
		cache
			.get_or_set(
				&refresh.key,
				|| blocked_value(started, released, result),
				options
			)
			.await?,
		refresh.cached
	);
	admitted.await.expect("begin refresh");
	assert_eq!(peer.forget(&refresh.key).await?, fixture.acknowledged);
	assert_eq!(peer.get(&refresh.key).await?, None);
	let value = refresh.replacement.clone();
	assert_eq!(
		cache
			.get_or_set(
				&refresh.key,
				|| async move { Ok(value) },
				CacheOptions::default()
			)
			.await?,
		refresh.replacement
	);
	assert_eq!(peer.get(&refresh.key).await?, Some(refresh.replacement));
	release.send(()).expect("release refresh");
	while peer.get(&refresh.key).await?.as_ref() != Some(&refresh.published) {
		tokio::time::sleep(Duration::from_millis(10)).await;
	}
	Ok(())
}

/// Returns a fixture value after the test acknowledges mutation of its target key.
async fn blocked_value(
	started: oneshot::Sender<()>,
	released: oneshot::Receiver<()>,
	value: Value,
) -> Result<Value, CacheError> {
	let _ = started.send(());
	released
		.await
		.map_err(|_| CacheError("fixture load cancelled".into()))?;
	Ok(value)
}
