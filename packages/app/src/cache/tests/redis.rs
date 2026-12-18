//! Real Redis/Valkey integration; use a dedicated local server and isolated namespaces.
use db3_app::cache::{Cache, CacheOptions, RedisDriver};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[path = "redis_failures.rs"]
mod failures;
#[path = "redis_contract.rs"]
mod contract;
use failures::loopback_url;

/// Requires an explicit local infrastructure URL without exposing its credentials.
fn connection_url() -> String {
	loopback_url("DB3_TEST_REDIS_URL")
}

/// Preserves null and TTL while namespace clearing cannot affect another store or manual key.
#[tokio::test]
async fn valkey_values_expire_and_clear_is_strictly_namespaced(
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let url = connection_url();
	let namespace = format!("db3_test_{}", ulid::Ulid::new());
	let root = Cache::new(
		Arc::new(RedisDriver::connect(&url, &namespace, Duration::from_secs(2)).await?),
		None,
	);
	let child = Cache::new(
		Arc::new(
			RedisDriver::connect(&url, &format!("{namespace}:tenant"), Duration::from_secs(2))
				.await?,
		),
		None,
	);
	let mut raw = redis::Client::open(url)?.get_connection_manager().await?;
	let foreign = format!("{namespace}:manual:key");
	redis::cmd("SET")
		.arg(&foreign)
		.arg("preserve")
		.query_async::<()>(&mut raw)
		.await?;
	root.set("null", json!(null), None).await?;
	root.set("ttl", json!(false), Some(Duration::from_millis(80)))
		.await?;
	child.set("private", json!("tenant"), None).await?;
	assert_eq!(root.get("null").await?, Some(json!(null)));
	assert_eq!(root.get("ttl").await?, Some(json!(false)));
	tokio::time::sleep(Duration::from_millis(120)).await;
	assert_eq!(root.get("ttl").await?, None);
	root.clear().await?;
	assert_eq!(root.get("null").await?, None);
	assert_eq!(child.get("private").await?, Some(json!("tenant")));
	let value: String = redis::cmd("GET")
		.arg(&foreign)
		.query_async(&mut raw)
		.await?;
	assert_eq!(value, "preserve");
	child.clear().await?;
	redis::cmd("UNLINK")
		.arg(foreign)
		.query_async::<i64>(&mut raw)
		.await?;
	root.close().await?;
	child.close().await?;
	Ok(())
}
/// Actual network-backed concurrent misses share a local factory and remain usable after close of peers.
#[tokio::test]
async fn valkey_cache_coalesces_concurrent_network_misses(
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let namespace = format!("db3_test_{}", ulid::Ulid::new());
	let cache = Cache::new(
		Arc::new(
			RedisDriver::connect(&connection_url(), &namespace, Duration::from_secs(2)).await?,
		),
		None,
	);
	let calls = Arc::new(AtomicUsize::new(0));
	let results = futures_util::future::join_all((0..16).map(|_| {
		let cache = cache.clone();
		let calls = Arc::clone(&calls);
		async move {
			cache
				.get_or_set(
					"shared",
					move || async move {
						calls.fetch_add(1, Ordering::SeqCst);
						tokio::time::sleep(Duration::from_millis(20)).await;
						Ok(json!({"count":1}))
					},
					CacheOptions::default(),
				)
				.await
		}
	}))
	.await;
	for result in results {
		assert_eq!(result?, json!({"count":1}));
	}
	assert_eq!(calls.load(Ordering::SeqCst), 1);
	cache.clear().await?;
	cache.close().await?;
	Ok(())
}
