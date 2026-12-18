//! Redis failure acknowledgements shared by core and installed framework tests.

use db3_app::cache::{
	Cache, CacheConfig, CacheError, CacheOptions, CacheStoreConfig, RedisFailurePolicy,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Restricts a fixture endpoint to loopback infrastructure.
pub(super) fn loopback_url(variable: &str) -> String {
	let value = std::env::var(variable).expect("use the disposable Redis fixture runner");
	let parsed = url::Url::parse(&value).unwrap();
	assert_eq!(parsed.scheme(), "redis");
	assert!(matches!(
		parsed.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	value
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FailureFixture {
	key: String,
	value: Value,
	connection_timeout_ms: u64,
	policies: Vec<PolicyCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PolicyCase {
	name: String,
	connect: bool,
	commands: bool,
	connection_rejects: bool,
	command_rejects: bool,
}

/// Applies each portable policy to a refused connection and an authenticated command rejection.
#[tokio::test]
#[ignore = "uses the shared Redis failure-policy test runner"]
async fn shared_redis_failure_policy() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let directory = std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR");
	let path = PathBuf::from(directory).join("fixtures/cache-redis-failures-v1.json");
	let fixture: FailureFixture = serde_json::from_slice(&std::fs::read(path)?)?;
	for (setting, connection) in [
		("DB3_TEST_CACHE_DISCONNECTED_URL", true),
		("DB3_TEST_CACHE_FORBIDDEN_URL", false),
	] {
		let url = loopback_url(setting);
		for policy in &fixture.policies {
			let reject = if connection {
				policy.connection_rejects
			} else {
				policy.command_rejects
			};
			let cache = Cache::configured_with_redis_policy(
				CacheConfig {
					default: Some("shared".into()),
					stores: Some(BTreeMap::from([(
						"shared".into(),
						CacheStoreConfig::Redis {
							url: url.clone(),
							namespace: format!("db3_policy_{}", ulid::Ulid::new()),
							ttl: None,
							connect_timeout: Some(Duration::from_millis(
								fixture.connection_timeout_ms,
							)),
							clear_batch_size: Some(1),
						},
					)])),
				},
				RedisFailurePolicy {
					throw_on_connect_error: policy.connect,
					throw_on_errors: policy.commands,
				},
			)
			.await?
			.with_in_flight_writes()?;
			assert!(cache.get(&fixture.key).await?.is_none());
			assert_eq!(
				cache
					.set(&fixture.key, fixture.value.clone(), None)
					.await
					.is_err(),
				reject,
				"{}",
				policy.name
			);
			let calls = Arc::new(AtomicUsize::new(0));
			let load_calls = calls.clone();
			let value = fixture.value.clone();
			let outcome = cache
				.get_or_set(
					&fixture.key,
					move || async move {
						load_calls.fetch_add(1, Ordering::Relaxed);
						Ok(value)
					},
					CacheOptions::default(),
				)
				.await;
			assert_eq!(calls.load(Ordering::Relaxed), 1);
			assert_eq!(outcome.is_err(), reject, "{}", policy.name);
			if let Ok(value) = outcome {
				assert_eq!(value, fixture.value);
			}
			let invalidated = cache.forget(&fixture.key).await;
			if reject {
				assert!(invalidated.is_err(), "{}", policy.name);
			} else {
				assert_eq!(invalidated, Ok(true), "{}", policy.name);
			}
			let failed = cache
				.get_or_set(
					&fixture.key,
					|| async { Err(CacheError("fixture source error".into())) },
					CacheOptions::default(),
				)
				.await;
			assert_eq!(failed.unwrap_err().0, "fixture source error");
			assert!(cache.get(" ").await.is_err());
			cache.clear().await?;
			cache.close().await?;
		}
	}
	Ok(())
}
