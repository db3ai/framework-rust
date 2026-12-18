//! Portable Redis store cases used by both the framework and the installed Notes tests.

use db3_app::cache::{Cache, CacheConfig, CacheStoreConfig};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use super::failures::loopback_url;

#[path = "value_sizes.rs"]
mod value_sizes;

#[derive(Deserialize)]
struct Fixture {
	operations: Vec<Operation>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", rename_all_fields = "camelCase")]
enum Operation {
	Set {
		store: String,
		key: String,
		value: Value,
		ttl_ms: Option<u64>,
	},
	Get {
		store: String,
		key: String,
		hit: bool,
		#[serde(default)]
		value: Value,
	},
	Forget {
		store: String,
		key: String,
	},
	Clear {
		store: String,
	},
	Wait {
		duration_ms: u64,
	},
}

/// Runs the portable behaviour cases through independent real Redis connections.
#[tokio::test]
#[ignore = "uses the shared contract fixtures and DB3_TEST_REDIS_URL"]
async fn shared_redis_cache_contract() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let directory = std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR");
	let path = PathBuf::from(directory).join("fixtures/cache-redis-v1.json");
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(path)?)?;
	let url = loopback_url("DB3_TEST_REDIS_URL");
	let namespace = format!("db3_test_{}", ulid::Ulid::new());
	let neighbor = format!("{namespace}_other");
	let mut caches = BTreeMap::new();
	for (name, prefix) in [
		("primary", &namespace),
		("peer", &namespace),
		("other", &neighbor),
	] {
		let (url, namespace) = if name == "primary" {
			(
				format!("\u{feff}{url}\u{2029}"),
				format!("\u{feff}{prefix}\u{2029}"),
			)
		} else {
			(url.clone(), prefix.clone())
		};
		let cache = Cache::configured(CacheConfig {
			default: Some("shared".into()),
			stores: Some(BTreeMap::from([(
				"shared".into(),
				CacheStoreConfig::Redis {
					url,
					namespace,
					ttl: None,
					connect_timeout: Some(Duration::from_secs(2)),
					clear_batch_size: Some(1),
				},
			)])),
		})
		.await?;
		caches.insert(name, cache);
	}
	let result = async {
		for operation in fixture.operations {
			match operation {
				Operation::Set {
					store,
					key,
					value,
					ttl_ms,
				} => {
					caches[store.as_str()]
						.set(&key, value, ttl_ms.map(Duration::from_millis))
						.await?;
				}
				Operation::Get {
					store,
					key,
					hit,
					value,
				} => {
					if caches[store.as_str()].get(&key).await? != hit.then_some(value) {
						return Err(format!("unexpected cached value for {store}/{key}").into());
					}
				}
				Operation::Forget { store, key } => {
					caches[store.as_str()].forget(&key).await?;
				}
				Operation::Clear { store } => {
					caches[store.as_str()].clear().await?;
				}
				Operation::Wait { duration_ms } => {
					tokio::time::sleep(Duration::from_millis(duration_ms)).await
				}
			}
		}
		value_sizes::verify_large_value(&caches["primary"], &caches["peer"]).await
	}
	.await;
	let (primary_cleanup, other_cleanup) =
		tokio::join!(caches["primary"].clear(), caches["other"].clear());
	for cache in caches.values() {
		cache.close().await?;
	}
	primary_cleanup?;
	other_cleanup?;
	result
}
