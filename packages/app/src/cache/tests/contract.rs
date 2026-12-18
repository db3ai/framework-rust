use std::path::PathBuf;

use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::cache::{Cache, CacheConfig, CacheStoreConfig};

#[path = "value_sizes.rs"]
mod value_sizes;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	max_entries: usize,
	selected_store: String,
	requested_store: String,
	rejected_store: String,
	inactive_store: String,
	missing_store: String,
	operations: Vec<Operation>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Operation {
	Set {
		key: String,
		value: Value,
	},
	Get {
		key: String,
		hit: bool,
		value: Option<Value>,
	},
	Forget {
		key: String,
	},
	Clear,
}

/// Exercises the public Rust cache against the same null, LRU and clear cases.
#[tokio::test]
#[ignore = "requires the workspace shared contract fixtures"]
async fn shared_cache_memory_v1() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let source =
		std::fs::read(root.join("fixtures/cache-memory-v1.json")).expect("read cache fixture");
	let fixture: Fixture = serde_json::from_slice(&source).expect("parse cache fixture");
	let missing = Cache::configured(CacheConfig {
		default: Some(fixture.missing_store),
		stores: Some(BTreeMap::new()),
	})
	.await;
	assert!(missing.is_err(), "an undeclared default store was accepted");
	let rejected = Cache::configured(CacheConfig {
		default: Some(fixture.rejected_store),
		stores: Some(BTreeMap::from([(
			fixture.selected_store.clone(),
			CacheStoreConfig::Memory {
				max_entries: None,
				ttl: None,
			},
		)])),
	})
	.await;
	assert!(
		rejected.is_err(),
		"a significant Unicode character was removed from the store name"
	);
	let stores = BTreeMap::from([
		(
			fixture.selected_store.clone(),
			CacheStoreConfig::Memory {
				max_entries: Some(fixture.max_entries),
				ttl: None,
			},
		),
		(
			fixture.inactive_store,
			CacheStoreConfig::Redis {
				url: String::new(),
				namespace: String::new(),
				ttl: None,
				connect_timeout: None,
				clear_batch_size: None,
			},
		),
	]);
	let cache = Cache::configured(CacheConfig {
		default: Some(fixture.requested_store),
		stores: Some(stores),
	})
	.await
	.expect("open the named memory store");
	for operation in fixture.operations {
		match operation {
			Operation::Set { key, value } => {
				cache.set(&key, value, None).await.expect("store value");
			}
			Operation::Get { key, hit, value } => {
				let expected = hit.then(|| value.unwrap_or(Value::Null));
				assert_eq!(
					cache.get(&key).await.expect("lookup value"),
					expected,
					"{key}"
				);
			}
			Operation::Forget { key } => {
				cache.forget(&key).await.expect("forget value");
			}
			Operation::Clear => cache.clear().await.expect("clear store"),
		}
	}
	let sizes_result = value_sizes::verify_large_value(&cache, &cache).await;
	cache.close().await.expect("close cache");
	sizes_result
}
