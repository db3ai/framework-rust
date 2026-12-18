//! Portable key normalization and access to exact earlier Redis entries.

use db3_app::cache::{Cache, CacheError, CacheOptions};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KeyCases {
	version: u32,
	space: String,
	preserved: Vec<String>,
	key: String,
	long_keys: Vec<LongKey>,
	#[cfg(feature = "redis-cache")]
	legacy: LegacyKeys,
}

#[derive(Deserialize)]
struct LongKey {
	unit: String,
	count: usize,
}

#[cfg(feature = "redis-cache")]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyKeys {
	key: String,
	alias: String,
	separate: String,
	blank: String,
	value: Value,
	alias_value: Value,
	blank_value: Value,
}

impl KeyCases {
	/// Loads the portable key cases from the source or packaged fixture.
	fn read() -> Self {
		let root =
			PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
		let bytes = std::fs::read(root.join("fixtures/cache-keys-v1.json")).unwrap();
		let fixture: Self = serde_json::from_slice(&bytes).unwrap();
		assert_eq!(fixture.version, 1);
		fixture
	}
}

/// Rejects any cache-through load for a spelling that should already be present.
async fn unexpected_load() -> Result<Value, CacheError> {
	Err(CacheError("a key alias caused another cache load".into()))
}

/// Tests equivalent and distinct spellings through the public cache operations.
async fn portable_keys(cache: &Cache, fixture: &KeyCases) -> Result<(), CacheError> {
	let space = &fixture.space;
	let mut blanks: Vec<String> = space
		.chars()
		.map(|character| character.to_string())
		.collect();
	blanks.extend([space.clone(), String::new()]);
	for blank in blanks {
		assert!(cache.get(&blank).await.is_err());
		assert!(cache.set(&blank, json!("rejected"), None).await.is_err());
		assert!(
			cache
				.get_or_set(
					&blank,
					|| async { Ok(json!("rejected")) },
					CacheOptions::default()
				)
				.await
				.is_err()
		);
		assert!(cache.forget(&blank).await.is_err());
	}
	let key = &fixture.key;
	let wrapped = format!("{space}{key}{space}");
	cache.set(&wrapped, json!("canonical"), None).await?;
	assert_eq!(cache.get(key).await?, Some(json!("canonical")));
	assert_eq!(
		cache
			.get_or_set(&wrapped, unexpected_load, CacheOptions::default())
			.await?,
		json!("canonical")
	);
	assert!(cache.forget(&wrapped).await?);
	assert_eq!(cache.get(key).await?, None);
	assert_eq!(
		cache
			.get_or_set(
				&wrapped,
				|| async { Ok(json!("loaded")) },
				CacheOptions::default()
			)
			.await?,
		json!("loaded")
	);
	for character in &fixture.preserved {
		let distinct = format!("{character}{key}{character}");
		assert_eq!(
			cache
				.get_or_set(
					&distinct,
					|| async { Ok(json!("separate")) },
					CacheOptions::default()
				)
				.await?,
			json!("separate")
		);
		assert_eq!(cache.get(key).await?, Some(json!("loaded")));
		assert!(cache.forget(&distinct).await?);
		assert_eq!(cache.get(&distinct).await?, None);
		assert_eq!(cache.get(key).await?, Some(json!("loaded")));
		cache
			.set(character, json!("significant character"), None)
			.await?;
		assert_eq!(
			cache.get(character).await?,
			Some(json!("significant character"))
		);
	}
	for entry in &fixture.long_keys {
		let key = entry.unit.repeat(entry.count);
		cache.set(&key, json!("long"), None).await?;
		assert_eq!(
			cache
				.get_or_set(
					&format!("{space}{key}"),
					unexpected_load,
					CacheOptions::default()
				)
				.await?,
			json!("long")
		);
		assert!(cache.forget(&format!("{key}{space}")).await?);
		assert_eq!(cache.get(&key).await?, None);
	}
	Ok(())
}

/// Checks that invalidation uses portable keys and exact maintenance stays scoped.
#[cfg(feature = "redis-cache")]
async fn earlier_keys(cache: &Cache, legacy: &LegacyKeys) -> Result<(), CacheError> {
	assert_eq!(cache.get(&legacy.alias).await?, Some(legacy.value.clone()));
	assert_eq!(cache.get(&legacy.separate).await?, None);
	assert_eq!(
		cache.get_stored(&legacy.alias).await?,
		Some(legacy.alias_value.clone())
	);
	assert_eq!(
		cache.get_stored(&legacy.blank).await?,
		Some(legacy.blank_value.clone())
	);
	assert!(cache.get(&legacy.blank).await.is_err());
	assert!(cache.forget(&legacy.separate).await?);
	assert_eq!(cache.get(&legacy.key).await?, Some(legacy.value.clone()));
	assert!(cache.forget(&legacy.alias).await?);
	assert_eq!(cache.get(&legacy.alias).await?, None);
	assert_eq!(
		cache.get_stored(&legacy.alias).await?,
		Some(legacy.alias_value.clone())
	);
	cache.set(&legacy.key, legacy.value.clone(), None).await?;
	assert!(cache.forget_stored(&legacy.alias).await?);
	assert_eq!(cache.get(&legacy.alias).await?, Some(legacy.value.clone()));
	assert_eq!(cache.get_stored(&legacy.alias).await?, None);
	assert!(cache.forget_stored(&legacy.blank).await?);
	assert_eq!(cache.get_stored(&legacy.blank).await?, None);
	assert!(cache.get_stored("").await.is_err());
	assert!(cache.forget_stored("").await.is_err());
	Ok(())
}

/// Runs the shared key fixture through an in-process cache.
#[tokio::test]
#[ignore = "requires the workspace shared contract fixtures"]
async fn portable_cache_keys_memory() -> Result<(), CacheError> {
	let cache = Cache::memory(32)?;
	let result = portable_keys(&cache, &KeyCases::read()).await;
	result.and(cache.close().await)
}

/// Runs the shared key fixture against the namespace containing earlier wire entries.
#[cfg(feature = "redis-cache")]
#[tokio::test]
#[ignore = "requires the portable cache key runner and disposable Redis"]
async fn portable_cache_keys_redis() -> Result<(), CacheError> {
	use db3_app::cache::{CacheConfig, CacheStoreConfig};
	use std::collections::BTreeMap;
	use std::time::Duration;

	let endpoint = std::env::var("DB3_TEST_REDIS_URL").expect("set the disposable Redis fixture");
	let parsed = url::Url::parse(&endpoint).unwrap();
	assert_eq!(parsed.scheme(), "redis");
	assert_eq!(parsed.host_str(), Some("127.0.0.1"));
	let fixture = KeyCases::read();
	let cache = Cache::configured(CacheConfig {
		default: Some("redis".into()),
		stores: Some(BTreeMap::from([(
			"redis".into(),
			CacheStoreConfig::Redis {
				url: endpoint,
				namespace: std::env::var("DB3_PORTABLE_CACHE_NAMESPACE")
					.expect("use the portable cache key runner to seed earlier Redis entries"),
				ttl: None,
				connect_timeout: Some(Duration::from_secs(2)),
				clear_batch_size: Some(16),
			},
		)])),
	})
	.await?;
	let result = async {
		portable_keys(&cache, &fixture).await?;
		earlier_keys(&cache, &fixture.legacy).await
	}
	.await;
	let cleanup = cache.clear().await.and(cache.close().await);
	result.and(cleanup)
}
