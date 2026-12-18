//! Common copy and shared-value behavior through the configured memory cache.

use db3_app::cache::{Cache, CacheConfig, CacheError, CacheOptions, CacheStoreConfig, SharedValue};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	max_entries: usize,
	key: String,
	factory_key: String,
	third_key: String,
	initial: Value,
	writer_edit: u64,
	reader_edit: u64,
	loaded: Value,
	loader_edit: u64,
	replacement: Value,
	third: Value,
	modes: Vec<Mode>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Mode {
	shared: bool,
	after_write: u64,
	after_read: u64,
	after_load: u64,
}

enum Projection {
	Snapshot(Value),
	Shared(SharedValue),
}

impl Projection {
	/// Mutates the caller's snapshot or the live shared value through its lock.
	fn edit(&mut self, count: u64) -> Result<(), CacheError> {
		match self {
			Self::Snapshot(value) => value["statistics"]["count"] = json!(count),
			Self::Shared(value) => value.update(|data| {
				data["statistics"]["count"] = json!(count);
				Ok(())
			})?,
		}
		Ok(())
	}

	/// Reads the projection as the caller can observe it now.
	fn count(&self) -> u64 {
		match self {
			Self::Snapshot(value) => value["statistics"]["count"].as_u64().unwrap(),
			Self::Shared(value) => value.snapshot()["statistics"]["count"].as_u64().unwrap(),
		}
	}

	/// Writes the fixture input while retaining the equivalent writable caller value.
	async fn write(cache: &Cache, key: &str, value: Value) -> Result<Self, CacheError> {
		if cache.shares_values() {
			let value = SharedValue::new(value);
			cache.set_shared(key, value.clone(), None).await?;
			return Ok(Self::Shared(value));
		}
		cache.set(key, value.clone(), None).await?;
		Ok(Self::Snapshot(value))
	}

	/// Reads through the selected public ownership API.
	async fn read(cache: &Cache, key: &str) -> Result<Self, CacheError> {
		if cache.shares_values() {
			return Ok(Self::Shared(
				cache.get_shared(key).await?.expect("cache hit"),
			));
		}
		Ok(Self::Snapshot(cache.get(key).await?.expect("cache hit")))
	}
}

/// Confirms that cache-through waits share a factory and retain the selected ownership.
async fn load_pair(
	cache: &Cache,
	key: &str,
	data: &Value,
) -> Result<(Projection, Projection), CacheError> {
	let loads = Arc::new(AtomicUsize::new(0));
	let calls = Arc::clone(&loads);
	let data = data.clone();
	let factory = move || async move {
		calls.fetch_add(1, Ordering::Relaxed);
		Ok(data)
	};
	let result = if cache.shares_values() {
		let other = factory.clone();
		let (first, second) = tokio::try_join!(
			cache.get_or_set_shared(
				key,
				|| async move { factory().await.map(SharedValue::new) },
				Default::default()
			),
			cache.get_or_set_shared(
				key,
				|| async move { other().await.map(SharedValue::new) },
				Default::default()
			),
		)?;
		(Projection::Shared(first), Projection::Shared(second))
	} else {
		let (first, second) = tokio::try_join!(
			cache.get_or_set(key, factory.clone(), CacheOptions::default()),
			cache.get_or_set(key, factory, CacheOptions::default()),
		)?;
		(Projection::Snapshot(first), Projection::Snapshot(second))
	};
	assert_eq!(loads.load(Ordering::Relaxed), 1);
	Ok(result)
}

/// Runs the portable ownership cases from a source workspace or generated Notes project.
#[tokio::test]
#[ignore = "requires the workspace shared contract fixtures"]
async fn shared_memory_value_ownership() -> Result<(), CacheError> {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let data = std::fs::read(root.join("fixtures/cache-value-ownership-v1.json")).unwrap();
	let fixture: Fixture = serde_json::from_slice(&data).unwrap();
	for mode in &fixture.modes {
		let config = CacheConfig {
			default: Some("notes".into()),
			stores: Some(BTreeMap::from([
				(
					"notes".into(),
					CacheStoreConfig::Memory {
						max_entries: Some(fixture.max_entries),
						ttl: None,
					},
				),
				(
					"unused".into(),
					CacheStoreConfig::Redis {
						url: String::new(),
						namespace: String::new(),
						ttl: None,
						connect_timeout: None,
						clear_batch_size: None,
					},
				),
			])),
		};
		let cache = if mode.shared {
			Cache::configured_with_shared_values(config).await?
		} else {
			Cache::configured(config).await?
		};
		let mut input = Projection::write(&cache, &fixture.key, fixture.initial.clone()).await?;
		input.edit(fixture.writer_edit)?;
		let mut read = Projection::read(&cache, &fixture.key).await?;
		assert_eq!(read.count(), mode.after_write);
		read.edit(fixture.reader_edit)?;
		assert_eq!(
			Projection::read(&cache, &fixture.key).await?.count(),
			mode.after_read
		);

		let (mut first, second) = load_pair(&cache, &fixture.factory_key, &fixture.loaded).await?;
		first.edit(fixture.loader_edit)?;
		assert_eq!(second.count(), mode.after_load);
		assert_eq!(
			Projection::read(&cache, &fixture.factory_key)
				.await?
				.count(),
			mode.after_load
		);

		Projection::write(&cache, &fixture.key, fixture.replacement.clone()).await?;
		read.edit(fixture.reader_edit)?;
		assert_eq!(
			cache.get(&fixture.key).await?,
			Some(fixture.replacement.clone())
		);
		Projection::write(&cache, &fixture.third_key, fixture.third.clone()).await?;
		assert_eq!(cache.get(&fixture.factory_key).await?, None);
		assert_eq!(
			cache.get(&fixture.third_key).await?,
			Some(fixture.third.clone())
		);
		assert!(cache.forget(&fixture.key).await?);
		assert_eq!(cache.get(&fixture.key).await?, None);
		cache.set(&fixture.key, Value::Null, None).await?;
		assert_eq!(cache.get(&fixture.key).await?, Some(Value::Null));
		cache.close().await?;
	}
	Ok(())
}

/// Keeps the previous value when an application rejects a partially applied edit.
#[test]
fn shared_value_edits_are_atomic() {
	let value = SharedValue::new(json!([1]));
	let prior = value.clone();
	let result = value.update(|value| {
		value[0] = json!(2);
		Err::<(), _>(CacheError("edit declined".into()))
	});
	assert_eq!(result, Err(CacheError("edit declined".into())));
	assert_eq!(prior.snapshot(), json!([1]));
}
