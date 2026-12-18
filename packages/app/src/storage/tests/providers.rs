//! Portable first-open, retry and named binding replacement cases.

use super::{LocalFixtureDirectory, read_fixture};
use db3_app::storage::{ConfiguredStorage, LocalDisk, PutOptions, StorageDisk, StorageError};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{
	Arc, Mutex,
	atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	driver: String,
	default: String,
	later: String,
	extra: String,
	names: Vec<String>,
	configured: BTreeMap<String, Value>,
	provided: BTreeMap<String, Value>,
	host_directory: String,
	replacement_directory: String,
	key: String,
	payload: String,
	replacement: String,
}

/// Opens a real local provider without sharing a temporary directory between tests.
async fn open_disk(name: String, root: &Path) -> Result<Arc<dyn StorageDisk>, StorageError> {
	Ok(Arc::new(LocalDisk::new(name, root, None).await?))
}

/// Checks host precedence, late registration, retry and explicit replacement.
#[tokio::test]
#[ignore = "requires the shared storage provider fixture"]
async fn shared_disk_providers() -> Result<(), StorageError> {
	let fixture: Fixture = read_fixture("storage-providers-v1.json");
	assert_eq!(fixture.version, 1);
	let root = LocalFixtureDirectory::new();
	let registry =
		ConfiguredStorage::new(&fixture.default, fixture.configured, fixture.provided).unwrap();
	assert_eq!(registry.disk_names(), fixture.names);
	assert!(matches!(
		registry.disk("missing").await,
		Err(StorageError::UnknownDisk)
	));
	assert!(matches!(
		registry.default_disk().await,
		Err(StorageError::Unsupported)
	));
	let opened = Arc::new(Mutex::new(Vec::new()));
	let opened_first = Arc::clone(&opened);
	let location = root.0.clone();
	let attempts = AtomicUsize::new(0);
	registry.register_driver(
		&fixture.driver,
		Arc::new(move |name, config| {
			let fail = attempts.fetch_add(1, Ordering::Relaxed) == 0;
			let opened = Arc::clone(&opened_first);
			let location = location.clone();
			Box::pin(async move {
				if fail {
					return Err(StorageError::Provider);
				}
				let directory = config["directory"].as_str().unwrap();
				opened.lock().unwrap().push(directory.to_owned());
				open_disk(name, &location.join(directory)).await
			})
		}),
	);
	assert!(matches!(
		registry.default_disk().await,
		Err(StorageError::Provider)
	));
	let original = registry.default_disk().await?;
	assert!(Arc::ptr_eq(
		&registry.disk(&fixture.default).await?,
		&original
	));
	assert_eq!(
		opened.lock().unwrap().as_slice(),
		std::slice::from_ref(&fixture.host_directory)
	);
	original
		.put(
			&fixture.key,
			fixture.payload.as_bytes().to_vec(),
			PutOptions::default(),
		)
		.await?;
	assert_eq!(
		std::fs::read(root.0.join(&fixture.host_directory).join(&fixture.key))?,
		fixture.payload.as_bytes()
	);
	let opened_second = Arc::clone(&opened);
	let later_root = root.0.join("new-factory");
	registry.register_driver(
		&fixture.driver,
		Arc::new(move |name, _| {
			let opened = Arc::clone(&opened_second);
			let location = later_root.clone();
			Box::pin(async move {
				opened.lock().unwrap().push("new-factory".into());
				open_disk(name, &location).await
			})
		}),
	);
	assert!(Arc::ptr_eq(&registry.default_disk().await?, &original));
	let later = registry.disk(&fixture.later).await?;
	assert!(Arc::ptr_eq(&registry.disk(&fixture.later).await?, &later));
	assert_eq!(
		*opened.lock().unwrap(),
		[fixture.host_directory, "new-factory".into()]
	);
	let replacement = open_disk(
		fixture.default.clone(),
		&root.0.join(&fixture.replacement_directory),
	)
	.await?;
	for name in [&fixture.default, &fixture.extra] {
		registry.set_disk(name, Arc::clone(&replacement)).await;
		assert!(Arc::ptr_eq(&registry.disk(name).await?, &replacement));
	}
	let mut names = fixture.names;
	names.push(fixture.extra);
	assert_eq!(registry.disk_names(), names);
	registry
		.default_disk()
		.await?
		.put(
			&fixture.key,
			fixture.replacement.as_bytes().to_vec(),
			PutOptions::default(),
		)
		.await?;
	assert_eq!(
		original.get(&fixture.key, 1024).await?,
		fixture.payload.as_bytes()
	);
	assert_eq!(
		replacement.get(&fixture.key, 1024).await?,
		fixture.replacement.as_bytes()
	);
	Ok(())
}

/// Checks overlapping first lookups, independent disk admission and a replacing instance.
#[tokio::test]
async fn shared_disk_provider_concurrency() -> Result<(), StorageError> {
	let root = LocalFixtureDirectory::new();
	let original = open_disk("archive".into(), &root.0.join("original")).await?;
	let separate = open_disk("separate".into(), &root.0.join("separate")).await?;
	let replacement = open_disk("archive".into(), &root.0.join("replacement")).await?;
	let storage = Arc::new(
		ConfiguredStorage::new(
			"archive",
			BTreeMap::from([
				("archive".into(), json!({"driver":"fixture"})),
				("separate".into(), json!({"driver":"fixture"})),
			]),
			BTreeMap::new(),
		)
		.unwrap(),
	);
	let started = Arc::new(Notify::new());
	let release = Arc::new(Notify::new());
	let gate_start = Arc::clone(&started);
	let gate_release = Arc::clone(&release);
	let opened = Arc::new(AtomicUsize::new(0));
	let opens = Arc::clone(&opened);
	let factory_original = Arc::clone(&original);
	let factory_separate = Arc::clone(&separate);
	storage.register_driver(
		"fixture",
		Arc::new(move |name, _| {
			let started = Arc::clone(&gate_start);
			let release = Arc::clone(&gate_release);
			let opens = Arc::clone(&opens);
			let original = Arc::clone(&factory_original);
			let separate = Arc::clone(&factory_separate);
			Box::pin(async move {
				if name == "separate" {
					return Ok(separate);
				}
				opens.fetch_add(1, Ordering::Relaxed);
				started.notify_one();
				release.notified().await;
				Ok(original)
			})
		}),
	);
	tokio::time::timeout(Duration::from_secs(5), async {
		let first_registry = Arc::clone(&storage);
		let first = tokio::spawn(async move { first_registry.default_disk().await });
		started.notified().await;
		let second_registry = Arc::clone(&storage);
		let second = tokio::spawn(async move { second_registry.disk("archive").await });
		assert!(Arc::ptr_eq(&storage.disk("separate").await?, &separate));
		let replace_registry = Arc::clone(&storage);
		let new_disk = Arc::clone(&replacement);
		let replaced =
			tokio::spawn(async move { replace_registry.set_disk("archive", new_disk).await });
		release.notify_one();
		for waiting in [first, second] {
			let disk = waiting.await.unwrap()?;
			assert!(Arc::ptr_eq(&disk, &original) || Arc::ptr_eq(&disk, &replacement));
		}
		replaced.await.unwrap();
		assert_eq!(opened.load(Ordering::Relaxed), 1);
		assert!(Arc::ptr_eq(&storage.default_disk().await?, &replacement));
		Ok(())
	})
	.await
	.expect("disk opening and replacement must finish")
}
