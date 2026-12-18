//! Cross-edition discovery from bound providers and unopened declarations.

use db3_app::storage::{
	MemoryDisk, Storage, StorageDisk, StorageError, describe_disks, provided_disks,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

#[derive(Deserialize)]
struct Fixture {
	version: u32,
	default: String,
	configured: BTreeMap<String, String>,
	provided: Value,
	registered: String,
	bound: Vec<String>,
	expected: Value,
	invalid: Vec<String>,
}

/// Checks the portable inventory without initializing any of the declared buckets.
#[test]
#[ignore = "requires the workspace storage contract fixture"]
fn shared_disk_inventory() {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let source = std::fs::read(root.join("fixtures/storage-inventory-v1.json")).unwrap();
	let fixture: Fixture = serde_json::from_slice(&source).unwrap();
	assert_eq!(fixture.version, 1);
	let declarations = provided_disks(Some(&fixture.provided.to_string())).unwrap();
	assert!(provided_disks(None).unwrap().is_empty());
	assert!(provided_disks(Some("")).unwrap().is_empty());
	for invalid in fixture.invalid {
		assert!(provided_disks(Some(&invalid)).is_err(), "{invalid}");
	}
	let bound = fixture
		.configured
		.keys()
		.chain([&fixture.default, &fixture.registered])
		.map(|name| Arc::new(MemoryDisk::new(name.as_str())) as Arc<dyn StorageDisk>)
		.collect();
	let storage = Storage::new(&fixture.default, bound).unwrap();
	assert_eq!(storage.disk_names(), fixture.bound);
	assert_eq!(storage.default_name(), fixture.default);
	assert!(Arc::ptr_eq(
		&storage.default_disk(),
		&storage.disk(&fixture.default).unwrap()
	));
	assert!(matches!(
		storage.disk("remote"),
		Err(StorageError::UnknownDisk)
	));
	let known = storage
		.disk_names()
		.into_iter()
		.chain(declarations.keys().map(String::as_str));
	let inventory = describe_disks(storage.default_name(), &fixture.configured, known);
	assert_eq!(serde_json::to_value(inventory).unwrap(), fixture.expected);
	assert_eq!(
		serde_json::to_value(describe_disks("local", &BTreeMap::new(), [])).unwrap(),
		json!([{"name":"local","driver":"local","default":true}])
	);
}
