//! Shared shallow and recursive listing cases for local files and S3 objects.

use db3_app::storage::{PutOptions, StorageDisk};
use futures_util::TryStreamExt;
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};

use super::read_fixture;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	folder: String,
	local_files: BTreeMap<String, String>,
	local_directories: Vec<String>,
	expected: BTreeMap<String, Expected>,
}

#[derive(Deserialize)]
struct Expected {
	shallow: Vec<Row>,
	deep: Vec<Row>,
}

#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Row {
	path: String,
	directory: bool,
	size: Option<u64>,
	last_modified_ms: Option<u64>,
	mime_type: Option<String>,
}

/// Runs the same metadata assertions through each public storage adapter.
pub(super) async fn check(disk: &dyn StorageDisk, provider: &str, root: Option<&Path>) {
	let fixture: Fixture = read_fixture("storage-listings-v1.json");
	assert_eq!(fixture.version, 1);
	if let Some(root) = root {
		for path in &fixture.local_directories {
			tokio::fs::create_dir_all(root.join(path)).await.unwrap();
		}
		for (path, value) in &fixture.local_files {
			disk.put(path, value.as_bytes().to_vec(), PutOptions::default())
				.await
				.unwrap();
		}
		assert_eq!(
			disk.stat(&format!("{}/empty.txt", fixture.folder))
				.await
				.unwrap()
				.size,
			0
		);
	}
	let expected = &fixture.expected[provider];
	for (deep, expected) in [(false, &expected.shallow), (true, &expected.deep)] {
		let mut actual = disk
			.list(&fixture.folder, deep)
			.await
			.unwrap()
			.map_ok(|entry| Row {
				size: entry.size_bytes(),
				path: entry.path,
				directory: entry.directory,
				last_modified_ms: entry.modified_ms,
				mime_type: entry.mime_type,
			})
			.try_collect::<Vec<_>>()
			.await
			.unwrap();
		actual.sort_unstable_by(|left, right| left.path.cmp(&right.path));
		assert_eq!(&actual, expected, "provider={provider}, deep={deep}");
	}
}
