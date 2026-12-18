//! Shared text and binary reads through local and S3 disks.

use db3_app::storage::{PutOptions, StorageDisk, StorageError};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::AsyncReadExt;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadFixture {
	version: u32,
	invalid_encoding: String,
	files: Vec<ReadFile>,
	remote: RemoteReads,
}

#[derive(Deserialize)]
struct ReadFile {
	path: String,
	text: String,
	chunks: Vec<Vec<u8>>,
	encodings: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteReads {
	stream: String,
	overflow: String,
	truncated: String,
	prefix: String,
	reported_bytes: u64,
	max_bytes: u64,
}

/// Checks exact bytes, default text, named encodings and limits on the configured disk.
pub(super) async fn check_reads(disk: &dyn StorageDisk, remote: bool) {
	let fixture: ReadFixture = super::read_fixture("storage-reads-v1.json");
	assert_eq!(fixture.version, 1);
	assert!(!fixture.files.is_empty());
	for sample in fixture.files {
		let bytes: Vec<_> = sample.chunks.iter().flatten().copied().collect();
		let limit = bytes.len() as u64;
		let path = sample.path.as_str();
		disk.put(path, bytes.clone(), PutOptions::default())
			.await
			.unwrap();
		assert_eq!(disk.get(path, limit).await.unwrap(), bytes, "{path}");
		assert_eq!(
			disk.read_to_string(path, limit).await.unwrap(),
			sample.text,
			"{path}"
		);
		for (encoding, expected) in sample.encodings {
			assert_eq!(
				disk.get_text(path, limit, &encoding).await.unwrap(),
				expected,
				"{path} {encoding}"
			);
		}
		if limit > 0 {
			assert!(
				matches!(disk.get(path, limit - 1).await, Err(StorageError::Limit)),
				"{path}"
			);
			assert!(
				matches!(
					disk.get_text(path, limit, &fixture.invalid_encoding).await,
					Err(StorageError::Unsupported)
				),
				"{path}"
			);
		}
		assert!(disk.delete(path).await.unwrap());
	}
	if remote {
		tokio::time::timeout(
			Duration::from_secs(5),
			check_remote_reads(disk, fixture.remote),
		)
		.await
		.expect("S3 reads must settle without waiting for the complete response");
	}
}

/// Reads a prefix before EOF and rejects oversized or truncated HTTP bodies.
async fn check_remote_reads(disk: &dyn StorageDisk, fixture: RemoteReads) {
	let mut reader = disk.read_stream(&fixture.stream).await.unwrap();
	let mut prefix = vec![0; fixture.prefix.len()];
	reader.read_exact(&mut prefix).await.unwrap();
	assert_eq!(prefix, fixture.prefix.as_bytes());
	drop(reader);
	assert!(matches!(
		disk.get(&fixture.overflow, fixture.max_bytes).await,
		Err(StorageError::Limit)
	));
	assert!(
		disk.get(&fixture.truncated, fixture.reported_bytes)
			.await
			.is_err()
	);
}
