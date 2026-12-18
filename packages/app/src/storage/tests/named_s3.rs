//! Named S3 disk acceptance cases shared with TypeScript and Go.

use db3_app::storage::{Entry, PutOptions, Reader, S3Config, S3Disk, Storage, StorageDisk, StorageError};
use futures_util::{StreamExt, TryStreamExt};
use std::sync::Arc;
use tokio::io::AsyncReadExt;

use super::{PortablePaths, check_portable_paths, read_fixture};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SharedStorageFixture {
	version: u32,
	source: String,
	companion: String,
	nested: String,
	directory_marker: String,
	content: Vec<u8>,
	content_type: String,
	modified: String,
	previous: String,
	#[serde(rename = "publicURL")]
	public_url: String,
	copies: Vec<CopyCase>,
	moves: Vec<CopyCase>,
}

#[derive(serde::Deserialize)]
struct CopyCase {
	destination: String,
	ok: bool,
}

/// Named object keys and the expected results of their deletion attempts.
#[derive(serde::Deserialize)]
struct DeleteFixture {
	version: u32,
	cases: Vec<DeleteCase>,
}

/// Retained or absent object exercised by one or more attempts.
#[derive(serde::Deserialize)]
struct DeleteCase {
	path: String,
	attempts: Vec<DeleteAttempt>,
}

/// A boolean means the provider confirmed deletion. A status describes a refusal.
#[derive(serde::Deserialize)]
struct DeleteAttempt {
	result: Option<bool>,
	status: Option<u16>,
}

/// Checks the reported presence at HEAD and the acknowledgement of the DELETE request.
#[tokio::test]
#[ignore = "run the shared loopback provider through contracts/test-storage-s3.mjs"]
async fn s3_delete_result() {
	let endpoint = std::env::var("DB3_SHARED_S3_TEST_ENDPOINT").expect("set the local S3 fixture endpoint");
	let parsed = url::Url::parse(&endpoint).unwrap();
	assert_eq!(parsed.scheme(), "http");
	assert_eq!(parsed.host_str(), Some("127.0.0.1"));
	let fixture: DeleteFixture = read_fixture("storage-s3-delete-v1.json");
	assert_eq!(fixture.version, 1);
	let disks = std::env::var("DB3_STORAGE_DISKS").expect("set the provider fixture's disk declarations");
	let options = S3Config::from_provided(&disks, "remote").unwrap();
	assert_eq!(options.endpoint.as_deref(), Some(endpoint.as_str()));
	let registry = Storage::new("remote", vec![Arc::new(S3Disk::new("remote", options).unwrap())]).unwrap();
	let disk = registry.disk("remote").unwrap();
	for test in fixture.cases {
		for attempt in test.attempts {
			let result = disk.delete(&test.path).await;
			match (attempt.result, attempt.status) {
				(Some(expected), _) => assert_eq!(result.unwrap(), expected, "{}", test.path),
				(None, Some(404)) => assert!(matches!(result, Err(StorageError::Missing)), "{}", test.path),
				(None, _) => assert!(matches!(result, Err(StorageError::Provider)), "{}", test.path),
			}
		}
	}
}

/// Checks the same S3 transport and move outcomes as the TypeScript and Go disks.
#[tokio::test]
#[ignore = "run the shared loopback provider through contracts/test-storage-s3.mjs"]
async fn s3_remote_fixture() {
	let endpoint = std::env::var("DB3_SHARED_S3_TEST_ENDPOINT").expect("set the local S3 fixture endpoint");
	let parsed = url::Url::parse(&endpoint).unwrap();
	assert_eq!(parsed.scheme(), "http");
	assert_eq!(parsed.host_str(), Some("127.0.0.1"));
	let fixture: SharedStorageFixture = read_fixture("storage-s3-v2.json");
	assert_eq!(fixture.version, 2);
	let original = &fixture.content;
	let disks = std::env::var("DB3_STORAGE_DISKS").expect("set the provider fixture's disk declarations");
	let options = S3Config::from_provided(&disks, "remote").unwrap();
	assert_eq!(options.endpoint.as_deref(), Some(endpoint.as_str()));
	let registry = Storage::new("remote", vec![Arc::new(S3Disk::new("remote", options).unwrap())]).unwrap();
	let disk = registry.disk("remote").unwrap();

	disk.put(&fixture.source, original.clone(), PutOptions::default()).await.unwrap();
	assert_eq!(&disk.get(&fixture.source, 64).await.unwrap(), original);
	let info = disk.stat(&fixture.source).await.unwrap();
	let modified_ms = u64::try_from(chrono::DateTime::parse_from_rfc3339(&fixture.modified).unwrap().timestamp_millis()).unwrap();
	assert_eq!(info.size, original.len() as u64);
	assert_eq!(info.mime_type, fixture.content_type);
	assert_eq!(info.modified_ms, modified_ms);
	assert_eq!(disk.url(&fixture.source).unwrap(), fixture.public_url);
	disk.put(&fixture.companion, fixture.previous.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
	disk.put(&fixture.nested, fixture.previous.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
	check_listings(disk.as_ref(), &fixture, modified_ms).await;
	super::listings::check(disk.as_ref(), "s3", None).await;
	assert!(disk.delete(&fixture.companion).await.unwrap());
	assert!(disk.delete(&fixture.nested).await.unwrap());
	assert!(matches!(disk.read_stream("../outside").await, Err(StorageError::InvalidPath)));
	check_copies(disk.as_ref(), &fixture).await;
	for operation in &fixture.moves {
		disk.put(&operation.destination, fixture.previous.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
		let outcome = disk.move_file(&fixture.source, &operation.destination).await;
		if operation.ok {
			outcome.unwrap();
			assert!(!disk.exists(&fixture.source).await.unwrap());
			assert_eq!(&disk.get(&operation.destination, 64).await.unwrap(), original);
		} else {
			assert!(matches!(outcome, Err(StorageError::Provider)));
			assert_eq!(&disk.get(&fixture.source, 64).await.unwrap(), original);
			assert_eq!(disk.get(&operation.destination, 64).await.unwrap(), fixture.previous.as_bytes());
		}
		assert!(disk.delete(&operation.destination).await.unwrap());
	}
	shared_multipart_writes(disk.as_ref()).await;
	let paths: PortablePaths = read_fixture("storage-paths-v1.json");
	check_portable_paths(disk.as_ref(), &paths, true).await;
	super::reads::check_reads(disk.as_ref(), true).await;
	assert!(disk.delete_stored(&paths.legacy).await.unwrap());
}

/// Compares shallow, deep and early-stopped listing results with the shared provider fixture.
async fn check_listings(disk: &dyn StorageDisk, fixture: &SharedStorageFixture, modified_ms: u64) {
	let marker = fixture.directory_marker.trim_end_matches('/');
	let mut early = disk.list("incoming/", true).await.unwrap();
	let first = early.next().await.unwrap().unwrap();
	assert!(first.directory);
	assert_eq!(first.path, marker);
	drop(early);
	for deep in [false, true] {
		let entries: Vec<Entry> = disk.list("incoming/", deep).await.unwrap().try_collect().await.unwrap();
		let named = entries.iter().find(|entry| entry.path == fixture.source).unwrap();
		assert_eq!(named.size, fixture.content.len() as u64);
		assert_eq!(named.modified_ms, Some(modified_ms));
		let mut names: Vec<_> = entries.iter().map(|entry| (entry.path.as_str(), entry.directory)).collect();
		names.sort_unstable();
		let subtree = if deep { (fixture.nested.as_str(), false) } else { ("incoming/sub", true) };
		assert_eq!(names, [(marker, true), (fixture.companion.as_str(), false), (fixture.source.as_str(), false), subtree]);
	}
}

/// Checks the bounded copy, retained source and provider metadata at the destination.
async fn check_copies(disk: &dyn StorageDisk, fixture: &SharedStorageFixture) {
	for operation in &fixture.copies {
		disk.put(&operation.destination, fixture.previous.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
		let limit = fixture.content.len() as u64 - 1;
		assert!(matches!(disk.copy(&fixture.source, &operation.destination, limit).await, Err(StorageError::Limit)));
		assert_eq!(disk.get(&operation.destination, 64).await.unwrap(), fixture.previous.as_bytes());
		let result = disk.copy(&fixture.source, &operation.destination, 64).await;
		if operation.ok {
			assert_eq!(result.unwrap(), fixture.content.len() as u64);
			assert_eq!(disk.stat(&operation.destination).await.unwrap().mime_type, fixture.content_type);
			assert_eq!(disk.get(&operation.destination, 64).await.unwrap(), fixture.content);
		} else {
			assert!(matches!(result, Err(StorageError::Provider)));
			assert_eq!(disk.get(&operation.destination, 64).await.unwrap(), fixture.previous.as_bytes());
		}
		assert_eq!(disk.get(&fixture.source, 64).await.unwrap(), fixture.content);
		assert!(disk.delete(&operation.destination).await.unwrap());
	}
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SharedMultipartFixture {
	budget_bytes: u64,
	previous: String,
	success: String,
	segments: Vec<SharedSegment>,
	failures: Vec<SharedWriteFailure>,
}

#[derive(serde::Deserialize)]
struct SharedSegment {
	size: usize,
	byte: u8,
}

#[derive(serde::Deserialize)]
struct SharedWriteFailure {
	path: String,
	fault: String,
}

/// Ends an admitted input stream with a deterministic source error.
struct Interrupted;

impl tokio::io::AsyncRead for Interrupted {
	/// Reports the fixture error to the storage adapter when its staged bytes are exhausted.
	fn poll_read(
		self: std::pin::Pin<&mut Self>,
		_context: &mut std::task::Context<'_>,
		_buffer: &mut tokio::io::ReadBuf<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::task::Poll::Ready(Err(std::io::Error::other("fixture input interrupted")))
	}
}

/// Runs the same multipart success and rejection cases through Rust's signed storage API.
async fn shared_multipart_writes(disk: &dyn StorageDisk) {
	let fixture: SharedMultipartFixture = read_fixture("storage-s3-multipart-v1.json");
	let mut original = Vec::new();
	for segment in fixture.segments {
		original.resize(original.len() + segment.size, segment.byte);
	}
	let size = disk.write_stream(&fixture.success, Box::pin(std::io::Cursor::new(original.clone())),
		fixture.budget_bytes, PutOptions::default()).await.unwrap();
	assert_eq!(size, original.len() as u64);
	assert_eq!(disk.get(&fixture.success, fixture.budget_bytes).await.unwrap(), original);
	assert!(disk.delete(&fixture.success).await.unwrap());
	for rejected in fixture.failures {
		disk.put(&rejected.path, fixture.previous.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
		let cursor = std::io::Cursor::new(original.clone());
		let reader: Reader = if rejected.fault == "source" {
			Box::pin(cursor.chain(Interrupted))
		} else {
			Box::pin(cursor)
		};
		let result = disk.write_stream(&rejected.path, reader, fixture.budget_bytes, PutOptions::default()).await;
		if rejected.fault == "source" {
			assert!(matches!(result, Err(StorageError::Io(error)) if error.to_string() == "fixture input interrupted"));
		} else {
			assert!(matches!(result, Err(StorageError::Provider)), "unexpected multipart write result for {}", rejected.fault);
		}
		assert_eq!(disk.get(&rejected.path, 64).await.unwrap(), fixture.previous.as_bytes());
		assert!(disk.delete(&rejected.path).await.unwrap());
	}
}
