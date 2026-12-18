//! Observable local and memory storage contracts, including failed publication.

use super::*;
use futures_util::StreamExt;
use std::sync::Arc;

/// Runs provider-neutral storage behavior against a real local disk and memory disk.
#[tokio::test]
async fn providers_share_path_stream_and_metadata_contracts() {
	let root = std::env::temp_dir().join(format!("db3-storage-{}", ulid::Ulid::new()));
	let local = Arc::new(
		LocalDisk::new("local", &root, Some("https://example.test/files".into()))
			.await
			.unwrap(),
	);
	let memory = Arc::new(MemoryDisk::new("memory").public_base("https://example.test/files"));
	for disk in [
		local as Arc<dyn StorageDisk>,
		memory as Arc<dyn StorageDisk>,
	] {
		disk.put(
			"reports/a b.json",
			b"{\"value\":1}".to_vec(),
			PutOptions::default(),
		)
		.await
		.unwrap();
		assert_eq!(
			disk.get("reports/a b.json", 100).await.unwrap(),
			b"{\"value\":1}"
		);
		assert_eq!(
			disk.stat("reports/a b.json").await.unwrap().mime_type,
			"application/json"
		);
		assert!(matches!(
			disk.get("reports/a b.json", 3).await,
			Err(StorageError::Limit)
		));
		assert_eq!(
			disk.url("reports/a b.json").unwrap(),
			"https://example.test/files/reports/a%20b.json"
		);
		disk.copy("reports/a b.json", "reports/copy.json", 100)
			.await
			.unwrap();
		disk.move_file("reports/copy.json", "archive/final.json")
			.await
			.unwrap();
		let entries = disk.list("", true).await.unwrap().collect::<Vec<_>>().await;
		assert!(entries
			.iter()
			.any(|entry| entry.as_ref().unwrap().path == "archive/final.json"));
		assert!(disk.delete("archive/final.json").await.unwrap());
		assert!(!disk.delete("archive/final.json").await.unwrap());
		for path in [
			"../escape",
			"a/../../escape",
			"/absolute",
			"C:\\escape",
			"x\0y",
			"",
		] {
			assert!(disk.put(path, vec![], PutOptions::default()).await.is_err());
		}
	}
	std::fs::remove_dir_all(root).unwrap();
}

/// A byte limit failure must preserve the previous target and remove owned staging bytes.
#[tokio::test]
async fn failed_stream_preserves_last_published_file() {
	let root = std::env::temp_dir().join(format!("db3-storage-{}", ulid::Ulid::new()));
	let disk = LocalDisk::new("local", &root, None).await.unwrap();
	disk.put("report.csv", b"previous".to_vec(), PutOptions::default())
		.await
		.unwrap();
	let reader: Reader = Box::pin(std::io::Cursor::new(vec![7; 65536]));
	assert!(matches!(
		disk.write_stream("report.csv", reader, 10, PutOptions::default())
			.await,
		Err(StorageError::Limit)
	));
	assert_eq!(disk.get("report.csv", 100).await.unwrap(), b"previous");
	assert!(!std::fs::read_dir(&root).unwrap().any(|entry| entry
		.unwrap()
		.file_name()
		.to_string_lossy()
		.starts_with(".db3-pending-")));
	std::fs::remove_dir_all(root).unwrap();
}

/// Capability-local opens cannot follow an attacker-created symlink outside the root.
#[cfg(unix)]
#[tokio::test]
async fn local_symlinks_cannot_escape_disk_capability() {
	let root = std::env::temp_dir().join(format!("db3-storage-{}", ulid::Ulid::new()));
	let outside = std::env::temp_dir().join(format!("db3-outside-{}", ulid::Ulid::new()));
	std::fs::create_dir_all(&outside).unwrap();
	std::fs::write(outside.join("secret"), b"private").unwrap();
	let disk = LocalDisk::new("local", &root, None).await.unwrap();
	std::os::unix::fs::symlink(&outside, root.join("link")).unwrap();
	assert!(disk.get("link/secret", 100).await.is_err());
	assert!(disk
		.put("link/new", b"bad".to_vec(), PutOptions::default())
		.await
		.is_err());
	assert!(!outside.join("new").exists());
	std::fs::remove_dir_all(root).unwrap();
	std::fs::remove_dir_all(outside).unwrap();
}

/// MIME guessing and URL templates retain the existing provider-neutral helper contract.
#[test]
fn mime_and_public_url_helpers_preserve_safe_path_semantics() {
	assert_eq!(mime_type("TXT"), "application/octet-stream");
	assert_eq!(mime_type(".txt"), "application/octet-stream");
	assert_eq!(mime_type("reports/readme.MD"), "text/markdown");
	assert_eq!(mime_type("image.AVIF"), "image/avif");
	assert_eq!(
		public_url(
			Some("https://assets.example.test/{uri}?version=1"),
			"a b/file.txt"
		)
		.unwrap(),
		"https://assets.example.test/a%20b/file.txt?version=1"
	);
	assert!(public_url(Some("https://{uri}.example.test"), "file").is_err());
	assert!(public_url(Some("https://user:secret@example.test/files"), "file").is_err());
}
