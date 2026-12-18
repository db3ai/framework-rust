//! Public named-disk contracts shared by the source crate and packaged Notes.

use db3_app::storage::{LocalDisk, PutOptions, Storage, StorageError};
use futures_util::TryStreamExt;
use serde::de::DeserializeOwned;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[path = "inventory.rs"]
mod inventory;
#[path = "listings.rs"]
mod listings;
#[path = "providers.rs"]
mod providers;
#[path = "reads.rs"]
mod reads;

#[cfg(feature = "s3-storage")]
#[path = "named_s3.rs"]
mod named_s3;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct LocalFixture {
	version: u32,
	disk: String,
	folder: String,
	staged: String,
	retained: String,
	missing: String,
	mirror: String,
	published: String,
	payload: String,
	previous_payload: String,
	modified: String,
	delivery_base: String,
	#[cfg(unix)]
	copy_permissions: Vec<CopyPermissions>,
}

/// Modes on the original and previously published Unix files.
#[cfg(unix)]
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct CopyPermissions {
	name: String,
	mode: String,
	destination_mode: String,
}

/// Portable aliases and exact legacy names used by both local and object storage.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct PortablePaths {
	version: u32,
	folder: String,
	directory_alias: String,
	file: String,
	aliases: Vec<String>,
	copy: String,
	copy_alias: String,
	moved: String,
	move_alias: String,
	payload: String,
	legacy: String,
	legacy_payload: String,
	invalid: Vec<String>,
}

/// Reopens a named local disk after publishing a staged export.
#[tokio::test]
#[ignore = "run contracts/test-storage-s3.mjs for the shared disk fixtures"]
async fn named_local_disk_operations() {
	let fixture: LocalFixture = read_fixture("notes-local-storage-v1.json");
	assert_eq!(fixture.version, 1);
	let root = LocalFixtureDirectory::new();
	let archive = root.0.join("archives");
	let registry = Storage::new("local", vec![
		Arc::new(LocalDisk::new("local", &root.0.join("default"), None).await.unwrap()),
		Arc::new(LocalDisk::new(&fixture.disk, &archive, Some(fixture.delivery_base.clone())).await.unwrap()),
	]).unwrap();
	let disk = registry.disk(&fixture.disk).unwrap();
	disk.put(&fixture.staged, fixture.payload.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
	disk.put(&fixture.retained, fixture.previous_payload.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
	let modified_ms = u64::try_from(chrono::DateTime::parse_from_rfc3339(&fixture.modified).unwrap().timestamp_millis()).unwrap();
	std::fs::File::options().write(true).open(archive.join(&fixture.staged)).unwrap().set_times(
		std::fs::FileTimes::new().set_modified(SystemTime::UNIX_EPOCH + Duration::from_millis(modified_ms)),
	).unwrap();
	assert!(!registry.default_disk().exists(&fixture.staged).await.unwrap());
	let info = disk.stat(&fixture.staged).await.unwrap();
	assert_eq!(info.size, fixture.payload.len() as u64);
	assert_eq!(info.mime_type, "application/json");
	assert_eq!(info.modified_ms, modified_ms);
	let shallow: Vec<_> = disk.list(&fixture.folder, false).await.unwrap().try_collect().await.unwrap();
	let mut names: Vec<_> = shallow.iter().map(|entry| (entry.path.as_str(), entry.directory)).collect();
	names.sort_unstable();
	assert_eq!(names, [(fixture.retained.as_str(), false), (format!("{}/staging", fixture.folder).as_str(), true)]);
	let deep: Vec<_> = disk.list(&fixture.folder, true).await.unwrap().try_collect().await.unwrap();
	assert!(deep.iter().any(|entry| !entry.directory && entry.path == fixture.staged));
	listings::check(disk.as_ref(), "local", Some(&archive)).await;
	assert!(matches!(disk.move_file(&fixture.missing, &fixture.retained).await, Err(StorageError::Missing)));
	assert_eq!(disk.get(&fixture.retained, 4096).await.unwrap(), fixture.previous_payload.as_bytes());
	disk.copy(&fixture.staged, &fixture.mirror, 4096).await.unwrap();
	assert_eq!(disk.get(&fixture.staged, 4096).await.unwrap(), fixture.payload.as_bytes());
	disk.move_file(&fixture.staged, &fixture.published).await.unwrap();
	assert!(!disk.exists(&fixture.staged).await.unwrap());
	assert_eq!(disk.url(&fixture.published).unwrap(), format!("{}/{}", fixture.delivery_base, fixture.published.replace(' ', "%20")));
	let reopened = Storage::new(&fixture.disk, vec![Arc::new(LocalDisk::new(&fixture.disk, &archive, Some(fixture.delivery_base.clone())).await.unwrap())]).unwrap();
	let disk = reopened.disk(&fixture.disk).unwrap();
	#[cfg(unix)]
	check_local_copy_permissions(disk.as_ref(), &archive, &fixture).await;
	for key in [fixture.published, fixture.mirror] {
		assert_eq!(disk.get(&key, 4096).await.unwrap(), fixture.payload.as_bytes());
	}
	let paths: PortablePaths = read_fixture("storage-paths-v1.json");
	#[cfg(unix)]
	{
		std::fs::create_dir_all(archive.join(&paths.folder)).unwrap();
		std::fs::write(archive.join(&paths.legacy), &paths.legacy_payload).unwrap();
	}
	check_portable_paths(disk.as_ref(), &paths, cfg!(unix)).await;
	reads::check_reads(disk.as_ref(), false).await;
	#[cfg(unix)]
	assert!(disk.delete_stored(&paths.legacy).await.unwrap());
}

/// Runs the same portable path operations on real named local and S3 disks.
async fn check_portable_paths(disk: &dyn db3_app::storage::StorageDisk, paths: &PortablePaths, has_legacy: bool) {
	use db3_app::storage::read_bounded;

	assert_eq!(paths.version, 1);
	disk.put(&paths.aliases[0], paths.payload.as_bytes().to_vec(), PutOptions::default()).await.unwrap();
	for alias in &paths.aliases {
		assert_eq!(disk.get(alias, 4096).await.unwrap(), paths.payload.as_bytes());
		let info = disk.stat(alias).await.unwrap();
		assert_eq!(info.path, paths.file);
		assert_eq!(info.size, paths.payload.len() as u64);
		assert_eq!(disk.url(alias).unwrap(), disk.url(&paths.file).unwrap());
	}
	let mut expected = vec![paths.file.clone()];
	if has_legacy {
		expected.push(paths.legacy.clone());
		let reader = disk.read_stored(&paths.legacy).await.unwrap();
		assert_eq!(read_bounded(reader, 4096).await.unwrap(), paths.legacy_payload.as_bytes());
	}
	let entries: Vec<_> = disk.list(&paths.directory_alias, false).await.unwrap().try_collect().await.unwrap();
	let mut listed: Vec<_> = entries.into_iter().map(|entry| entry.path).collect();
	listed.sort_unstable();
	expected.sort_unstable();
	assert_eq!(listed, expected);

	disk.move_file(&paths.aliases[0], &paths.file).await.unwrap();
	disk.copy(&paths.file, &paths.copy_alias, 4096).await.unwrap();
	disk.move_file(&paths.copy_alias, &paths.move_alias).await.unwrap();
	assert!(!disk.exists(&paths.copy).await.unwrap());
	assert_eq!(disk.get(&paths.moved, 4096).await.unwrap(), paths.payload.as_bytes());
	assert!(disk.delete(&paths.move_alias).await.unwrap());
	assert!(disk.delete(&paths.aliases[2]).await.unwrap());
	for path in paths.invalid.iter().chain([&paths.legacy]) {
		assert!(matches!(disk.put(path, vec![1], PutOptions::default()).await, Err(StorageError::InvalidPath)), "{path:?}");
	}
	assert!(matches!(disk.read_stream(&paths.legacy).await, Err(StorageError::InvalidPath)));
}

/// Checks physical modes and bytes after copying into new and existing paths and after replacing a file by rename.
#[cfg(unix)]
async fn check_local_copy_permissions(
	disk: &dyn db3_app::storage::StorageDisk,
	root: &std::path::Path,
	fixture: &LocalFixture,
) {
	use std::fs::{Permissions, create_dir_all, metadata, set_permissions, write};
	use std::os::unix::fs::PermissionsExt;

	assert!(!fixture.copy_permissions.is_empty());
	for example in &fixture.copy_permissions {
		let mode = u32::from_str_radix(&example.mode, 8).unwrap();
		let previous = u32::from_str_radix(&example.destination_mode, 8).unwrap();
		let folder = format!("permissions/{}", example.name);
		let source = format!("{folder}/source.json");
		let fresh = format!("{folder}/new/copy.json");
		let replaced = format!("{folder}/replace.json");
		let moved = format!("{folder}/move.json");
		create_dir_all(root.join(folder)).unwrap();
		write(root.join(&source), &fixture.payload).unwrap();
		set_permissions(root.join(&source), Permissions::from_mode(mode)).unwrap();
		for key in [&replaced, &moved] {
			write(root.join(key), &fixture.previous_payload).unwrap();
			set_permissions(root.join(key), Permissions::from_mode(previous)).unwrap();
		}

		disk.copy(&source, &fresh, 4096).await.unwrap();
		disk.copy(&source, &replaced, 4096).await.unwrap();
		assert_eq!(disk.get(&source, 4096).await.unwrap(), fixture.payload.as_bytes());
		disk.move_file(&source, &moved).await.unwrap();
		assert!(!disk.exists(&source).await.unwrap());

		assert!(matches!(disk.copy(&fresh, &replaced, 1).await, Err(StorageError::Limit)));
		for key in [&fresh, &replaced, &moved] {
			assert_eq!(disk.get(key, 4096).await.unwrap(), fixture.payload.as_bytes());
			assert_eq!(metadata(root.join(key)).unwrap().permissions().mode() & 0o777, mode, "{key}");
		}
	}
}

/// Reads the same versioned test data from the repository and installed packages.
fn read_fixture<T: DeserializeOwned>(name: &str) -> T {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	serde_json::from_slice(&std::fs::read(root.join("fixtures").join(name)).unwrap()).unwrap()
}

/// Owns the local fixture directory and cleans up during assertion failures.
struct LocalFixtureDirectory(PathBuf);

impl LocalFixtureDirectory {
	/// Creates a unique directory for the local disks under the test process's temp directory.
	fn new() -> Self {
		let path = std::env::temp_dir().join(format!("db3-named-disk-{}", ulid::Ulid::new()));
		std::fs::create_dir(&path).unwrap();
		Self(path)
	}
}

impl Drop for LocalFixtureDirectory {
	/// Removes only the directory owned by this test case.
	fn drop(&mut self) {
		if let Err(error) = std::fs::remove_dir_all(&self.0) {
			if !std::thread::panicking() {
				panic!("remove local disk fixture: {error}");
			}
		}
	}
}
