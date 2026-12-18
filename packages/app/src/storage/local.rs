//! Descriptor-rooted local files with bounded async streaming and atomic publication.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use cap_std::ambient_authority;
use cap_std::fs::{Dir, OpenOptions};
#[cfg(unix)]
use cap_std::fs::OpenOptionsExt;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use super::local_mime_types_generated::LOCAL_MIME_TYPES;
use super::path::validate_stored_path;

/// Resolves the extension with the same pinned catalogue as the TypeScript local disk.
fn local_mime_type(path: &str) -> &'static str {
	let Some(extension) = Path::new(path).extension().and_then(std::ffi::OsStr::to_str) else {
		return "application/octet-stream";
	};
	let extension = extension.to_ascii_lowercase();
	LOCAL_MIME_TYPES
		.binary_search_by_key(&extension.as_str(), |(key, _)| *key)
		.map(|index| LOCAL_MIME_TYPES[index].1)
		.unwrap_or("application/octet-stream")
}

/// Local disk rooted at one open capability directory, including symlink confinement.
pub struct LocalDisk {
	name: String,
	root: Arc<Dir>,
	path: PathBuf,
	url: Option<String>,
}
impl LocalDisk {
	/// Creates the configured root and captures its directory capability once.
	pub async fn new(
		name: impl Into<String>,
		root: impl AsRef<Path>,
		url: Option<String>,
	) -> Result<Self, StorageError> {
		let path = std::path::absolute(root)?;
		let create = path.clone();
		let directory = tokio::task::spawn_blocking(move || {
			std::fs::create_dir_all(&create)?;
			Dir::open_ambient_dir(create, ambient_authority())
		})
		.await
		.map_err(|_| StorageError::Task)??;
		Ok(Self {
			name: name.into(),
			root: Arc::new(directory),
			path,
			url,
		})
	}

	/// Opens a validated key for bounded reads and metadata from the same inode.
	async fn open_key(&self, path: &str) -> Result<tokio::fs::File, StorageError> {
		let path = path.to_owned();
		let root = Arc::clone(&self.root);
		let file = tokio::task::spawn_blocking(move || root.open(path))
			.await
			.map_err(|_| StorageError::Task)??;
		Ok(tokio::fs::File::from_std(file.into_std()))
	}

	/// Applies permissions to complete staged bytes before publishing both with one rooted rename.
	async fn write_file(
		&self,
		path: &str,
		mut reader: Reader,
		max_bytes: u64,
		permissions: Option<std::fs::Permissions>,
	) -> Result<u64, StorageError> {
		let destination = normalize_path(path, false)?;
		let parent = PathBuf::from(&destination)
			.parent()
			.filter(|parent| !parent.as_os_str().is_empty())
			.map(Path::to_path_buf);
		let staging = format!(".db3-pending-{}", ulid::Ulid::new());
		let root = Arc::clone(&self.root);
		let (file, cleanup) = tokio::task::spawn_blocking(move || {
			if let Some(parent) = parent {
				root.create_dir_all(parent)?;
			}
			let mut open = OpenOptions::new();
			open.create_new(true).write(true);
			#[cfg(unix)]
			open.mode(0o600);
			let file = root.open_with(&staging, &open)?;
			let cleanup = Staging {
				root: Arc::clone(&root),
				path: staging,
			};
			Ok::<_, std::io::Error>((file, cleanup))
		})
		.await
		.map_err(|_| StorageError::Task)??;
		let mut file = tokio::fs::File::from_std(file.into_std());
		let mut count = 0_u64;
		let mut buffer = [0_u8; 65536];
		loop {
			let read = reader.read(&mut buffer).await?;
			if read == 0 {
				break;
			}
			count = count.checked_add(read as u64).ok_or(StorageError::Limit)?;
			if count > max_bytes {
				return Err(StorageError::Limit);
			}
			file.write_all(&buffer[..read]).await?;
		}
		file.flush().await?;
		if let Some(permissions) = permissions {
			file.set_permissions(permissions).await?;
		}
		file.sync_all().await?;
		drop(file);
		let root = Arc::clone(&self.root);
		let staging = cleanup.path.clone();
		tokio::task::spawn_blocking(move || root.rename(staging, &root, destination))
			.await
			.map_err(|_| StorageError::Task)??;
		Ok(count)
	}
}

/// Owned staging cleanup also runs when an async write future is cancelled.
struct Staging {
	root: Arc<Dir>,
	path: String,
}
impl Drop for Staging {
	/// Removes only the random unpublished object owned by this operation.
	fn drop(&mut self) {
		let _ = self.root.remove_file(&self.path);
	}
}

impl StorageDisk for LocalDisk {
	/// Returns the configured disk name.
	fn name(&self) -> &str {
		&self.name
	}
	/// Opens through the rooted directory before handing streaming reads to Tokio.
	fn read_stream<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		Box::pin(async move {
			Ok(Box::pin(self.open_key(&normalize_path(path, false)?).await?) as Reader)
		})
	}
	/// Opens the exact retained file without resolving a caller alias.
	fn read_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		Box::pin(async move {
			Ok(Box::pin(self.open_key(stored_local_key(path)?).await?) as Reader)
		})
	}
	/// Writes through private staging and applies file permissions before rooted publication.
	fn write_stream<'a>(
		&'a self,
		path: &'a str,
		reader: Reader,
		max_bytes: u64,
		options: PutOptions,
	) -> StorageFuture<'a, u64> {
		#[cfg(unix)]
		let permissions = (options.visibility == Visibility::Public)
			.then(|| std::fs::Permissions::from_mode(0o644));
		#[cfg(not(unix))]
		let permissions = {
			let _ = options;
			None
		};
		Box::pin(self.write_file(path, reader, max_bytes, permissions))
	}
	/// Copies through bounded staging and retains the Unix permission bits from the opened source.
	fn copy<'a>(&'a self, from: &'a str, to: &'a str, max_bytes: u64) -> StorageFuture<'a, u64> {
		Box::pin(async move {
			let source = self.open_key(&normalize_path(from, false)?).await?;
			let metadata = source.metadata().await?;
			if !metadata.is_file() {
				return Err(StorageError::Missing);
			}
			#[cfg(unix)]
			let permissions = Some(std::fs::Permissions::from_mode(
				metadata.permissions().mode() & 0o777,
			));
			#[cfg(not(unix))]
			let permissions = None;
			self.write_file(to, Box::pin(source), max_bytes, permissions)
				.await
		})
	}
	/// Reads metadata through the same rooted directory capability.
	fn stat<'a>(&'a self, path: &'a str) -> StorageFuture<'a, FileStat> {
		Box::pin(async move {
			let path = normalize_path(path, false)?;
			let root = Arc::clone(&self.root);
			let key = path.clone();
			let metadata = tokio::task::spawn_blocking(move || root.metadata(key))
				.await
				.map_err(|_| StorageError::Task)??;
			if !metadata.is_file() {
				return Err(StorageError::Missing);
			}
			Ok(FileStat {
				mime_type: local_mime_type(&path).into(),
				path,
				size: metadata.len(),
				modified_ms: metadata
					.modified()?
					.into_std()
					.duration_since(UNIX_EPOCH)
					.unwrap_or_default()
					.as_millis()
					.min(u64::MAX as u128) as u64,
			})
		})
	}
	/// Deletes the final component without following a replacement symlink.
	fn delete<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move { self.delete_stored(&normalize_path(path, false)?).await })
	}
	/// Retires an exact stored entry inside this process's directory capability.
	fn delete_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move {
			let path = stored_local_key(path)?.to_owned();
			let root = Arc::clone(&self.root);
			match tokio::task::spawn_blocking(move || root.remove_file(path))
				.await
				.map_err(|_| StorageError::Task)?
			{
				Ok(()) => Ok(true),
				Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
				Err(error) => Err(error.into()),
			}
		})
	}
	/// Renames a completed file within this root, replacing a previous target atomically.
	fn move_file<'a>(&'a self, from: &'a str, to: &'a str) -> StorageFuture<'a, ()> {
		Box::pin(async move {
			let from = normalize_path(from, false)?;
			let to = normalize_path(to, false)?;
			let root = Arc::clone(&self.root);
			tokio::task::spawn_blocking(move || {
				if let Some(parent) = Path::new(&to).parent() {
					if !parent.as_os_str().is_empty() {
						root.create_dir_all(parent)?;
					}
				}
				root.rename(from, &root, to)
			})
			.await
			.map_err(|_| StorageError::Task)??;
			Ok(())
		})
	}
	/// Traverses lazily on a blocking worker with a bounded receiver and no symlink recursion.
	fn list<'a>(&'a self, path: &'a str, deep: bool) -> StorageFuture<'a, Listing> {
		Box::pin(async move {
			let path = normalize_path(path, true)?;
			let root = Arc::clone(&self.root);
			let (sender, receiver) = tokio::sync::mpsc::channel(16);
			tokio::task::spawn_blocking(move || {
				let mut pending = vec![path];
				while let Some(directory) = pending.pop() {
					let listing = match root.read_dir(if directory.is_empty() {
						"."
					} else {
						&directory
					}) {
						Ok(listing) => listing,
						Err(error) => {
							let _ = sender.blocking_send(Err(error.into()));
							return;
						}
					};
					for entry in listing {
						let entry = match entry {
							Ok(entry) => entry,
							Err(error) => {
								let _ = sender.blocking_send(Err(error.into()));
								return;
							}
						};
						let name = entry.file_name().to_string_lossy().into_owned();
						if name.starts_with(".db3-pending-") {
							continue;
						}
						let path = if directory.is_empty() {
							name
						} else {
							format!("{directory}/{name}")
						};
						let kind = match entry.file_type() {
							Ok(kind) => kind,
							Err(error) => {
								let _ = sender.blocking_send(Err(error.into()));
								return;
							}
						};
						if kind.is_symlink() {
							continue;
						}
						let listed = if kind.is_dir() {
							if deep {
								pending.push(path.clone());
							}
							Entry::directory(path)
						} else {
							Entry::file(path, None, None, None)
						};
						if sender.blocking_send(Ok(listed)).is_err() {
							return;
						}
					}
				}
			});
			Ok(Box::pin(futures_util::stream::unfold(
				receiver,
				|mut receiver| async { receiver.recv().await.map(|entry| (entry, receiver)) },
			)) as Listing)
		})
	}
	/// Builds only explicitly configured public URLs.
	fn url(&self, path: &str) -> Result<String, StorageError> {
		public_url(self.url.as_deref(), path)
	}
	/// Returns the configured absolute path for a different trusted local tool.
	fn local_path(&self, path: &str) -> Result<PathBuf, StorageError> {
		Ok(self.path.join(normalize_path(path, false)?))
	}
}

/// Preserves Unix names and refuses platform aliases on Windows.
fn stored_local_key(path: &str) -> Result<&str, StorageError> {
	let path = validate_stored_path(path)?;
	#[cfg(windows)]
	if normalize_path(path, false)? != path {
		return Err(StorageError::InvalidPath);
	}
	Ok(path)
}
