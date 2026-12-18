//! In-memory disk with the same path, buffering, and publication contract.

use std::sync::RwLock;
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;

/// Stored objects and metadata owned by the in-memory disk.
type StoredFiles = BTreeMap<String, (Vec<u8>, u64, PutOptions)>;

/// Process-local disk for disposable files and deterministic application tests.
pub struct MemoryDisk {
	name: String,
	files: RwLock<StoredFiles>,
	url: Option<String>,
}
impl MemoryDisk {
	/// Creates an empty named disk with no implicit public URL.
	pub fn new(name: impl Into<String>) -> Self {
		Self {
			name: name.into(),
			files: RwLock::new(BTreeMap::new()),
			url: None,
		}
	}
	/// Configures URL generation independently from file authorization.
	pub fn public_base(mut self, url: impl Into<String>) -> Self {
		self.url = Some(url.into());
		self
	}
}
impl StorageDisk for MemoryDisk {
	/// Returns this disk's configured name.
	fn name(&self) -> &str {
		&self.name
	}
	/// Returns an owned snapshot reader so updates do not alter an open read.
	fn read_stream<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		Box::pin(async move {
			let path = normalize_path(path, false)?;
			let bytes = self
				.files
				.read()
				.expect("memory disk lock")
				.get(&path)
				.ok_or(StorageError::Missing)?
				.0
				.clone();
			Ok(Box::pin(std::io::Cursor::new(bytes)) as Reader)
		})
	}
	/// Publishes only after the stream completes within its explicit byte limit.
	fn write_stream<'a>(
		&'a self,
		path: &'a str,
		reader: Reader,
		max_bytes: u64,
		options: PutOptions,
	) -> StorageFuture<'a, u64> {
		Box::pin(async move {
			let path = normalize_path(path, false)?;
			let bytes = read_bounded(reader, max_bytes).await?;
			let size = bytes.len() as u64;
			let time = SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.unwrap_or_default()
				.as_millis()
				.min(u64::MAX as u128) as u64;
			self.files
				.write()
				.expect("memory disk lock")
				.insert(path, (bytes, time, options));
			Ok(size)
		})
	}
	/// Returns snapshot metadata without exposing internal file buffers.
	fn stat<'a>(&'a self, path: &'a str) -> StorageFuture<'a, FileStat> {
		Box::pin(async move {
			let path = normalize_path(path, false)?;
			let files = self.files.read().expect("memory disk lock");
			let (bytes, time, options) = files.get(&path).ok_or(StorageError::Missing)?;
			Ok(FileStat {
				mime_type: options
					.mime_type
					.clone()
					.unwrap_or_else(|| mime_type(&path).into()),
				path,
				size: bytes.len() as u64,
				modified_ms: *time,
			})
		})
	}
	/// Removes only the requested normalized object.
	fn delete<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move {
			Ok(self
				.files
				.write()
				.expect("memory disk lock")
				.remove(&normalize_path(path, false)?)
				.is_some())
		})
	}
	/// Moves atomically under the disk's write lock.
	fn move_file<'a>(&'a self, from: &'a str, to: &'a str) -> StorageFuture<'a, ()> {
		Box::pin(async move {
			let from = normalize_path(from, false)?;
			let to = normalize_path(to, false)?;
			let mut files = self.files.write().expect("memory disk lock");
			let value = files.remove(&from).ok_or(StorageError::Missing)?;
			files.insert(to, value);
			Ok(())
		})
	}
	/// Lists snapshot metadata through the provider-neutral stream contract.
	fn list<'a>(&'a self, path: &'a str, deep: bool) -> StorageFuture<'a, Listing> {
		Box::pin(async move {
			let prefix = normalize_path(path, true)?;
			let prefix = if prefix.is_empty() {
				prefix
			} else {
				format!("{prefix}/")
			};
			let mut entries = BTreeMap::new();
			for (key, (bytes, modified_ms, options)) in self.files.read().expect("memory disk lock").iter() {
				if let Some(suffix) = key.strip_prefix(&prefix) {
					if !deep {
						if let Some((directory, _)) = suffix.split_once('/') {
							let path = format!("{prefix}{directory}");
							entries.insert(path.clone(), Entry::directory(path));
							continue;
						}
					}
					entries.insert(
						key.clone(),
						Entry::file(key.clone(), Some(bytes.len() as u64), Some(*modified_ms), options.mime_type.clone()),
					);
				}
			}
			Ok(Box::pin(futures_util::stream::iter(entries.into_values().map(Ok))) as Listing)
		})
	}
	/// Builds only configured public URLs, preserving encoded path segments.
	fn url(&self, path: &str) -> Result<String, StorageError> {
		public_url(self.url.as_deref(), path)
	}
}
