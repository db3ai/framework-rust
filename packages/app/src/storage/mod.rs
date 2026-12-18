//! Named, streaming storage disks with safe local publication and explicit limits.

mod configured;
mod inventory;
mod local;
mod local_mime_types_generated;
mod memory;
mod path;
mod path_unicode_generated;
mod read;
#[cfg(feature = "s3-storage")]
mod s3;
pub use configured::{ConfiguredStorage, DiskFactory};
pub use inventory::{DiskDescription, ProvidedDisksError, describe_disks, provided_disks};
pub use local::LocalDisk;
pub use memory::MemoryDisk;
pub use path::normalize_path;
#[cfg(feature = "s3-storage")]
pub use s3::{S3Config, S3Disk};

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::Stream;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Owned stream whose bytes are consumed with async backpressure.
pub type Reader = Pin<Box<dyn AsyncRead + Send + Unpin>>;
/// Provider-neutral lazy stream of disk-relative entries.
pub type Listing = Pin<Box<dyn Stream<Item = Result<Entry, StorageError>> + Send>>;
/// Object-safe asynchronous disk operation.
pub type StorageFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StorageError>> + Send + 'a>>;

/// Safe storage failure category; diagnostic text excludes filesystem paths and credentials.
#[derive(Debug)]
pub enum StorageError {
	InvalidPath,
	UnknownDisk,
	DuplicateDisk,
	Missing,
	Limit,
	Unsupported,
	Io(std::io::Error),
	Task,
	Provider,
}
impl std::fmt::Display for StorageError {
	/// Formats a safe operational explanation.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::InvalidPath => "storage path must remain relative to its disk",
			Self::UnknownDisk => "storage disk is not registered",
			Self::DuplicateDisk => "storage disk is already registered",
			Self::Missing => "stored file is missing",
			Self::Limit => "storage byte limit exceeded",
			Self::Unsupported => "storage capability is unavailable",
			Self::Io(_) => "storage operation failed",
			Self::Task => "storage task failed",
			Self::Provider => "storage provider operation failed",
		})
	}
}
impl std::error::Error for StorageError {
	/// Retains the original I/O error for private diagnostics.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Io(error) => Some(error),
			_ => None,
		}
	}
}
impl From<std::io::Error> for StorageError {
	/// Classifies missing files without exposing the underlying local path.
	fn from(error: std::io::Error) -> Self {
		if error.kind() == std::io::ErrorKind::NotFound {
			Self::Missing
		} else {
			Self::Io(error)
		}
	}
}

/// Access metadata understood by every disk; serving routes still authorize reads.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Visibility {
	#[default]
	Private,
	Public,
}
/// Metadata supplied with a write.
#[derive(Clone, Debug, Default)]
pub struct PutOptions {
	pub visibility: Visibility,
	pub mime_type: Option<String>,
}
/// File metadata returned independently from its contents.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileStat {
	pub path: String,
	pub size: u64,
	pub modified_ms: u64,
	pub mime_type: String,
}
/// One file or directory in a lazy listing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
	pub path: String,
	pub directory: bool,
	pub size: u64,
	/// Whether the listing exposes a byte count, including zero.
	pub size_known: bool,
	/// Modification time in Unix milliseconds when supplied by the listing.
	pub modified_ms: Option<u64>,
	/// MIME type supplied directly by the provider.
	pub mime_type: Option<String>,
}

impl Entry {
	/// Describes a listed file with the metadata available from its provider.
	pub fn file(path: String, size: Option<u64>, modified_ms: Option<u64>, mime_type: Option<String>) -> Self {
		Self {
			path,
			directory: false,
			size: size.unwrap_or_default(),
			size_known: size.is_some(),
			modified_ms,
			mime_type,
		}
	}

	/// Describes a directory without file size or MIME metadata.
	pub fn directory(path: String) -> Self {
		Self { path, directory: true, size: 0, size_known: false, modified_ms: None, mime_type: None }
	}

	/// Returns the listed byte count, including a reported zero.
	pub fn size_bytes(&self) -> Option<u64> {
		(!self.directory && self.size_known).then_some(self.size)
	}
}

/// Provider boundary for actual asynchronous file operations.
pub trait StorageDisk: Send + Sync {
	/// Returns this configured disk's stable name.
	fn name(&self) -> &str;
	/// Opens a streaming read; callers own dropping or consuming it.
	fn read_stream<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader>;
	/// Opens an exact key from previously persisted, caller-authorized storage metadata.
	fn read_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, Reader> {
		self.read_stream(path)
	}
	/// Streams to owned staging storage and publishes only after the complete write succeeds.
	fn write_stream<'a>(
		&'a self,
		path: &'a str,
		reader: Reader,
		max_bytes: u64,
		options: PutOptions,
	) -> StorageFuture<'a, u64>;
	/// Returns metadata without buffering the file contents.
	fn stat<'a>(&'a self, path: &'a str) -> StorageFuture<'a, FileStat>;
	/// Removes one file and reports whether it existed.
	fn delete<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool>;
	/// Retires an exact key from previously persisted, caller-authorized storage metadata.
	fn delete_stored<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		self.delete(path)
	}
	/// Renames a completed object; remote providers document their publication guarantees.
	fn move_file<'a>(&'a self, from: &'a str, to: &'a str) -> StorageFuture<'a, ()>;
	/// Opens a provider-neutral listing; an empty path selects the disk root.
	fn list<'a>(&'a self, path: &'a str, deep: bool) -> StorageFuture<'a, Listing>;
	/// Resolves a configured public URL without granting authorization.
	fn url(&self, path: &str) -> Result<String, StorageError>;
	/// Resolves a local path for trusted host tools when the disk has a filesystem root.
	fn local_path(&self, _path: &str) -> Result<std::path::PathBuf, StorageError> {
		Err(StorageError::Unsupported)
	}
	/// Buffers contents only when the caller explicitly supplies an acceptable limit.
	fn get<'a>(&'a self, path: &'a str, max_bytes: u64) -> StorageFuture<'a, Vec<u8>> {
		Box::pin(async move { read_bounded(self.read_stream(path).await?, max_bytes).await })
	}
	/// Decodes bounded UTF-8 text, replacing malformed subsequences and consuming one leading BOM.
	fn read_to_string<'a>(&'a self, path: &'a str, max_bytes: u64) -> StorageFuture<'a, String> {
		Box::pin(async move {
			let mut bytes = self.get(path, max_bytes).await?;
			if bytes.starts_with(b"\xef\xbb\xbf") {
				bytes.drain(..3);
			}
			Ok(read::utf8(bytes))
		})
	}
	/// Reads bounded bytes in a named text encoding. UTF-8 preserves a leading BOM.
	fn get_text<'a>(&'a self, path: &'a str, max_bytes: u64, encoding: &'a str) -> StorageFuture<'a, String> {
		Box::pin(async move { read::text(self.get(path, max_bytes).await?, encoding) })
	}
	/// Writes already-buffered bytes through the same atomic-publication contract.
	fn put<'a>(
		&'a self,
		path: &'a str,
		bytes: Vec<u8>,
		options: PutOptions,
	) -> StorageFuture<'a, u64> {
		let max = bytes.len() as u64;
		self.write_stream(path, Box::pin(std::io::Cursor::new(bytes)), max, options)
	}
	/// Checks existence while preserving permission/provider failures.
	fn exists<'a>(&'a self, path: &'a str) -> StorageFuture<'a, bool> {
		Box::pin(async move {
			match self.stat(path).await {
				Ok(_) => Ok(true),
				Err(StorageError::Missing) => Ok(false),
				Err(error) => Err(error),
			}
		})
	}
	/// Copies through bounded-memory streaming without deleting the source.
	fn copy<'a>(&'a self, from: &'a str, to: &'a str, max_bytes: u64) -> StorageFuture<'a, u64> {
		Box::pin(async move {
			self.write_stream(
				to,
				self.read_stream(from).await?,
				max_bytes,
				PutOptions::default(),
			)
			.await
		})
	}
}

/// Async lookup for services that support prebound disks and on-demand providers.
pub trait DiskLookup: Send + Sync {
	/// Returns the configured default used for new and persisted media bindings.
	fn default_name(&self) -> &str;
	/// Checks that an identity has a provider without performing provider I/O.
	fn validate_disk(&self, name: &str) -> Result<(), StorageError>;
	/// Resolves the disk for a storage operation.
	fn open_disk<'a>(&'a self, name: &'a str) -> StorageFuture<'a, Arc<dyn StorageDisk>>;
}

/// Application-scoped registry; the same disk Arc is shared by every lookup.
#[derive(Clone)]
pub struct Storage {
	default: String,
	disks: BTreeMap<String, Arc<dyn StorageDisk>>,
}
impl Storage {
	/// Validates and registers explicit disk instances without silently replacing names.
	pub fn new(
		default: impl Into<String>,
		disks: Vec<Arc<dyn StorageDisk>>,
	) -> Result<Self, StorageError> {
		let default = default.into();
		let mut registry = BTreeMap::new();
		for disk in disks {
			if disk.name().trim().is_empty()
				|| registry.insert(disk.name().to_owned(), disk).is_some()
			{
				return Err(StorageError::DuplicateDisk);
			}
		}
		if !registry.contains_key(&default) {
			return Err(StorageError::UnknownDisk);
		}
		Ok(Self {
			default,
			disks: registry,
		})
	}
	/// Returns an explicitly named configured disk.
	pub fn disk(&self, name: &str) -> Result<Arc<dyn StorageDisk>, StorageError> {
		self.disks
			.get(name)
			.cloned()
			.ok_or(StorageError::UnknownDisk)
	}
	/// Returns the validated default disk without constructing another provider.
	pub fn default_disk(&self) -> Arc<dyn StorageDisk> {
		Arc::clone(&self.disks[&self.default])
	}
	/// Returns the stable default disk name stored in media records.
	pub fn default_name(&self) -> &str {
		&self.default
	}
	/// Returns an ordered snapshot of the names bound to disk instances.
	pub fn disk_names(&self) -> Vec<&str> {
		let mut names: Vec<_> = self.disks.keys().map(String::as_str).collect();
		inventory::sort_disk_names(&mut names);
		names
	}
}

impl DiskLookup for Storage {
	/// Returns the name of the validated default instance.
	fn default_name(&self) -> &str {
		self.default_name()
	}

	/// Validates a binding without opening another provider.
	fn validate_disk(&self, name: &str) -> Result<(), StorageError> {
		self.disk(name).map(drop)
	}

	/// Returns the instance already supplied by the application.
	fn open_disk<'a>(&'a self, name: &'a str) -> StorageFuture<'a, Arc<dyn StorageDisk>> {
		Box::pin(async move { self.disk(name) })
	}
}

/// Buffers at most the caller's limit, stopping after one additional byte on overflow.
pub async fn read_bounded(reader: Reader, max_bytes: u64) -> Result<Vec<u8>, StorageError> {
	let mut bytes = Vec::new();
	reader
		.take(max_bytes.saturating_add(1))
		.read_to_end(&mut bytes)
		.await?;
	if bytes.len() as u64 > max_bytes {
		return Err(StorageError::Limit);
	}
	Ok(bytes)
}

/// Returns an intentionally conservative MIME guess from the last extension.
pub fn mime_type(path: &str) -> &'static str {
	let filename = path.rsplit('/').next().unwrap_or("");
	let extension = filename
		.rsplit_once('.')
		.filter(|(stem, _)| !stem.is_empty())
		.map(|(_, extension)| extension)
		.unwrap_or("");
	match extension.to_ascii_lowercase().as_str() {
		"txt" => "text/plain",
		"csv" => "text/csv",
		"avif" => "image/avif",
		"css" => "text/css",
		"js" => "text/javascript",
		"md" => "text/markdown",
		"xml" => "application/xml",
		"json" => "application/json",
		"html" => "text/html",
		"png" => "image/png",
		"jpg" | "jpeg" => "image/jpeg",
		"webp" => "image/webp",
		"gif" => "image/gif",
		"svg" => "image/svg+xml",
		"pdf" => "application/pdf",
		_ => "application/octet-stream",
	}
}

/// Builds an explicitly configured public URL with normalized, component-encoded object keys.
///
/// An optional single `{uri}` placeholder belongs in the path. This pure helper neither opens a disk nor
/// grants access; missing bases, credentials in the authority and unsafe relative object keys are refused.
pub fn public_url(base: Option<&str>, path: &str) -> Result<String, StorageError> {
	encode_public_url(base, &normalize_path(path, false)?)
}

/// Encodes a key after the disk has validated caller input and applied its trusted prefix.
fn encode_public_url(base: Option<&str>, path: &str) -> Result<String, StorageError> {
	let base = base.ok_or(StorageError::Unsupported)?;
	let template = base.contains("{uri}");
	if template && base.matches("{uri}").count() != 1 {
		return Err(StorageError::Unsupported);
	}
	let candidate = base.replace("{uri}", "__db3_storage_key__");
	let mut url = url::Url::parse(&candidate).map_err(|_| StorageError::Unsupported)?;
	if !matches!(url.scheme(), "http" | "https")
		|| url.host_str().is_none()
		|| !url.username().is_empty()
		|| url.password().is_some()
	{
		return Err(StorageError::Unsupported);
	}
	if template {
		if !url.path().contains("__db3_storage_key__") {
			return Err(StorageError::Unsupported);
		}
		let mut encoded = url::Url::parse("https://storage.invalid/").expect("static URL");
		{
			let mut segments = encoded
				.path_segments_mut()
				.expect("static hierarchical URL");
			segments.pop_if_empty();
			for part in path.split('/') {
				segments.push(part);
			}
		}
		let result = base.replace("{uri}", encoded.path().trim_start_matches('/'));
		return url::Url::parse(&result)
			.map(Into::into)
			.map_err(|_| StorageError::Unsupported);
	}
	{
		let mut segments = url
			.path_segments_mut()
			.map_err(|_| StorageError::Unsupported)?;
		segments.pop_if_empty();
		for segment in path.split('/') {
			segments.push(segment);
		}
	}
	Ok(url.into())
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "s3-storage"))]
#[path = "tests/s3.rs"]
mod s3_tests;
