//! Managed media ownership, durable file identities, and explicit browser placements.

mod images;
#[cfg(feature = "image-processing")]
mod animated_webp;
#[cfg(feature = "image-avif")]
mod avif;
mod image_variants;
mod placed_image;
mod provider_files;
mod rows;
mod document_images;
pub use document_images::{DocumentImage, DocumentImages, WORD_DOCUMENT};
#[cfg(feature = "document-images")]
mod word_images;
mod transaction;
mod tree;
mod version_tree;
mod versions;
mod download;
pub use download::{Download, DownloadVersion};
mod retirement;
mod resumable;
mod upload;
mod upload_stream;
mod upload_types;
pub use upload::{UploadError, UploadOptions};
pub use resumable::{ResumableUpload, ResumableUploadError, ResumableUploads, UploadProgress};
pub use upload_types::{DOCUMENT_UPLOAD_TYPES, IMAGE_UPLOAD_TYPES, VIDEO_UPLOAD_TYPES, UploadKind, upload_accept, upload_kind_for_name};
pub use images::ImageProcessor;
pub use image_variants::{image_variant_width, ImageVariant, ImageVariantOptions};
pub use placed_image::ReconstructedImageOptions;
#[cfg(feature = "image-processing")]
pub use images::RustImageProcessor;
#[cfg(feature = "image-processing")]
pub(crate) use images::fit_webp;
pub use retirement::RetiredMediaFile;
pub use rows::{MediaRows, RowsError, RowsInput, SpreadsheetRow, is_spreadsheet, read_spreadsheet_rows};
pub use versions::{RevisionOptions, VersionOptions, VersionOrigin, VersionWriteOptions, VersionedItem};

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sqlx::Row;

use crate::db::Database;
use crate::storage::{normalize_path, DiskLookup, PutOptions, Reader, Storage, StorageError, Visibility};

const MAX_RECONSTRUCTED_IMAGE_BYTES: u64 = 32 * 1024 * 1024;

/// Indicates that a MIME type is part of the canonical image upload contract.
pub fn is_reconstructible_image(mime_type: &str) -> bool {
	matches!(mime_type, "image/jpeg" | "image/png" | "image/gif" | "image/webp" | "image/avif")
}

/// Safe managed-media failures; caller authorization remains app-owned.
#[derive(Debug)]
pub enum MediaError {
	Invalid,
	Missing,
	Scope,
	/// A file or folder is already using an incompatible browser path.
	PathConflict,
	/// Separate legacy catalogs claim the same path and need an explicit resolution.
	LegacyPathConflict,
	Storage(StorageError),
	Database(sqlx::Error),
	Image,
	Busy,
	Timeout,
}
impl std::fmt::Display for MediaError {
	/// Formats a safe category without bytes, object keys, or SQL details.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::Invalid => "invalid media input",
			Self::Missing => "media is missing",
			Self::Scope => "media belongs to a different library",
			Self::PathConflict => "media path conflicts with the library tree",
			Self::LegacyPathConflict => "existing versioned media path conflicts with the library tree",
			Self::Storage(_) => "media storage failed",
			Self::Database(_) => "media database operation failed",
			Self::Image => "image cannot be safely processed",
			Self::Busy => "image processing admission is full",
			Self::Timeout => "image processing timed out",
		})
	}
}
impl std::error::Error for MediaError {
	/// Retains private storage/SQL causes for trusted application diagnostics without changing public error text.
	fn source(&self)->Option<&(dyn std::error::Error+'static)> {match self{Self::Database(error)=>Some(error),Self::Storage(error)=>Some(error),_=>None}}
}
impl From<sqlx::Error> for MediaError {
	/// Preserves SQL details only for explicit trusted inspection.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}
impl From<StorageError> for MediaError {
	/// Wraps storage failures without exposing local paths.
	fn from(error: StorageError) -> Self {
		Self::Storage(error)
	}
}

/// Durable library identity resolved only after the application authorizes its scope.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MediaLibrary {
	pub id: String,
	pub scope_type: String,
	pub scope_id: String,
	pub key: String,
	pub name: String,
	pub default_disk: String,
	pub path_prefix: String,
	pub meta: Json,
}
/// Managed immutable file identity; browser placement is deliberately separate.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MediaFile {
	pub id: String,
	pub library_id: String,
	pub disk: String,
	pub path: String,
	pub name: String,
	pub mime_type: String,
	pub size: u64,
	/// Access requested of the disk when this immutable object was written.
	#[serde(default)]
	pub visibility: Visibility,
	/// Legacy application publication state, independent of file permissions.
	pub public: bool,
	pub meta: Json,
}

/// Selects the disk and storage access for a new managed object.
#[derive(Clone, Copy, Debug, Default)]
pub struct StoreFileOptions<'a> {
	/// The library's default disk is used when no disk is selected.
	pub disk: Option<&'a str>,
	/// Newly written files are private unless the application requests public access.
	pub visibility: Visibility,
}
/// A library-scoped root, folder, or file placement.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MediaItem {
	pub id: String,
	pub library_id: String,
	pub file_id: Option<String>,
	#[serde(default)]
	pub root_id: Option<String>,
	#[serde(default)]
	pub parent_id: Option<String>,
	pub path: String,
	pub name: String,
	pub kind: String,
	#[serde(default)]
	pub meta: Json,
}

/// Application media manager over a shared database and registered disks.
pub struct Media {
	database: Database,
	storage: Arc<dyn DiskLookup>,
	processor: Option<Arc<dyn ImageProcessor>>,
	image_options: ImageVariantOptions,
	image_slots: Arc<tokio::sync::Semaphore>,
	pending: Arc<tokio::sync::Semaphore>,
	variants: Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>,
	retirement_owner:Arc<()>,
}
impl Media {
	/// Shares application services; no schema creation or provider request occurs here.
	pub fn new(database: Database, storage: Arc<Storage>) -> Self {
		Self::with_disk_lookup(database, storage)
	}

	/// Shares a disk resolver that may open configured providers on demand.
	pub fn with_disk_lookup(database: Database, storage: Arc<dyn DiskLookup>) -> Self {
		Self {
			database,
			storage,
			#[cfg(feature = "image-processing")]
			processor: Some(Arc::new(RustImageProcessor)),
			#[cfg(not(feature = "image-processing"))]
			processor: None,
			image_options: ImageVariantOptions::default(),
			image_slots: Arc::new(tokio::sync::Semaphore::new(2)),
			pending: Arc::new(tokio::sync::Semaphore::new(34)),
			variants: Mutex::new(BTreeMap::new()),
			retirement_owner:Arc::new(()),
		}
	}
	/// Replaces only the bounded image engine while retaining ownership and cache policy.
	pub fn image_processor(mut self, processor: Arc<dyn ImageProcessor>) -> Self {
		self.processor = Some(processor);
		self
	}
	/// Installs explicit service tables; hosts call this only through reviewed setup/migrations.
	pub async fn install(database: &Database) -> Result<(), MediaError> {
		for sql in [
			"CREATE TABLE IF NOT EXISTS db3_media_libraries(id CHAR(26) PRIMARY KEY,scope_type VARCHAR(191) NOT NULL,scope_id VARCHAR(191) NOT NULL,library_key VARCHAR(64) NOT NULL,name VARCHAR(255) NOT NULL,default_disk VARCHAR(64) NOT NULL,path_prefix VARCHAR(512) NOT NULL,meta LONGTEXT NOT NULL,UNIQUE KEY scope_key(scope_type,scope_id,library_key)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_media_files(id CHAR(26) PRIMARY KEY,library_id CHAR(26) NOT NULL,disk VARCHAR(64) NOT NULL,path VARCHAR(768) NOT NULL,name VARCHAR(255) NOT NULL,mime_type VARCHAR(191) NOT NULL,size BIGINT UNSIGNED NOT NULL,public BOOLEAN NOT NULL DEFAULT FALSE,meta LONGTEXT NOT NULL,status VARCHAR(16) NOT NULL DEFAULT 'ready',INDEX(library_id),FOREIGN KEY(library_id) REFERENCES db3_media_libraries(id)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"ALTER TABLE db3_media_files ADD COLUMN IF NOT EXISTS visibility VARCHAR(7) NOT NULL DEFAULT 'private'",
			"CREATE TABLE IF NOT EXISTS db3_media_provider_files(file_id CHAR(26) NOT NULL,account CHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,provider_file_id VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,PRIMARY KEY(file_id,account),FOREIGN KEY(file_id) REFERENCES db3_media_files(id) ON DELETE CASCADE) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			document_images::SCHEMA,
			tree::SCHEMA,
			versions::ITEMS_SCHEMA,
			versions::VERSIONS_SCHEMA,
			versions::RECEIPTS_SCHEMA,
		] {
			sqlx::query(sql).execute(database.executor()).await?;
		}
		tree::upgrade(database).await?;
		version_tree::upgrade(database).await
	}
	/// Finds or creates a unique library per authorized scope and key, including races.
	pub async fn library_for(
		&self,
		scope_type: &str,
		scope_id: &str,
		key: &str,
		name: &str,
	) -> Result<MediaLibrary, MediaError> {
		let scope_type = scope_type.trim();
		let scope_id = scope_id.trim();
		let key = key.trim();
		if scope_type.is_empty()
			|| scope_id.trim().is_empty()
			|| key.trim().is_empty()
			|| scope_type.len() > 191
			|| scope_id.len() > 191
			|| key.len() > 64
			|| name.len() > 255
		{
			return Err(MediaError::Invalid);
		}
		let id = ulid::Ulid::new().to_string();
		let prefix = format!("media/{id}");
		sqlx::query("INSERT INTO db3_media_libraries(id,scope_type,scope_id,library_key,name,default_disk,path_prefix,meta) VALUES(?,?,?,?,?,?,?,'{}') ON DUPLICATE KEY UPDATE id=id").bind(&id).bind(scope_type).bind(scope_id).bind(key).bind(name).bind(self.storage.default_name()).bind(prefix).execute(self.database.executor()).await?;
		self.find_library(scope_type, scope_id, key).await?.ok_or(MediaError::Missing)
	}
	/// Resolves an existing library without inserting metadata during a read operation.
	pub async fn find_library(
		&self,
		scope_type: &str,
		scope_id: &str,
		key: &str,
	) -> Result<Option<MediaLibrary>, MediaError> {
		sqlx::query(
			"SELECT * FROM db3_media_libraries WHERE scope_type=? AND scope_id=? AND library_key=?",
		)
		.bind(scope_type)
		.bind(scope_id)
		.bind(key)
		.fetch_optional(self.database.executor())
		.await?
		.map(library_row)
		.transpose()
	}
	/// Loads a durable library for a previously authorized scope identity.
	pub async fn library(&self, id: &str) -> Result<MediaLibrary, MediaError> {
		let row = sqlx::query("SELECT * FROM db3_media_libraries WHERE id=?")
			.bind(id)
			.fetch_optional(self.database.executor())
			.await?
			.ok_or(MediaError::Missing)?;
		library_row(row)
	}
	/// Streams an immutable file into the library and cleans bytes if metadata persistence fails.
	pub async fn store_file(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		max_bytes: u64,
	) -> Result<MediaFile, MediaError> {
		self.store_file_with(library, name, mime_type, reader, max_bytes, StoreFileOptions::default()).await
	}

	/// Creates a private managed file on an explicit configured disk.
	/// Read and deletion always resolve the recorded disk for that file.
	pub async fn store_file_on_disk(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		max_bytes: u64,
		disk: &str,
	) -> Result<MediaFile, MediaError> {
		self.store_file_with(library, name, mime_type, reader, max_bytes, StoreFileOptions {
			disk: Some(disk),
			..Default::default()
		}).await
	}

	/// Records the selected disk and visibility before consuming bytes and publishing a ready file.
	pub async fn store_file_with(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		max_bytes: u64,
		options: StoreFileOptions<'_>,
	) -> Result<MediaFile, MediaError> {
		let file = self.write_pending_file(library, name, mime_type, reader, max_bytes, options).await?;
		// Uncertain acknowledgements retain the ledger and source bytes for inspection.
		sqlx::query("UPDATE db3_media_files SET size=?,status='ready' WHERE id=? AND status='pending'")
			.bind(file.size)
			.bind(&file.id)
			.execute(self.database.executor())
			.await?;
		Ok(file)
	}

	/// Stages bytes under a persisted identity so publication can use a short SQL transaction.
	async fn write_pending_file(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		max_bytes: u64,
		options: StoreFileOptions<'_>,
	) -> Result<MediaFile, MediaError> {
		validate_name(name)?;
		if mime_type.is_empty() || mime_type.len() > 191 || max_bytes == 0 {
			return Err(MediaError::Invalid);
		}
		let library = self.library(&library.id).await?;
		let id = ulid::Ulid::new().to_string();
		let path = normalize_path(&format!("{}/{id}/{name}", library.path_prefix), false)?;
		let disk_name = options.disk.unwrap_or(&library.default_disk);
		let disk = self.storage.open_disk(disk_name).await?;
		let visibility = match options.visibility {
			Visibility::Private => "private",
			Visibility::Public => "public",
		};
		// A pending ledger row makes cancellation/process-loss bytes discoverable.
		sqlx::query("INSERT INTO db3_media_files(id,library_id,disk,path,name,mime_type,size,public,meta,status,visibility) VALUES(?,?,?,?,?,?,0,FALSE,'{}','pending',?)")
			.bind(&id).bind(&library.id).bind(disk_name).bind(&path).bind(name).bind(mime_type).bind(visibility)
			.execute(self.database.executor()).await?;
		let size = match disk
			.write_stream(
				&path,
				reader,
				max_bytes,
				PutOptions {
					visibility: options.visibility,
					mime_type: Some(mime_type.into()),
				},
			)
			.await
		{
			Ok(size) => size,
			Err(error) => {
				// Keep the pending ledger when cleanup fails, so repair remains reviewable.
				disk.delete(&path).await?;
				sqlx::query("DELETE FROM db3_media_files WHERE id=? AND status='pending'")
					.bind(&id)
					.execute(self.database.executor())
					.await?;
				return Err(error.into());
			}
		};
		Ok(MediaFile {
			id,
			library_id: library.id,
			disk: disk_name.to_owned(),
			path,
			name: name.into(),
			mime_type: mime_type.into(),
			size,
			visibility: options.visibility,
			public: false,
			meta: Json::Object(Default::default()),
		})
	}
	/// Fully reconstructs an allowlisted image before any managed file or browser row exists.
	pub async fn store_reconstructed_image(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
	) -> Result<MediaFile, MediaError> {
		self.store_reconstructed_image_in(library, name, mime_type, reader, None).await
	}

	/// Reconstructs an image and stores its canonical bytes on an explicit managed disk.
	pub async fn store_reconstructed_image_on_disk(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		disk: &str,
	) -> Result<MediaFile, MediaError> {
		self.store_reconstructed_image_in(library, name, mime_type, reader, Some(disk)).await
	}

	/// Shares admission and durable publication for the default and selected disk entry points.
	async fn store_reconstructed_image_in(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		disk: Option<&str>,
	) -> Result<MediaFile, MediaError> {
		validate_name(name)?;
		let bytes = self.reconstruct_image(mime_type, reader, MAX_RECONSTRUCTED_IMAGE_BYTES).await?;
		let size = bytes.len() as u64;
		self.store_file_with(
			library,
			name,
			mime_type,
			Box::pin(std::io::Cursor::new(bytes)),
			size,
			StoreFileOptions { disk, ..Default::default() },
		)
		.await
	}

	/// Reuses bounded image reconstruction for both standalone and visible media writes.
	async fn reconstruct_image(
		&self,
		mime_type: &str,
		reader: Reader,
		max_bytes: u64,
	) -> Result<Vec<u8>, MediaError> {
		if !is_reconstructible_image(mime_type) {
			return Err(MediaError::Image);
		}
		let processor = self.processor.clone().ok_or(MediaError::Image)?;
		let _pending = Arc::clone(&self.pending)
			.try_acquire_owned()
			.map_err(|_| MediaError::Busy)?;
		let slot = Arc::clone(&self.image_slots)
			.acquire_owned()
			.await
			.map_err(|_| MediaError::Busy)?;
		let source = crate::storage::read_bounded(reader, max_bytes.min(MAX_RECONSTRUCTED_IMAGE_BYTES)).await?;
		let mime = mime_type.to_owned();
		let task = tokio::task::spawn_blocking(move || {
			let _slot = slot;
			processor.reconstruct(source, &mime)
		});
		let bytes = tokio::time::timeout(std::time::Duration::from_secs(20), task)
			.await
			.map_err(|_| MediaError::Timeout)?
			.map_err(|_| MediaError::Image)??;
		let size = bytes.len() as u64;
		if size == 0 || size > MAX_RECONSTRUCTED_IMAGE_BYTES {
			return Err(MediaError::Image);
		}
		Ok(bytes)
	}

	/// Resolves a file only inside the authorized library, preventing cross-scope identifier reads.
	pub async fn file(&self, library: &MediaLibrary, id: &str) -> Result<MediaFile, MediaError> {
		let row = sqlx::query(
			"SELECT * FROM db3_media_files WHERE id=? AND library_id=? AND status='ready'",
		)
		.bind(id)
		.bind(&library.id)
		.fetch_optional(self.database.executor())
		.await?
		.ok_or(MediaError::Missing)?;
		file_row(row)
	}
	/// Opens a scoped streaming download without implicitly generating a public URL.
	pub async fn read_file(&self, library: &MediaLibrary, id: &str) -> Result<Reader, MediaError> {
		let file = self.file(library, id).await?;
		Ok(self
			.storage
			.open_disk(&file.disk)
			.await?
			.read_stored(&file.path)
			.await?)
	}
	/// Deletes all owned cached variants and bytes before cascading metadata placements.
	pub async fn delete_file(&self, library: &MediaLibrary, id: &str) -> Result<(), MediaError> {
		// A direct delete with a missing disk must release the transaction without hiding the file.
		let transaction = self.database.begin().await.map_err(transaction::scoped)?;
		let claim = self.retire_file_in_scope(&transaction.scope(), library, id)
			.await?
			.ok_or(MediaError::Missing)?;
		if let Err(error) = self.storage.validate_disk(&claim.file.disk) {
			transaction.rollback().await.map_err(transaction::scoped)?;
			return Err(error.into());
		}
		transaction.commit().await.map_err(transaction::scoped)?;
		self.delete_retired_file(&claim).await
	}
	/// Lists only recoverable unfinished uploads for an authorized library.
	pub async fn pending_uploads(
		&self,
		library: &MediaLibrary,
	) -> Result<Vec<MediaFile>, MediaError> {
		sqlx::query("SELECT * FROM db3_media_files WHERE library_id=? AND status='pending'")
			.bind(&library.id)
			.fetch_all(self.database.executor())
			.await?
			.into_iter()
			.map(file_row)
			.collect()
	}

	/// Discards one inspected pending upload after the host has stopped upload admission.
	///
	/// The host must quiesce uploads first. Repair never guesses that an active upload
	/// is abandoned from elapsed time alone, and never removes an already-ready file.
	pub async fn discard_pending(
		&self,
		library: &MediaLibrary,
		id: &str,
	) -> Result<(), MediaError> {
		let row = sqlx::query(
			"SELECT * FROM db3_media_files WHERE id=? AND library_id=? AND status='pending'",
		)
		.bind(id)
		.bind(&library.id)
		.fetch_optional(self.database.executor())
		.await?
		.ok_or(MediaError::Missing)?;
		let file = file_row(row)?;
		self.storage.open_disk(&file.disk).await?.delete_stored(&file.path).await?;
		sqlx::query("DELETE FROM db3_media_files WHERE id=? AND library_id=? AND status='pending'")
			.bind(id)
			.bind(&library.id)
			.execute(self.database.executor())
			.await?;
		Ok(())
	}

}

/// Restricts browser display names so they cannot become a second path language.
fn validate_name(name: &str) -> Result<(), MediaError> {
	if name.trim().is_empty()
		|| name.chars().take(256).count() > 255
		|| name.contains(['/', '\\', '\0'])
		|| matches!(name, "." | "..")
	{
		Err(MediaError::Invalid)
	} else {
		Ok(())
	}
}
/// Decodes one durable library while rejecting corrupt JSON metadata.
fn library_row(row: sqlx::mysql::MySqlRow) -> Result<MediaLibrary, MediaError> {
	Ok(MediaLibrary {
		id: row.try_get("id")?,
		scope_type: row.try_get("scope_type")?,
		scope_id: row.try_get("scope_id")?,
		key: row.try_get("library_key")?,
		name: row.try_get("name")?,
		default_disk: row.try_get("default_disk")?,
		path_prefix: row.try_get("path_prefix")?,
		meta: serde_json::from_str(row.try_get::<&str, _>("meta")?)
			.map_err(|_| MediaError::Invalid)?,
	})
}
/// Decodes an immutable managed-file row without opening provider storage.
fn file_row(row: sqlx::mysql::MySqlRow) -> Result<MediaFile, MediaError> {
	Ok(MediaFile {
		id: row.try_get("id")?,
		library_id: row.try_get("library_id")?,
		disk: row.try_get("disk")?,
		path: row.try_get("path")?,
		name: row.try_get("name")?,
		mime_type: row.try_get("mime_type")?,
		size: row.try_get("size")?,
		visibility: match row.try_get::<&str, _>("visibility")? {
			"private" => Visibility::Private,
			"public" => Visibility::Public,
			_ => return Err(MediaError::Invalid),
		},
		public: row.try_get("public")?,
		meta: serde_json::from_str(row.try_get::<&str, _>("meta")?)
			.map_err(|_| MediaError::Invalid)?,
	})
}
/// Decodes one browser placement independently from its file's storage data.
fn item_row(row: sqlx::mysql::MySqlRow) -> Result<MediaItem, MediaError> {
	let kind: String = row.try_get("kind")?;
	let mut name: String = row.try_get("name")?;
	if kind == "root" && name.is_empty() {
		name = "Root".into();
	}
	let meta = row
		.try_get::<Option<&str>, _>("meta_json")?
		.unwrap_or("null");
	Ok(MediaItem {
		id: row.try_get("id")?,
		library_id: row.try_get("library_id")?,
		file_id: row.try_get("file_id")?,
		root_id: row.try_get("root_id")?,
		parent_id: row.try_get("parent_id")?,
		path: row.try_get("path")?,
		name,
		kind,
		meta: serde_json::from_str(meta).map_err(|_| MediaError::Invalid)?,
	})
}

#[cfg(all(test, feature = "image-processing"))]
mod tests;
