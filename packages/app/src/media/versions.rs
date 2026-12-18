//! Stable file paths and immutable revisions over the managed media service.

use super::transaction::scoped;
use super::*;
use crate::db::TransactionScope;
use sha2::{Digest, Sha256};
use sqlx::{
	MySql,
	mysql::{MySqlArguments, MySqlRow},
	query::Query,
};

pub(super) const ITEMS_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS db3_media_versioned_items (
	id CHAR(26) PRIMARY KEY,
	library_id CHAR(26) NOT NULL,
	path VARBINARY(8192) NULL,
	head CHAR(26) NOT NULL,
	changed_at BIGINT NOT NULL,
	UNIQUE KEY library_path(library_id,path),
	KEY library_scope(library_id),
	FOREIGN KEY(library_id) REFERENCES db3_media_libraries(id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

pub(super) const VERSIONS_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS db3_media_item_versions (
	item_id CHAR(26) NOT NULL,
	file_id CHAR(26) NOT NULL,
	PRIMARY KEY(item_id,file_id),
	UNIQUE KEY(file_id),
	FOREIGN KEY(item_id) REFERENCES db3_media_versioned_items(id) ON DELETE CASCADE,
	FOREIGN KEY(file_id) REFERENCES db3_media_files(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

pub(super) const RECEIPTS_SCHEMA: &str = "ALTER TABLE db3_media_item_versions
	ADD COLUMN IF NOT EXISTS writer_call BINARY(32) NULL,
	ADD COLUMN IF NOT EXISTS writer_created BOOLEAN NOT NULL DEFAULT FALSE,
	ADD COLUMN IF NOT EXISTS writer_path VARBINARY(8192) NULL,
	ADD COLUMN IF NOT EXISTS source_label VARCHAR(120) NULL,
	ADD UNIQUE INDEX IF NOT EXISTS db3_media_version_writer(writer_call)";

/// A stable item identity and path paired with an immutable selected revision.
#[derive(Clone, Debug)]
pub struct VersionedItem {
	pub id: String,
	pub path: String,
	pub file: MediaFile,
	/// App-owned source label of the selected revision.
	pub source: Option<String>,
	/// UTC milliseconds when the head of the item last changed.
	pub changed_at: i64,
	/// True when the exact operation already published this revision.
	pub recovered: bool,
	was_created: bool,
}

/// Trusted conversation and root run that produced the exact immutable file revision.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VersionOrigin {
	pub conversation: String,
	pub run: String,
	/// Opaque call ID in the root run. It stays private to the write receipt.
	#[serde(skip)]
	pub call_id: Option<String>,
}

/// Selects a configured disk and optional trusted agent attribution for a version.
#[derive(Default)]
pub struct VersionOptions<'a> {
	pub disk: Option<&'a str>,
	pub origin: Option<&'a VersionOrigin>,
}

/// Selects storage access and optional trusted writer attribution for a path-addressed revision.
#[derive(Default)]
pub struct VersionWriteOptions<'a> {
	pub file: super::StoreFileOptions<'a>,
	pub origin: Option<&'a VersionOrigin>,
}

/// Optional file attributes for an edit addressed by stable item ID.
#[derive(Default)]
pub struct RevisionOptions<'a> {
	/// Configured write disk. The library chooses the default.
	pub disk: Option<&'a str>,
	/// Managed filename. The current revision supplies the default.
	pub name: Option<&'a str>,
	/// Declared MIME type. The current revision supplies the default.
	pub mime_type: Option<&'a str>,
	/// App-owned label. The current revision supplies the default.
	pub source: Option<&'a str>,
	/// Optional app-owned metadata for the new revision.
	pub meta: Json,
}

/// Identifies an existing item or the path allocation requested for a staged revision.
#[derive(Clone, Copy)]
pub(super) enum VersionDestination<'a> {
	Item(&'a str),
	Path(&'a str),
	Upload(&'a str),
}

pub(super) const VERSIONED_FILES: &str =
	"SELECT i.id AS item_id,i.path AS item_path,i.changed_at,v.writer_created,v.writer_path,v.source_label,f.*
	FROM db3_media_versioned_items i
	JOIN db3_media_item_versions v ON v.item_id=i.id
	JOIN db3_media_files f ON f.id=v.file_id AND f.library_id=i.library_id AND f.status='ready'
	WHERE i.library_id=? AND i.path IS NOT NULL";

const BROWSER_FILES: &str = "SELECT i.id AS item_id,CAST(i.path AS BINARY) AS item_path,i.changed_at,COALESCE(v.writer_created,0) AS writer_created,v.source_label,f.*
	FROM db3_media_items i
	JOIN db3_media_files f ON f.id=i.file_id AND f.library_id=i.library_id AND f.status='ready'
	LEFT JOIN db3_media_item_versions v ON v.item_id=i.id AND v.file_id=f.id
	WHERE i.library_id=? AND i.kind='file'";

pub(super) const BROWSER_HISTORY: &str =
	"SELECT i.id AS item_id,CAST(i.path AS BINARY) AS item_path,i.changed_at,v.writer_created,v.source_label,f.*
	FROM db3_media_items i
	JOIN db3_media_item_versions v ON v.item_id=i.id
	JOIN db3_media_files f ON f.id=v.file_id AND f.library_id=i.library_id AND f.status='ready'
	WHERE i.library_id=? AND i.kind='file'";

impl Media {
	/// Edits an existing browser item by ID, inheriting its filename, MIME type and source label by default.
	///
	/// A retirement during the upload refuses the edit even if another item now owns the path.
	pub async fn store_version(
		&self,
		library: &MediaLibrary,
		id: &str,
		input: Reader,
		max_bytes: u64,
		options: RevisionOptions<'_>,
	) -> Result<VersionedItem, MediaError> {
		ulid::Ulid::from_string(id).map_err(|_| MediaError::Invalid)?;
		tree::validate_meta(&options.meta)?;
		let current = self.find_item_version(library, id, None).await?;
		let name = match options.name {
			Some(name) => tree::placement_name(name, &current.file.name)?,
			None => current.file.name,
		};
		let mime_type = options.mime_type.unwrap_or(&current.file.mime_type);
		let source = options.source.map(str::to_owned).or(current.source);
		if source
			.as_ref()
			.is_some_and(|label| label.encode_utf16().count() > 120)
		{
			return Err(MediaError::Invalid);
		}
		let mut file = self
			.write_pending_file(library, &name, mime_type, input, max_bytes, super::StoreFileOptions {
				disk: options.disk,
				..Default::default()
			})
			.await?;
		file.meta = options.meta;
		let (item, _) = self
			.publish_version_draft(library, VersionDestination::Item(id), file, None, source)
			.await?;
		Ok(item)
	}

	/// Streams private bytes on the chosen or library default disk, then publishes one revision.
	///
	/// Use a stable `CallID` in `VersionOrigin` to associate retries with the same revision.
	pub async fn store_item_version(
		&self,
		library: &MediaLibrary,
		path: &str,
		mime_type: &str,
		input: Reader,
		max_bytes: u64,
		disk: Option<&str>,
	) -> Result<(VersionedItem, bool), MediaError> {
		self.store_item_version_with(
			library,
			path,
			mime_type,
			input,
			max_bytes,
			VersionOptions { disk, origin: None },
		)
		.await
	}

	/// Publishes the version and writer metadata together after streaming completes.
	pub async fn store_item_version_with(
		&self,
		library: &MediaLibrary,
		path: &str,
		mime_type: &str,
		input: Reader,
		max_bytes: u64,
		options: VersionOptions<'_>,
	) -> Result<(VersionedItem, bool), MediaError> {
		self.store_item_version_with_options(library, path, mime_type, input, max_bytes, VersionWriteOptions {
			file: super::StoreFileOptions { disk: options.disk, ..Default::default() },
			origin: options.origin,
		}).await
	}

	/// Publishes immutable bytes with the requested disk access and the optional writer receipt.
	pub async fn store_item_version_with_options(
		&self,
		library: &MediaLibrary,
		path: &str,
		mime_type: &str,
		input: Reader,
		max_bytes: u64,
		options: VersionWriteOptions<'_>,
	) -> Result<(VersionedItem, bool), MediaError> {
		let destination = version_target(path)?;
		let (_, name) = destination.rsplit_once('/').ok_or(MediaError::Invalid)?;
		if options.origin.is_some_and(|origin| {
			ulid::Ulid::from_string(&origin.conversation).is_err()
				|| ulid::Ulid::from_string(&origin.run).is_err()
		}) {
			return Err(MediaError::Invalid);
		}
		let key = options
			.origin
			.filter(|origin| origin.call_id.is_some())
			.map(|origin| writer_key(library, origin))
			.transpose()?;
		if let Some(key) = &key {
			if let Some(item) = self.read_writer_version(library, key, path).await? {
				let created = item.was_created;
				return Ok((item, created));
			}
		}
		let mut file = self
			.write_pending_file(library, name, mime_type, input, max_bytes, options.file)
			.await?;
		if let Some(origin) = options.origin {
			file.meta = serde_json::to_value(origin).map_err(|_| MediaError::Invalid)?;
		}
		let source = options.origin.map(|_| String::from("agent"));
		self.publish_version_draft(
			library,
			VersionDestination::Path(&destination),
			file,
			key.as_ref(),
			source,
		)
		.await
	}

	/// Commits a revision or discards its staged file after a confirmed rollback.
	pub(super) async fn publish_version_draft(
		&self,
		library: &MediaLibrary,
		destination: VersionDestination<'_>,
		file: MediaFile,
		key: Option<&[u8; 32]>,
		source: Option<String>,
	) -> Result<(VersionedItem, bool), MediaError> {
		let staged = file.id.clone();
		// Keep retirement and path reuse outside the commit that publishes readiness, version and head.
		let transaction = match self.database.begin().await {
			Ok(transaction) => transaction,
			Err(error) => {
				self.discard_pending(library, &staged).await?;
				return Err(scoped(error));
			}
		};
		let result = write_version(
			&transaction.scope(),
			library,
			destination,
			file,
			key,
			source,
		)
		.await;
		match &result {
			Ok((item, _)) if !item.recovered => transaction.commit().await.map_err(scoped)?,
			_ => {
				transaction.rollback().await.map_err(scoped)?;
				self.discard_pending(library, &staged).await?;
			}
		}
		result
	}

	/// Recovers a committed version from the authorized library without reading its disk.
	pub async fn recover_item_version(
		&self,
		library: &MediaLibrary,
		origin: &VersionOrigin,
		path: &str,
	) -> Result<Option<(VersionedItem, bool)>, MediaError> {
		let key = writer_key(library, origin)?;
		version_target(path)?;
		Ok(self.read_writer_version(library, &key, path).await?.map(|item| {
			let created = item.was_created;
			(item, created)
		}))
	}

	/// Recovers either a recorded agent write or a managed upload from its scoped receipt.
	pub(super) async fn read_writer_version(
		&self,
		library: &MediaLibrary,
		key: &[u8; 32],
		path: &str,
	) -> Result<Option<VersionedItem>, MediaError> {
		let query = format!("{VERSIONED_FILES} AND v.writer_call=?");
		let row = writer_query(&query, library, key)
			.fetch_optional(self.database.executor())
			.await?;
		writer_receipt(row, path)
	}

	/// Resolves the current or pinned revision by item ID or canonical path inside the library.
	pub async fn find_item_version(
		&self,
		library: &MediaLibrary,
		item_or_path: &str,
		version: Option<&str>,
	) -> Result<VersionedItem, MediaError> {
		self.prepare_browser_tree(library).await?;
		let selector = if item_or_path.starts_with('/') {
			"i.path"
		} else {
			"i.id"
		};
		let query = format!("{BROWSER_FILES} AND {selector}=? AND f.id=COALESCE(?,i.file_id)");
		if let Some(row) = sqlx::query(&query)
			.bind(&library.id)
			.bind(item_or_path)
			.bind(version)
			.fetch_optional(self.database.executor())
			.await?
		{
			return versioned_row(row);
		}
		let version = version.ok_or(MediaError::Missing)?;
		let query = format!("{BROWSER_HISTORY} AND {selector}=? AND f.id=?");
		let row = sqlx::query(&query)
			.bind(&library.id)
			.bind(item_or_path)
			.bind(version)
			.fetch_optional(self.database.executor())
			.await?
			.ok_or(MediaError::Missing)?;
		versioned_row(row)
	}

	/// Lists at most 200 current items, most recently changed first.
	pub async fn list_versioned_items(
		&self,
		library: &MediaLibrary,
		limit: u32,
	) -> Result<Vec<VersionedItem>, MediaError> {
		if !(1..=200).contains(&limit) {
			return Err(MediaError::Invalid);
		}
		self.prepare_browser_tree(library).await?;
		let query = format!("{BROWSER_FILES} ORDER BY i.changed_at DESC,i.id DESC LIMIT ?");
		sqlx::query(&query)
			.bind(&library.id)
			.bind(limit)
			.fetch_all(self.database.executor())
			.await?
			.into_iter()
			.map(versioned_row)
			.collect()
	}

	/// Hides all revisions in a committed transaction before removing bytes.
	///
	/// Retry with the same item ID after a disk failure. A subsequent write at the
	/// released path creates a different item and is unaffected by the retry.
	pub async fn delete_versioned_item(
		&self,
		library: &MediaLibrary,
		id: &str,
	) -> Result<(), MediaError> {
		self.retire_versioned_item(library, id).await?;
		while let Some(file_id) = sqlx::query_scalar::<_, String>(
			"SELECT file_id FROM db3_media_item_versions WHERE item_id=? LIMIT 1",
		)
		.bind(id)
		.fetch_optional(self.database.executor())
		.await?
		{
			match self.delete_file(library, &file_id).await {
				Ok(()) | Err(MediaError::Missing) => (),
				Err(error) => return Err(error),
			}
		}
		sqlx::query(
			"DELETE FROM db3_media_versioned_items WHERE id=? AND library_id=? AND path IS NULL",
		)
		.bind(id)
		.bind(&library.id)
		.execute(self.database.executor())
		.await?;
		Ok(())
	}

	/// Releases the active path and retires its immutable revisions without a storage call.
	async fn retire_versioned_item(
		&self,
		library: &MediaLibrary,
		id: &str,
	) -> Result<(), MediaError> {
		let transaction = self.database.begin().await.map_err(scoped)?;
		let scope = transaction.scope();
		tree::lock_library(&scope, library).await?;
		let existing = scope
			.fetch_optional(
				sqlx::query(
					"SELECT id FROM db3_media_versioned_items WHERE id=? AND library_id=? FOR UPDATE",
				)
				.bind(id)
				.bind(&library.id),
			)
			.await
			.map_err(scoped)?;
		if existing.is_none() {
			let row = scope
				.fetch_optional(
					sqlx::query(
						"SELECT * FROM db3_media_items WHERE id=? AND library_id=? AND kind='file'",
					)
					.bind(id)
					.bind(&library.id),
				)
				.await
				.map_err(scoped)?
				.ok_or(MediaError::Missing)?;
			let item = item_row(row)?;
			let file = item.file_id.as_deref().ok_or(MediaError::Missing)?;
			record_head(
				&scope,
				library,
				&item,
				file,
				chrono::Utc::now().timestamp_millis(),
			)
			.await?;
		}
		scope.execute(sqlx::query("UPDATE db3_media_files f JOIN db3_media_item_versions v ON v.file_id=f.id
			SET f.status='deleting', f.public=FALSE WHERE v.item_id=? AND f.library_id=? AND f.status='ready'")
			.bind(id).bind(&library.id)).await.map_err(scoped)?;
		scope
			.execute(
				sqlx::query(
					"UPDATE db3_media_versioned_items SET path=NULL WHERE id=? AND library_id=?",
				)
				.bind(id)
				.bind(&library.id),
			)
			.await
			.map_err(scoped)?;
		version_tree::remove_placement(&scope, library, id).await?;
		transaction.commit().await.map_err(scoped)?;
		Ok(())
	}
}

/// Associates a staged object with the selected browser item on its publication connection.
async fn write_version(
	scope: &TransactionScope,
	library: &MediaLibrary,
	destination: VersionDestination<'_>,
	file: MediaFile,
	key: Option<&[u8; 32]>,
	source: Option<String>,
) -> Result<(VersionedItem, bool), MediaError> {
	tree::lock_library(scope, library).await?;
	if let (VersionDestination::Path(path) | VersionDestination::Upload(path), Some(key)) = (destination, key) {
		let query = format!("{VERSIONED_FILES} AND v.writer_call=?");
		let row = scope
			.fetch_optional(writer_query(&query, library, key))
			.await
			.map_err(scoped)?;
		if let Some(item) = writer_receipt(row, path)? {
			let created = item.was_created;
			return Ok((item, created));
		}
	}
	let (item, created) = select_version_placement(scope, library, destination).await?;
	if item.kind != "file" {
		return Err(MediaError::PathConflict);
	}
	let changed_at = chrono::Utc::now().timestamp_millis();
	record_head(scope, library, &item, &file.id, changed_at).await?;
	let ready = scope.execute(sqlx::query("UPDATE db3_media_files SET size=?,status='ready',meta=? WHERE id=? AND library_id=? AND status='pending'")
		.bind(file.size).bind(file.meta.to_string()).bind(&file.id).bind(&library.id)).await.map_err(scoped)?;
	if ready.rows_affected() != 1 {
		return Err(MediaError::Missing);
	}
	let written_path = match destination {
		VersionDestination::Path(path) => path,
		VersionDestination::Upload(path) if key.is_some() => path,
		_ => &item.path,
	};
	scope.execute(sqlx::query("INSERT INTO db3_media_item_versions(item_id,file_id,writer_call,writer_created,writer_path,source_label)
		VALUES(?,?,?,?,?,?)")
		.bind(&item.id).bind(&file.id).bind(key.map(|value| value.as_slice())).bind(created)
		.bind(written_path.as_bytes()).bind(&source)).await.map_err(scoped)?;
	version_tree::set_head(scope, library, &item.id, Some(&file.id), changed_at).await?;
	Ok((
		VersionedItem {
			id: item.id,
			path: item.path,
			file,
			source,
			changed_at,
			recovered: false,
			was_created: created,
		},
		created,
	))
}

/// Resolves an ID edit only while its item has a live head, or allocates a path for a new write.
async fn select_version_placement(
	scope: &TransactionScope,
	library: &MediaLibrary,
	destination: VersionDestination<'_>,
) -> Result<(MediaItem, bool), MediaError> {
	let path = match destination {
		VersionDestination::Item(id) => {
			let row = scope
				.fetch_optional(
					sqlx::query(
						"SELECT i.* FROM db3_media_items i
					JOIN db3_media_files f ON f.id=i.file_id AND f.library_id=i.library_id AND f.status='ready'
					WHERE i.library_id=? AND i.id=? AND i.kind='file' FOR UPDATE",
					)
					.bind(&library.id)
					.bind(id),
				)
				.await
				.map_err(scoped)?
				.ok_or(MediaError::Missing)?;
			return Ok((item_row(row)?, false));
		}
		VersionDestination::Path(path) => path.to_owned(),
		VersionDestination::Upload(path) => {
			let (parent, name) = path.rsplit_once('/').ok_or(MediaError::Invalid)?;
			tree::free_placement_name(scope, library, parent, name)
				.await?
				.1
		}
	};
	match tree::lookup_item(scope, library, &path).await? {
		Some(item) => Ok((item, false)),
		None => {
			let id = ulid::Ulid::new().to_string();
			Ok((
				version_tree::create_placement(scope, library, &id, &path, None).await?,
				true,
			))
		}
	}
}

/// Mirrors the committed head for older readers and retains an unowned original file as a revision.
async fn record_head(
	scope: &TransactionScope,
	library: &MediaLibrary,
	item: &MediaItem,
	head: &str,
	changed_at: i64,
) -> Result<(), MediaError> {
	scope
		.execute(
			sqlx::query(
				"INSERT INTO db3_media_versioned_items(id,library_id,path,head,changed_at)
		VALUES(?,?,?,?,?) ON DUPLICATE KEY UPDATE head=VALUES(head),changed_at=VALUES(changed_at)",
			)
			.bind(&item.id)
			.bind(&library.id)
			.bind(item.path.as_bytes())
			.bind(head)
			.bind(changed_at),
		)
		.await
		.map_err(scoped)?;
	if let Some(file) = &item.file_id {
		scope
			.execute(
				sqlx::query(
					"INSERT INTO db3_media_item_versions(item_id,file_id)
			SELECT ?,f.id FROM db3_media_files f
			LEFT JOIN db3_media_item_versions v ON v.file_id=f.id
			WHERE f.id=? AND f.library_id=? AND f.status='ready' AND v.file_id IS NULL",
				)
				.bind(&item.id)
				.bind(file)
				.bind(&library.id),
			)
			.await
			.map_err(scoped)?;
	}
	Ok(())
}

/// Decodes one selected revision with its path and independent item identity.
pub(super) fn versioned_row(row: MySqlRow) -> Result<VersionedItem, MediaError> {
	let id = row.try_get("item_id")?;
	let path = String::from_utf8(row.try_get("item_path")?).map_err(|_| MediaError::Invalid)?;
	let changed_at = row.try_get("changed_at")?;
	let was_created = row.try_get("writer_created")?;
	Ok(VersionedItem {
		id,
		path,
		source: row.try_get("source_label")?,
		file: file_row(row)?,
		changed_at,
		recovered: false,
		was_created,
	})
}

/// Namespaces a provider call by its authorized library and original durable run.
fn writer_key(library: &MediaLibrary, origin: &VersionOrigin) -> Result<[u8; 32], MediaError> {
	let call = origin
		.call_id
		.as_deref()
		.filter(|call| !call.is_empty() && call.len() <= 512)
		.ok_or(MediaError::Invalid)?;
	if ulid::Ulid::from_string(&origin.conversation).is_err()
		|| ulid::Ulid::from_string(&origin.run).is_err()
	{
		return Err(MediaError::Invalid);
	}
	let key = format!(
		"{}\0{}\0{}\0{call}",
		library.id, origin.conversation, origin.run
	);
	Ok(Sha256::digest(key.as_bytes()).into())
}

/// Prepares the same scoped receipt lookup for pooled and transactional reads.
fn writer_query<'a>(
	query: &'a str,
	library: &'a MediaLibrary,
	key: &'a [u8; 32],
) -> Query<'a, MySql, MySqlArguments> {
	sqlx::query(query).bind(&library.id).bind(key.as_slice())
}

/// Validates the receipt against the submitted path, including receipts written before normalization.
fn writer_receipt(row: Option<MySqlRow>, path: &str) -> Result<Option<VersionedItem>, MediaError> {
	let Some(row) = row else {
		return Ok(None);
	};
	let original: Option<Vec<u8>> = row.try_get("writer_path")?;
	let mut item = versioned_row(row)?;
	let matches = match original {
		Some(original) => original == version_target(path)?.as_bytes(),
		None => item.path == path,
	};
	if !matches {
		return Err(MediaError::Scope);
	}
	item.recovered = true;
	Ok(Some(item))
}

/// Normalizes a version path before the service stages bytes or consults a receipt.
pub(super) fn version_target(path: &str) -> Result<String, MediaError> {
	if !path.starts_with('/')
		|| path.ends_with('/')
		|| path.contains('\\')
		|| path.encode_utf16().count() > 2048
	{
		return Err(MediaError::Invalid);
	}
	let (folder, name) = path.rsplit_once('/').ok_or(MediaError::Invalid)?;
	let folder = folder
		.split('/')
		.filter(|segment| *segment != ".")
		.collect::<Vec<_>>()
		.join("/");
	let mut segments = tree::placement_segments(&folder)?;
	segments.push(tree::placement_name(name, "")?);
	Ok(format!("/{}", segments.join("/")))
}
