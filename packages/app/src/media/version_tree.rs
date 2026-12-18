//! Keeps existing revision identities while the browser tree owns visible paths.

use super::{Json, Media, MediaError, MediaItem, MediaLibrary, transaction::scoped, tree};
use crate::db::{Database, TransactionScope};
use sqlx::Row;

const MISMATCHED_PLACEMENTS: &str = "FROM db3_media_versioned_items v
	LEFT JOIN db3_media_items i ON i.id=v.id AND i.library_id=v.library_id
	LEFT JOIN db3_media_files f ON f.id=v.head AND f.library_id=v.library_id
	WHERE v.library_id=? AND (
		(v.path IS NULL AND i.id IS NOT NULL) OR
		(v.path IS NOT NULL AND (i.id IS NULL OR i.kind<>'file' OR BINARY i.path<>v.path OR NOT (i.file_id <=> f.id)))
	)";

/// Widens legacy paths while retaining the library foreign key and existing revision associations.
pub(super) async fn upgrade(database: &Database) -> Result<(), MediaError> {
	let length: u64 = sqlx::query_scalar(
		"SELECT CAST(CHARACTER_MAXIMUM_LENGTH AS UNSIGNED)
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()
		AND TABLE_NAME='db3_media_versioned_items' AND COLUMN_NAME='path'",
	)
	.fetch_one(database.executor())
	.await?;
	if length < 8192 {
		sqlx::query(
			"ALTER TABLE db3_media_versioned_items
			ADD INDEX IF NOT EXISTS library_scope(library_id)",
		)
		.execute(database.executor())
		.await?;
		sqlx::query("ALTER TABLE db3_media_versioned_items MODIFY path VARBINARY(8192) NULL")
			.execute(database.executor())
			.await?;
	}
	Ok(())
}

impl Media {
	/// Imports an older catalog on demand while leaving ordinary reads outside a transaction.
	pub(super) async fn prepare_browser_tree(
		&self,
		library: &MediaLibrary,
	) -> Result<(), MediaError> {
		let query = format!("SELECT EXISTS (SELECT 1 {MISMATCHED_PLACEMENTS})");
		let mismatch: bool = sqlx::query_scalar(&query)
			.bind(&library.id)
			.fetch_one(self.database.executor())
			.await?;
		if mismatch {
			let transaction = self.database.begin().await.map_err(scoped)?;
			tree::lock_library(&transaction.scope(), library).await?;
			transaction.commit().await.map_err(scoped)?;
		}
		Ok(())
	}
}

/// Imports legacy file heads on the caller's connection after taking the library lock.
pub(super) async fn reconcile_placements(
	scope: &TransactionScope,
	library: &MediaLibrary,
) -> Result<(), MediaError> {
	let query = format!(
		"SELECT v.id,v.path,f.id AS file_id,v.changed_at {MISMATCHED_PLACEMENTS} ORDER BY v.path,v.id"
	);
	let pending = scope
		.fetch_all(sqlx::query(&query).bind(&library.id))
		.await
		.map_err(scoped)?;
	for row in pending {
		let id: String = row.try_get("id")?;
		let path: Option<Vec<u8>> = row.try_get("path")?;
		let Some(path) = path else {
			remove_placement(scope, library, &id).await?;
			continue;
		};
		let path = String::from_utf8(path).map_err(|_| MediaError::LegacyPathConflict)?;
		let head: Option<String> = row.try_get("file_id")?;
		if let Some(item) = tree::lookup_item(scope, library, &path).await? {
			if item.id != id || item.kind != "file" || item.path != path {
				return Err(MediaError::LegacyPathConflict);
			}
		} else {
			create_placement(scope, library, &id, &path, head.as_deref())
				.await
				.map_err(|error| match error {
					MediaError::PathConflict | MediaError::Invalid => {
						MediaError::LegacyPathConflict
					}
					other => other,
				})?;
		}
		set_head(
			scope,
			library,
			&id,
			head.as_deref(),
			row.try_get("changed_at")?,
		)
		.await?;
	}
	Ok(())
}

/// Creates the exact file path and any missing ancestors using a supplied stable item ID.
pub(super) async fn create_placement(
	scope: &TransactionScope,
	library: &MediaLibrary,
	id: &str,
	path: &str,
	file_id: Option<&str>,
) -> Result<MediaItem, MediaError> {
	let (folder, name) = path.rsplit_once('/').ok_or(MediaError::Invalid)?;
	let segments = tree::placement_segments(folder)?;
	let parent = tree::ensure_folder(scope, library, &segments, Json::Null).await?;
	let item = MediaItem {
		id: id.into(),
		library_id: library.id.clone(),
		file_id: file_id.map(str::to_owned),
		root_id: Some(parent.root_id.unwrap_or_else(|| parent.id.clone())),
		parent_id: Some(parent.id),
		path: path.into(),
		name: name.into(),
		kind: "file".into(),
		meta: Json::Null,
	};
	tree::insert_item(scope, &item).await?;
	Ok(item)
}

/// Advances the visible pointer on the same connection as the immutable revision association.
pub(super) async fn set_head(
	scope: &TransactionScope,
	library: &MediaLibrary,
	id: &str,
	file: Option<&str>,
	changed_at: i64,
) -> Result<(), MediaError> {
	scope
		.execute(
			sqlx::query(
				"UPDATE db3_media_items SET file_id=?,changed_at=? WHERE library_id=? AND id=? AND kind='file'",
			)
			.bind(file)
			.bind(changed_at)
			.bind(&library.id)
			.bind(id),
		)
		.await
		.map_err(scoped)?;
	Ok(())
}

/// Releases a retired identity without touching a new item at the same path.
pub(super) async fn remove_placement(
	scope: &TransactionScope,
	library: &MediaLibrary,
	id: &str,
) -> Result<(), MediaError> {
	scope
		.execute(
			sqlx::query("DELETE FROM db3_media_items WHERE library_id=? AND id=? AND kind='file'")
				.bind(&library.id)
				.bind(id),
		)
		.await
		.map_err(scoped)?;
	Ok(())
}
