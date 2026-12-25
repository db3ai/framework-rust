//! Short domain transactions atomically expose an already reconstructed immutable file.
use super::*;
use crate::db::{DbError, TransactionScope};

/// Preserves private SQL errors while refusing inactive or incorrectly nested native scopes.
pub(super) fn scoped(error: DbError) -> MediaError {
	match error {
		DbError::Sql(error) => MediaError::Database(error),
		_ => MediaError::Scope,
	}
}

impl Media {
	/// Makes an authorized immutable file unselectable on the caller's exact connection, before its domain references are released.
	///
	/// Existing retirement resumes the same file. Missing files return `None`; active pending uploads
	/// are refused. The application commits before calling `delete_retired_file`, so storage failure
	/// never holds website/profile locks and cannot restore visibility. No storage request occurs here.
	pub async fn retire_file_in_scope(
		&self,
		scope: &TransactionScope,
		library: &MediaLibrary,
		id: &str,
	) -> Result<Option<RetiredMediaFile>, MediaError> {
		tree::lock_library(scope, library).await?;
		let Some(row) = scope
			.fetch_optional(
				sqlx::query("SELECT * FROM db3_media_files WHERE id=? AND library_id=? FOR UPDATE")
					.bind(id)
					.bind(&library.id),
			)
			.await
			.map_err(scoped)?
		else {
			return Ok(None);
		};
		let status: String = row.try_get("status")?;
		if !matches!(status.as_str(), "ready" | "deleting") {
			return Err(MediaError::Busy);
		}
		let file = file_row(row)?;
		scope.execute(sqlx::query("UPDATE db3_media_files SET status='deleting',public=FALSE WHERE id=? AND library_id=? AND status IN ('ready','deleting')").bind(id).bind(&library.id)).await.map_err(scoped)?;
		Ok(Some(RetiredMediaFile {
			children: document_images::retire_children(scope, &file).await?,
			file,
			transaction: scope.clone(),
			owner: Arc::clone(&self.retirement_owner),
		}))
	}

	/// Publishes and places an already-ready file on the caller's exact transaction connection.
	///
	/// Reconstruction and storage I/O finish before this short SQL operation. Library scope,
	/// metadata visibility, numbered placement and the caller's domain receipt commit or
	/// roll back together. Repeated adoption returns the existing placement for that file.
	pub async fn publish_file_in_scope(
		&self,
		scope: &TransactionScope,
		library: &MediaLibrary,
		file_id: &str,
		folder: &str,
		name: &str,
		meta: Json,
	) -> Result<MediaItem, MediaError> {
		validate_name(name)?;
		if !meta.is_object() {
			return Err(MediaError::Invalid);
		}
		let segments = tree::placement_segments(folder)?;
		tree::lock_library(scope, library).await?;
		let file = tree::lock_ready_file(scope, library, file_id).await?;
		scope
			.execute(
				sqlx::query(
					"UPDATE db3_media_files SET public=TRUE,meta=? WHERE id=? AND library_id=? AND status='ready'",
				)
				.bind(meta.to_string())
				.bind(&file.id)
				.bind(&library.id),
			)
			.await
			.map_err(scoped)?;
		if let Some(existing) = scope
			.fetch_optional(
				sqlx::query(
					"SELECT * FROM db3_media_items WHERE library_id=? AND file_id=? ORDER BY id LIMIT 1",
				)
				.bind(&library.id)
				.bind(&file.id),
			)
			.await
			.map_err(scoped)?
		{
			return item_row(existing);
		}
		tree::place_file(scope, library, &file, &segments, Some(name), Json::Null).await
	}
}
