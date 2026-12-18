//! Publishes a canonical image and its first browser placement.

use super::transaction::scoped;
use super::{
	Json, MAX_RECONSTRUCTED_IMAGE_BYTES, Media, MediaError, MediaFile, MediaItem, MediaLibrary, StoreFileOptions,
	tree,
};
use crate::storage::{Reader, Visibility};
use std::io::Cursor;

/// Selects where a reconstructed image is stored and displayed.
#[derive(Default)]
pub struct ReconstructedImageOptions<'a> {
	/// Managed disk for the immutable object. The library chooses the default.
	pub disk: Option<&'a str>,
	/// Storage permissions requested for the canonical object. The default is private.
	pub visibility: Visibility,
	/// Browser folder within the library. The empty path selects its root.
	pub folder_path: &'a str,
	/// Browser display name. The stored filename is the default.
	pub item_name: Option<&'a str>,
	/// App-owned placement metadata as a JSON object or null.
	pub item_meta: Json,
	/// Optional lower limit for the source stream in bytes.
	pub max_input_bytes: Option<u64>,
}

impl Media {
	/// Fully reconstructs an image, then publishes its bytes and numbered placement.
	///
	/// Rejected placements discard their staged objects. An uncertain commit
	/// retains the file and its durable recovery record.
	pub async fn store_reconstructed_visible_image(
		&self,
		library: &MediaLibrary,
		name: &str,
		mime_type: &str,
		reader: Reader,
		options: ReconstructedImageOptions<'_>,
	) -> Result<(MediaFile, MediaItem), MediaError> {
		let segments = tree::placement_segments(options.folder_path)?;
		tree::validate_meta(&options.item_meta)?;
		let name = tree::placement_name(name, "")?;
		let displayed = tree::placement_name(options.item_name.unwrap_or(""), &name)?;
		let maximum = options
			.max_input_bytes
			.unwrap_or(MAX_RECONSTRUCTED_IMAGE_BYTES);
		let bytes = self.reconstruct_image(mime_type, reader, maximum).await?;
		let size = bytes.len() as u64;
		let file = self
			.write_pending_file(
				library,
				&name,
				mime_type,
				Box::pin(Cursor::new(bytes)),
				size,
				StoreFileOptions { disk: options.disk, visibility: options.visibility },
			)
			.await?;

		// File readiness and placement must both succeed before either becomes selectable.
		let transaction = match self.database.begin().await {
			Ok(transaction) => transaction,
			Err(error) => {
				self.discard_pending(library, &file.id).await?;
				return Err(scoped(error));
			}
		};
		let scope = transaction.scope();
		let placed = async {
			tree::lock_library(&scope, library).await?;
			let item = tree::place_file(&scope, library, &file, &segments, Some(&displayed), options.item_meta).await?;
			let ready = scope
				.execute(sqlx::query("UPDATE db3_media_files SET size=?,status='ready' WHERE library_id=? AND id=? AND status='pending'")
					.bind(file.size).bind(&library.id).bind(&file.id))
				.await.map_err(scoped)?;
			if ready.rows_affected() != 1 {
				return Err(MediaError::Missing);
			}
			Ok(item)
		}.await;
		match placed {
			Ok(item) => {
				transaction.commit().await.map_err(scoped)?;
				Ok((file, item))
			}
			Err(error) => {
				transaction.rollback().await.map_err(scoped)?;
				self.discard_pending(library, &file.id).await?;
				Err(error)
			}
		}
	}
}
