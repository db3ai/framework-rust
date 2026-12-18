//! Scoped resolution of current and immutable file references for downloads.

use serde::Serialize;

use super::{
	Media, MediaError, MediaFile, MediaLibrary,
	versions::{BROWSER_HISTORY, VERSIONED_FILES, versioned_row},
};

/// Scoped download metadata for a stable item or a single immutable revision.
pub struct Download {
	/// The specific file selected when the download was admitted.
	pub file: MediaFile,
	/// The owning item if the file has a visible placement.
	pub item_id: Option<String>,
	/// Whether the caller selected an immutable file ID.
	pub pinned: bool,
	versioned: bool,
}

/// Public history entry for one stored file in the authorized library.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadVersion {
	/// Immutable reference accepted by the download route.
	pub id: String,
	/// UTC creation time carried by the immutable file identity.
	pub created_at: Option<String>,
	/// Conversation that produced this version, when present.
	pub conversation: Option<String>,
	/// Run that produced this version, when present.
	pub run: Option<String>,
}

impl Media {
	/// Resolves the current head or a pinned file without reaching outside the selected library.
	pub async fn resolve_download(
		&self,
		library: &MediaLibrary,
		id: &str,
	) -> Result<Download, MediaError> {
		match self.find_item_version(library, id, None).await {
			Ok(item) => {
				return Ok(Download {
					file: item.file,
					item_id: Some(item.id),
					pinned: false,
					versioned: true,
				});
			}
			Err(MediaError::Missing) => {}
			Err(error) => return Err(error),
		}
		if let Some(row) = sqlx::query(&format!("{VERSIONED_FILES} AND f.id=?"))
			.bind(&library.id)
			.bind(id)
			.fetch_optional(self.database.executor())
			.await?
		{
			let item = versioned_row(row)?;
			return Ok(Download {
				file: item.file,
				item_id: Some(item.id),
				pinned: true,
				versioned: true,
			});
		}
		let placement: Option<(String, String)> = sqlx::query_as(
			"SELECT i.id, f.id FROM db3_media_items i
			JOIN db3_media_files f ON f.id=i.file_id AND f.library_id=i.library_id AND f.status='ready'
			WHERE i.library_id=? AND i.kind='file' AND (i.id=? OR f.id=?)
			ORDER BY (i.id=?) DESC, i.id DESC LIMIT 1",
		)
		.bind(&library.id)
		.bind(id)
		.bind(id)
		.bind(id)
		.fetch_optional(self.database.executor())
		.await?;
		let (item_id, file_id) = match placement {
			Some((item_id, file_id)) => (Some(item_id), file_id),
			None => (None, id.to_owned()),
		};
		Ok(Download {
			file: self.file(library, &file_id).await?,
			pinned: file_id == id,
			item_id,
			versioned: false,
		})
	}

	/// Reads retained file history without opening the storage stream.
	pub async fn download_versions(
		&self,
		library: &MediaLibrary,
		download: &Download,
	) -> Result<Vec<DownloadVersion>, MediaError> {
		let Some(item) = download.item_id.as_ref().filter(|_| download.versioned) else {
			return Ok(vec![download_version(&download.file)]);
		};
		let rows = sqlx::query(&format!("{BROWSER_HISTORY} AND i.id=? ORDER BY f.id DESC"))
			.bind(&library.id)
			.bind(item)
			.fetch_all(self.database.executor())
			.await?;
		if rows.is_empty() {
			return Ok(vec![download_version(&download.file)]);
		}
		rows.into_iter()
			.map(|row| versioned_row(row).map(|item| download_version(&item.file)))
			.collect()
	}
}

/// Projects only the immutable identity, UTC creation time and deliberately public writer fields.
fn download_version(file: &MediaFile) -> DownloadVersion {
	let created_at = ulid::Ulid::from_string(&file.id)
		.ok()
		.and_then(|id| chrono::DateTime::from_timestamp_millis(id.timestamp_ms() as i64))
		.map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
	DownloadVersion {
		id: file.id.clone(),
		created_at,
		conversation: file.meta["conversation"].as_str().map(str::to_owned),
		run: file.meta["run"].as_str().map(str::to_owned),
	}
}
