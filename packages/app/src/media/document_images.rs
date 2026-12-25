//! Durable, library-scoped Word pictures. Application metadata cannot grant deletion authority.

use super::*;
use crate::db::TransactionScope;

pub(super) const SCHEMA:&str="CREATE TABLE IF NOT EXISTS db3_media_document_images(document_id CHAR(26) PRIMARY KEY,receipt LONGTEXT NOT NULL,FOREIGN KEY(document_id) REFERENCES db3_media_files(id) ON DELETE CASCADE) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";
/// OOXML Word document content type.
pub const WORD_DOCUMENT: &str =
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document";

/// A private managed picture with the first place it occurs in the document body.
pub struct DocumentImage {
	pub file: MediaFile,
	pub alt: String,
	pub before: String,
	pub after: String,
}

/// Ordered pictures and a description of unsupported or oversized entries.
#[derive(Default)]
pub struct DocumentImages {
	pub images: Vec<DocumentImage>,
	pub skipped: Vec<String>,
}

#[derive(Serialize, Deserialize, Default)]
struct Receipt {
	images: Vec<Placement>,
	skipped: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct Placement {
	id: String,
	alt: String,
	before: String,
	after: String,
}

/// Reads only framework-issued child IDs under the parent's retirement transaction.
pub(super) async fn retire_children(
	scope: &TransactionScope,
	parent: &MediaFile,
) -> Result<Vec<MediaFile>, MediaError> {
	let mut children = vec![];
	if parent.mime_type != WORD_DOCUMENT {
		return Ok(children);
	}
	let Some(row) = scope
		.fetch_optional(
			sqlx::query(
				"SELECT receipt FROM db3_media_document_images WHERE document_id=? FOR UPDATE",
			)
			.bind(&parent.id),
		)
		.await
		.map_err(transaction::scoped)?
	else {
		return Ok(children);
	};
	let receipt: Receipt = serde_json::from_str(&row.try_get::<String, _>("receipt")?)
		.map_err(|_| MediaError::Invalid)?;
	for item in receipt.images {
		let Some(row)=scope.fetch_optional(sqlx::query("SELECT * FROM db3_media_files WHERE id=? AND library_id=? AND status IN ('ready','deleting') FOR UPDATE").bind(&item.id).bind(&parent.library_id)).await.map_err(transaction::scoped)? else{continue};
		let child = file_row(row)?;
		scope
			.execute(
				sqlx::query("UPDATE db3_media_files SET status='deleting',public=FALSE WHERE id=?")
					.bind(&child.id),
			)
			.await
			.map_err(transaction::scoped)?;
		children.push(child);
	}
	Ok(children)
}

#[cfg(feature = "document-images")]
impl Media {
	/// Retrieves stable, private identities for body pictures of one authorized document.
	/// First readers stage bytes outside SQL and publish a single winning set under the parent lock.
	pub async fn document_images(
		&self,
		library: &MediaLibrary,
		id: &str,
	) -> Result<DocumentImages, MediaError> {
		let parent = self.file(library, id).await?;
		if parent.mime_type != WORD_DOCUMENT {
			return Ok(DocumentImages::default());
		}
		let mut receipt = self.picture_receipt(&parent.id).await?;
		if receipt.is_none() {
			let mut staged = Vec::new();
			let result = self.stage_pictures(library, &parent, &mut staged).await;
			match result {
				Ok(Some(winner)) => receipt = Some(winner),
				other => {
					// Discard only our own unpublished rows. A lost commit acknowledgement may
					// have made them ready, in which case the pending-only guard protects them.
					for file in staged {
						if let Err(error) = self.discard_pending(library, &file.id).await {
							if !matches!(error, MediaError::Missing) {
								return Err(error);
							}
						}
					}
					other?;
					receipt = self.picture_receipt(&parent.id).await?;
				}
			}
		}
		let receipt = receipt.ok_or(MediaError::Missing)?;
		let mut result = DocumentImages {
			images: vec![],
			skipped: receipt.skipped,
		};
		for item in receipt.images {
			let file = match self.file(library, &item.id).await {
				Ok(file) => file,
				Err(MediaError::Missing) => continue,
				Err(error) => return Err(error),
			};
			result.images.push(DocumentImage {
				file,
				alt: item.alt,
				before: item.before,
				after: item.after,
			});
		}
		Ok(result)
	}

	/// Retrieves only the stored placement list. Each file is rechecked in its original library.
	async fn picture_receipt(&self, id: &str) -> Result<Option<Receipt>, MediaError> {
		let value: Option<String> =
			sqlx::query_scalar("SELECT receipt FROM db3_media_document_images WHERE document_id=?")
				.bind(id)
				.fetch_optional(self.database.executor())
				.await?;
		value
			.map(|s| serde_json::from_str(&s).map_err(|_| MediaError::Invalid))
			.transpose()
	}

	/// Streams pictures into the pending ledger, then publishes identities and receipt together.
	async fn stage_pictures(
		&self,
		library: &MediaLibrary,
		parent: &MediaFile,
		staged: &mut Vec<MediaFile>,
	) -> Result<Option<Receipt>, MediaError> {
		let reader = self.read_file(library, &parent.id).await?;
		let (send, mut recv) = tokio::sync::mpsc::channel(1);
		let base = parent
			.name
			.rsplit_once('.')
			.filter(|(_, ext)| ext.eq_ignore_ascii_case("docx"))
			.map_or(parent.name.as_str(), |(base, _)| base);
		let base = &base[..base.floor_char_boundary(base.len().min(240))];
		let mut list = Vec::new();
		let store = async {
			while let Some(image) = recv.recv().await {
				let image: word_images::Picture = image;
				let ext = image.path.rsplit('.').next().ok_or(MediaError::Invalid)?;
				let name = format!("{} {}.{}", base, staged.len() + 1, ext);
				let file = self
					.write_pending_file(
						library,
						&name,
						image.mime,
						Box::pin(std::io::Cursor::new(image.bytes)),
						20 << 20,
						StoreFileOptions {
							disk: Some(&parent.disk),
							..Default::default()
						},
					)
					.await?;
				list.push(Placement {
					id: file.id.clone(),
					alt: image.alt,
					before: image.before,
					after: image.after,
				});
				staged.push(file);
			}
			Ok::<_, MediaError>(())
		};
		let (skipped, ()) = tokio::try_join!(word_images::extract(reader, send), store)?;
		let receipt = Receipt {
			images: list,
			skipped,
		};
		let tx = self.database.begin().await.map_err(transaction::scoped)?;
		let scope = tx.scope();
		tree::lock_library(&scope, library).await?;
		tree::lock_ready_file(&scope, library, &parent.id).await?;
		if scope.fetch_optional(sqlx::query("SELECT document_id FROM db3_media_document_images WHERE document_id=? FOR UPDATE").bind(&parent.id)).await.map_err(transaction::scoped)?.is_some(){
			tx.rollback().await.map_err(transaction::scoped)?;
			return Ok(None)
		}
		for file in staged.iter() {
			let meta = serde_json::json!({"source":"document-image","document":parent.id});
			let changed=scope.execute(sqlx::query("UPDATE db3_media_files SET size=?,meta=?,status='ready' WHERE id=? AND library_id=? AND status='pending'").bind(file.size).bind(meta.to_string()).bind(&file.id).bind(&library.id)).await.map_err(transaction::scoped)?;
			if changed.rows_affected() != 1 {
				return Err(MediaError::Missing);
			}
		}
		scope
			.execute(
				sqlx::query(
					"INSERT INTO db3_media_document_images(document_id,receipt) VALUES(?,?)",
				)
				.bind(&parent.id)
				.bind(serde_json::to_string(&receipt).map_err(|_| MediaError::Invalid)?),
			)
			.await
			.map_err(transaction::scoped)?;
		tx.commit().await.map_err(transaction::scoped)?;
		Ok(Some(receipt))
	}
}
