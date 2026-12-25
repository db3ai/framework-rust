//! Owner-scoped loading of saved Notes attachments at the model boundary.

use std::sync::Arc;

use db3_app::ai::{
	is_model_document_type, Agent, AiError, AiFuture, AttachedRowsReader, CallContext,
	DocumentSource, DocumentUploader, ErrorKind, ImageDetail, ModelDocument, ModelImage,
	UserAttachment, UserFileResolver,
};
use db3_app::db::Database;
use db3_app::http::Response;
use db3_app::media::{Media, MediaError, MediaLibrary, MediaRows, RowsError, RowsInput};

use super::{attachment_routes::adopted_library, provider_routes::error, DemoServices};

/// Shares the same file authorization between model inputs and the spreadsheet reader.
pub(super) fn bind(services: &DemoServices, agent: Agent) -> Result<Agent, AiError> {
	let scoped = Arc::new(ScopedFiles::new(services));
	agent
		.with_user_files(scoped.clone())
		.with_attached_rows(scoped)
}

/// Reports the image formats accepted as private Notes assistant inputs.
pub(super) fn supported_image(mime: &str) -> bool {
	matches!(
		mime,
		"image/png" | "image/jpeg" | "image/webp" | "image/gif"
	)
}

/// Checks attachment metadata after the route authorizes the original note.
pub(super) async fn authorize(
	services: &DemoServices,
	note: &str,
	files: &[String],
) -> Result<(), Response> {
	for id in files {
		let library = adopted_library(&services.database, &services.media, note, id).await?;
		let file = services
			.media
			.file(&library, id)
			.await
			.map_err(|failure| match failure {
				MediaError::Missing => error(404, "Attachment not found."),
				_ => error(503, "Attachment could not be loaded."),
			})?;
		if supported_image(&file.mime_type) {
			if !cfg!(feature = "image-processing") {
				return Err(error(503, "AI image processing is unavailable."));
			}
		} else if !is_model_document_type(&file.mime_type) {
			return Err(error(400, "Attach a supported image or document."));
		}
	}
	Ok(())
}

/// Rechecks durable note ownership and adoption on every provider call or replacement worker.
#[derive(Clone)]
pub(super) struct ScopedFiles {
	database: Database,
	media: Arc<Media>,
}

impl ScopedFiles {
	/// Captures the app's existing database and media service for request or worker execution.
	pub(super) fn new(services: &DemoServices) -> Self {
		Self {
			database: services.database.clone(),
			media: Arc::clone(&services.media),
		}
	}

	/// Confirms the saved owner and adoption before opening bytes or reading upload receipts.
	async fn owned_library(
		&self,
		note: &str,
		owner: &str,
		id: &str,
	) -> Result<MediaLibrary, AiError> {
		let present: Option<String> =
			sqlx::query_scalar("SELECT id FROM demo_notes WHERE id=? AND owner=?")
				.bind(note)
				.bind(owner)
				.fetch_optional(self.database.executor())
				.await
				.map_err(|_| attachment_unavailable())?;
		present.ok_or_else(attachment_unavailable)?;
		adopted_library(&self.database, &self.media, note, id)
			.await
			.map_err(|_| attachment_unavailable())
	}
}

impl UserFileResolver for ScopedFiles {
	/// Resolves a raster or delayed document upload for the current note owner.
	fn resolve<'a>(
		&'a self,
		id: &'a str,
		context: &'a CallContext,
	) -> AiFuture<'a, UserAttachment> {
		Box::pin(async move {
			let (Some(owner), Some(note)) = (context.user.as_deref(), context.scope.as_deref())
			else {
				return Err(attachment_unavailable());
			};
			let library = self.owned_library(note, owner, id).await?;
			let file = self
				.media
				.file(&library, id)
				.await
				.map_err(|_| attachment_unavailable())?;
			if is_model_document_type(&file.mime_type) {
				let source = ScopedDocument {
					files: self.clone(),
					owner: owner.into(),
					note: note.into(),
				};
				let document = ModelDocument::new(
					file.id,
					file.name,
					file.mime_type,
					file.size,
					Arc::new(source),
				)?;
				return Ok(UserAttachment::Document(document));
			}
			let (bytes, mime) = self
				.media
				.render_image(&library, id, Some(1600))
				.await
				.map_err(|_| attachment_unavailable())?;
			ModelImage::new(mime, bytes, ImageDetail::Auto).map(UserAttachment::Image)
		})
	}
}

impl AttachedRowsReader for ScopedFiles {
	/// Rechecks the actual note owner and adoption before every tool read.
	fn read<'a>(
		&'a self,
		id: &'a str,
		input: RowsInput,
		context: &'a CallContext,
	) -> AiFuture<'a, Option<(String, MediaRows)>> {
		Box::pin(async move {
			let (Some(owner), Some(note)) = (context.user.as_deref(), context.scope.as_deref())
			else {
				return Ok(None);
			};
			let Ok(library) = self.owned_library(note, owner, id).await else {
				return Ok(None);
			};
			match self.media.read_named_rows(&library, id, input).await {
				Ok((file, rows)) => Ok(Some((file.name, rows))),
				Err(
					RowsError::Unsupported
					| RowsError::Media(MediaError::Missing | MediaError::Scope),
				) => Ok(None),
				Err(error) => Err(AiError::new(ErrorKind::Tool, error.to_string())),
			}
		})
	}
}

/// Keeps the document's owned note binding until the receiving provider chooses an account.
struct ScopedDocument {
	files: ScopedFiles,
	owner: String,
	note: String,
}

impl DocumentSource for ScopedDocument {
	/// Rechecks Notes ownership and renders only the original library's private pictures.
	#[cfg(feature = "document-images")]
	fn pictures<'a>(
		&'a self,
		document: &'a ModelDocument,
		count: usize,
		mut bytes: usize,
	) -> AiFuture<'a, db3_app::ai::DocumentPictures> {
		Box::pin(async move {
			let library = self
				.files
				.owned_library(&self.note, &self.owner, &document.file_id)
				.await?;
			let media = &self.files.media;
			let saved = media
				.document_images(&library, &document.file_id)
				.await
				.map_err(|_| attachment_unavailable())?;
			let mut pictures = db3_app::ai::DocumentPictures {
				images: vec![],
				skipped: saved.skipped,
			};
			for picture in saved.images {
				if pictures.images.len() < count && bytes > 0 {
					if let Ok((data, mime)) = media
						.render_image(&library, &picture.file.id, Some(1600))
						.await
					{
						if let Ok(image) = ModelImage::new(mime, data, ImageDetail::Auto) {
							if image.byte_length <= bytes {
								bytes -= image.byte_length;
								pictures.images.push(db3_app::ai::DocumentPicture {
									file_id: picture.file.id,
									image,
									alt: picture.alt,
									before: picture.before,
									after: picture.after,
								});
								continue;
							}
						}
					}
				}
				pictures.skipped.push(picture.file.name);
			}
			Ok(pictures)
		})
	}

	/// Reuses a receipt only after reauthorizing the note, or uploads from a bounded private reader.
	fn provider_file<'a>(
		&'a self,
		document: &'a ModelDocument,
		account: &'a str,
		uploader: &'a dyn DocumentUploader,
	) -> AiFuture<'a, String> {
		Box::pin(async move {
			let library = self
				.files
				.owned_library(&self.note, &self.owner, &document.file_id)
				.await?;
			let media = &self.files.media;
			if let Some(receipt) = media
				.provider_file_id(&library, &document.file_id, account)
				.await
				.map_err(|_| attachment_unavailable())?
			{
				return Ok(receipt);
			}
			let reader = media
				.read_file(&library, &document.file_id)
				.await
				.map_err(|_| attachment_unavailable())?;
			let receipt = uploader.upload(document, reader).await?;
			media
				.record_provider_file(&library, &document.file_id, account, &receipt)
				.await
				.map_err(|_| attachment_unavailable())
		})
	}
}

/// Keeps private identifiers and backend details outside model-visible storage errors.
fn attachment_unavailable() -> AiError {
	AiError::new(ErrorKind::Ownership, "Attachment is unavailable.")
}
