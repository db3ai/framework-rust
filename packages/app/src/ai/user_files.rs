//! Application-authorized user file references and ephemeral model hydration.

use super::{AiError, AiFuture, CallContext, ErrorKind, InputItem, ModelDocument, ModelImage};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Maximum number of managed files on one user message.
pub const MAX_USER_FILES: usize = 8;

/// Hydrates an authorized private file within the exact actor and scope of the current call.
pub trait UserImageResolver: Send + Sync {
	/// Returns bounded model-readable bytes after checking current file access.
	fn resolve<'a>(
		&'a self,
		id: &'a str,
		context: &'a CallContext,
	) -> Pin<Box<dyn Future<Output = Result<ModelImage, AiError>> + Send + 'a>>;
}

/// One ephemeral model part resolved from a durable media reference.
#[derive(Clone)]
pub enum UserAttachment {
	Image(ModelImage),
	Document(ModelDocument),
}

/// Resolves one managed attachment only after checking the current actor and scope.
pub trait UserFileResolver: Send + Sync {
	/// Returns a ready raster or a lazy document source. Document bytes are opened by the selected provider.
	fn resolve<'a>(&'a self, id: &'a str, context: &'a CallContext)
		-> AiFuture<'a, UserAttachment>;
}

#[derive(Clone)]
pub(super) enum FileResolver {
	Images(std::sync::Arc<dyn UserImageResolver>),
	Files(std::sync::Arc<dyn UserFileResolver>),
}

impl FileResolver {
	/// Supports existing raster-only integrations beside the combined file resolver.
	async fn read(&self, id: &str, context: &CallContext) -> Result<UserAttachment, AiError> {
		match self {
			Self::Images(reader) => reader.resolve(id, context).await.map(UserAttachment::Image),
			Self::Files(reader) => reader.resolve(id, context).await,
		}
	}
}

/// Checks that caller-authorized file references name managed media identities.
pub fn validate_user_files(files: &[String]) -> Result<(), AiError> {
	if files.len() > MAX_USER_FILES
		|| files.iter().any(|id| {
			!id.parse::<ulid::Ulid>()
				.is_ok_and(|value| value.to_string() == *id)
		}) {
		return Err(AiError::new(
			ErrorKind::Request,
			"invalid attached file identifiers",
		));
	}
	Ok(())
}

/// Preserves the legacy plain message representation whenever no files were attached.
pub(super) fn user_message(content: String, files: &[String]) -> InputItem {
	if files.is_empty() {
		InputItem::Message {
			role: "user".into(),
			content,
		}
	} else {
		InputItem::UserFiles {
			content,
			files: files.to_vec(),
			images: Vec::new(),
			documents: Vec::new(),
		}
	}
}

/// Bounds retained bytes and deduplicates reads for this model request.
#[derive(Default)]
pub(super) struct UserFileHydration {
	loaded: HashMap<String, Option<UserAttachment>>,
	image_bytes: usize,
	document_bytes: u64,
	count: usize,
}

impl UserFileHydration {
	/// Resolves authorized files outside locked writes and keeps missing objects readable as text.
	pub(super) async fn resolve(
		&mut self,
		resolver: Option<&FileResolver>,
		original: &str,
		files: &[String],
		context: &CallContext,
		timeout: Duration,
	) -> Result<InputItem, AiError> {
		validate_user_files(files)?;
		let mut content = original.to_owned();
		let mut images = Vec::new();
		let mut documents = Vec::new();
		for id in files {
			if !self.loaded.contains_key(id) {
				let attachment = match resolver {
					Some(resolver) if self.count < MAX_USER_FILES => {
						tokio::select! {
							biased;
							_ = context.cancellation.cancelled() => {
								return Err(AiError::new(ErrorKind::Cancelled, "model attachment hydration cancelled"));
							}
							result = tokio::time::timeout(context.timeout(timeout), resolver.read(id, context)) => {
								result.ok().and_then(Result::ok).filter(|attachment| match attachment {
									UserAttachment::Image(image) => image.validate().is_ok() && self.image_bytes + image.byte_length <= 16 * 1024 * 1024,
									UserAttachment::Document(document) => document.file_id == *id && document.validate().is_ok(),
								})
							}
						}
					}
					_ => None,
				};
				self.loaded.insert(id.clone(), attachment);
			}
			match self.loaded.get(id).and_then(Option::as_ref) {
				Some(UserAttachment::Image(image))
					if self.count < MAX_USER_FILES
						&& self.image_bytes + image.byte_length <= 16 * 1024 * 1024 =>
				{
					self.image_bytes += image.byte_length;
					self.count += 1;
					images.push(image.clone());
				}
				Some(UserAttachment::Document(document))
					if self.count < MAX_USER_FILES
						&& self.document_bytes + document.size
							<= super::documents::MAX_DOCUMENT_INPUT_BYTES =>
				{
					self.document_bytes += document.size;
					self.count += 1;
					let mut document = document.clone();
					document.preceding_images = Some(images.len());
					documents.push(document);
				}
				_ => content.push_str(&format!(
					"\n(An attached file, {id}, can no longer be shown.)"
				)),
			}
		}
		Ok(InputItem::UserFiles {
			content,
			files: files.to_vec(),
			images,
			documents,
		})
	}
}
