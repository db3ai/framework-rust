//! Authorized document sources and the account-scoped model upload contract.

use super::{AiError, AiFuture, ErrorKind};
use crate::storage::Reader;
use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;

const MAX_DOCUMENT_BYTES: u64 = 32 << 20;
pub(super) const MAX_DOCUMENT_INPUT_BYTES: u64 = 48 << 20;

/// The trusted provider transport used when a scoped source has no saved upload receipt.
pub trait DocumentUploader: Send + Sync {
	/// Streams an already authorized document to this provider account.
	fn upload<'a>(&'a self, document: &'a ModelDocument, data: Reader) -> AiFuture<'a, String>;
}

/// One rendered private picture and its first placement in a Word document.
pub struct DocumentPicture {
	pub file_id: String,
	pub image: super::ModelImage,
	pub alt: String,
	pub before: String,
	pub after: String,
}

/// A bounded projection for this provider request. No image bytes enter saved history.
#[derive(Default)]
pub struct DocumentPictures {
	pub images: Vec<DocumentPicture>,
	pub skipped: Vec<String>,
}

/// A managed source that checks access and stores the upload receipt under the supplied account.
pub trait DocumentSource: Send + Sync {
	/// Reauthorizes the parent and renders its pictures within the remaining request budget.
	fn pictures<'a>(
		&'a self,
		_document: &'a ModelDocument,
		_count: usize,
		_bytes: usize,
	) -> AiFuture<'a, DocumentPictures> {
		Box::pin(async { Ok(DocumentPictures::default()) })
	}

	/// Returns a ready receipt or opens the scoped immutable bytes for an authorized upload.
	fn provider_file<'a>(
		&'a self,
		document: &'a ModelDocument,
		account: &'a str,
		uploader: &'a dyn DocumentUploader,
	) -> AiFuture<'a, String>;
}

/// Transient metadata and a scoped document reader. Durable history keeps only the media ID.
#[derive(Clone)]
pub struct ModelDocument {
	pub file_id: String,
	pub name: String,
	pub media_type: String,
	pub size: u64,
	pub(super) source: Arc<dyn DocumentSource>,
	pub(super) preceding_images: Option<usize>,
}

impl ModelDocument {
	/// Binds an immutable authorized document to its provider receipt resolver.
	pub fn new(
		file_id: String,
		name: String,
		media_type: String,
		size: u64,
		source: Arc<dyn DocumentSource>,
	) -> Result<Self, AiError> {
		let document = Self {
			file_id,
			name,
			media_type,
			size,
			source,
			preceding_images: None,
		};
		document.validate()?;
		Ok(document)
	}

	/// Checks the manifest before any upload can open the private file.
	pub(super) fn validate(&self) -> Result<(), AiError> {
		if !self
			.file_id
			.parse::<ulid::Ulid>()
			.is_ok_and(|id| id.to_string() == self.file_id)
			|| self.name.trim().is_empty()
			|| self.name.len() > 255
			|| self.name.chars().any(char::is_control)
			|| !(1..=MAX_DOCUMENT_BYTES).contains(&self.size)
			|| !is_model_document_type(&self.media_type)
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"invalid managed document input",
			));
		}
		Ok(())
	}
}

impl Debug for ModelDocument {
	/// Shows the managed identity and resource bounds without exposing its reader.
	fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
		formatter
			.debug_struct("ModelDocument")
			.field("file_id", &self.file_id)
			.field("media_type", &self.media_type)
			.field("size", &self.size)
			.finish()
	}
}

/// Checks that the declared document format can be submitted as Responses file input.
pub fn is_model_document_type(media_type: &str) -> bool {
	document_signature(media_type).is_some()
}

/// Checks the leading managed upload bytes against the declared document type.
pub fn matches_document_signature(media_type: &str, prefix: &[u8]) -> bool {
	match document_signature(media_type) {
		Some(b"") => !prefix.is_empty() && !prefix.contains(&0),
		Some(signature) => prefix.starts_with(signature),
		None => false,
	}
}

/// Selects the bounded admission signature for a document format.
fn document_signature(media_type: &str) -> Option<&'static [u8]> {
	Some(match media_type {
		"application/pdf" => b"%PDF-",
		"application/vnd.openxmlformats-officedocument.wordprocessingml.document"
		| "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => b"PK\x03\x04",
		"application/msword" | "application/vnd.ms-excel" => b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1",
		"text/plain" | "text/markdown" | "text/csv" | "text/tab-separated-values" => b"",
		_ => return None,
	})
}

/// Restricts opaque upload receipts to provider identifier characters and bounds.
pub(super) fn valid_provider_file_id(id: &str) -> bool {
	(1..=255).contains(&id.len())
		&& id
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}
