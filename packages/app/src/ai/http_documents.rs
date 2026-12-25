//! Streaming provider uploads and private receipts for one Responses connection.

use super::{
	AiError, AiFuture, ApiStyle, CallContext, ErrorKind, HttpProvider, InputItem, ProviderRequest,
};
use crate::ai::{documents::valid_provider_file_id, DocumentUploader, ModelDocument};
use crate::storage::Reader;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Cursor;
use tokio::io::AsyncReadExt;
use tokio_util::io::ReaderStream;

/// One private upload receipt and its transient picture projection, scoped to one provider.
pub(super) struct Receipt {
	pub id: String,
	pub pictures: crate::ai::DocumentPictures,
}

/// Preserve the existing model-wide image limits, including tool and standalone images.
fn remaining_budget(request: &ProviderRequest) -> (usize, usize) {
	let mut count = 16usize;
	let mut bytes = 40_000_000usize;
	let mut debit = |image: &crate::ai::ModelImage| {
		count = count.saturating_sub(1);
		bytes = bytes.saturating_sub(image.byte_length);
	};
	for item in &request.input {
		match item {
			InputItem::Image { image, .. } => debit(image),
			InputItem::UserFiles { images, .. } => images.iter().for_each(&mut debit),
			InputItem::UserContent { parts } => {
				for part in parts {
					if let crate::ai::UserInputPart::Image(image) = part {
						debit(image);
					}
				}
			}
			_ => {}
		}
	}
	(count, bytes)
}

impl HttpProvider {
	/// Uses the same credential and base-URL namespace as the TypeScript file service.
	fn file_account(&self) -> String {
		let hash = Sha256::digest(format!("{}\n{}", self.base_url, self.key));
		hash[..8].iter().map(|byte| format!("{byte:02x}")).collect()
	}

	/// Resolves each document once at the receiving provider boundary, with no receipt shared across accounts.
	pub(super) async fn document_receipts(
		&self,
		request: &ProviderRequest,
		context: &CallContext,
	) -> Result<BTreeMap<String, Option<Receipt>>, AiError> {
		let mut receipts = BTreeMap::new();
		if !request.has_documents() {
			return Ok(receipts);
		}
		if self.style != ApiStyle::Responses {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI document input requires a Responses provider",
			));
		}
		let account = self.file_account();
		let (mut count, mut bytes) = remaining_budget(request);
		for item in &request.input {
			let InputItem::UserFiles { documents, .. } = item else {
				continue;
			};
			for document in documents {
				if receipts.contains_key(&document.file_id) {
					continue;
				}
				let receipt = tokio::select! {
					biased;
					_ = context.cancellation.cancelled() => {
						return Err(AiError::new(ErrorKind::Cancelled, "AI file preparation cancelled"));
					}
					result = document.source.provider_file(document, &account, self) => {
						result.ok().filter(|id| valid_provider_file_id(id))
					}
				};
				let Some(id) = receipt else {
					receipts.insert(document.file_id.clone(), None);
					continue;
				};
				let mut pictures = crate::ai::DocumentPictures::default();
				if document.media_type == crate::media::WORD_DOCUMENT {
					// Repeated history references reuse the upload and each occurrence consumes budget.
					let copies = request
						.input
						.iter()
						.map(|input| match input {
							InputItem::UserFiles { documents, .. } => documents
								.iter()
								.filter(|d| d.file_id == document.file_id)
								.count(),
							_ => 0,
						})
						.sum::<usize>()
						.max(1);
					pictures = tokio::select! {
						biased;
						_ = context.cancellation.cancelled() => return Err(AiError::new(ErrorKind::Cancelled,"document picture preparation cancelled")),
						result = document.source.pictures(document,count/copies,bytes/copies) => result.unwrap_or_default()
					};
					pictures.images.retain(|picture| {
						if picture.image.validate().is_err()
							|| picture.file_id.parse::<ulid::Ulid>().is_err()
							|| count < copies || picture.image.byte_length > bytes / copies
						{
							pictures.skipped.push("picture outside model limits".into());
							return false;
						}
						count -= copies;
						bytes -= picture.image.byte_length * copies;
						true
					});
				}
				receipts.insert(document.file_id.clone(), Some(Receipt { id, pictures }));
			}
		}
		Ok(receipts)
	}
}

impl DocumentUploader for HttpProvider {
	/// Streams immutable managed bytes directly into a bounded user-data upload.
	fn upload<'a>(&'a self, document: &'a ModelDocument, reader: Reader) -> AiFuture<'a, String> {
		Box::pin(async move {
			document.validate()?;
			if self.style != ApiStyle::Responses {
				return Err(AiError::new(
					ErrorKind::Configuration,
					"AI document upload requires a Responses provider",
				));
			}
			let boundary = format!("db3-{}", ulid::Ulid::new());
			let filename = document.name.replace('\\', "\\\\").replace('"', "\\\"");
			let prefix = format!(
				"--{boundary}\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nuser_data\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: {}\r\n\r\n",
				document.media_type,
			);
			let end = format!("\r\n--{boundary}--\r\n");
			let length = prefix.len() as u64 + document.size + end.len() as u64;
			let body = Cursor::new(prefix.into_bytes())
				.chain(reader.take(document.size))
				.chain(Cursor::new(end.into_bytes()));
			let sending = self
				.client
				.post(format!("{}/files", self.base_url))
				.bearer_auth(&self.key)
				.header(
					reqwest::header::CONTENT_TYPE,
					format!("multipart/form-data; boundary={boundary}"),
				)
				.header(reqwest::header::CONTENT_LENGTH, length)
				.body(reqwest::Body::wrap_stream(ReaderStream::with_capacity(
					body,
					32 * 1024,
				)))
				.send();
			let response = self
				.wait_for_provider(sending, "AI file upload transport failed")
				.await?;
			if !response.status().is_success() {
				return Err(AiError::new(
					ErrorKind::Request,
					"AI provider rejected the file upload",
				));
			}
			let bytes = self.read_provider_bytes(response, 64 * 1024).await?;
			let receipt: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| {
				AiError::new(ErrorKind::InvalidOutput, "AI file receipt is invalid")
			})?;
			receipt["id"]
				.as_str()
				.filter(|id| valid_provider_file_id(id))
				.map(str::to_owned)
				.ok_or_else(|| {
					AiError::new(
						ErrorKind::InvalidOutput,
						"AI file receipt has no valid identifier",
					)
				})
		})
	}
}
