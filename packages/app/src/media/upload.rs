//! Durable publication of privately scoped, validated untrusted uploads.

use std::{
	io::Cursor,
	sync::{Arc, OnceLock},
};

use sha2::{Digest, Sha256};

use crate::storage::{Reader, StorageError};

use super::{
	Media, MediaError, MediaLibrary, VersionedItem,
	upload_stream::{check_upload, size_refusal},
	upload_types::{UploadKind, select_type, upload_labels},
	versions::{VersionDestination, version_target},
};

/// The upload's allowed file kinds, size and app-owned placement.
pub struct UploadOptions<'a> {
	pub name: &'a str,
	pub kinds: &'a [UploadKind],
	pub folder_path: &'a str,
	pub max_bytes: u64,
	pub disk: Option<&'a str>,
}

/// Distinguishes a deliberately public input refusal from internal storage and database failures.
#[derive(Debug)]
pub enum UploadError {
	Refused(String),
	Failed(MediaError),
}

impl UploadError {
	/// Describes a file rejected by the transport while enforcing the canonical upload limit.
	pub fn too_large(name: &str, maximum: u64) -> Self {
		Self::Refused(size_refusal(&upload_name(name), maximum))
	}
}

impl std::fmt::Display for UploadError {
	/// Shows only the public explanation of a rejected file or the safe error category.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Refused(message) => formatter.write_str(message),
			Self::Failed(error) => error.fmt(formatter),
		}
	}
}

impl std::error::Error for UploadError {
	/// Retains internal causes for the host's structured error boundary.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Refused(_) => None,
			Self::Failed(error) => Some(error),
		}
	}
}

impl From<MediaError> for UploadError {
	/// Preserves the existing managed-media failure.
	fn from(error: MediaError) -> Self {
		Self::Failed(error)
	}
}

impl From<StorageError> for UploadError {
	/// Wraps a transport or storage failure without exposing its details.
	fn from(error: StorageError) -> Self {
		MediaError::from(error).into()
	}
}

impl Media {
	/// Validates and publishes a private visible upload without replacing an existing item.
	pub async fn store_upload(
		&self,
		library: &MediaLibrary,
		input: Reader,
		options: UploadOptions<'_>,
	) -> Result<VersionedItem, UploadError> {
		self.store_upload_version(library, input, options, None).await
	}

	/// Publishes the upload once even when a committed database response is lost.
	pub(crate) async fn store_resumed_upload(
		&self,
		library: &MediaLibrary,
		input: Reader,
		options: UploadOptions<'_>,
		upload_id: &str,
	) -> Result<VersionedItem, UploadError> {
		let mut key = Sha256::new();
		key.update(b"db3-resumable-upload-v1\0");
		key.update(library.id.as_bytes());
		key.update(b"\0");
		key.update(upload_id.as_bytes());
		self.store_upload_version(library, input, options, Some(key.finalize().into())).await
	}

	/// Applies the managed file policy and publishes via the same path for raw and resumed uploads.
	async fn store_upload_version(
		&self,
		library: &MediaLibrary,
		input: Reader,
		options: UploadOptions<'_>,
		receipt: Option<[u8; 32]>,
	) -> Result<VersionedItem, UploadError> {
		if options.kinds.is_empty() || options.max_bytes == 0 {
			return Err(MediaError::Invalid.into());
		}
		let name = upload_name(options.name);
		let kind = select_type(&name, options.kinds).ok_or_else(|| {
			UploadError::Refused(format!("Attach a {} file.", upload_labels(options.kinds)))
		})?;
		let stored_name = name
			.split(upload_name_space)
			.filter(|word| !word.is_empty())
			.collect::<Vec<_>>()
			.join(" ");
		let folder = options.folder_path.trim().trim_matches('/');
		let destination = if folder.is_empty() {
			format!("/{stored_name}")
		} else {
			format!("/{folder}/{stored_name}")
		};
		let destination = version_target(&destination)?;
		if let Some(key) = &receipt {
			if let Some(item) = self.read_writer_version(library, key, &destination).await? {
				return Ok(item);
			}
		}
		let reconstruction = kind.image;
		let mime_type = kind.mime_type;
		let label = kind.label;
		let refused = Arc::new(OnceLock::new());
		let checked =
			check_upload(input, kind, &name, options.max_bytes, Arc::clone(&refused)).await?;
		let (reader, storage_limit): (Reader, u64) = if reconstruction {
			let bytes = self
				.reconstruct_image(mime_type, checked, options.max_bytes)
				.await
				.map_err(|error| image_refusal(error, &refused, &name, label))?;
			let size = bytes.len() as u64;
			(Box::pin(Cursor::new(bytes)), size)
		} else {
			(checked, options.max_bytes)
		};
		let draft = self
			.write_pending_file(
				library,
				&stored_name,
				mime_type,
				reader,
				storage_limit,
				super::StoreFileOptions { disk: options.disk, ..Default::default() },
			)
			.await
			.map_err(|error| checked_refusal(error, &refused))?;
		let (item, _) = self
			.publish_version_draft(library, VersionDestination::Upload(&destination), draft, receipt.as_ref(), None)
			.await?;
		Ok(item)
	}
}

/// Removes separator and control characters before applying the filename length limit.
pub(super) fn upload_name(input: &str) -> String {
	let filtered: String = input
		.chars()
		.filter(|character| *character > '\u{1f}' && !matches!(*character, '/' | '\\'))
		.collect();
	let name = filtered.trim_matches(upload_name_space);
	let mut units = 0;
	for (index, character) in name.char_indices() {
		units += character.len_utf16();
		if units > 160 {
			return name[..index].to_owned();
		}
	}
	name.to_owned()
}

/// Matches the whitespace JS trims and collapses in a managed filename.
fn upload_name_space(character: char) -> bool {
	character == '\u{feff}' || character.is_whitespace() && character != '\u{85}'
}

/// Preserves a public stream refusal even when the disk wrapped its I/O error.
fn checked_refusal(error: MediaError, refused: &OnceLock<String>) -> UploadError {
	match refused.get() {
		Some(message) => UploadError::Refused(message.clone()),
		None => error.into(),
	}
}

/// Reports rejected images and their limits alongside the normal application failures.
fn image_refusal(
	error: MediaError,
	refused: &OnceLock<String>,
	name: &str,
	label: &str,
) -> UploadError {
	if let Some(message) = refused.get() {
		return UploadError::Refused(message.clone());
	}
	match error {
		MediaError::Image | MediaError::Storage(StorageError::Limit) => {
			UploadError::Refused(format!("{name} could not be read as a {label} image."))
		}
		other => other.into(),
	}
}
