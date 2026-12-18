//! Incrementally checks uploaded bytes without buffering the complete file.

use std::{
	io::{self, Cursor},
	sync::{Arc, OnceLock},
};

use futures_util::{StreamExt, future::ready};
use tokio::io::AsyncReadExt;
use tokio_util::io::{ReaderStream, StreamReader};

use crate::storage::{Reader, StorageError};

use super::{upload::UploadError, upload_types::UploadType};

pub(super) const SIGNATURE_BYTES: u64 = 12;

/// Verifies a short prefix, then checks each forwarded chunk and its byte count.
pub(super) async fn check_upload(
	mut source: Reader,
	kind: UploadType,
	name: &str,
	maximum: u64,
	refused: Arc<OnceLock<String>>,
) -> Result<Reader, UploadError> {
	let mut prefix = Vec::with_capacity(SIGNATURE_BYTES as usize);
	(&mut source)
		.take(SIGNATURE_BYTES)
		.read_to_end(&mut prefix)
		.await
		.map_err(StorageError::from)?;
	if prefix.is_empty() {
		return Err(UploadError::Refused(format!("{name} is empty.")));
	}
	if !kind.matches(&prefix) {
		return Err(UploadError::Refused(format!(
			"{name} is not a {} file.",
			kind.label
		)));
	}
	let reader = Cursor::new(prefix).chain(source);
	let mut validator = UploadValidator {
		kind,
		name: name.to_owned(),
		maximum,
		remaining: maximum,
		partial: Vec::new(),
	};
	let chunks = ReaderStream::new(reader)
		.map(|chunk| chunk.map(Some))
		.chain(futures_util::stream::once(ready(Ok(None))));
	let checked = chunks.filter_map(move |chunk| {
		let output = match chunk {
			Ok(Some(chunk)) => Some(validator.check(&chunk, false).map(|()| chunk)),
			Ok(None) => validator.check(&[], true).err().map(Err),
			Err(error) => return ready(Some(Err(error))),
		};
		ready(output.map(|result| {
			result.map_err(|message| {
				let _ = refused.set(message.clone());
				io::Error::new(io::ErrorKind::InvalidData, message)
			})
		}))
	});
	Ok(Box::pin(StreamReader::new(checked)))
}

struct UploadValidator {
	kind: UploadType,
	name: String,
	maximum: u64,
	remaining: u64,
	partial: Vec<u8>,
}

impl UploadValidator {
	/// Rejects excess bytes and validates text, allowing a rune to cross a chunk boundary.
	fn check(&mut self, data: &[u8], end: bool) -> Result<(), String> {
		let Some(remaining) = self.remaining.checked_sub(data.len() as u64) else {
			return Err(size_refusal(&self.name, self.maximum));
		};
		self.remaining = remaining;
		if !self.kind.text {
			return Ok(());
		}
		if data.contains(&0) {
			return Err(format!("{} is not a {} file.", self.name, self.kind.label));
		}
		let joined;
		let chunk = if self.partial.is_empty() {
			data
		} else {
			let mut pending = std::mem::take(&mut self.partial);
			pending.extend_from_slice(data);
			joined = pending;
			&joined
		};
		match std::str::from_utf8(chunk) {
			Ok(_) => Ok(()),
			Err(error) if !end && error.error_len().is_none() => {
				self.partial
					.extend_from_slice(&chunk[error.valid_up_to()..]);
				Ok(())
			}
			Err(_) => Err(format!("{} is not UTF-8 text.", self.name)),
		}
	}
}

/// Describes the maximum using the same display units as the reference upload.
pub(super) fn size_refusal(name: &str, maximum: u64) -> String {
	let (unit, label) = if maximum >= 1 << 20 {
		(1 << 20, "MB")
	} else if maximum >= 1 << 10 {
		(1 << 10, "KB")
	} else {
		(1, "bytes")
	};
	let rounded = maximum / unit + u64::from(maximum % unit * 2 >= unit);
	format!("{name} is larger than {rounded} {label}.")
}
