//! Text representations of bytes collected from a bounded disk stream.

use super::StorageError;
use base64::{
	Engine,
	engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};

/// Reuses valid UTF-8 bytes and replaces malformed subsequences with U+FFFD.
pub(super) fn utf8(bytes: Vec<u8>) -> String {
	String::from_utf8(bytes)
		.unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
}

/// Decodes or encodes an entire byte sequence using the caller's text format.
pub(super) fn text(bytes: Vec<u8>, encoding: &str) -> Result<String, StorageError> {
	if bytes.is_empty() {
		return Ok(String::new());
	}
	Ok(match encoding.to_ascii_lowercase().as_str() {
		"utf8" | "utf-8" => utf8(bytes),
		"ucs2" | "ucs-2" | "utf16le" | "utf-16le" => {
			let units = bytes
				.chunks_exact(2)
				.map(|pair| u16::from_le_bytes([pair[0], pair[1]]));
			char::decode_utf16(units)
				.map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER))
				.collect()
		}
		"latin1" | "binary" => bytes.into_iter().map(char::from).collect(),
		"ascii" => bytes
			.into_iter()
			.map(|byte| char::from(byte & 0x7f))
			.collect(),
		"hex" => hex::encode(bytes),
		"base64" => STANDARD.encode(bytes),
		"base64url" => URL_SAFE_NO_PAD.encode(bytes),
		_ => return Err(StorageError::Unsupported),
	})
}
