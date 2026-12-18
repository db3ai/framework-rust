//! Prepares saved JSON for field-level validation when the decoder rejects its values.

use serde_json::{Value, value::RawValue};

use super::{MAX_STATE_DEPTH, SerializationError};

/// Reads the wire document before running the ordinary envelope and state validator.
pub(super) fn read(bytes: &[u8]) -> Result<Value, SerializationError> {
	if let Ok(value) = serde_json::from_slice(bytes) {
		return Ok(value);
	}
	let invalid = |_| SerializationError::new("invalid_payload", "$");
	let raw: &RawValue = serde_json::from_slice(bytes).map_err(invalid)?;
	let substituted = bound_document(raw.get()).ok_or_else(|| SerializationError::new("invalid_payload", "$"))?;
	serde_json::from_slice(&substituted).map_err(invalid)
}

/// Keeps the structure needed for diagnostic order and leaves boundary scalars available to record references.
/// The raw reader already verified syntax, including any discarded containers.
fn bound_document(text: &str) -> Option<Vec<u8>> {
	let bytes = text.as_bytes();
	let mut output = Vec::new();
	let mut previous = 0;
	let mut cursor = 0;
	let mut depth = 0;
	while cursor < bytes.len() {
		match bytes[cursor] {
			b'"' => cursor = after_string(bytes, cursor + 1),
			// The outer envelope adds one level to constructor state.
			b'[' | b'{' if depth > MAX_STATE_DEPTH => {
				let start = cursor;
				cursor = after_container(bytes, cursor + 1);
				output.extend_from_slice(&bytes[previous..start]);
				output.extend_from_slice(&[bytes[start], bytes[cursor - 1]]);
				previous = cursor;
			}
			b'[' | b'{' => {
				depth += 1;
				cursor += 1;
			}
			b']' | b'}' => {
				depth -= 1;
				cursor += 1;
			}
			b'-' | b'0'..=b'9' => {
				let start = cursor;
				cursor += 1;
				while bytes.get(cursor).is_some_and(|&byte| matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')) {
					cursor += 1;
				}
				if text[start..cursor].parse::<f64>().is_ok_and(|value| !value.is_finite()) {
					output.extend_from_slice(&bytes[previous..start]);
					// Negative zero is also rejected as a number, at the same path.
					output.extend_from_slice(b"-0.0");
					previous = cursor;
				}
			}
			_ => cursor += 1,
		}
	}
	if previous == 0 {
		return None;
	}
	output.extend_from_slice(&bytes[previous..]);
	Some(output)
}

/// Advances past one already validated string without scanning its escaped contents as tokens.
fn after_string(bytes: &[u8], mut cursor: usize) -> usize {
	while let Some(byte) = bytes.get(cursor) {
		match byte {
			b'"' => return cursor + 1,
			b'\\' => cursor += 2,
			_ => cursor += 1,
		}
	}
	cursor
}

/// Skips a validated container without materializing its children or recursing over them.
fn after_container(bytes: &[u8], mut cursor: usize) -> usize {
	let mut depth = 1;
	while cursor < bytes.len() {
		match bytes[cursor] {
			b'"' => {
				cursor = after_string(bytes, cursor + 1);
				continue;
			}
			b'[' | b'{' => depth += 1,
			b']' | b'}' => {
				depth -= 1;
				if depth == 0 {
					return cursor + 1;
				}
			}
			_ => {}
		}
		cursor += 1;
	}
	cursor
}
