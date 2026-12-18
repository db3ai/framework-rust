//! Portable caller keys and exact references to previously written objects.

use super::StorageError;
use super::path_unicode_generated::NONPORTABLE_RUNE_RANGES;

/// Resolves a disk-relative key using the pinned TypeScript adapter's path rules.
/// An explicit directory root resolves to the empty prefix.
pub fn normalize_path(input: &str, directory: bool) -> Result<String, StorageError> {
	let value = input.replace('\\', "/");
	if value.starts_with('/') || value.contains('\0') {
		return Err(StorageError::InvalidPath);
	}
	let mut parts = Vec::new();
	for part in value.split('/') {
		match part {
			"" | "." => {},
			".." => {
				if parts.pop().is_none() {
					return Err(StorageError::InvalidPath);
				}
			}
			part if portable_segment(part) => parts.push(part),
			_ => return Err(StorageError::InvalidPath),
		}
	}
	if parts.is_empty() && !(directory && (value.is_empty() || value == "." || value.ends_with('/'))) {
		return Err(StorageError::InvalidPath);
	}
	let path = parts.join("/");
	if path.chars().any(rejected_storage_char) {
		return Err(StorageError::InvalidPath);
	}
	Ok(path)
}

/// Checks a persisted provider identity without relocating it to a normalized alias.
pub(super) fn validate_stored_path(path: &str) -> Result<&str, StorageError> {
	if path.contains(['\0', '\\'])
		|| path.as_bytes().get(1) == Some(&b':')
		|| path.split('/').any(|part| matches!(part, "" | "." | ".."))
	{
		return Err(StorageError::InvalidPath);
	}
	Ok(path)
}

/// Preserves the previously resolved prefix of an already configured bucket.
#[cfg(feature = "s3-storage")]
pub(super) fn configured_prefix(value: &str) -> Result<String, StorageError> {
	let prefix = value.trim_matches('/').trim().replace('\\', "/");
	if prefix.contains('\0') || prefix.starts_with('/') || prefix.as_bytes().get(1) == Some(&b':') {
		return Err(StorageError::InvalidPath);
	}
	let mut parts = Vec::new();
	for part in prefix.split('/') {
		match part {
			"" | "." => {},
			".." => return Err(StorageError::InvalidPath),
			part => parts.push(part),
		}
	}
	Ok(parts.join("/"))
}

/// Rejects segments with reserved device names, separators or ambiguous filename characters.
fn portable_segment(part: &str) -> bool {
	if part.contains(['<', '>', ':', '"', '|', '?', '*'])
		|| part.ends_with(['.', ' '])
		|| part.bytes().any(|byte| byte.is_ascii_control())
	{
		return false;
	}
	let base = part.split('.').next().expect("nonempty segment").to_ascii_lowercase();
	if matches!(base.as_str(), "con" | "prn" | "aux" | "nul" | "conin$" | "conout$") {
		return false;
	}
	!matches!(
		base.strip_prefix("com").or_else(|| base.strip_prefix("lpt")),
		Some("1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³")
	)
}

/// Looks up the Unicode Other category used by the pinned adapter.
fn rejected_storage_char(value: char) -> bool {
	if value.is_ascii() {
		return value.is_ascii_control();
	}
	let index = NONPORTABLE_RUNE_RANGES.partition_point(|(_, end)| *end < value as u32);
	NONPORTABLE_RUNE_RANGES.get(index).is_some_and(|(start, _)| *start <= value as u32)
}
