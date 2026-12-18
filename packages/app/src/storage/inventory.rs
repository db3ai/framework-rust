//! Storage declarations and credential-free operator inventory.

use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// One disk advertised by app settings, host declarations or a registered instance.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct DiskDescription {
	/// Stable disk identity used for lookups and persisted file bindings.
	pub name: String,
	/// App-configured driver label when known, or the conventional local label.
	pub driver: Option<String>,
	/// Whether this is the configured default for new writes.
	pub default: bool,
}

/// Distinguishes malformed JSON from a declaration with the wrong shape.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProvidedDisksError {
	InvalidJson,
	InvalidDeclaration,
}

impl std::fmt::Display for ProvidedDisksError {
	/// Explains the configuration problem without exposing paths or credentials.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(match self {
			Self::InvalidJson => "DB3_STORAGE_DISKS is not valid JSON",
			Self::InvalidDeclaration => {
				"DB3_STORAGE_DISKS must map disk names to disk config with a driver"
			}
		})
	}
}

impl std::error::Error for ProvidedDisksError {}

/// Reads the host's DB3_STORAGE_DISKS declarations without constructing a provider.
pub fn provided_disks(
	encoded: Option<&str>,
) -> Result<BTreeMap<String, Value>, ProvidedDisksError> {
	let Some(encoded) = encoded.filter(|value| !value.is_empty()) else {
		return Ok(BTreeMap::new());
	};
	let value: Value =
		serde_json::from_str(encoded).map_err(|_| ProvidedDisksError::InvalidJson)?;
	let Value::Object(disks) = value else {
		return Err(ProvidedDisksError::InvalidDeclaration);
	};
	if disks
		.values()
		.any(|disk| declaration_driver(disk).is_none())
	{
		return Err(ProvidedDisksError::InvalidDeclaration);
	}
	Ok(disks.into_iter().collect())
}

/// Reads the exact driver label from a disk declaration.
pub(super) fn declaration_driver(disk: &Value) -> Option<&str> {
	disk.get("driver").and_then(Value::as_str)
}

/// Describes the app-configured, host-provided and registered disk names in order.
/// Only the app's driver labels and the conventional local label are exposed.
pub fn describe_disks<'a>(
	default: &'a str,
	configured: &'a BTreeMap<String, String>,
	discovered: impl IntoIterator<Item = &'a str>,
) -> Vec<DiskDescription> {
	let names: BTreeSet<_> = std::iter::once(default)
		.chain(configured.keys().map(String::as_str))
		.chain(discovered)
		.collect();
	let mut names: Vec<_> = names.into_iter().collect();
	sort_disk_names(&mut names);
	names
		.into_iter()
		.map(|name| DiskDescription {
			name: name.into(),
			driver: configured
				.get(name)
				.cloned()
				.or_else(|| (name == "local").then(|| "local".into())),
			default: name == default,
		})
		.collect()
}

/// Applies ECMAScript UTF-16 ordering to the unmodified disk names.
pub(super) fn sort_disk_names<T: AsRef<str>>(names: &mut [T]) {
	names.sort_unstable_by(|left, right| left.as_ref().encode_utf16().cmp(right.as_ref().encode_utf16()));
}
