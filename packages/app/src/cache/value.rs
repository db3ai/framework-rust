//! Value ownership for process-local cache operations.

use super::CacheError;
use serde_json::Value;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

/// A process-local JSON handle that remains valid after its cache entry is evicted.
/// Cloning the handle retains the same value. Use `snapshot` for an independent copy.
#[derive(Clone)]
pub struct SharedValue(Arc<RwLock<Value>>);

impl SharedValue {
	/// Moves JSON data into a new shared handle.
	pub fn new(value: Value) -> Self {
		Self(Arc::new(RwLock::new(value)))
	}

	/// Returns a detached copy of the current JSON data.
	pub fn snapshot(&self) -> Value {
		self.0
			.read()
			.unwrap_or_else(PoisonError::into_inner)
			.clone()
	}

	/// Serializes an edit and retains it only if the callback succeeds.
	/// The callback should return promptly and refrain from re-entering this handle.
	pub fn update<T>(
		&self,
		edit: impl FnOnce(&mut Value) -> Result<T, CacheError>,
	) -> Result<T, CacheError> {
		let mut value = self.0.write().unwrap_or_else(PoisonError::into_inner);
		let mut next = value.clone();
		let output = edit(&mut next)?;
		*value = next;
		Ok(output)
	}
}

/// Cache entries and in-flight results preserve their configured ownership.
#[derive(Clone)]
pub(super) enum StoredValue {
	Snapshot(Value),
	Shared(SharedValue),
}

impl StoredValue {
	/// Prepares owned JSON for the selected cache mode.
	pub(super) fn prepare(value: Value, share: bool) -> Self {
		if share {
			Self::Shared(SharedValue::new(value))
		} else {
			Self::Snapshot(value)
		}
	}

	/// Consumes this reference and returns independent JSON data.
	pub(super) fn into_snapshot(self) -> Value {
		match self {
			Self::Snapshot(value) => value,
			Self::Shared(value) => value.snapshot(),
		}
	}

	/// Applies a policy outside value locks using its own immutable view.
	pub(super) fn duration(&self, policy: &super::DurationPolicy) -> Duration {
		match self {
			Self::Snapshot(value) => policy(value),
			Self::Shared(value) => policy(&value.snapshot()),
		}
	}

	/// Returns the original handle from a shared-value operation.
	pub(super) fn into_shared(self) -> Result<SharedValue, CacheError> {
		match self {
			Self::Shared(value) => Ok(value),
			Self::Snapshot(_) => Err(CacheError(
				"cache entry does not contain a shared value".into(),
			)),
		}
	}
}

/// An owned data snapshot or shared handle and its remaining storage lifetime.
pub(super) struct StoredEntry {
	pub(super) value: StoredValue,
	pub(super) remaining: Option<Duration>,
}
