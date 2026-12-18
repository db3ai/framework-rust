//! Deterministic file definitions with explicit optimistic revision checks.

use super::*;
use crate::storage::{LocalDisk, PutOptions, StorageDisk};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Source graph plus content revision; execution snapshots copy this state durably.
#[derive(Clone, Debug)]
pub struct StoredDefinition {
	pub definition: FlowDefinition,
	pub revision: String,
	pub path: String,
}
/// Provider boundary for source definitions, distinct from durable run state.
pub trait FlowDefinitionStore: Send + Sync {
	/// Loads one definition by stable flow ULID.
	fn load<'a>(&'a self, id: &'a str) -> FlowFuture<'a, StoredDefinition>;
	/// Saves only when the caller's expected revision still matches current source.
	fn save<'a>(
		&'a self,
		definition: FlowDefinition,
		expected: Option<&'a str>,
	) -> FlowFuture<'a, StoredDefinition>;
	/// Lists stored source definitions without changing their revisions.
	fn list(&self) -> FlowFuture<'_, Vec<StoredDefinition>>;
}
/// Project-local deterministic JSON store using safe local atomic publication.
pub struct FileDefinitionStore {
	disk: Arc<LocalDisk>,
	writes: tokio::sync::Mutex<()>,
}
impl FileDefinitionStore {
	/// Opens the explicitly configured project definition root.
	pub async fn new(root: impl AsRef<std::path::Path>) -> Result<Self, FlowError> {
		Ok(Self {
			disk: Arc::new(LocalDisk::new("flow-definitions", root, None).await?),
			writes: tokio::sync::Mutex::new(()),
		})
	}
	/// Resolves a valid ULID to its immutable source directory convention.
	fn path(id: &str) -> Result<String, FlowError> {
		if id.parse::<ulid::Ulid>().is_err() {
			return Err(FlowError::Definition("flow ID must be a ULID".into()));
		}
		Ok(format!("{id}/flow.json"))
	}
}
impl FlowDefinitionStore for FileDefinitionStore {
	/// Loads and verifies source identity against the stable path.
	fn load<'a>(&'a self, id: &'a str) -> FlowFuture<'a, StoredDefinition> {
		Box::pin(async move {
			let path = Self::path(id)?;
			let bytes = self.disk.get(&path, 1024 * 1024).await.map_err(|error| {
				if matches!(error, crate::storage::StorageError::Missing) {
					FlowError::Missing
				} else {
					error.into()
				}
			})?;
			let definition: FlowDefinition = serde_json::from_slice(&bytes)
				.map_err(|_| FlowError::Definition("source JSON is invalid".into()))?;
			if definition.id != id {
				return Err(FlowError::Definition(
					"source identity differs from its path".into(),
				));
			}
			Ok(StoredDefinition {
				definition,
				revision: revision(&bytes),
				path,
			})
		})
	}
	/// Refuses stale writes and publishes deterministic JSON without partially replacing source.
	fn save<'a>(
		&'a self,
		definition: FlowDefinition,
		expected: Option<&'a str>,
	) -> FlowFuture<'a, StoredDefinition> {
		Box::pin(async move {
			let _guard = self.writes.lock().await;
			let path = Self::path(&definition.id)?;
			let current = match self.load(&definition.id).await {
				Ok(value) => Some(value),
				Err(FlowError::Missing) => None,
				Err(error) => return Err(error),
			};
			if current.as_ref().map(|stored| stored.revision.as_str()) != expected {
				return Err(FlowError::Revision);
			}
			let mut bytes = Vec::new();
			let formatter = serde_json::ser::PrettyFormatter::with_indent(b"\t");
			let mut serializer = serde_json::Serializer::with_formatter(&mut bytes, formatter);
			serde::Serialize::serialize(&definition, &mut serializer)
				.map_err(|_| FlowError::Definition("source serialization failed".into()))?;
			bytes.push(b'\n');
			if bytes.len() > 1024 * 1024 {
				return Err(FlowError::Validation("definition bytes".into()));
			}
			let revision = revision(&bytes);
			self.disk.put(&path, bytes, PutOptions::default()).await?;
			Ok(StoredDefinition {
				definition,
				revision,
				path,
			})
		})
	}
	/// Reads only known flow.json entries, ignoring unrelated project files.
	fn list(&self) -> FlowFuture<'_, Vec<StoredDefinition>> {
		Box::pin(async move {
			let mut listing = self.disk.list("", true).await?;
			let mut definitions = vec![];
			while let Some(entry) = listing.next().await {
				let entry = entry?;
				if !entry.directory && entry.path.ends_with("/flow.json") {
					let id = entry.path.split('/').next().unwrap_or("");
					definitions.push(self.load(id).await?);
					if definitions.len() > 10000 {
						return Err(FlowError::Validation("definition listing".into()));
					}
				}
			}
			definitions.sort_by(|left, right| left.definition.id.cmp(&right.definition.id));
			Ok(definitions)
		})
	}
}
/// Commits the exact source bytes into a stable, portable revision token.
fn revision(bytes: &[u8]) -> String {
	format!("{:x}", Sha256::digest(bytes))
}
