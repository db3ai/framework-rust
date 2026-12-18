//! Notes image reads through the editor's rooted workspace disk.

use db3_app::{
	ai::{AiError, AiFuture, CodingImageReader, ErrorKind},
	storage::{normalize_path, LocalDisk, StorageDisk, StorageError},
};
use std::{
	path::{Component, Path, PathBuf},
	sync::Arc,
};

pub(super) struct WorkspaceImage {
	directory: PathBuf,
	canonical: PathBuf,
	disk: Arc<LocalDisk>,
}

impl WorkspaceImage {
	/// Accepts workspace absolute and relative names using the already rooted disk.
	pub(super) async fn new(root: &Path, disk: Arc<LocalDisk>) -> Result<Self, AiError> {
		let directory = std::path::absolute(root).map_err(|_| workspace_error())?;
		let canonical = tokio::fs::canonicalize(&directory)
			.await
			.map_err(|_| workspace_error())?;
		Ok(Self {
			directory,
			canonical,
			disk,
		})
	}

	/// Translates an absolute path inside either workspace spelling to a relative disk key.
	fn key(&self, path: &str) -> Result<String, AiError> {
		let normalized = path.replace('\\', "/");
		let mut target = Path::new(&normalized);
		if target.components().any(|part| part == Component::ParentDir) {
			return Err(outside_workspace());
		}
		if target.is_absolute() {
			target = target
				.strip_prefix(&self.directory)
				.or_else(|_| target.strip_prefix(&self.canonical))
				.map_err(|_| outside_workspace())?;
		}
		normalize_path(target.to_str().ok_or_else(outside_workspace)?, false)
			.map_err(|_| outside_workspace())
	}
}

impl CodingImageReader for WorkspaceImage {
	/// Checks a regular file's size, then uses a bounded read to handle concurrent changes.
	fn read<'a>(&'a self, path: &'a str, max_bytes: u64) -> AiFuture<'a, Option<Vec<u8>>> {
		Box::pin(async move {
			let key = self.key(path)?;
			match self.disk.stat(&key).await {
				Ok(stat) if stat.size > max_bytes => return Err(image_too_large(path, max_bytes)),
				Ok(_) => (),
				Err(StorageError::Missing) => return Ok(None),
				Err(_) => return Err(workspace_error()),
			}
			match self.disk.get(&key, max_bytes).await {
				Ok(bytes) => Ok(Some(bytes)),
				Err(StorageError::Missing) => Ok(None),
				Err(StorageError::Limit) => Err(image_too_large(path, max_bytes)),
				Err(_) => Err(workspace_error()),
			}
		})
	}
}

/// Rejects an image request that does not identify a relative key on the configured disk.
fn outside_workspace() -> AiError {
	AiError::new(ErrorKind::Tool, "Use a path inside the workspace.")
}

/// Reports an I/O failure without displaying a path chosen by the host.
fn workspace_error() -> AiError {
	AiError::new(ErrorKind::Tool, "The workspace image could not be read.")
}

/// Describes the image read limit using the name the model supplied.
fn image_too_large(path: &str, max_bytes: u64) -> AiError {
	AiError::new(
		ErrorKind::Tool,
		format!("{path} is larger than {max_bytes} bytes."),
	)
}
