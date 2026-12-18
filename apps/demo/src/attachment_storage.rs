//! Wires Cloud-provided file disks into the Notes application.

use super::DemoResult;
use db3_app::storage::{
	ConfiguredStorage, DiskDescription, LocalDisk, StorageDisk, StorageError, StorageFuture,
	describe_disks, provided_disks,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

/// Named storage bindings and the disk selected for new Notes uploads.
#[derive(Clone)]
pub struct AttachmentStorage {
	pub(super) storage: Arc<ConfiguredStorage>,
	pub(super) write_disk: String,
}

impl AttachmentStorage {
	/// Resolves the same named disks for Notes web, workers and operator commands.
	pub async fn from_environment(default_files: &Path) -> DemoResult<Self> {
		let files = Self::prepare_from_environment(default_files)?;
		files.storage.default_disk().await?;
		Ok(files)
	}

	/// Prepares host declarations without opening a disk for the operator console.
	pub(super) fn prepare_from_environment(default_files: &Path) -> DemoResult<Self> {
		let local = std::env::var_os("DB3_NOTES_FILES")
			.filter(|value| !value.is_empty())
			.map(std::path::PathBuf::from)
			.unwrap_or_else(|| default_files.to_path_buf());
		let declarations = std::env::var("DB3_STORAGE_DISKS").ok();
		let selected = std::env::var("DB3_NOTES_DISK").ok();
		Self::prepare(&local, declarations.as_deref(), selected.as_deref())
	}

	/// Resolves the local fallback, optional host-provided bindings, and upload disk at startup.
	pub async fn open(
		local: &Path,
		declarations: Option<&str>,
		selected: Option<&str>,
	) -> DemoResult<Self> {
		let files = Self::prepare(local, declarations, selected)?;
		files.storage.default_disk().await?;
		Ok(files)
	}

	/// Registers the available Notes drivers and gives host declarations precedence.
	fn prepare(
		local: &Path,
		declarations: Option<&str>,
		selected: Option<&str>,
	) -> DemoResult<Self> {
		let selected = default_attachment_disk(selected);
		let host = provided_disks(declarations)?;
		let host_local = host.contains_key("local");
		let local = local.to_path_buf();
		let configured = BTreeMap::from([("local".into(), json!({"driver":"local"}))]);
		let storage = Arc::new(ConfiguredStorage::new(selected, configured, host)?);
		storage.register_driver(
			"local",
			Arc::new(move |name, config| {
				if name == "local" && !host_local {
					let root = local.clone();
					return Box::pin(async move {
						Ok(Arc::new(LocalDisk::new(name, root, None).await?)
							as Arc<dyn StorageDisk>)
					});
				}
				open_notes_disk(name, config, "root")
			}),
		);
		storage.register_driver(
			"notes-archive",
			Arc::new(|name, config| open_notes_disk(name, config, "archiveRoot")),
		);
		#[cfg(feature = "s3-storage")]
		storage.register_driver("s3", Arc::new(open_s3));
		Ok(Self {
			storage,
			write_disk: selected.into(),
		})
	}

	/// Reports known Notes bindings without opening their filesystem roots or buckets.
	pub(super) fn disk_inventory(&self) -> Vec<DiskDescription> {
		let configured = BTreeMap::from([("local".into(), "local".into())]);
		let names = self.storage.disk_names();
		describe_disks(
			self.storage.default_name(),
			&configured,
			names.iter().map(String::as_str),
		)
	}
}

/// Resolves the Notes default used for storage operations and console discovery.
fn default_attachment_disk(selected: Option<&str>) -> &str {
	selected
		.map(str::trim)
		.filter(|name| !name.is_empty())
		.unwrap_or("local")
}

/// Opens the app or archive root with the normal capability-based local adapter.
fn open_notes_disk(
	name: String,
	config: Value,
	root_field: &'static str,
) -> StorageFuture<'static, Arc<dyn StorageDisk>> {
	Box::pin(async move {
		let root = config
			.get(root_field)
			.and_then(Value::as_str)
			.filter(|path| !path.is_empty())
			.ok_or(StorageError::InvalidPath)?;
		let url = match config.get("url") {
			Some(Value::String(url)) => Some(url.clone()),
			Some(Value::Null) | None => None,
			_ => return Err(StorageError::Provider),
		};
		Ok(Arc::new(LocalDisk::new(name, root, url).await?) as Arc<dyn StorageDisk>)
	})
}

/// Opens an optional S3 disk with the same Cloud configuration as the framework adapter.
#[cfg(feature = "s3-storage")]
fn open_s3(name: String, declaration: Value) -> StorageFuture<'static, Arc<dyn StorageDisk>> {
	use db3_app::storage::{S3Config, S3Disk};
	Box::pin(async move {
		let config: S3Config =
			serde_json::from_value(declaration).map_err(|_| StorageError::Provider)?;
		Ok(Arc::new(S3Disk::new(name, config)?) as Arc<dyn StorageDisk>)
	})
}
