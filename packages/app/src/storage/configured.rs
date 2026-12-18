//! Configured disks open on first use and keep stable provider handles.

use super::{
	DiskLookup, ProvidedDisksError, StorageDisk, StorageError, StorageFuture,
	inventory::{declaration_driver, sort_disk_names},
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use tokio::sync::Mutex;

/// Opens a configured disk. Implementations must not resolve a disk that depends on this open.
pub type DiskFactory =
	Arc<dyn Fn(String, Value) -> StorageFuture<'static, Arc<dyn StorageDisk>> + Send + Sync>;

/// Immutable settings and a gate for the first open or a replacement of one name.
struct Declaration {
	driver: String,
	config: Value,
	open: Mutex<()>,
}

impl Declaration {
	/// Validates the shared shape while leaving driver-specific settings to the factory.
	fn new(config: Value) -> Result<Self, ProvidedDisksError> {
		let driver = declaration_driver(&config)
			.ok_or(ProvidedDisksError::InvalidDeclaration)?
			.to_owned();
		Ok(Self {
			driver,
			config,
			open: Mutex::new(()),
		})
	}
}

/// App storage configured by declarations and runtime provider registrations.
pub struct ConfiguredStorage {
	default: String,
	declarations: BTreeMap<String, Declaration>,
	local: Declaration,
	disks: RwLock<BTreeMap<String, Arc<dyn StorageDisk>>>,
	drivers: RwLock<BTreeMap<String, DiskFactory>>,
}

impl ConfiguredStorage {
	/// Combines app settings with host overrides without opening any disk.
	pub fn new(
		default: impl Into<String>,
		mut configured: BTreeMap<String, Value>,
		provided: BTreeMap<String, Value>,
	) -> Result<Self, ProvidedDisksError> {
		configured.extend(provided);
		let default = default.into();
		Ok(Self {
			default: if default.is_empty() {
				"local".into()
			} else {
				default
			},
			declarations: configured
				.into_iter()
				.map(|(name, config)| Ok((name, Declaration::new(config)?)))
				.collect::<Result<_, ProvidedDisksError>>()?,
			local: Declaration::new(json!({"driver":"local","root":"storage/app"}))?,
			disks: RwLock::new(BTreeMap::new()),
			drivers: RwLock::new(BTreeMap::new()),
		})
	}

	/// Returns the stable disk identity for new writes without an explicit selection.
	pub fn default_name(&self) -> &str {
		&self.default
	}

	/// Lists declarations, registered instances and the default without opening a provider.
	pub fn disk_names(&self) -> Vec<String> {
		let disks = self.disks.read().expect("storage instance lock");
		let names: BTreeSet<_> = self
			.declarations
			.keys()
			.chain(disks.keys())
			.chain([&self.default])
			.cloned()
			.collect();
		let mut names: Vec<_> = names.into_iter().collect();
		sort_disk_names(&mut names);
		names
	}

	/// Registers the factory for future unopened disks of this driver.
	pub fn register_driver(&self, name: impl Into<String>, factory: DiskFactory) {
		let previous = self
			.drivers
			.write()
			.expect("storage driver lock")
			.insert(name.into(), factory);
		drop(previous);
	}

	/// Replaces the bound instance for subsequent lookups while retaining earlier handles.
	pub async fn set_disk(&self, name: impl Into<String>, disk: Arc<dyn StorageDisk>) {
		let name = name.into();
		let gate = match self.declaration(&name) {
			Some(declaration) => Some(declaration.open.lock().await),
			None => None,
		};
		let previous = self
			.disks
			.write()
			.expect("storage instance lock")
			.insert(name, disk);
		drop(gate);
		drop(previous);
	}

	/// Resolves the default under the same policy as an explicitly named disk.
	pub async fn default_disk(&self) -> Result<Arc<dyn StorageDisk>, StorageError> {
		self.disk(&self.default).await
	}

	/// Reuses a successful instance and leaves failed opens available for retry.
	pub async fn disk(&self, name: &str) -> Result<Arc<dyn StorageDisk>, StorageError> {
		if let Some(disk) = self.bound_disk(name) {
			return Ok(disk);
		}
		let declaration = self.declaration(name).ok_or(StorageError::UnknownDisk)?;
		let _gate = declaration.open.lock().await;
		if let Some(disk) = self.bound_disk(name) {
			return Ok(disk);
		}
		let factory = self.factory(declaration)?;
		let disk = factory(name.to_owned(), declaration.config.clone()).await?;
		self.disks
			.write()
			.expect("storage instance lock")
			.insert(name.into(), Arc::clone(&disk));
		Ok(disk)
	}

	/// Looks up explicit declarations before the conventional local fallback.
	fn declaration(&self, name: &str) -> Option<&Declaration> {
		self.declarations
			.get(name)
			.or_else(|| (name == "local").then_some(&self.local))
	}

	/// Reads a ready instance without waiting for an in-flight factory.
	fn bound_disk(&self, name: &str) -> Option<Arc<dyn StorageDisk>> {
		self.disks
			.read()
			.expect("storage instance lock")
			.get(name)
			.cloned()
	}

	/// Resolves the factory without retaining a lock while it opens a provider.
	fn factory(&self, declaration: &Declaration) -> Result<DiskFactory, StorageError> {
		self.drivers
			.read()
			.expect("storage driver lock")
			.get(&declaration.driver)
			.cloned()
			.ok_or(StorageError::Unsupported)
	}
}

impl DiskLookup for ConfiguredStorage {
	/// Identifies the default before the provider is initialized.
	fn default_name(&self) -> &str {
		self.default_name()
	}

	/// Checks that a disk can be resolved without running the factory.
	fn validate_disk(&self, name: &str) -> Result<(), StorageError> {
		if self
			.disks
			.read()
			.expect("storage instance lock")
			.contains_key(name)
		{
			return Ok(());
		}
		let declaration = self.declaration(name).ok_or(StorageError::UnknownDisk)?;
		self.drivers
			.read()
			.expect("storage driver lock")
			.contains_key(&declaration.driver)
			.then_some(())
			.ok_or(StorageError::Unsupported)
	}

	/// Opens the provider asynchronously for an authorized storage operation.
	fn open_disk<'a>(&'a self, name: &'a str) -> StorageFuture<'a, Arc<dyn StorageDisk>> {
		Box::pin(self.disk(name))
	}
}
