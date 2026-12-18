//! Application-provided database backup execution.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use serde_json::{Map, Value};

use super::Database;

/// Result from the chosen application backup policy.
pub type BackupResult = Result<Value, Box<dyn std::error::Error + Send + Sync>>;

/// An application hook that accepts durable request metadata and returns its own receipt.
pub type BackupHandler = Arc<dyn Fn(Map<String, Value>) -> Pin<Box<dyn Future<Output = BackupResult> + Send>> + Send + Sync>;

/// A backup was requested before the application registered its handler.
#[derive(Debug)]
pub struct BackupNotConfigured;

impl std::fmt::Display for BackupNotConfigured {
	/// Reports a missing application backup policy.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str("database backup has not been configured for this application")
	}
}

impl std::error::Error for BackupNotConfigured {}

pub(super) type BackupRegistration = Arc<RwLock<Option<BackupHandler>>>;

impl Database {
	/// Installs the application backup policy shared by clones of this database.
	pub fn set_backup_handler(&self, handler: BackupHandler) {
		*self.backup_handler.write().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(handler);
	}

	/// Delegates to the configured application policy without holding its registration during execution.
	pub async fn backup(&self, request: Map<String, Value>) -> BackupResult {
		let handler = self.backup_handler.read().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
			.ok_or(BackupNotConfigured)?;
		handler(request).await
	}
}
