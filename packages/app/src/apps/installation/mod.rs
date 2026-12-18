//! Durable, offline app installation and explicit process admission.

mod manager;
mod runtime;
mod storage;

pub use manager::{AppManager, InstallationMigrationResult, MigrationBaseline, RollbackRepair};
pub use runtime::{RuntimePermit, RuntimeSession};
pub(crate) use storage::MaintenanceGuard;

use super::AppError;
use crate::db::migrations::{MigrationError, ReleaseVersion};

/// Trusted administration failure; SQL diagnostics remain in its error source.
#[derive(Debug)]
pub enum AppManagementError {
	/// A definition, stored installation, or requested operation is invalid.
	Invalid(String),
	/// Another process currently owns the short maintenance/admission lock.
	MaintenanceBusy,
	/// Durable runtime registrations must be closed or explicitly recovered first.
	RuntimesPresent,
	/// The installed release cannot prove that its schema and durable work remain compatible.
	UnverifiedRelease {
		/// Canonical registered application path.
		owner: String,
		/// Release whose eligibility could not be established.
		version: ReleaseVersion,
	},
	/// A staged schema expansion must finish before a fresh process can boot.
	ExpansionPending {
		/// App whose last serving release is still installed.
		owner: String,
		/// Exact target release required to finish the change.
		target: ReleaseVersion,
	},
	/// A runtime is closing and no longer accepts operations.
	RuntimeClosing,
	/// The new app release declares offline setup that needs stopped runtimes.
	OfflineSetupRequired(String),
	/// App-authored lifecycle work failed.
	Lifecycle {
		/// Compiled app which supplied the hook.
		app: String,
		/// Lifecycle operation in which the failure occurred.
		phase: &'static str,
		/// Underlying hook error for trusted diagnostics.
		source: Box<dyn std::error::Error + Send + Sync>,
	},
	/// Startup or shutdown reported more than one error while attempting cleanup.
	LifecycleFailures(Vec<AppManagementError>),
	/// A migration history or explicit safety policy failed validation.
	Migration(MigrationError),
	/// The database rejected an operation; public formatting excludes credentials and SQL.
	Database(sqlx::Error),
}

impl std::fmt::Display for AppManagementError {
	/// Formats administrative failures without exposing database/provider diagnostics.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid(message) => write!(formatter, "app management refused: {message}"),
			Self::MaintenanceBusy => {
				formatter.write_str("another process holds the app maintenance lock")
			}
			Self::RuntimesPresent => {
				formatter.write_str("registered runtimes must stop before app maintenance")
			}
			Self::UnverifiedRelease { owner, version } => {
				write!(
					formatter,
					"{owner} release {version} has no matching compatible schema and work record"
				)
			}
			Self::ExpansionPending { owner, target } => {
				write!(formatter, "app {owner} requires release {target} to finish its pending expansion")
			}
			Self::RuntimeClosing => formatter.write_str("app runtime is closing or closed"),
			Self::OfflineSetupRequired(owner) => {
				write!(
					formatter,
					"app {owner} has an install hook and requires offline installation"
				)
			}
			Self::Lifecycle { app, phase, .. } => {
				write!(formatter, "app {app} lifecycle hook {phase} failed")
			}
			Self::LifecycleFailures(failures) => {
				for (index, error) in failures.iter().enumerate() {
					if index > 0 {
						formatter.write_str("\n")?;
					}
					write!(formatter, "{error}")?;
				}
				Ok(())
			}
			Self::Migration(error) => write!(formatter, "app migration refused: {error}"),
			Self::Database(_) => formatter.write_str("app management database operation failed"),
		}
	}
}

impl std::error::Error for AppManagementError {
	/// Retains private database and migration diagnostics for trusted operators.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Migration(error) => Some(error),
			Self::Database(error) => Some(error),
			Self::Lifecycle { source, .. } => Some(source.as_ref()),
			Self::LifecycleFailures(errors) => errors.first().map(|error| error as _),
			_ => None,
		}
	}
}

impl AppManagementError {
	/// Associates a failed hook with its app and operation while preserving its error source.
	pub(super) fn hook(
		app: &str,
		phase: &'static str,
		source: Box<dyn std::error::Error + Send + Sync>,
	) -> Self {
		Self::Lifecycle {
			app: app.into(),
			phase,
			source,
		}
	}
}

impl From<sqlx::Error> for AppManagementError {
	/// Wraps SQL failures without embedding raw query information in public text.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

impl From<MigrationError> for AppManagementError {
	/// Preserves the immutable migration planner's exact refusal.
	fn from(error: MigrationError) -> Self {
		Self::Migration(error)
	}
}

impl From<AppError> for AppManagementError {
	/// Converts validated composition failures into an administrative refusal.
	fn from(error: AppError) -> Self {
		Self::Invalid(error.to_string())
	}
}

/// Durable installation state, independent of package presence and runtime sessions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallationState {
	/// Installation completed and may participate in a runtime snapshot.
	Enabled,
	/// The installed release is retained for a later enable operation.
	Disabled,
	/// Installation is incomplete or failed and must not boot.
	Failed,
	/// Code is uninstalled but its data, fingerprints and highest release remain.
	Uninstalled,
}

impl InstallationState {
	/// Returns the durable state used by app APIs and the installation registry.
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Enabled => "enabled",
			Self::Disabled => "disabled",
			Self::Failed => "failed",
			Self::Uninstalled => "uninstalled",
		}
	}
}

/// Detached durable installation metadata for maintenance tools.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstallationStatus {
	/// Canonical app path that owns the installation and migration history.
	pub owner: String,
	/// Highest attempted release, retained to prevent unsafe downgrade after partial DDL.
	pub version: ReleaseVersion,
	/// Public API generation last declared by the installed code.
	pub api_version: u32,
	/// Whether the app is bootable, failed or uninstalled.
	pub state: InstallationState,
	/// Staged expansion target while the serving release is retained.
	pub expanding_to: Option<ReleaseVersion>,
}

/// Required explicit operator assertion before removing an unclean runtime marker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryConfirmation {
	/// All affected application processes have been independently stopped and inspected.
	AllProcessesStopped,
}

/// Explicit result of inspecting a pending/failed migration's actual database state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MigrationRepair {
	/// The operator verified that every authored up statement completed successfully.
	AppliedAfterInspection,
}
