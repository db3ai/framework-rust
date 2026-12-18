//! Shared console commands for explicit app maintenance.

use super::{
	AppManagementError, AppManager, MigrationRepair, RecoveryConfirmation, RollbackRepair,
};
use crate::db::migrations::MigrationPolicy;

/// A parsed maintenance operation which can run without starting an app runtime.
pub enum AppMaintenanceCommand<'a> {
	/// Applies the trusted app's authored up assets and enables the app.
	Install(&'a str),
	/// Applies a reviewed compatible expansion while earlier processes serve.
	Expand(&'a str),
	/// Restores a disabled installation after checking its schema.
	Enable(&'a str),
	/// Withdraws the app from new runtimes and retains its installation.
	Disable(&'a str),
	/// Removes the app's registration and preserves its data and migration history.
	Uninstall(&'a str),
	/// Displays persisted installation states.
	Status,
	/// Prints the complete portable catalogue as JSON.
	List,
	/// Lists current and unclean runtime registrations.
	Runtimes,
	/// Clears a dead runtime registration after independent inspection.
	Recover(&'a str),
	/// Reverses the latest authored down asset with explicit destructive approval.
	Rollback(&'a str),
	/// Acknowledges a matching uncertain forward migration after schema inspection.
	RepairForward {
		/// Installed application path.
		app: &'a str,
		/// Migration identifier from the inspected ledger.
		id: &'a str,
		/// Immutable checksum from the inspected ledger.
		checksum: &'a str,
	},
	/// Acknowledges a matching uncertain reversal after schema inspection.
	RepairReverse {
		/// Installed application path.
		app: &'a str,
		/// Migration identifier from the inspected ledger.
		id: &'a str,
		/// Immutable checksum from the inspected ledger.
		checksum: &'a str,
		/// Explicitly inspected live schema outcome.
		outcome: RollbackRepair,
	},
}

impl<'a> AppMaintenanceCommand<'a> {
	/// Usage shared by starter and application consoles.
	pub const HELP: &'static str = "apps:install APP | apps:expand APP | apps:enable APP | apps:disable APP | apps:uninstall APP | apps:list [--json] | apps:status | apps:runtimes | apps:recover ID --all-processes-stopped\napps:rollback APP --allow-contract | apps:repair APP MIGRATION_ID CHECKSUM --applied|--restored|--rolled-back";

	/// Validates the complete command line before any maintenance SQL can run.
	pub fn parse(arguments: &'a [String]) -> Result<Option<Self>, AppManagementError> {
		let Some((command, values)) = arguments.split_first() else {
			return Ok(None);
		};
		let operation = match (command.as_str(), values) {
			("apps:install", [app]) => Self::Install(app),
			("apps:expand", [app]) => Self::Expand(app),
			("apps:enable", [app]) => Self::Enable(app),
			("apps:disable", [app]) => Self::Disable(app),
			("apps:uninstall", [app]) => Self::Uninstall(app),
			("apps:status", []) => Self::Status,
			("apps:list", []) => Self::List,
			("apps:list", [flag]) if flag == "--json" => Self::List,
			("apps:runtimes", []) => Self::Runtimes,
			("apps:recover", [id, flag]) if flag == "--all-processes-stopped" => Self::Recover(id),
			("apps:rollback", [app, flag]) if flag == "--allow-contract" => Self::Rollback(app),
			("apps:repair", [app, id, checksum, flag]) if flag == "--applied" => {
				Self::RepairForward { app, id, checksum }
			}
			("apps:repair", [app, id, checksum, flag])
				if matches!(flag.as_str(), "--restored" | "--rolled-back") =>
			{
				let outcome = if flag == "--restored" {
					RollbackRepair::AppliedAfterInspectedRestoration
				} else {
					RollbackRepair::RolledBackAfterInspection
				};
				Self::RepairReverse {
					app,
					id,
					checksum,
					outcome,
				}
			}
			_ if command.starts_with("apps:") => {
				return Err(AppManagementError::Invalid(format!(
					"invalid or incomplete command {command}. Usage:\n{}",
					Self::HELP
				)));
			}
			_ => return Ok(None),
		};
		Ok(Some(operation))
	}

	/// Performs one validated operation and returns its console output.
	pub async fn execute(self, manager: &AppManager) -> Result<String, AppManagementError> {
		match self {
			Self::Install(app) => {
				let installed = manager.install(app, MigrationPolicy::default()).await?;
				Ok(format!(
					"Installed {} {}",
					installed.owner, installed.version
				))
			}
			Self::Expand(app) => {
				let installed = manager.expand(app).await?;
				Ok(format!("Expanded {} {}", installed.owner, installed.version))
			}
			Self::Enable(app) => {
				manager.enable(app).await?;
				Ok(format!("Enabled {app}"))
			}
			Self::Disable(app) => {
				manager.disable(app).await?;
				Ok(format!("Disabled {app}"))
			}
			Self::Uninstall(app) => {
				manager.uninstall(app).await?;
				Ok(format!(
					"Uninstalled {app} and retained its data and migration history."
				))
			}
			Self::List => serde_json::to_string(&manager.describe().await?)
				.map_err(|_| AppManagementError::Invalid("cannot encode the app catalogue".into())),
			Self::Status => Ok(manager
				.status()
				.await?
				.into_iter()
				.map(|row| format!("{} {} {:?}", row.owner, row.version, row.state))
				.collect::<Vec<_>>()
				.join("\n")),
			Self::Runtimes => Ok(manager.runtime_ids().await?.join("\n")),
			Self::Recover(id) => {
				manager
					.recover_runtime(id, RecoveryConfirmation::AllProcessesStopped)
					.await?;
				Ok(format!("Recovered unclean runtime registration {id}"))
			}
			Self::Rollback(app) => {
				let id = manager
					.rollback(
						app,
						MigrationPolicy {
							allow_destructive: true,
							..Default::default()
						},
					)
					.await?;
				Ok(format!("Reversed {app}/{id}"))
			}
			Self::RepairForward { app, id, checksum } => {
				manager
					.repair_migration(app, id, checksum, MigrationRepair::AppliedAfterInspection)
					.await?;
				Ok(format!("Recorded inspected forward result for {app}/{id}"))
			}
			Self::RepairReverse {
				app,
				id,
				checksum,
				outcome,
			} => {
				manager.repair_rollback(app, id, checksum, outcome).await?;
				Ok(format!(
					"Recorded inspected reversal outcome for {app}/{id}"
				))
			}
		}
	}
}
