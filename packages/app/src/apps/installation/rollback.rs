//! Explicit immutable authored reversals under the existing offline maintenance guard.

use super::*;

/// Inspected resolution of an uncertain authored reverse migration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RollbackRepair {
	/// Every authored down statement completed; preserve the rolled-back fingerprint.
	RolledBackAfterInspection,
	/// The original applied schema was independently restored and verified.
	AppliedAfterInspectedRestoration,
}

impl AppManager {
	/// Executes only the latest immutable authored down asset after explicit destructive permission.
	///
	/// This is offline maintenance for a disabled or withdrawn app. Uninstall
	/// retains its schema. A reversal leaves the app failed
	/// until a compatible installation revalidates code, schema and retained history.
	pub async fn rollback(
		&self,
		path: &str,
		policy: MigrationPolicy,
	) -> Result<String, AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let set = migration_set(&owner, definition)?;
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			let rows = installations(guard.connection()).await?;
			let installed = exact_installation(path, definition, &set, &rows)?;
			if installed.status.state == InstallationState::Enabled {
				return Err(AppManagementError::Invalid(format!(
					"disable or uninstall app {path} before reversing its schema"
				)));
			}
			let child_prefix = format!("{path}/");
			for row in &rows {
				if row.status.state != InstallationState::Uninstalled
					&& row.status.owner != path
					&& (row.requires.contains_key(path)
						|| row.status.owner.starts_with(&child_prefix))
				{
					return Err(AppManagementError::Invalid(format!(
						"{} depends on {path}. Remove its registration before rollback.",
						row.status.owner,
					)));
				}
			}
			ensure_no_outstanding(guard.connection(), path).await?;
			let snapshot =
				history(guard.connection(), path, Some(installed.status.version)).await?;
			let plan = set.plan_rollback(&snapshot, policy)?;
			if snapshot.entries().len() != set.migrations().len() {
				return Err(AppManagementError::Invalid(
					"rollback requires the complete installed migration history".into(),
				));
			}
			let step = plan
				.steps()
				.first()
				.ok_or_else(|| AppManagementError::Invalid("rollback plan is empty".into()))?;
			super::baseline::refuse_reversal(guard.connection(), path, step.id(), step.checksum()).await?;
			let sql = std::str::from_utf8(step.bytes())
				.map_err(|_| AppManagementError::Invalid("migration SQL must be UTF-8".into()))?;

			// Both records must commit before DDL, which may commit independently.
			let mut transaction = guard.connection().begin().await?;
			sqlx::query("UPDATE db3_apps SET state='failed' WHERE owner=?")
				.bind(path)
				.execute(&mut *transaction)
				.await?;
			mark_reversal(&mut transaction, path, step, "applied", "reverting").await?;
			transaction.commit().await?;

			if let Err(error) = sqlx::Executor::execute(guard.connection(), sql).await {
				let _ = mark_reversal(
					guard.connection(),
					path,
					step,
					"reverting",
					"rollback_failed",
				)
				.await;
				return Err(error.into());
			}
			mark_reversal(guard.connection(), path, step, "reverting", "rolled_back").await?;
			Ok(step.id().to_owned())
		}
		.await;
		guard.finish(result).await
	}

	/// Records an explicitly inspected uncertain reverse outcome without executing or rewriting SQL.
	pub async fn repair_rollback(
		&self,
		path: &str,
		id: &str,
		expected_checksum: &str,
		decision: RollbackRepair,
	) -> Result<(), AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let set = migration_set(&owner, definition)?;
		let asset = set
			.migrations()
			.iter()
			.find(|asset| asset.id() == id)
			.ok_or_else(|| AppManagementError::Invalid("unknown reverse repair target".into()))?;
		if asset.checksum() != expected_checksum || asset.down().is_none() {
			return Err(AppManagementError::Invalid(
				"reverse repair requires the exact authored source checksum".into(),
			));
		}
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			let rows = installations(guard.connection()).await?;
			let installed = exact_installation(path, definition, &set, &rows)?;
			if installed.status.state == InstallationState::Enabled {
				return Err(AppManagementError::Invalid(format!(
					"app {path} has no quarantined reversal to repair"
				)));
			}
			ensure_no_outstanding(guard.connection(), path).await?;
			let status = match decision {
				RollbackRepair::RolledBackAfterInspection => "rolled_back",
				RollbackRepair::AppliedAfterInspectedRestoration => "applied",
			};
			let updated = sqlx::query(
				"UPDATE db3_app_migrations SET status=? WHERE owner=? AND migration_id=?
				 AND checksum=? AND status IN('reverting','rollback_failed')",
			)
			.bind(status)
			.bind(path)
			.bind(id)
			.bind(expected_checksum)
			.execute(guard.connection())
			.await?;
			if updated.rows_affected() != 1 {
				return Err(AppManagementError::Invalid(
					"reverse repair requires one matching uncertain reversal".into(),
				));
			}
			Ok(())
		}
		.await;
		guard.finish(result).await
	}
}

/// Binds a destructive change to the exact durable release and compatibility declaration.
fn exact_installation<'a>(
	path: &str,
	definition: &AppDefinition,
	set: &MigrationSet,
	rows: &'a [InstallationRow],
) -> Result<&'a InstallationRow, AppManagementError> {
	let installed = rows
		.iter()
		.find(|row| row.status.owner == path)
		.ok_or_else(|| {
			AppManagementError::Invalid("rollback requires an installed history".into())
		})?;
	installed.require_settled()?;
	if installed.status.version != *set.release() {
		return Err(AppManagementError::Invalid(format!(
			"app {path} requires the exact installed release {}",
			installed.status.version
		)));
	}
	verify_metadata(definition, installed)?;
	Ok(installed)
}

/// Transitions only the exact migration associated with the recorded reversal.
async fn mark_reversal(
	connection: &mut MySqlConnection,
	path: &str,
	step: &crate::db::migrations::MigrationStep,
	previous: &str,
	next: &str,
) -> Result<(), AppManagementError> {
	let result = sqlx::query(
		"UPDATE db3_app_migrations SET status=? WHERE owner=? AND migration_id=?
		 AND checksum=? AND status=?",
	)
	.bind(next)
	.bind(path)
	.bind(step.id())
	.bind(step.checksum())
	.bind(previous)
	.execute(connection)
	.await?;
	if result.rows_affected() != 1 {
		return Err(AppManagementError::Invalid(format!(
			"reversal of {path}/{} ({}) could not record {next}",
			step.id(),
			step.checksum()
		)));
	}
	Ok(())
}
