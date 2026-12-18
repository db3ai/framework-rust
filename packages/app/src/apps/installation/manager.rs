//! App installation, retained-data uninstall and validated runtime boot.

#[path = "expand.rs"]
mod expand;
#[path = "baseline.rs"]
mod baseline;
#[path = "rollback.rs"]
mod rollback;
#[path = "work.rs"]
mod work;
pub use rollback::RollbackRepair;
pub use baseline::{InstallationMigrationResult, MigrationBaseline};

use sqlx::{Connection, MySqlConnection, Row};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use super::super::plugins::storage as plugin_storage;
use super::super::{AppDefinition, AppDescription, AppInventory, AppPath, Apps, InventoryManifest, InventoryMetadata};
use super::storage::{
	acquire_lock, history, initialize_release_metadata, installations, table_exists, InstallationRow, MaintenanceGuard,
};
use super::{
	AppManagementError, InstallationState, InstallationStatus, MigrationRepair,
	RecoveryConfirmation, RuntimeSession,
};
use crate::db::migrations::{MigrationPlan, MigrationPolicy, MigrationScope, MigrationSet, ReleaseVersion};
use crate::db::Database;

/// Coordinates trusted compiled app definitions with one database's durable installation state.
///
/// Mutations use a database-wide maintenance lock. Offline installation and
/// removal require all registered runtimes to stop. Reviewed expansions can
/// run while compatible processes use the app. Runtime boot never runs DDL.
pub struct AppManager {
	database: Database,
	apps: Apps,
}

impl AppManager {
	/// Binds an inert catalogue to the existing host's database without opening resources.
	pub fn new(database: Database, apps: Apps) -> Self {
		Self { database, apps }
	}

	/// Returns the detached compiled catalogue used for startup and administration.
	pub fn catalogue(&self) -> Vec<AppDescription> {
		self.apps.describe()
	}

	/// Creates framework metadata explicitly under quiescent maintenance admission.
	pub async fn initialize(&self) -> Result<(), AppManagementError> {
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			for statement in [
				"CREATE TABLE IF NOT EXISTS db3_apps (owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, version VARCHAR(64) NOT NULL, api_version INT UNSIGNED NOT NULL, state VARCHAR(16) NOT NULL, required_apps LONGTEXT NOT NULL, optional_apps LONGTEXT NOT NULL, updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)) ENGINE=InnoDB",
				"CREATE TABLE IF NOT EXISTS db3_app_migrations (owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, migration_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, status VARCHAR(16) NOT NULL, updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), PRIMARY KEY(owner,migration_id)) ENGINE=InnoDB",
				"CREATE TABLE IF NOT EXISTS db3_app_runtimes (id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, lock_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE, started_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB",
			] { sqlx::query(statement).execute(guard.connection()).await?; }
			initialize_release_metadata(guard.connection()).await?;
			expand::initialize(guard.connection()).await?;
			plugin_storage::initialize(guard.connection()).await?;
			Ok(())
		}
		.await;
		guard.finish(result).await
	}

	/// Returns persisted installation states without executing app code or migrations.
	pub async fn status(&self) -> Result<Vec<InstallationStatus>, AppManagementError> {
		let mut connection = self.database.pool().acquire().await?;
		Ok(installations(&mut connection)
			.await?
			.into_iter()
			.map(|row| row.status)
			.collect())
	}

	/// Lists source definitions and retained metadata without starting app services.
	pub async fn describe(&self) -> Result<Vec<AppInventory>, AppManagementError> {
		self.describe_with(None).await
	}

	/// Lists the catalogue while holding admission to the host's matching runtime.
	pub async fn describe_running(&self, runtime: &Arc<RuntimeSession>) -> Result<Vec<AppInventory>, AppManagementError> {
		let _permit = runtime.enter()?;
		self.describe_with(Some(runtime)).await
	}

	/// Projects a single durable snapshot and the optionally admitted feature set.
	async fn describe_with(&self, runtime: Option<&RuntimeSession>) -> Result<Vec<AppInventory>, AppManagementError> {
		let mut connection = self.database.pool().acquire().await?;
		let rows = installations(&mut connection).await?;
		let active: HashSet<_> = runtime.into_iter().flat_map(|runtime| runtime.active_apps().definitions())
			.map(|(path, _)| path.as_str()).collect();
		let mut descriptions: BTreeMap<_, _> = self.apps.inventory().into_iter().map(|(id, metadata)| {
			let entry = AppInventory {
				metadata, registered: true, state: "available", ready: false, installed_version: None, expanding_to: None,
			};
			(id, entry)
		}).collect();
		for row in rows {
			let status = &row.status;
			let id = &status.owner;
			let version = status.version.to_string();
			let state = status.state.as_str();
			let expanding_to = status.expanding_to.map(|version| version.to_string());
			if let Some(app) = descriptions.get_mut(id) {
				app.ready = active.contains(id.as_str());
				app.state = state;
				app.installed_version = Some(version);
				app.expanding_to = expanding_to;
			} else {
				let metadata = row.retained_description()?.unwrap_or_else(|| legacy_description(&row.status, row.requires, row.optional));
				descriptions.insert(id.clone(), AppInventory {
					metadata, registered: false, state, ready: false, installed_version: Some(version), expanding_to,
				});
			}
		}
		Ok(descriptions.into_values().collect())
	}

	/// Returns the app release declared by the current executable's migration catalogue.
	pub fn compiled_release(&self, path: &str) -> Result<ReleaseVersion, AppManagementError> {
		let owner = AppPath::new(path)?;
		let set = migration_set(&owner, self.definition(&owner)?)?;
		Ok(*set.release())
	}

	/// Verifies a persisted release and its source checksums without starting an app process.
	pub async fn check_installed(&self, path: &str) -> Result<InstallationStatus, AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let mut guard = MaintenanceGuard::acquire_runtime(&self.database).await?;
		let result = async {
			let rows = installations(guard.connection()).await?;
			let row = rows.into_iter().find(|row| row.status.owner == path && row.status.state == InstallationState::Enabled)
				.ok_or_else(|| AppManagementError::Invalid(format!("app {path} has no enabled release")))?;
			verify_installed_release(guard.connection(), &owner, definition, &row).await?;
			Ok(row.status)
		}.await;
		guard.finish(result).await
	}

	/// Applies reviewed pending up assets and enables the app after every check succeeds.
	///
	/// The app is marked failed before the first schema change. Each step records
	/// pending before SQL and applied after SQL. Cancellation or partial MariaDB DDL
	/// therefore requires explicit inspected repair, never a blind retry.
	pub async fn install(
		&self,
		path: &str,
		policy: MigrationPolicy,
	) -> Result<InstallationStatus, AppManagementError> {
		Ok(self.install_internal(path, policy, None).await?.installation)
	}

	/// Adopts a matching untracked app or runs the ordinary installation path for a fresh or tracked app.
	pub async fn install_with_baseline(
		&self,
		path: &str,
		policy: MigrationPolicy,
		baseline: &MigrationBaseline<'_>,
	) -> Result<InstallationMigrationResult, AppManagementError> {
		self.install_internal(path, policy, Some(baseline)).await
	}

	/// Selects adoption or reviewed DDL while holding the same maintenance and runtime fence.
	async fn install_internal(
		&self,
		path: &str,
		policy: MigrationPolicy,
		baseline: Option<&MigrationBaseline<'_>>,
	) -> Result<InstallationMigrationResult, AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let set = migration_set(&owner, definition)?;
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			let rows = installations(guard.connection()).await?;
			validate_install_dependencies(&owner, definition, &rows)?;
			let previous = rows.iter().find(|row| row.status.owner == path);
			if let Some(row) = previous {
				row.require_settled()?;
			}
			if previous.is_some_and(|row| row.status.version == *set.release()) {
				plugin_storage::verify(
					guard.connection(),
					path,
					definition.manifest.plugin.as_ref(),
				)
				.await?;
			}
			let history = history(
				guard.connection(),
				path,
				previous.map(|row| row.status.version),
			)
			.await?;
			let adopt = match baseline {
				Some(baseline) if previous.is_none() && history.entries().is_empty() && !set.migrations().is_empty() =>
					baseline.matches(guard.connection(), definition).await?,
				_ => false,
			};
			let plan = if adopt { None } else { Some(set.plan_install(&history, policy)?) };
			work::reconcile_offline(guard.connection(), &owner, Some(definition), false).await?;
			initialize_release_metadata(guard.connection()).await?;
			expand::initialize(guard.connection()).await?;
			plugin_storage::initialize(guard.connection()).await?;
			if let Some(plan) = plan {
				let installation = apply_installation(guard.connection(), &owner, definition, &set, &plan, false).await?;
				let applied = plan.steps().iter().map(|step| step.id().into()).collect();
				Ok(InstallationMigrationResult { installation, applied, baselined: Vec::new() })
			} else {
				baseline::record(guard.connection(), &owner, definition, &set).await
			}
		}
		.await;
		guard.finish(result).await
	}

	/// Disables durable registration while retaining every app table and migration fingerprint.
	///
	/// Dependants and installed children must be uninstalled first. Unstarted
	/// worker-managed schedules are retired with the installation. Other active
	/// work must drain before removal. App tables and migration history are retained.
	pub async fn uninstall(&self, path: &str) -> Result<(), AppManagementError> {
		self.withdraw(path, InstallationState::Uninstalled).await
	}

	/// Disables the installed release and retires only waiting schedules that are safe to remove.
	pub async fn disable(&self, path: &str) -> Result<(), AppManagementError> {
		self.withdraw(path, InstallationState::Disabled).await
	}

	/// Enables an existing release after rechecking its dependencies and retained schema.
	pub async fn enable(&self, path: &str) -> Result<(), AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			let rows = installations(guard.connection()).await?;
			let row = rows
				.iter()
				.find(|row| {
					row.status.owner == path
						&& matches!(
							row.status.state,
							InstallationState::Disabled | InstallationState::Enabled
						)
				})
				.ok_or_else(|| {
					AppManagementError::Invalid(format!("install app {path} before enabling it"))
				})?;
			validate_install_dependencies(&owner, definition, &rows)?;
			verify_installed_release(guard.connection(), &owner, definition, row).await?;
			sqlx::query("UPDATE db3_apps SET state='enabled' WHERE owner=?")
				.bind(path)
				.execute(guard.connection())
				.await?;
			Ok(())
		}
		.await;
		guard.finish(result).await
	}

	/// Applies a reversible enablement withdrawal under the durable maintenance fence.
	async fn withdraw(
		&self,
		path: &str,
		target: InstallationState,
	) -> Result<(), AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.ensure_quiescent().await?;
			let rows = installations(guard.connection()).await?;
			let row = rows.iter().find(|row| row.status.owner == path);
			if let Some(row) = row {
				row.require_settled()?;
			}
			let existing = row.map(|row| row.status.state);
			if existing == Some(target)
				|| existing.is_none() && target == InstallationState::Uninstalled
			{
				return Ok(());
			}
			if target == InstallationState::Disabled && existing != Some(InstallationState::Enabled)
			{
				return Err(AppManagementError::Invalid(format!(
					"install app {path} before disabling it"
				)));
			}
			let child_prefix = format!("{path}/");
			for row in &rows {
				if row.status.state != InstallationState::Uninstalled
					&& (target != InstallationState::Disabled
						|| row.status.state == InstallationState::Enabled)
					&& row.status.owner != path
					&& (row.requires.contains_key(path)
						|| row.status.owner.starts_with(&child_prefix))
				{
					return Err(AppManagementError::Invalid(format!(
						"{} depends on {path}. Withdraw that app first.",
						row.status.owner
					)));
				}
			}
			let capture = row.is_some_and(|row| row.description.is_none()
				&& definition.manifest.version == row.status.version.to_string());
			let description = if capture {
				initialize_release_metadata(guard.connection()).await?;
				Some(encode_description(&owner, definition)?)
			} else {
				None
			};
			// A failed or refused uninstall must retain both scheduled receipts and
			// the app state. A new runtime cannot enter while the guard is held.
			let mut transaction = guard.connection().begin().await?;
			work::reconcile_offline(&mut transaction, &owner, None, true).await?;
			if target == InstallationState::Uninstalled {
				if let Some(hook) = &definition.lifecycle.before_uninstall {
					hook(&mut transaction).await.map_err(|error| {
						AppManagementError::hook(path, "before uninstall", error)
					})?;
				}
			}
			sqlx::query("UPDATE db3_apps SET state=? WHERE owner=?")
				.bind(target.as_str())
				.bind(path)
				.execute(&mut *transaction)
				.await?;
			if let Some(description) = description {
				sqlx::query("UPDATE db3_apps SET public_description=? WHERE owner=?")
					.bind(description).bind(path).execute(&mut *transaction).await?;
			}
			transaction.commit().await?;
			Ok(())
		}
		.await;
		guard.finish(result).await
	}

	/// Validates the enabled code and history, registers one process and starts admitted app resources.
	pub async fn start_runtime(&self) -> Result<Arc<RuntimeSession>, AppManagementError> {
		let mut guard = MaintenanceGuard::acquire_runtime(&self.database).await?;
		let prepared = async {
			let rows = installations(guard.connection()).await?;
			let mut owners = Vec::new();
			let mut contracts = BTreeMap::new();
			for row in &rows {
				if row.status.state != InstallationState::Enabled {
					continue;
				}
				let owner = AppPath::new(&row.status.owner)?;
				let definition = self.definition(&owner)?;
				verify_installed_release(guard.connection(), &owner, definition, row).await?;
				owners.push(row.status.owner.as_str());
				contracts.insert(row.status.owner.clone(), expand::work_hash(definition));
			}
			let active = self.apps.activate(&owners)?;
			let id = ulid::Ulid::new().to_string();
			let lock_name = format!("db3_runtime_{id}");
			acquire_lock(guard.connection(), &lock_name).await?;
			expand::register_runtime(guard.connection(), &id, &lock_name, &contracts).await?;
			Ok::<_, AppManagementError>((id, active))
		}
		.await;
		let (id, active) = match prepared {
			Ok(prepared) => prepared,
			Err(error) => return guard.finish(Err(error)).await,
		};
		let connection = guard.release_into_connection().await?;
		Arc::new(RuntimeSession::new(
			id,
			self.database.clone(),
			active,
			connection,
		))
		.start()
		.await
	}

	/// Reserves an online change only while the host is the sole runtime and no expansion is pending.
	pub(crate) async fn reserve_online_change(&self, id: &str) -> Result<MaintenanceGuard, AppManagementError> {
		let mut guard = MaintenanceGuard::acquire_runtime(&self.database).await?;
		let result = async {
			let rows: Vec<(String, bool)> = sqlx::query_as(
				"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4),IS_USED_LOCK(lock_name) IS NOT NULL FROM db3_app_runtimes",
			).fetch_all(guard.connection()).await?;
			if !matches!(rows.as_slice(), [(owner, true)] if owner == id) {
				return Err(AppManagementError::RuntimesPresent);
			}
			for app in installations(guard.connection()).await? {
				app.require_settled()?;
			}
			Ok(())
		}.await;
		match result {
			Ok(()) => guard.reserve_handoff().await,
			Err(error) => guard.finish(Err(error)).await,
		}
	}

	/// Preflights the compiled id before draining an online host.
	pub(crate) fn require_managed_app(&self, id: &str) -> Result<(), AppManagementError> {
		self.definition(&AppPath::new(id)?)?;
		Ok(())
	}

	/// Lists durable runtime markers, including uncertain processes needing operator inspection.
	pub async fn runtime_ids(&self) -> Result<Vec<String>, AppManagementError> {
		Ok(sqlx::query_scalar(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) FROM db3_app_runtimes ORDER BY id",
		)
		.fetch_all(self.database.executor())
		.await?)
	}

	/// Removes an unclean marker only after explicit stop confirmation and proof its lock is absent.
	pub async fn recover_runtime(
		&self,
		id: &str,
		_confirmation: RecoveryConfirmation,
	) -> Result<(), AppManagementError> {
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			let lock: Option<String> = sqlx::query_scalar(
				"SELECT CAST(lock_name AS CHAR CHARACTER SET utf8mb4) FROM db3_app_runtimes WHERE id=?",
			)
			.bind(id)
			.fetch_optional(guard.connection())
			.await?;
			if let Some(lock) = lock {
				let held: Option<i64> = sqlx::query_scalar("SELECT IS_USED_LOCK(?)")
					.bind(lock)
					.fetch_one(guard.connection())
					.await?;
				if held.is_some() {
					return Err(AppManagementError::Invalid(
						"runtime still owns its live process lock".into(),
					));
				}
				sqlx::query("DELETE FROM db3_app_runtimes WHERE id=?")
					.bind(id)
					.execute(guard.connection())
					.await?;
			}
			Ok(())
		}
		.await;
		guard.finish(result).await
	}

	/// Records inspected completion of an uncertain migration; never executes or rewrites its asset.
	///
	/// An offline install needs stopped processes. A staged expansion can be
	/// repaired by its exact target while previously admitted runtime work continues.
	pub async fn repair_migration(
		&self,
		path: &str,
		id: &str,
		expected_checksum: &str,
		_decision: MigrationRepair,
	) -> Result<(), AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let set = migration_set(&owner, definition)?;
		let asset = set
			.migrations()
			.iter()
			.find(|asset| asset.id() == id)
			.ok_or_else(|| AppManagementError::Invalid("unknown migration repair target".into()))?;
		if asset.checksum() != expected_checksum {
			return Err(AppManagementError::Invalid(
				"repair checksum does not match immutable source".into(),
			));
		}
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			let rows = installations(guard.connection()).await?;
			if let Some(row) = rows.iter().find(|row| row.status.owner == path && row.expansion.is_some()) {
				expand::verify_expansion_repair(guard.connection(), &owner, definition, &set, row, id).await?;
			} else {
				guard.ensure_quiescent().await?;
			}
			let result = sqlx::query("UPDATE db3_app_migrations SET status='applied' WHERE owner=? AND migration_id=? AND checksum=? AND status IN ('pending','failed')")
				.bind(path).bind(id).bind(expected_checksum).execute(guard.connection()).await?;
			if result.rows_affected() != 1 {
				return Err(AppManagementError::Invalid(
					"repair requires one matching uncertain migration".into(),
				));
			}
			Ok(())
		}
		.await;
		guard.finish(result).await
	}

	/// Resolves compiled code while enforcing the durable ledger's owner-key bound.
	fn definition(&self, owner: &AppPath) -> Result<&AppDefinition, AppManagementError> {
		if owner.as_str().len() > 255 {
			return Err(AppManagementError::Invalid(
				"app path exceeds durable owner-key length".into(),
			));
		}
		self.apps.definition(owner).ok_or_else(|| {
			AppManagementError::Invalid(format!(
				"compiled app {owner} is missing; restore its code before management or boot"
			))
		})
	}
}

/// Applies reviewed up assets under the held maintenance lock and seals the resulting release.
async fn apply_installation(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
	plan: &MigrationPlan,
	keep_previous: bool,
) -> Result<InstallationStatus, AppManagementError> {
	if !keep_previous {
		store_installation(connection, owner, definition, set).await?;
	}
	let path = owner.as_str();
	for step in plan.steps() {
		let sql = std::str::from_utf8(step.bytes())
			.map_err(|_| AppManagementError::Invalid("migration SQL must be UTF-8".into()))?;
		sqlx::query("INSERT INTO db3_app_migrations (owner,migration_id,checksum,status) VALUES (?,?,?,'pending') ON DUPLICATE KEY UPDATE status='pending'")
			.bind(path).bind(step.id()).bind(step.checksum()).execute(&mut *connection).await?;
		if let Err(error) = sqlx::Executor::execute(&mut *connection, sql).await {
			// The connection may itself have failed; a retained pending row is equally fail-closed.
			let _ = sqlx::query("UPDATE db3_app_migrations SET status='failed' WHERE owner=? AND migration_id=? AND checksum=? AND status='pending'")
				.bind(path).bind(step.id()).bind(step.checksum()).execute(&mut *connection).await;
			return Err(error.into());
		}
		let completed = sqlx::query("UPDATE db3_app_migrations SET status='applied' WHERE owner=? AND migration_id=? AND checksum=? AND status='pending'")
			.bind(path).bind(step.id()).bind(step.checksum()).execute(&mut *connection).await?;
		if completed.rows_affected() != 1 {
			return Err(AppManagementError::Invalid(
				"pending migration changed during execution".into(),
			));
		}
	}
	verify_models(connection, definition).await?;
	expand::commit_release(connection, owner, definition, set, keep_previous).await
}

/// Records the compiled installation metadata as in-progress until the release is sealed.
async fn store_installation(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
) -> Result<(), AppManagementError> {
	let required = serde_json::to_string(&definition.manifest.requires)
		.expect("map serialization cannot fail");
	let optional = serde_json::to_string(&definition.manifest.optional)
		.expect("map serialization cannot fail");
	let description = encode_description(owner, definition)?;
	sqlx::query("INSERT INTO db3_apps (owner,version,api_version,state,required_apps,optional_apps,public_description) VALUES (?,?,?,'failed',?,?,?) ON DUPLICATE KEY UPDATE version=VALUES(version),api_version=VALUES(api_version),state='failed',required_apps=VALUES(required_apps),optional_apps=VALUES(optional_apps),public_description=VALUES(public_description)")
		.bind(owner.as_str()).bind(set.release().to_string()).bind(definition.manifest.api_version).bind(required).bind(optional).bind(description)
		.execute(connection).await?;
	Ok(())
}

/// Encodes only serializable public metadata for the installation row.
fn encode_description(owner: &AppPath, definition: &AppDefinition) -> Result<String, AppManagementError> {
	serde_json::to_string(&InventoryMetadata::compile(owner, definition))
		.map_err(|_| AppManagementError::Invalid("cannot encode app description".into()))
}

/// Reports facts retained by installations created before description snapshots existed.
fn legacy_description(status: &InstallationStatus, requires: BTreeMap<String, u32>, optional: BTreeMap<String, u32>) -> InventoryMetadata {
	InventoryMetadata {
		manifest: InventoryManifest {
			id: status.owner.clone(), name: status.owner.clone(), version: status.version.to_string(),
			description: None, icon: None, api_version: status.api_version, requires, optional,
			contract: None, navigation: None, plugin: None,
		},
		models: Vec::new(), routes: Vec::new(), jobs: Vec::new(), schedules: Vec::new(),
	}
}

/// Represents even a model-free app with an empty immutable migration set.
fn migration_set(
	owner: &AppPath,
	definition: &AppDefinition,
) -> Result<MigrationSet, AppManagementError> {
	match &definition.migrations {
		Some(set) => Ok(set.clone()),
		None => Ok(MigrationSet::new(
			MigrationScope::new(owner.as_str())?,
			definition.manifest.version.parse()?,
			Vec::new(),
		)?),
	}
}

/// Checks the exact admitted release, authored history and required live schema before enablement.
async fn verify_installed_release(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	row: &InstallationRow,
) -> Result<(), AppManagementError> {
	row.require_settled()?;
	let set = migration_set(owner, definition)?;
	verify_metadata(definition, row)?;
	plugin_storage::verify(
		connection,
		owner.as_str(),
		definition.manifest.plugin.as_ref(),
	)
	.await?;
	if *set.release() > row.status.version {
		return Err(AppManagementError::Invalid(format!(
			"compiled app {owner} requires migration before startup"
		)));
	}
	let history = history(connection, owner.as_str(), Some(row.status.version)).await?;
	let history = if *set.release() < row.status.version {
		expand::compatible_history(connection, definition, &set, row.status.version, &history)
			.await?
	} else {
		history
	};
	let plan = set.plan_install(&history, MigrationPolicy::default())?;
	if !plan.steps().is_empty() {
		return Err(AppManagementError::Invalid(format!(
			"app {owner} has pending migrations. Install it explicitly."
		)));
	}
	verify_models(connection, definition).await
}

/// Ensures an upgrade or startup preserves the installed public API and dependencies.
fn verify_metadata(
	definition: &AppDefinition,
	installed: &InstallationRow,
) -> Result<(), AppManagementError> {
	if definition.manifest.api_version != installed.status.api_version
		|| definition.manifest.requires != installed.requires
		|| definition.manifest.optional != installed.optional
	{
		return Err(AppManagementError::Invalid(format!(
			"installed metadata differs from compiled app {}",
			installed.status.owner
		)));
	}
	Ok(())
}

/// Validates required parents/dependencies and prevents incompatible installed dependants.
fn validate_install_dependencies(
	owner: &AppPath,
	definition: &AppDefinition,
	rows: &[InstallationRow],
) -> Result<(), AppManagementError> {
	let enabled: BTreeMap<_, _> = rows
		.iter()
		.filter(|row| row.status.state == InstallationState::Enabled)
		.map(|row| (row.status.owner.as_str(), row))
		.collect();
	if let Some(parent) = owner.parent() {
		if !enabled.contains_key(parent.as_str()) {
			return Err(AppManagementError::Invalid(format!(
				"install parent {parent} first"
			)));
		}
	}
	for (dependency, generation) in &definition.manifest.requires {
		if enabled
			.get(dependency.as_str())
			.is_none_or(|row| row.status.api_version != *generation)
		{
			return Err(AppManagementError::Invalid(format!(
				"required app {dependency} is not installed with API generation {generation}"
			)));
		}
	}
	for (dependency, generation) in &definition.manifest.optional {
		if let Some(row) = rows.iter().find(|row| {
			row.status.owner == *dependency && row.status.state != InstallationState::Uninstalled
		}) {
			if row.status.api_version != *generation {
				return Err(AppManagementError::Invalid(format!(
					"optional app {dependency} has an incompatible installed API"
				)));
			}
		}
	}
	for row in rows {
		if row.status.state == InstallationState::Uninstalled {
			continue;
		}
		if row
			.requires
			.get(owner.as_str())
			.or_else(|| row.optional.get(owner.as_str()))
			.is_some_and(|generation| *generation != definition.manifest.api_version)
		{
			return Err(AppManagementError::Invalid(format!(
				"installed app {} requires another API generation of {owner}",
				row.status.owner
			)));
		}
	}
	Ok(())
}

/// Requires an entirely drained owner before authorizing a destructive schema reversal.
async fn ensure_no_outstanding(
	connection: &mut MySqlConnection,
	owner: &str,
) -> Result<(), AppManagementError> {
	for (table, sql) in [
		(
			"db3_queue_jobs",
			"SELECT COUNT(*) FROM db3_queue_jobs WHERE owner=? AND status IN ('pending','running')",
		),
		(
			"db3_schedule_occurrences",
			"SELECT COUNT(*) FROM db3_schedule_occurrences WHERE owner=? AND status='pending'",
		),
	] {
		if table_exists(connection, table).await? {
			let count: i64 = sqlx::query_scalar(sql)
				.bind(owner)
				.fetch_one(&mut *connection)
				.await?;
			if count != 0 {
				return Err(AppManagementError::Invalid(format!(
					"app {owner} has outstanding durable work in {table}"
				)));
			}
		}
	}
	work::verify_chain_jobs(connection, owner, &Default::default()).await
}

/// Confirms every declared model table and column exists before marking installation bootable.
///
/// This checks the minimum structural contract, not full type/index/default drift.
async fn verify_models(
	connection: &mut MySqlConnection,
	definition: &AppDefinition,
) -> Result<(), AppManagementError> {
	for model in &definition.models {
		let rows = sqlx::query("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?")
			.bind(model.model.table()).fetch_all(&mut *connection).await?;
		let columns = rows
			.into_iter()
			.map(|row| row.try_get::<String, _>("COLUMN_NAME"))
			.collect::<Result<HashSet<_>, _>>()?;
		if model
			.model
			.schemas()
			.iter()
			.flat_map(|schema| &schema.columns)
			.any(|column| !columns.contains(&column.name))
		{
			return Err(AppManagementError::Invalid(format!(
				"model {} has missing table/columns after migration",
				model.name
			)));
		}
	}
	Ok(())
}
