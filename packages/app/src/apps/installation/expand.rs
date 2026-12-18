//! Reviewed schema expansions and compatible previous-release admission.

use super::*;
use super::super::storage::PendingExpansion;
use crate::db::migrations::{HistoryEntry, HistoryStatus, MigrationHistory, ReleaseVersion};
use sha2::{Digest, Sha256};
use sqlx::Connection;

/// Creates the durable records used for compatibility checks and runtime admission.
pub(super) async fn initialize(connection: &mut MySqlConnection) -> Result<(), AppManagementError> {
	for statement in [
		"CREATE TABLE IF NOT EXISTS db3_app_schema_releases (owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, version VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, migration_count INT UNSIGNED NOT NULL, migration_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, work_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, PRIMARY KEY(owner, version)) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS db3_app_runtime_contracts (runtime_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, work_contracts LONGTEXT NOT NULL, FOREIGN KEY(runtime_id) REFERENCES db3_app_runtimes(id) ON DELETE CASCADE) ENGINE=InnoDB",
	] {
		sqlx::query(statement).execute(&mut *connection).await?;
	}
	Ok(())
}

impl AppManager {
	/// Prepares a compatible release while previous runtimes may serve traffic.
	///
	/// The installed app and all admitted consumers must agree on durable job and
	/// schedule declarations. Older release records are retained for binary rollback
	/// after every verified expansion or code-only update. Offline installation starts
	/// a new compatibility set.
	pub async fn expand(&self, path: &str) -> Result<InstallationStatus, AppManagementError> {
		let owner = AppPath::new(path)?;
		let definition = self.definition(&owner)?;
		let set = migration_set(&owner, definition)?;
		let mut guard = MaintenanceGuard::acquire(&self.database).await?;
		let result = async {
			guard.require_no_handoff().await?;
			let connection = guard.connection();
			let rows = installations(connection).await?;
			let installed = rows
				.iter()
				.find(|row| {
					row.status.owner == path && row.status.state == InstallationState::Enabled
				})
				.ok_or_else(|| {
					AppManagementError::Invalid("expansion requires an enabled app".into())
				})?;
			let target = staged_target(&owner, definition, &set)?;
			if let Some(staged) = &installed.expansion {
				if *staged != target {
					return Err(staged.refusal(path));
				}
			}
			verify_metadata(definition, installed)?;
			plugin_storage::verify(connection, path, definition.manifest.plugin.as_ref()).await?;
			validate_install_dependencies(&owner, definition, &rows)?;
			let history = history(connection, path, Some(installed.status.version)).await?;
			let plan = set.plan_expand(&history)?;
			if set.release() == &installed.status.version && plan.steps().is_empty() {
				verify_models(connection, definition).await?;
				return Ok(installed.status.clone());
			}
			if set.release() == &installed.status.version {
				return Err(AppManagementError::Invalid(
					"pending expansion assets require a newer app release".into(),
				));
			}
			if definition.lifecycle.after_install.is_some() {
				return Err(AppManagementError::OfflineSetupRequired(path.into()));
			}
			let work = work_hash(definition);
			if installed.expansion.is_some() {
				certified_prefix(connection, path, installed.status.version, history.entries(), &work).await?;
			} else {
				verify_release(connection, path, installed.status.version, history.entries(), &work).await?;
			}
			verify_runtime_work(connection, path, &work).await?;
			let jobs = work::declared_jobs(&owner, definition);
			work::verify_pending_jobs(connection, &owner, &jobs, false).await?;
			initialize_release_metadata(connection).await?;
			if plan.steps().is_empty() {
				verify_models(connection, definition).await?;
				return commit_release(connection, &owner, definition, &set, true).await;
			}
			if installed.expansion.is_none() {
				// The serving version and its admission record survive every DDL step.
				// New runtimes wait until this exact target can be published atomically.
				let recorded = sqlx::query(
					"UPDATE db3_apps SET pending_expansion=?
					WHERE owner=? AND version=? AND state='enabled' AND pending_expansion IS NULL",
				).bind(target.encode()).bind(path).bind(installed.status.version.to_string())
					.execute(&mut *connection).await?;
				if recorded.rows_affected() != 1 {
					return Err(AppManagementError::Invalid("serving release changed before staging expansion".into()));
				}
			}
			apply_installation(connection, &owner, definition, &set, &plan, true).await
		}
		.await;
		guard.finish(result).await
	}
}

/// Seals the candidate's public identity and immutable migration and work declarations.
fn staged_target(owner: &AppPath, definition: &AppDefinition, set: &MigrationSet) -> Result<PendingExpansion, AppManagementError> {
	let migrations: Vec<_> = set.migrations().iter().map(|migration| (migration.id(), migration.checksum())).collect();
	let encoded = serde_json::to_vec(&(
		InventoryMetadata::compile(owner, definition), migrations, work_hash(definition),
		definition.lifecycle.after_install.is_some(),
	)).map_err(|_| AppManagementError::Invalid("cannot encode staged expansion".into()))?;
	let mut digest = Sha256::new();
	digest.update(b"db3-app-pending-expansion-v1\0");
	digest.update(encoded);
	Ok(PendingExpansion { version: *set.release(), fingerprint: format!("{:x}", digest.finalize()) })
}

/// Authorizes acknowledgment only for the staged target's next uncertain forward asset.
pub(super) async fn verify_expansion_repair(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
	row: &InstallationRow,
	migration_id: &str,
) -> Result<(), AppManagementError> {
	let path = owner.as_str();
	let staged = row.expansion.as_ref()
		.ok_or_else(|| AppManagementError::Invalid("no staged expansion to repair".into()))?;
	if *staged != staged_target(owner, definition, set)? {
		return Err(staged.refusal(path));
	}
	verify_metadata(definition, row)?;
	let work = work_hash(definition);
	let ledger = history(connection, path, Some(row.status.version)).await?;
	let previous = certified_prefix(connection, path, row.status.version, ledger.entries(), &work).await?;
	let uncertain = ledger.entries()[previous..].iter().find(|entry| entry.status != HistoryStatus::Applied);
	if !uncertain.is_some_and(|entry| entry.id == migration_id && matches!(entry.status, HistoryStatus::Pending | HistoryStatus::Failed)) {
		return Err(AppManagementError::Invalid("repair requires the first uncertain forward asset of the staged expansion".into()));
	}
	verify_runtime_work(connection, path, &work).await
}

/// Requires one matching durable contract from every process that could use the app.
async fn verify_runtime_work(
	connection: &mut MySqlConnection,
	owner: &str,
	work: &str,
) -> Result<(), AppManagementError> {
	if !table_exists(connection, "db3_app_runtime_contracts").await? {
		return Err(AppManagementError::Invalid(
			"initialize the app metadata before an expansion".into(),
		));
	}
	let records: Vec<Option<String>> = sqlx::query_scalar(
		"SELECT c.work_contracts FROM db3_app_runtimes r LEFT JOIN db3_app_runtime_contracts c ON c.runtime_id=r.id",
	).fetch_all(connection).await?;
	for record in records {
		let Some(record) = record else {
			return Err(AppManagementError::RuntimesPresent);
		};
		let contracts: BTreeMap<String, String> = serde_json::from_str(&record)
			.map_err(|_| AppManagementError::Invalid("invalid runtime work declarations".into()))?;
		if contracts.get(owner).map(String::as_str) != Some(work) {
			return Err(AppManagementError::Invalid(format!(
				"a running release has different durable work declarations for {owner}"
			)));
		}
	}
	Ok(())
}

/// Finalizes the enabled installation and its rollback eligibility together.
pub(super) async fn commit_release(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
	keep_previous: bool,
) -> Result<InstallationStatus, AppManagementError> {
	// Hook writes, schedule retirement and verified release eligibility must commit with enablement.
	let mut transaction = connection.begin().await?;
	let installed = seal_release(&mut transaction, owner, definition, set, keep_previous).await?;
	transaction.commit().await?;
	Ok(installed)
}

/// Writes enabled release metadata into the caller's existing transaction.
pub(super) async fn seal_release(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
	keep_previous: bool,
) -> Result<InstallationStatus, AppManagementError> {
	let count = u32::try_from(set.migrations().len())
		.map_err(|_| AppManagementError::Invalid("too many app migrations".into()))?;
	let schema = migration_hash(
		set.migrations()
			.iter()
			.map(|asset| (asset.id(), asset.checksum())),
	);
	if !keep_previous {
		work::reconcile_offline(&mut *connection, owner, Some(definition), true).await?;
		if let Some(hook) = &definition.lifecycle.after_install {
			hook(&mut *connection).await.map_err(|error| {
				AppManagementError::hook(owner.as_str(), "after install", error)
			})?;
		}
		plugin_storage::seal(
			&mut *connection,
			owner.as_str(),
			definition.manifest.plugin.as_ref(),
		)
		.await?;
		sqlx::query("DELETE FROM db3_app_schema_releases WHERE owner=?")
			.bind(owner.as_str())
			.execute(&mut *connection)
			.await?;
	}
	sqlx::query("INSERT INTO db3_app_schema_releases (owner,version,migration_count,migration_hash,work_hash) VALUES (?,?,?,?,?)")
		.bind(owner.as_str()).bind(set.release().to_string()).bind(count).bind(schema).bind(work_hash(definition))
		.execute(&mut *connection).await?;
	sqlx::query("UPDATE db3_apps SET version=?,state='enabled',public_description=?,pending_expansion=NULL WHERE owner=?")
		.bind(set.release().to_string())
		.bind(encode_description(owner, definition)?)
		.bind(owner.as_str())
		.execute(&mut *connection)
		.await?;
	Ok(InstallationStatus {
		owner: owner.as_str().into(),
		version: *set.release(),
		api_version: definition.manifest.api_version,
		state: InstallationState::Enabled,
		expanding_to: None,
	})
}

/// Verifies that the requested previous binary belongs to the current schema's expansion history.
pub(super) async fn compatible_history(
	connection: &mut MySqlConnection,
	definition: &AppDefinition,
	set: &MigrationSet,
	installed: ReleaseVersion,
	history: &MigrationHistory,
) -> Result<MigrationHistory, AppManagementError> {
	let owner = set.scope().owner();
	let work = work_hash(definition);
	let prefix = history
		.entries()
		.get(..set.migrations().len())
		.ok_or_else(|| {
			AppManagementError::Invalid("previous release requires missing migrations".into())
		})?;
	verify_release(connection, owner, installed, history.entries(), &work).await?;
	verify_release(connection, owner, *set.release(), prefix, &work).await?;
	Ok(MigrationHistory::new(
		set.scope().clone(),
		Some(*set.release()),
		prefix.to_vec(),
	))
}

/// Matches an eligible release against the exact applied ledger and scheduled work it certified.
async fn verify_release(
	connection: &mut MySqlConnection,
	owner: &str,
	version: ReleaseVersion,
	entries: &[HistoryEntry],
	work: &str,
) -> Result<(), AppManagementError> {
	let count = certified_prefix(connection, owner, version, entries, work).await?;
	if count == entries.len() {
		return Ok(());
	}
	Err(AppManagementError::UnverifiedRelease { owner: owner.into(), version })
}

/// Verifies the certified serving prefix separately from a target's later migration rows.
async fn certified_prefix(
	connection: &mut MySqlConnection,
	owner: &str,
	version: ReleaseVersion,
	entries: &[HistoryEntry],
	work: &str,
) -> Result<usize, AppManagementError> {
	if table_exists(connection, "db3_app_schema_releases").await? {
		let stored: Option<(u32, String, String)> = sqlx::query_as(
			"SELECT migration_count, CAST(migration_hash AS CHAR CHARACTER SET utf8mb4), CAST(work_hash AS CHAR CHARACTER SET utf8mb4) FROM db3_app_schema_releases WHERE owner=? AND version=?",
		).bind(owner).bind(version.to_string()).fetch_optional(connection).await?;
		if let Some((count, migration, stored_work)) = stored {
			if let Some(prefix) = entries.get(..count as usize).filter(|prefix| {
				prefix
					.iter()
					.all(|entry| entry.status == HistoryStatus::Applied)
				&& migration_hash(
					prefix
						.iter()
						.map(|entry| (entry.id.as_str(), entry.checksum.as_str())),
				) == migration
				&& stored_work == work
			}) {
				return Ok(prefix.len());
			}
		}
	}
	Err(AppManagementError::UnverifiedRelease {
		owner: owner.into(),
		version,
	})
}

/// Registers the process and, on updated ledgers, the exact declarations it can run.
pub(super) async fn register_runtime(
	connection: &mut MySqlConnection,
	id: &str,
	lock_name: &str,
	contracts: &BTreeMap<String, String>,
) -> Result<(), AppManagementError> {
	let known = table_exists(connection, "db3_app_runtime_contracts").await?;
	// Schema expansion must either see this process and its declarations, or see neither.
	let mut transaction = connection.begin().await?;
	sqlx::query("INSERT INTO db3_app_runtimes (id,lock_name) VALUES (?,?)")
		.bind(id)
		.bind(lock_name)
		.execute(&mut *transaction)
		.await?;
	if known {
		let payload = serde_json::to_string(contracts).expect("string map serializes");
		sqlx::query(
			"INSERT INTO db3_app_runtime_contracts (runtime_id,work_contracts) VALUES (?,?)",
		)
		.bind(id)
		.bind(payload)
		.execute(&mut *transaction)
		.await?;
	}
	transaction.commit().await?;
	Ok(())
}

/// Fingerprints declarations that must agree when different releases consume the same durable work.
pub(super) fn work_hash(definition: &AppDefinition) -> String {
	let jobs: BTreeMap<_, _> = definition
		.jobs
		.iter()
		.map(|job| (&job.name, job.payload_version))
		.collect();
	let schedules: BTreeMap<_, _> = definition
		.schedules
		.iter()
		.map(|schedule| {
			let mut data = schedule.data.clone();
			data.sort_all_objects();
			(
				&schedule.name,
				(
					&schedule.job,
					schedule.payload_version,
					schedule.interval_seconds,
					schedule.daily.as_ref().map(|daily| daily.definition()),
					data,
					&schedule.queue,
				),
			)
		})
		.collect();
	let declarations =
		serde_json::to_vec(&(jobs, schedules)).expect("job and schedule declarations serialize");
	let mut digest = Sha256::new();
	digest.update(b"db3-app-work-contract-v1\0");
	digest.update(declarations);
	format!("{:x}", digest.finalize())
}

/// Hashes ordered immutable IDs and checksums with explicit field boundaries.
fn migration_hash<'a>(assets: impl IntoIterator<Item = (&'a str, &'a str)>) -> String {
	let mut digest = Sha256::new();
	digest.update(b"db3-app-schema-release-v1\0");
	for (id, checksum) in assets {
		digest.update((id.len() as u64).to_be_bytes());
		digest.update(id.as_bytes());
		digest.update((checksum.len() as u64).to_be_bytes());
		digest.update(checksum.as_bytes());
	}
	format!("{:x}", digest.finalize())
}
