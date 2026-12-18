//! Database-scoped maintenance locking and installation ledger access.

use sha2::{Digest, Sha256};
use sqlx::{Connection, MySqlConnection, Row};
use std::collections::BTreeMap;

use super::{AppManagementError, InstallationState, InstallationStatus};
use crate::apps::InventoryMetadata;
use crate::db::migrations::{
	HistoryEntry, HistoryStatus, MigrationHistory, MigrationScope, ReleaseVersion,
};
use crate::db::Database;

/// Dedicated lock-owning connection, never returned to a pool with session locks.
pub(crate) struct MaintenanceGuard {
	connection: Option<MySqlConnection>,
	name: Option<String>,
}

impl MaintenanceGuard {
	/// Acquires the database's short maintenance/admission lock without waiting indefinitely.
	pub(crate) async fn acquire(database: &Database) -> Result<Self, AppManagementError> {
		Self::acquire_with_wait(database, false).await
	}

	/// Waits briefly for another startup/shutdown operation without serializing handlers.
	pub(crate) async fn acquire_runtime(database: &Database) -> Result<Self, AppManagementError> {
		Self::acquire_with_wait(database, true).await
	}

	/// Creates a dedicated connection with the lock policy required by its operation.
	async fn acquire_with_wait(
		database: &Database,
		wait: bool,
	) -> Result<Self, AppManagementError> {
		let mut connection = database.pool().acquire().await?.detach();
		let name = maintenance_name(&mut connection).await?;
		if wait {
			wait_for_lock(&mut connection, &name).await?;
		} else {
			acquire_lock(&mut connection, &name).await?;
		}
		Ok(Self {
			connection: Some(connection),
			name: Some(name),
		})
	}

	/// Refuses live and unclean runtime registrations; absent metadata permits first bootstrap.
	pub(crate) async fn ensure_quiescent(&mut self) -> Result<(), AppManagementError> {
		if table_exists(self.connection(), "db3_app_runtimes").await? {
			let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_app_runtimes")
				.fetch_one(self.connection())
				.await?;
			if count != 0 {
				self.release_lock().await?;
				return Err(AppManagementError::RuntimesPresent);
			}
		}
		Ok(())
	}

	/// Returns the dedicated connection while this guard owns the database mutex.
	pub(crate) fn connection(&mut self) -> &mut MySqlConnection {
		self.connection
			.as_mut()
			.expect("maintenance connection remains owned")
	}

	/// Refuses schema expansion while an online app change owns the process handoff.
	pub(super) async fn require_no_handoff(&mut self) -> Result<(), AppManagementError> {
		let name = self.handoff_name();
		let held: bool = sqlx::query_scalar("SELECT IS_USED_LOCK(?) IS NOT NULL")
			.bind(name).fetch_one(self.connection()).await?;
		if held {
			return Err(AppManagementError::MaintenanceBusy);
		}
		Ok(())
	}

	/// Reserves the handoff under the maintenance lock, then releases that lock for normal app operations.
	pub(crate) async fn reserve_handoff(mut self) -> Result<Self, AppManagementError> {
		let name = self.handoff_name();
		if let Err(error) = acquire_lock(self.connection(), &name).await {
			return self.finish(Err(error)).await;
		}
		self.release_lock().await?;
		self.name = Some(name);
		Ok(self)
	}

	/// Gives the process handoff a separate MariaDB advisory lock on the same database.
	fn handoff_name(&self) -> String {
		format!("{}_handoff", self.name.as_deref().expect("maintenance lock is owned"))
	}

	/// Releases only the maintenance lock while retaining a separately acquired runtime lock.
	pub(super) async fn release_into_connection(
		mut self,
	) -> Result<MySqlConnection, AppManagementError> {
		self.release_lock().await?;
		Ok(self.connection.take().expect("owned connection is present"))
	}

	/// Awaits the server's unlock acknowledgement instead of relying on eventual socket cleanup.
	async fn release_lock(&mut self) -> Result<(), AppManagementError> {
		let Some(name) = self.name.clone() else {
			return Ok(());
		};
		let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
			.bind(name)
			.fetch_one(self.connection())
			.await?;
		if released != Some(1) {
			return Err(AppManagementError::Invalid(
				"maintenance lock ownership was lost".into(),
			));
		}
		self.name = None;
		Ok(())
	}

	/// Closes the dedicated connection and explicitly releases its session-owned locks.
	pub(crate) async fn close(mut self) -> Result<(), AppManagementError> {
		let unlocked = self.release_lock().await;
		let closed = match self.connection.take() {
			Some(connection) => connection.close().await.map_err(AppManagementError::from),
			None => Ok(()),
		};
		unlocked?;
		closed
	}

	/// Finalizes an ordinary operation on both success and error before returning its outcome.
	///
	/// Expected validation refusals must await server unlock acknowledgement too;
	/// relying on Drop leaves a brief lock window until MariaDB processes socket
	/// closure. Cancellation still drops the owned connection and retains any
	/// durable pending/failed records. An operation failure remains the primary
	/// diagnostic if a broken connection also prevents explicit finalization.
	pub(crate) async fn finish<T>(
		self,
		result: Result<T, AppManagementError>,
	) -> Result<T, AppManagementError> {
		let closed = self.close().await;
		match result {
			Err(error) => Err(error),
			Ok(value) => {
				closed?;
				Ok(value)
			}
		}
	}
}

/// Derives a bounded server-local lock name from the selected database identity.
pub(super) async fn maintenance_name(
	connection: &mut MySqlConnection,
) -> Result<String, AppManagementError> {
	let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
		.fetch_one(connection)
		.await?;
	let database = database
		.ok_or_else(|| AppManagementError::Invalid("a database must be selected".into()))?;
	let hash = format!("{:x}", Sha256::digest(database.as_bytes()));
	Ok(format!("db3_apps_{}", &hash[..32]))
}

/// Acquires one named advisory lock on the exact connection that will release it.
pub(super) async fn acquire_lock(
	connection: &mut MySqlConnection,
	name: &str,
) -> Result<(), AppManagementError> {
	let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
		.bind(name)
		.fetch_one(connection)
		.await?;
	if acquired == Some(1) {
		Ok(())
	} else {
		Err(AppManagementError::MaintenanceBusy)
	}
}

/// Awaits up to five database seconds for the short runtime admission/drain mutex.
///
/// The database wait yields the async task; no Tokio thread or job handler lock
/// is held. Install/schema mutations retain immediate contention refusal.
pub(super) async fn wait_for_lock(
	connection: &mut MySqlConnection,
	name: &str,
) -> Result<(), AppManagementError> {
	let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 5)")
		.bind(name)
		.fetch_one(connection)
		.await?;
	if acquired == Some(1) {
		Ok(())
	} else {
		Err(AppManagementError::MaintenanceBusy)
	}
}

/// Probes fixed framework metadata directly, treating only MariaDB 1146 as absence.
///
/// Information-schema listings hide tables the current user cannot inspect. They
/// cannot distinguish first bootstrap from inaccessible safety metadata, so they
/// must not decide whether runtime or pending-work checks may be skipped.
pub(super) async fn table_exists(
	connection: &mut MySqlConnection,
	name: &str,
) -> Result<bool, AppManagementError> {
	let statement = match name {
		"db3_app_runtimes" => "SELECT 1 FROM db3_app_runtimes LIMIT 0",
		"db3_app_runtime_contracts" => "SELECT 1 FROM db3_app_runtime_contracts LIMIT 0",
		"db3_app_schema_releases" => "SELECT 1 FROM db3_app_schema_releases LIMIT 0",
		"db3_queue_jobs" => "SELECT 1 FROM db3_queue_jobs LIMIT 0",
		"db3_schedule_occurrences" => "SELECT 1 FROM db3_schedule_occurrences LIMIT 0",
		_ => {
			return Err(AppManagementError::Invalid(
				"unknown framework metadata probe".into(),
			))
		}
	};
	match sqlx::query(statement).execute(connection).await {
		Ok(_) => Ok(true),
		Err(sqlx::Error::Database(error))
			if error
				.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
				.is_some_and(|error| error.number() == 1146) =>
		{
			Ok(false)
		}
		Err(error) => Err(error.into()),
	}
}

/// Full internal installation row including durable dependency declarations.
pub(super) struct InstallationRow {
	pub status: InstallationStatus,
	pub requires: BTreeMap<String, u32>,
	pub optional: BTreeMap<String, u32>,
	pub description: Option<String>,
	pub expansion: Option<PendingExpansion>,
}

impl InstallationRow {
	/// Keeps ordinary admission and offline maintenance outside uncertain expansion work.
	pub(super) fn require_settled(&self) -> Result<(), AppManagementError> {
		if let Some(expansion) = &self.expansion {
			return Err(expansion.refusal(&self.status.owner));
		}
		Ok(())
	}

	/// Uses the snapshot only when it belongs to the durable release.
	pub(super) fn retained_description(&self) -> Result<Option<InventoryMetadata>, AppManagementError> {
		let Some(encoded) = &self.description else { return Ok(None); };
		let metadata: InventoryMetadata = serde_json::from_str(encoded)
			.map_err(|_| AppManagementError::Invalid("invalid retained app description".into()))?;
		if metadata.manifest.id != self.status.owner {
			return Err(AppManagementError::Invalid("invalid retained app identity".into()));
		}
		Ok((metadata.manifest.version == self.status.version.to_string()).then_some(metadata))
	}
}

/// Immutable identity of a release allowed to finish an interrupted expansion.
#[derive(Debug, Eq, PartialEq)]
pub(super) struct PendingExpansion {
	pub version: ReleaseVersion,
	pub fingerprint: String,
}

impl PendingExpansion {
	/// Reads a retained target without accepting an ambiguous release or digest.
	fn decode(receipt: &str) -> Result<Self, AppManagementError> {
		let invalid = || AppManagementError::Invalid("invalid staged expansion identity".into());
		let (version, fingerprint) = receipt.split_once(':').ok_or_else(invalid)?;
		if fingerprint.len() != 64 || !fingerprint.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
			return Err(invalid());
		}
		Ok(Self { version: version.parse().map_err(|_| invalid())?, fingerprint: fingerprint.into() })
	}

	/// Encodes the complete staged identity for a single durable row update.
	pub(super) fn encode(&self) -> String {
		format!("{}:{}", self.version, self.fingerprint)
	}

	/// Identifies the release an operator must use to finish the change.
	pub(super) fn refusal(&self, owner: &str) -> AppManagementError {
		AppManagementError::ExpansionPending { owner: owner.into(), target: self.version }
	}
}

/// Adds release metadata without invalidating older readers of the installation ledger.
pub(super) async fn initialize_release_metadata(connection: &mut MySqlConnection) -> Result<(), AppManagementError> {
	sqlx::query("ALTER TABLE db3_apps ADD COLUMN IF NOT EXISTS public_description LONGTEXT NULL,
		ADD COLUMN IF NOT EXISTS pending_expansion VARCHAR(130) NULL")
		.execute(connection).await?;
	Ok(())
}

/// Reads every durable installation, failing closed on malformed metadata.
pub(super) async fn installations(
	connection: &mut MySqlConnection,
) -> Result<Vec<InstallationRow>, AppManagementError> {
	let rows = sqlx::query("SELECT CAST(owner AS CHAR CHARACTER SET utf8mb4) AS owner_text, db3_apps.* FROM db3_apps ORDER BY owner")
		.fetch_all(connection).await?;
	rows.into_iter()
		.map(|row| {
			let state: String = row.try_get("state")?;
			let version: String = row.try_get("version")?;
			let required: String = row.try_get("required_apps")?;
			let optional: String = row.try_get("optional_apps")?;
			let description = optional_text(&row, "public_description")?;
			let expansion = optional_text(&row, "pending_expansion")?.as_deref().map(PendingExpansion::decode).transpose()?;
			let version: ReleaseVersion = version.parse()?;
			if expansion.as_ref().is_some_and(|target| target.version <= version || state != "enabled") {
				return Err(AppManagementError::Invalid("staged expansion conflicts with installation state".into()));
			}
			Ok(InstallationRow {
				status: InstallationStatus {
					owner: row.try_get("owner_text")?,
					version,
					api_version: row.try_get("api_version")?,
					state: match state.as_str() {
						"enabled" => InstallationState::Enabled,
						"disabled" => InstallationState::Disabled,
						"failed" => InstallationState::Failed,
						"uninstalled" => InstallationState::Uninstalled,
						_ => {
							return Err(AppManagementError::Invalid(
								"unknown stored installation state".into(),
							))
						}
					},
					expanding_to: expansion.as_ref().map(|target| target.version),
				},
				requires: serde_json::from_str(&required).map_err(|_| {
					AppManagementError::Invalid("invalid stored dependencies".into())
				})?,
				optional: serde_json::from_str(&optional).map_err(|_| {
					AppManagementError::Invalid("invalid stored optional dependencies".into())
				})?,
				description,
				expansion,
			})
		})
		.collect()
}

/// Reads additive metadata while remaining able to inspect pre-existing ledgers.
fn optional_text(row: &sqlx::mysql::MySqlRow, column: &str) -> Result<Option<String>, AppManagementError> {
	match row.try_get::<Option<String>, _>(column) {
		Ok(value) => Ok(value),
		Err(sqlx::Error::ColumnNotFound(_)) => Ok(None),
		Err(error) => Err(error.into()),
	}
}

/// Reads complete immutable history, including unconfirmed attempts, for one owner.
pub(super) async fn history(
	connection: &mut MySqlConnection,
	owner: &str,
	version: Option<ReleaseVersion>,
) -> Result<MigrationHistory, AppManagementError> {
	let rows = sqlx::query("SELECT CAST(migration_id AS CHAR CHARACTER SET utf8mb4) AS migration_id, CAST(checksum AS CHAR CHARACTER SET utf8mb4) AS checksum, status FROM db3_app_migrations WHERE owner=? ORDER BY migration_id")
		.bind(owner).fetch_all(connection).await?;
	let entries = rows
		.into_iter()
		.map(|row| {
			let status: String = row.try_get("status")?;
			Ok(HistoryEntry {
				id: row.try_get("migration_id")?,
				checksum: row.try_get("checksum")?,
				status: match status.as_str() {
					"applied" => HistoryStatus::Applied,
					"pending" | "reverting" => HistoryStatus::Pending,
					"failed" | "rollback_failed" => HistoryStatus::Failed,
					"rolled_back" => HistoryStatus::RolledBack,
					_ => {
						return Err(AppManagementError::Invalid(
							"unknown migration history status".into(),
						))
					}
				},
			})
		})
		.collect::<Result<Vec<_>, AppManagementError>>()?;
	Ok(MigrationHistory::new(
		MigrationScope::new(owner)?,
		version,
		entries,
	))
}
