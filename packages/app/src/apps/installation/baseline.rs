//! Optional adoption of a reviewed schema under the app installation lock.

use sqlx::{Connection, MySqlConnection};
use std::collections::BTreeSet;

use super::{
	expand, verify_models, AppDefinition, AppManagementError, AppPath, InstallationStatus,
};
use crate::db::migrations::{inspect_schema_on, InspectionSnapshot, MigrationSet};
use crate::db::DbError;

/// A source-reviewed end-state schema and the tables owned by this migration history.
pub struct MigrationBaseline<'a> {
	/// The portable model-owned schema, including authored table requirements.
	pub snapshot: &'a InspectionSnapshot,
	/// Tables that distinguish this app's existing schema from shared dependencies.
	pub owned_tables: &'a [&'a str],
	/// Required view names and their ordered public columns, for authored view assets.
	pub views: &'a [(&'a str, &'a [&'a str])],
}

/// The installed app plus separate receipts for applied or adopted assets.
pub struct InstallationMigrationResult {
	/// The app release admitted after the schema check.
	pub installation: InstallationStatus,
	/// Authored migration IDs whose SQL ran.
	pub applied: Vec<String>,
	/// Verified migration IDs whose schema was already present.
	pub baselined: Vec<String>,
}

impl MigrationBaseline<'_> {
	/// Verifies the declared end state on the lock owner and detects a genuinely fresh scope.
	pub(super) async fn matches(
		&self,
		connection: &mut MySqlConnection,
		definition: &AppDefinition,
	) -> Result<bool, AppManagementError> {
		self.validate(definition)?;
		let result =
			inspect_schema_on(connection, self.snapshot)
				.await
				.map_err(|error| match error {
					DbError::Sql(error) => AppManagementError::Database(error),
					error => AppManagementError::Invalid(error.to_string()),
				})?;
		if !result
			.observed
			.tables
			.iter()
			.any(|table| self.owned_tables.contains(&table.name.as_str()))
		{
			return Ok(false);
		}
		if !result.schema_matches {
			return Err(AppManagementError::Invalid(
				"database does not match the migration baseline".into(),
			));
		}
		for &(name, columns) in self.views {
			let actual: Vec<String> = sqlx::query_scalar(
				"SELECT c.COLUMN_NAME FROM information_schema.COLUMNS c
				JOIN information_schema.VIEWS v ON c.TABLE_SCHEMA=v.TABLE_SCHEMA AND c.TABLE_NAME=v.TABLE_NAME
				WHERE v.TABLE_SCHEMA=DATABASE() AND BINARY v.TABLE_NAME=? ORDER BY c.ORDINAL_POSITION",
			)
			.bind(name)
			.fetch_all(&mut *connection)
			.await?;
			if !actual
				.iter()
				.map(String::as_str)
				.eq(columns.iter().copied())
			{
				return Err(AppManagementError::Invalid(format!(
					"migration baseline view {name} differs"
				)));
			}
		}
		verify_models(connection, definition).await?;
		Ok(true)
	}

	/// Requires the snapshot to describe each compiled model and its physical columns.
	fn validate(&self, definition: &AppDefinition) -> Result<(), AppManagementError> {
		let mut names = BTreeSet::new();
		for table in &self.snapshot.tables {
			let columns: BTreeSet<_> = table
				.columns
				.iter()
				.map(|column| column.name.as_str())
				.collect();
			if !names.insert(table.name.as_str())
				|| columns.is_empty()
				|| columns.len() != table.columns.len()
			{
				return Err(AppManagementError::Invalid(format!(
					"invalid baseline table {}",
					table.name
				)));
			}
		}
		if self.owned_tables.is_empty()
			|| !self.owned_tables.iter().all(|name| names.contains(name))
		{
			return Err(AppManagementError::Invalid(
				"baseline requires reviewed definitions for its owned tables".into(),
			));
		}
		for model in &definition.models {
			let name = model.model.table();
			let Some(table) = self.snapshot.tables.iter().find(|table| table.name == name) else {
				return Err(AppManagementError::Invalid(format!(
					"baseline is missing required table {name}"
				)));
			};
			for column in model
				.model
				.schemas()
				.iter()
				.flat_map(|schema| &schema.columns)
			{
				if !table.columns.iter().any(|seen| seen.name == column.name) {
					return Err(AppManagementError::Invalid(format!(
						"baseline is missing required column {name}.{}",
						column.name
					)));
				}
			}
		}
		Ok(())
	}
}

/// Records the adopted ledger, rollback fences and enabled release in a single transaction.
pub(super) async fn record(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	definition: &AppDefinition,
	set: &MigrationSet,
) -> Result<InstallationMigrationResult, AppManagementError> {
	sqlx::query(
		"CREATE TABLE IF NOT EXISTS db3_app_migration_baselines (
		owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		migration_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		PRIMARY KEY(owner,migration_id)
	) ENGINE=InnoDB",
	)
	.execute(&mut *connection)
	.await?;
	// A crash must not expose an applied migration without both its fence and its verified release.
	let mut transaction = connection.begin().await?;
	super::store_installation(&mut transaction, owner, definition, set).await?;
	let mut baselined = Vec::with_capacity(set.migrations().len());
	for asset in set.migrations() {
		sqlx::query("INSERT INTO db3_app_migrations (owner,migration_id,checksum,status) VALUES (?,?,?,'applied')")
			.bind(owner.as_str()).bind(asset.id()).bind(asset.checksum()).execute(&mut *transaction).await?;
		sqlx::query(
			"INSERT INTO db3_app_migration_baselines (owner,migration_id,checksum) VALUES (?,?,?)",
		)
		.bind(owner.as_str())
		.bind(asset.id())
		.bind(asset.checksum())
		.execute(&mut *transaction)
		.await?;
		baselined.push(asset.id().into());
	}
	let installation =
		expand::seal_release(&mut transaction, owner, definition, set, false).await?;
	transaction.commit().await?;
	Ok(InstallationMigrationResult {
		installation,
		applied: Vec::new(),
		baselined,
	})
}

/// Rejects eligible authored down SQL when its forward history was adopted.
pub(super) async fn refuse_reversal(
	connection: &mut MySqlConnection,
	owner: &str,
	id: &str,
	checksum: &str,
) -> Result<(), AppManagementError> {
	let stored: Option<String> = match sqlx::query_scalar(
		"SELECT CAST(checksum AS CHAR) FROM db3_app_migration_baselines WHERE owner=? AND migration_id=?",
	).bind(owner).bind(id).fetch_optional(connection).await {
		Ok(stored) => stored,
		Err(sqlx::Error::Database(error)) if error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
			.is_some_and(|error| error.number() == 1146) => None,
		Err(error) => return Err(error.into()),
	};
	match stored.as_deref() {
		None => Ok(()),
		Some(stored) if stored == checksum => Err(AppManagementError::Invalid(
			"adopted migrations are forward-only".into(),
		)),
		Some(_) => Err(AppManagementError::Invalid(
			"baseline migration checksum differs".into(),
		)),
	}
}
