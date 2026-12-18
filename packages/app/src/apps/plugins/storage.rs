//! Schema and durable writes for installed plugin declarations and scoped switches.

use sqlx::MySqlConnection;

use super::{PluginChange, PluginSpec};
use crate::apps::AppManagementError;

/// Creates additive plugin metadata during explicit app maintenance.
pub(crate) async fn initialize(connection: &mut MySqlConnection) -> Result<(), AppManagementError> {
	for statement in [
		"CREATE TABLE IF NOT EXISTS db3_app_plugin_definitions (
			owner VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			scope_type VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			default_on BOOLEAN NOT NULL
		) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS db3_app_plugin_activations (
			app_id VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			scope_type VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			scope_id VARBINARY(120) NOT NULL,
			active BOOLEAN NOT NULL,
			changed_by VARBINARY(120) NOT NULL,
			changed_at DATETIME(6) NOT NULL,
			PRIMARY KEY (app_id,scope_type,scope_id),
			INDEX active_scopes (app_id,scope_type,active,scope_id)
		) ENGINE=InnoDB",
	] {
		sqlx::query(statement).execute(&mut *connection).await?;
	}
	Ok(())
}

/// Verifies the exact scoped declaration sealed by the installed release.
pub(crate) async fn verify(
	connection: &mut MySqlConnection,
	owner: &str,
	expected: Option<&PluginSpec>,
) -> Result<(), AppManagementError> {
	let stored: Result<Option<(String, bool)>, sqlx::Error> = sqlx::query_as(
		"SELECT CAST(scope_type AS CHAR CHARACTER SET utf8mb4),default_on FROM db3_app_plugin_definitions WHERE owner=?",
	).bind(owner).fetch_optional(connection).await;
	let stored = match stored {
		Ok(stored) => stored.map(|(scope, default_on)| PluginSpec { scope, default_on }),
		Err(sqlx::Error::Database(error))
			if expected.is_none()
				&& error
					.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
					.is_some_and(|error| error.number() == 1146) =>
		{
			None
		}
		Err(error) => return Err(error.into()),
	};
	if stored.as_ref() != expected {
		return Err(AppManagementError::Invalid(format!(
			"installed plugin declaration differs for {owner}. Install the matching release offline."
		)));
	}
	Ok(())
}

/// Records a scoped declaration in the same transaction as enablement.
pub(crate) async fn seal(
	connection: &mut MySqlConnection,
	owner: &str,
	plugin: Option<&PluginSpec>,
) -> Result<(), AppManagementError> {
	if let Some(plugin) = plugin {
		sqlx::query(
			"INSERT INTO db3_app_plugin_definitions (owner,scope_type,default_on) VALUES (?,?,?)
			ON DUPLICATE KEY UPDATE scope_type=VALUES(scope_type),default_on=VALUES(default_on)",
		)
		.bind(owner)
		.bind(&plugin.scope)
		.bind(plugin.default_on)
		.execute(connection)
		.await?;
	} else {
		sqlx::query("DELETE FROM db3_app_plugin_definitions WHERE owner=?")
			.bind(owner)
			.execute(connection)
			.await?;
	}
	Ok(())
}

/// Stores the scoped switch and the responsible actor under the existing transaction.
pub(super) async fn switch(
	connection: &mut MySqlConnection,
	change: &PluginChange,
) -> Result<(), sqlx::Error> {
	let state = &change.state;
	sqlx::query("INSERT INTO db3_app_plugin_activations
		(app_id,scope_type,scope_id,active,changed_by,changed_at) VALUES (?,?,?,?,?,UTC_TIMESTAMP(6))
		ON DUPLICATE KEY UPDATE active=VALUES(active),changed_by=VALUES(changed_by),changed_at=VALUES(changed_at)")
		.bind(&state.app_id).bind(&state.scope.kind).bind(&state.scope.id).bind(state.active)
		.bind(&change.actor_id).execute(connection).await?;
	Ok(())
}
