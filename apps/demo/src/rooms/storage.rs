//! Durable history and the app-owned studio access grant.

use db3_app::auth::Auth;
use db3_app::db::Database;
use db3_app::websocket::WebSocketError;
use serde_json::Value;
use sqlx::MySqlConnection;
use ulid::Ulid;

use super::protocol::Contents;

/// Physical grant schema shared with the TypeScript Notes release.
pub(crate) const ACCESS_SCHEMA: &str =
	"CREATE TABLE IF NOT EXISTS collaboration_access (id CHAR(26) PRIMARY KEY, `key` VARCHAR(255) NOT NULL UNIQUE) ENGINE=InnoDB";
/// Physical board and chat schema shared with the TypeScript Notes release.
pub(crate) const HISTORY_SCHEMA: &str =
	"CREATE TABLE IF NOT EXISTS collaboration_rooms (id CHAR(26) PRIMARY KEY, name VARCHAR(255) NOT NULL UNIQUE, contents JSON NOT NULL) ENGINE=InnoDB";

const EMPTY_ROOM: &str = r#"{"strokes":[],"messages":[]}"#;
// MariaDB exposes JSON with a binary collation. Select character data for the shared JSON codec.
const SELECT_HISTORY: &str =
	"SELECT CAST(contents AS CHAR CHARACTER SET utf8mb4) FROM collaboration_rooms WHERE name=?";
const HISTORY_ERROR: WebSocketError =
	WebSocketError("could not read or commit collaboration history");

/// Loads existing history or atomically creates the initial empty record.
pub(super) async fn open(database: &Database, name: &str) -> Result<Contents, WebSocketError> {
	let existing = sqlx::query_scalar::<_, String>(SELECT_HISTORY)
		.bind(name)
		.fetch_optional(database.executor())
		.await
		.map_err(|_| HISTORY_ERROR)?;
	if let Some(existing) = existing {
		return decode(&existing);
	}
	sqlx::query("INSERT INTO collaboration_rooms(id,name,contents) VALUES(?,?,?) ON DUPLICATE KEY UPDATE id=id")
		.bind(Ulid::new().to_string()).bind(name).bind(EMPTY_ROOM)
		.execute(database.executor()).await.map_err(|_| HISTORY_ERROR)?;
	let raw = sqlx::query_scalar::<_, String>(SELECT_HISTORY)
		.bind(name)
		.fetch_one(database.executor())
		.await
		.map_err(|_| HISTORY_ERROR)?;
	decode(&raw)
}

/// Preserves the existing versioned record and rejects history outside the service's bounds.
fn decode(raw: &str) -> Result<Contents, WebSocketError> {
	let contents: Contents = serde_json::from_str(raw).map_err(|_| HISTORY_ERROR)?;
	if contents.strokes.len() > 500 || contents.messages.len() > 50 {
		return Err(HISTORY_ERROR);
	}
	Ok(contents)
}

/// Secures the shared row against concurrent native edits and returns the live event after commit.
pub(super) async fn edit(
	database: &Database,
	name: &str,
	apply: impl FnOnce(&mut Contents) -> Option<Value>,
) -> Result<Option<Value>, WebSocketError> {
	let mut transaction = database.pool().begin().await.map_err(|_| HISTORY_ERROR)?;
	let raw = sqlx::query_scalar::<_, String>(
		"SELECT CAST(contents AS CHAR CHARACTER SET utf8mb4) FROM collaboration_rooms WHERE name=? FOR UPDATE",
	)
	.bind(name)
	.fetch_one(&mut *transaction)
	.await
	.map_err(|_| HISTORY_ERROR)?;
	let mut contents = decode(&raw)?;
	let Some(event) = apply(&mut contents) else {
		transaction.rollback().await.map_err(|_| HISTORY_ERROR)?;
		return Ok(None);
	};
	let raw = serde_json::to_string(&contents).map_err(|_| HISTORY_ERROR)?;
	sqlx::query("UPDATE collaboration_rooms SET contents=? WHERE name=?")
		.bind(raw)
		.bind(name)
		.execute(&mut *transaction)
		.await
		.map_err(|_| HISTORY_ERROR)?;
	transaction.commit().await.map_err(|_| HISTORY_ERROR)?;
	Ok(Some(event))
}

/// Looks up the room grant at the framework's current authorization boundary.
pub(super) async fn has_studio_grant(database: &Database, id: &str) -> bool {
	sqlx::query_scalar::<_, i32>("SELECT 1 FROM collaboration_access WHERE `key`=?")
		.bind(format!("studio:{id}"))
		.fetch_optional(database.executor())
		.await
		.is_ok_and(|grant| grant.is_some())
}

/// Locks the same account parent as Auth merge before inserting an idempotent grant.
pub(super) async fn save_studio_grant(
	database: &Database,
	auth: &Auth,
	id: &str,
) -> Result<bool, sqlx::Error> {
	let mut transaction = database.pool().begin().await?;
	let lock = format!(
		"SELECT 1 FROM `{}` WHERE id=? FOR UPDATE",
		auth.identity_table()
	);
	if sqlx::query_scalar::<_, i32>(&lock)
		.bind(id)
		.fetch_optional(&mut *transaction)
		.await?
		.is_none()
	{
		transaction.rollback().await?;
		return Ok(false);
	}
	sqlx::query(
		"INSERT INTO collaboration_access(id,`key`) VALUES(?,?) ON DUPLICATE KEY UPDATE id=id",
	)
	.bind(Ulid::new().to_string())
	.bind(format!("studio:{id}"))
	.execute(&mut *transaction)
	.await?;
	transaction.commit().await?;
	Ok(true)
}

/// Transfers the source grant in the account merge transaction and keeps any existing destination grant.
pub(crate) async fn merge_studio_grant(
	connection: &mut MySqlConnection,
	from: &str,
	into: &str,
) -> Result<(), sqlx::Error> {
	let source = format!("studio:{from}");
	let destination = format!("studio:{into}");
	sqlx::query(
		"UPDATE collaboration_access AS moving LEFT JOIN collaboration_access AS kept
		ON kept.`key`=? SET moving.`key`=? WHERE moving.`key`=? AND kept.id IS NULL",
	)
	.bind(&destination)
	.bind(&destination)
	.bind(&source)
	.execute(&mut *connection)
	.await?;
	sqlx::query("DELETE FROM collaboration_access WHERE `key`=?")
		.bind(source)
		.execute(&mut *connection)
		.await?;
	Ok(())
}
