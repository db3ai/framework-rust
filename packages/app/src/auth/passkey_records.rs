//! Account-owned passkey records and the public credential inventory.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use sqlx::{mysql::MySqlRow, Row};
use webauthn_rs::prelude::{Credential, Passkey};

use super::{Auth, AuthError, Identity};

const COLUMNS: &str = "id,user_id,user_handle,credential,name,synced,last_challenge_at,
	CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) AS created_ms,
	CAST(UNIX_TIMESTAMP(last_used_at)*1000 AS SIGNED) AS used_ms";

/// Account settings projection of one enrolled passkey.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PasskeySummary {
	/// Identifier for renaming or removing the credential.
	pub id: String,
	/// User-facing authenticator label.
	pub name: String,
	/// Whether the authenticator has backed up the credential.
	pub synced: bool,
	/// Enrollment time in UTC.
	pub created_at: Option<String>,
	/// Most recent successful sign-in with this credential.
	pub last_used_at: Option<String>,
}

pub(super) struct PasskeyRecord {
	pub id: String,
	pub owner: String,
	pub handle: Vec<u8>,
	pub key: Passkey,
	pub last_challenge_at: Option<u64>,
	name: String,
	synced: bool,
	created_ms: i64,
	used_ms: Option<i64>,
}

impl Auth {
	/// Lists the active credentials owned by the already authenticated account.
	pub async fn list_passkeys(&self, user: &Identity) -> Result<Vec<PasskeySummary>, AuthError> {
		Ok(self
			.passkey_records(&user.id)
			.await?
			.iter()
			.map(PasskeyRecord::summary)
			.collect())
	}

	/// Updates the label when this active credential belongs to the signed-in account.
	pub async fn rename_passkey(
		&self,
		user: &Identity,
		id: &str,
		name: &str,
	) -> Result<bool, AuthError> {
		let name = passkey_label(name);
		if name.is_empty() {
			return Err(AuthError::Passkey);
		}
		let table = &self.tables.passkeys;
		let result = sqlx::query(&format!(
			"UPDATE `{table}` SET name=? WHERE id=? AND user_id=? AND removed_at IS NULL"
		))
		.bind(&name)
		.bind(id)
		.bind(&user.id)
		.execute(self.database.executor())
		.await?;
		if result.rows_affected() != 0 {
			return Ok(true);
		}
		Ok(sqlx::query_scalar(&format!("SELECT EXISTS(SELECT 1 FROM `{table}` WHERE id=? AND user_id=? AND removed_at IS NULL AND name=?)"))
			.bind(id).bind(&user.id).bind(name).fetch_one(self.database.executor()).await?)
	}

	/// Revokes the credential and keeps its identity reserved against re-enrollment.
	pub async fn remove_passkey(&self, user: &Identity, id: &str) -> Result<bool, AuthError> {
		let table = &self.tables.passkeys;
		let result = sqlx::query(&format!("UPDATE `{table}` SET removed_at=UTC_TIMESTAMP(3) WHERE id=? AND user_id=? AND removed_at IS NULL"))
			.bind(id).bind(&user.id).execute(self.database.executor()).await?;
		Ok(result.rows_affected() == 1)
	}

	/// Inserts the public credential while its unchanged enrolling account is locked.
	pub(super) async fn persist_passkey(
		&self,
		owner: &str,
		handle: &[u8],
		key: Passkey,
		name: &str,
	) -> Result<PasskeySummary, AuthError> {
		let credential: Credential = key.clone().into();
		let encoded = serde_json::to_string(&key).map_err(|_| AuthError::InvalidInput)?;
		let id = ulid::Ulid::new().to_string();
		let created = Utc::now();
		let table = &self.tables.passkeys;
		// Serializing account enrollment with merge keeps the key from being attached to a deleted user.
		let mut transaction = self.database.pool().begin().await?;
		self.read_user(&mut transaction, owner, true)
			.await?
			.ok_or(AuthError::Passkey)?;
		let inserted = sqlx::query(&format!("INSERT INTO `{table}` (id,user_id,credential_id,user_handle,credential,name,synced,created_at) VALUES (?,?,?,?,?,?,?,?)"))
			.bind(&id).bind(owner).bind(key.cred_id().as_slice()).bind(handle).bind(encoded)
			.bind(name).bind(credential.backup_state).bind(created.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
			.execute(&mut *transaction).await;
		match inserted {
			Ok(_) => transaction.commit().await?,
			Err(error)
				if error
					.as_database_error()
					.is_some_and(|error| error.is_unique_violation()) =>
			{
				return Err(AuthError::Passkey)
			}
			Err(error) => return Err(error.into()),
		}
		Ok(PasskeySummary {
			id,
			name: name.into(),
			synced: credential.backup_state,
			created_at: Some(created.to_rfc3339_opts(SecondsFormat::Millis, true)),
			last_used_at: None,
		})
	}

	/// Reads the credential inventory used for duplicate exclusion in enrollment options.
	pub(super) async fn passkey_records(
		&self,
		user_id: &str,
	) -> Result<Vec<PasskeyRecord>, AuthError> {
		let table = &self.tables.passkeys;
		sqlx::query(&format!("SELECT {COLUMNS} FROM `{table}` WHERE user_id=? AND removed_at IS NULL ORDER BY created_at DESC,id DESC"))
			.bind(user_id).fetch_all(self.database.executor()).await?
			.into_iter().map(decode_record).collect()
	}

	/// Resolves the browser's opaque, case-sensitive credential identifier.
	pub(super) async fn passkey_for_credential(
		&self,
		id: &[u8],
	) -> Result<PasskeyRecord, AuthError> {
		let table = &self.tables.passkeys;
		let row = sqlx::query(&format!(
			"SELECT {COLUMNS} FROM `{table}` WHERE credential_id=? AND removed_at IS NULL"
		))
		.bind(id)
		.fetch_optional(self.database.executor())
		.await?
		.ok_or(AuthError::Passkey)?;
		decode_record(row)
	}
}

impl PasskeyRecord {
	/// Projects account UI metadata without returning a stored verifier key.
	fn summary(&self) -> PasskeySummary {
		PasskeySummary {
			id: self.id.clone(),
			name: self.name.clone(),
			synced: self.synced,
			created_at: iso_timestamp(self.created_ms),
			last_used_at: self.used_ms.and_then(iso_timestamp),
		}
	}
}

/// Decodes a verifier credential using the library's supported serialization.
fn decode_record(row: MySqlRow) -> Result<PasskeyRecord, AuthError> {
	let encoded: String = row.try_get_unchecked("credential")?;
	Ok(PasskeyRecord {
		id: row.try_get_unchecked("id")?,
		owner: row.try_get_unchecked("user_id")?,
		handle: row.try_get("user_handle")?,
		name: row.try_get_unchecked("name")?,
		key: serde_json::from_str(&encoded).map_err(|_| AuthError::InvalidInput)?,
		synced: row.try_get("synced")?,
		created_ms: row.try_get("created_ms")?,
		used_ms: row.try_get("used_ms")?,
		last_challenge_at: row.try_get("last_challenge_at")?,
	})
}

/// Formats timestamps with the precision used by the shared Notes settings response.
fn iso_timestamp(milliseconds: i64) -> Option<String> {
	DateTime::<Utc>::from_timestamp_millis(milliseconds)
		.map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true))
}

/// Trims the label to the portable 120-unit account setting without splitting a character.
pub(super) fn passkey_label(label: &str) -> String {
	let mut units = 0;
	label
		.trim()
		.chars()
		.take_while(|character| {
			units += character.len_utf16();
			units <= 120
		})
		.collect()
}
