//! Atomic account consolidation with application-owned data transfer.

use std::time::Duration;

use futures_util::future::BoxFuture;
use sqlx::mysql::MySqlConnection;

use super::{digest, Auth, AuthError, Identity};

/// Two opaque bearer proofs and the maximum age of each issued session.
pub struct MergeSessions<'a> {
	/// Session of the account being removed.
	pub source_token: &'a str,
	/// Session of the account that survives.
	pub destination_token: &'a str,
	/// Maximum time since each session was issued.
	pub max_age: Duration,
}

/// Application data transfer using the caller's existing merge transaction.
pub type MoveAccountData<'a> = Box<
	dyn for<'tx> FnOnce(
			&'tx mut MySqlConnection,
			&'tx str,
			&'tx str,
		) -> BoxFuture<'tx, Result<(), AuthError>>
		+ Send
		+ 'a,
>;

/// Application data and optional session proof for an account merge.
#[derive(Default)]
pub struct MergeUsersOptions<'a> {
	/// Transfers app-owned rows before the source is deleted. Use this connection for every write.
	pub move_data: Option<MoveAccountData<'a>>,
	/// Requires two live recent sessions. Trusted callers may establish both proofs separately.
	pub sessions: Option<MergeSessions<'a>>,
}

impl Auth {
	/// Merges a source into a surviving account after verifying control of both accounts.
	/// Keeps the destination's identity, password, factors and sessions. Moves external sign-in
	/// providers it lacks, then deletes the source with its remaining credentials and recovery proofs.
	pub async fn merge_users(
		&self,
		from_id: &str,
		into: &Identity,
		options: MergeUsersOptions<'_>,
	) -> Result<(), AuthError> {
		if from_id.is_empty() || into.id.is_empty() || from_id == into.id {
			return Err(AuthError::InvalidInput);
		}
		let into_id = into.id.as_str();
		let (first, second) = if from_id < into_id {
			(from_id, into_id)
		} else {
			(into_id, from_id)
		};

		// Lock in a common order to serialize concurrent account operations. Provider ownership,
		// application rows and source deletion must commit together to keep credentials and data usable.
		let mut transaction = self.database().pool().begin().await?;
		for id in [first, second] {
			self.read_user(&mut transaction, id, true)
				.await?
				.ok_or(AuthError::Unauthenticated)?;
		}
		if let Some(proofs) = options.sessions {
			let max_age_ms =
				i64::try_from(proofs.max_age.as_millis()).map_err(|_| AuthError::InvalidInput)?;
			if max_age_ms == 0 {
				return Err(AuthError::SessionStale);
			}
			verify_merge_session(
				&mut transaction, &self.tables.sessions, proofs.source_token, from_id, max_age_ms,
			).await?;
			verify_merge_session(
				&mut transaction,
				&self.tables.sessions,
				proofs.destination_token,
				into_id,
				max_age_ms,
			)
			.await?;
		}
		if let Some(move_data) = options.move_data {
			move_data(&mut transaction, from_id, into_id).await?;
		}

		let providers = &self.tables.providers;
		sqlx::query(&format!(
			"UPDATE `{providers}` AS moving
			LEFT JOIN `{providers}` AS kept ON kept.user_id=? AND kept.provider=moving.provider
			SET moving.user_id=?
			WHERE moving.user_id=? AND moving.provider<>'password' AND kept.id IS NULL",
		))
		.bind(into_id)
		.bind(into_id)
		.bind(from_id)
		.execute(&mut *transaction)
		.await?;
		// Move passkey ownership while preserving each enrolled device's original account handle.
		sqlx::query(&format!("UPDATE `{}` SET user_id=? WHERE user_id=?", self.tables.passkeys))
			.bind(into_id)
			.bind(from_id)
			.execute(&mut *transaction)
			.await?;
		for table in [
			&self.tables.sessions,
			&self.tables.password_resets,
			&self.tables.second_factors,
			providers,
		] {
			sqlx::query(&format!("DELETE FROM `{table}` WHERE user_id=?"))
				.bind(from_id)
				.execute(&mut *transaction)
				.await?;
		}
		sqlx::query(&format!(
			"DELETE FROM `{}` WHERE id=?",
			self.identity_table()
		))
		.bind(from_id)
		.execute(&mut *transaction)
		.await?;
		transaction.commit().await?;
		self.forget_user(from_id);
		Ok(())
	}
}

/// Locks a live session and confirms its owner and issuance window.
async fn verify_merge_session(
	connection: &mut MySqlConnection,
	sessions: &str,
	token: &str,
	user_id: &str,
	max_age_ms: i64,
) -> Result<(), AuthError> {
	if token.is_empty() || token.len() > 4096 {
		return Err(AuthError::Unauthenticated);
	}
	let recent: bool = sqlx::query_scalar(&format!(
		"SELECT TIMESTAMPDIFF(MICROSECOND,created_at,CURRENT_TIMESTAMP(3))/1000 BETWEEN 0 AND ?
		FROM `{sessions}` WHERE token_hash=? AND user_id=? AND revoked_at IS NULL
		AND (expires_at IS NULL OR expires_at>UTC_TIMESTAMP(3)) FOR UPDATE",
	))
	.bind(max_age_ms)
	.bind(digest(token))
	.bind(user_id)
	.fetch_optional(connection)
	.await?
	.ok_or(AuthError::Unauthenticated)?;
	if !recent {
		return Err(AuthError::SessionStale);
	}
	Ok(())
}
