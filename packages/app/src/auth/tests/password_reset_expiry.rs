//! Recovery proof deadlines through the normal Auth database and transactions.

use super::{
	passwords,
	support::{TestResult, with_database},
};
use chrono::{DateTime, TimeDelta, Utc};
use db3_app::auth::{Auth, AuthOptions, PasswordResetExpiry, TokenOptions};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

/// Issuance deadlines shared with Go and TypeScript Auth.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecoveryDeadlineFixture {
	version: u32,
	default_ms: i64,
	relative_ms: i64,
	absolute_at: DateTime<Utc>,
	expired_at: DateTime<Utc>,
}

/// Checks expiry, delivery rollback and single-use redemption against a real database.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_password_reset_deadlines() -> TestResult {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?);
	let fixture: RecoveryDeadlineFixture = serde_json::from_slice(&std::fs::read(
		root.join("fixtures/password-reset-expiry-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);

	with_database("auth_reset_due", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		let owner = auth
			.register_with_password(
				"Recovery fixture owner",
				"recovery-deadline@example.test",
				"Original recovery fixture password!",
				TokenOptions::default(),
			)
			.await?;
		let user = owner.user;

		let start = Utc::now().timestamp_millis();
		let standard = auth.create_password_reset_token(&user).await?;
		let relative = auth
			.create_password_reset_token_with_expiry(
				&user,
				PasswordResetExpiry::Lifetime(TimeDelta::milliseconds(fixture.relative_ms)),
			)
			.await?;
		let finish = Utc::now().timestamp_millis();
		for (proof, lifetime) in [
			(&standard, fixture.default_ms),
			(&relative, fixture.relative_ms),
		] {
			assert!((start + lifetime..=finish + lifetime).contains(&proof.expires_at));
		}

		let fixed_expiry = PasswordResetExpiry::Deadline(fixture.absolute_at);
		let mut transaction = database.pool().begin().await?;
		let fixed = auth
			.create_password_reset_token_in_transaction_with_expiry(
				&mut transaction,
				&user,
				fixed_expiry,
			)
			.await?;
		transaction.commit().await?;
		assert_eq!(fixed.expires_at, fixture.absolute_at.timestamp_millis());
		let stored: i64 = sqlx::query_scalar(
			"SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',expires_at) DIV 1000
			 FROM password_reset_tokens WHERE token_hash=?",
		)
		.bind(format!("{:x}", Sha256::digest(fixed.token.as_bytes())))
		.fetch_one(database.pool())
		.await?;
		assert_eq!(stored, fixed.expires_at);

		let mut transaction = database.pool().begin().await?;
		let uncommitted = auth
			.create_password_reset_token_in_transaction_with_expiry(
				&mut transaction,
				&user,
				fixed_expiry,
			)
			.await?;
		transaction.rollback().await?;
		assert!(
			!auth
				.is_password_reset_token_usable(&user, &uncommitted.token)
				.await?
		);
		for proof in [&standard, &relative, &fixed] {
			assert!(
				auth.is_password_reset_token_usable(&user, &proof.token)
					.await?
			);
		}

		let replacement = "Replacement recovery fixture password!";
		for expiry in [
			PasswordResetExpiry::Deadline(fixture.expired_at),
			PasswordResetExpiry::Lifetime(TimeDelta::zero()),
		] {
			let expired = auth
				.create_password_reset_token_with_expiry(&user, expiry)
				.await?;
			assert!(
				!auth
					.is_password_reset_token_usable(&user, &expired.token)
					.await?
			);
			assert!(
				auth.reset_password(&expired.token, None, replacement)
					.await?
					.is_none()
			);
		}
		assert!(auth.authenticate_token(&owner.token).await?.is_some());
		assert_eq!(
			auth.reset_password(&fixed.token, None, replacement)
				.await?
				.unwrap()
				.id,
			user.id
		);
		assert!(
			!auth
				.is_password_reset_token_usable(&user, &fixed.token)
				.await?
		);
		Ok(())
	})
	.await
}
