//! Session deadline contracts against the real Auth database.

use super::{
	passwords,
	support::{TestResult, with_database},
};
use chrono::{DateTime, TimeZone, Utc};
use db3_app::auth::{Auth, AuthOptions, TokenOptions};
use db3_app::db::Database;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::mysql::MySqlPoolOptions;
use std::{path::PathBuf, time::Duration};

/// Inputs shared with the Go and TypeScript bearer tests.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeadlineFixture {
	version: u32,
	relative_ms: u64,
	absolute_at: DateTime<Utc>,
	expired_at: DateTime<Utc>,
}

/// Verifies expiry precedence, the saved inventory and bearer admission.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_session_deadlines() -> TestResult {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?);
	let fixture: DeadlineFixture = serde_json::from_slice(&std::fs::read(
		root.join("fixtures/session-expiry-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);

	with_database("auth_deadlines", |database| async move {
		let auth = Auth::new(database, AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		let initial = auth
			.register_with_password(
				"Session fixture owner",
				"session-deadline@example.test",
				"Session deadline fixture password!",
				TokenOptions::default(),
			)
			.await?;
		let user = initial.user;
		let options = TokenOptions {
			expires_in: Some(Duration::from_millis(fixture.relative_ms)),
			..Default::default()
		};
		let timed = auth.with_session_expiry(Some(fixture.absolute_at))?;
		let fixed = timed.create_token(&user, options.clone()).await?;
		let start = Utc::now().timestamp_millis();
		let relative = auth.create_token(&user, options.clone()).await?;
		let finish = Utc::now().timestamp_millis();
		let never = auth.with_session_expiry(None)?;
		let timeless = never.create_token(&user, options.clone()).await?;
		let expired = auth
			.with_session_expiry(Some(fixture.expired_at))?
			.create_token(&user, options)
			.await?;

		assert_eq!(
			fixed.expires_at,
			Some(fixture.absolute_at.timestamp_millis())
		);
		let lifetime = i64::try_from(fixture.relative_ms)?;
		assert!((start + lifetime..=finish + lifetime).contains(&relative.expires_at.unwrap()));
		assert_eq!(timeless.expires_at, None);
		for session in [&fixed, &relative, &timeless] {
			assert_eq!(
				auth.authenticate_token(&session.token).await?.unwrap().id,
				user.id
			);
		}
		assert!(auth.authenticate_token(&expired.token).await?.is_none());
		let sessions = auth.tokens_for(&user).await?;
		assert_eq!(
			sessions
				.iter()
				.find(|session| session.id == fixed.session_id)
				.unwrap()
				.expires_at,
			fixed.expires_at,
		);
		assert_eq!(
			sessions
				.iter()
				.find(|session| session.id == timeless.session_id)
				.unwrap()
				.expires_at,
			None
		);
		assert!(
			sessions
				.iter()
				.all(|session| session.id != expired.session_id)
		);
		assert!(auth.revoke_token(&user, &timeless.session_id).await?);
		assert!(auth.authenticate_token(&timeless.token).await?.is_none());
		Ok(())
	})
	.await
}

/// Upgrades legacy session and proof deadlines through an independently configured pool.
#[tokio::test]
async fn auth_expiry_expansion_preserves_legacy_rows() -> TestResult {
	with_database("auth_expiry", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		sqlx::query("ALTER TABLE auth_tokens MODIFY COLUMN expires_at TIMESTAMP(3) NULL")
			.execute(database.pool())
			.await?;
		sqlx::query(
			"ALTER TABLE password_reset_tokens MODIFY COLUMN expires_at TIMESTAMP(3) NOT NULL",
		)
		.execute(database.pool())
		.await?;
		let legacy = auth
			.register_with_password(
				"Legacy owner",
				"legacy-session@example.test",
				"Legacy session fixture password!",
				TokenOptions {
					expires_in: Some(Duration::from_secs(120)),
					..Default::default()
				},
			)
			.await?;
		let legacy_time = legacy.expires_at.unwrap();
		// Use the previous timestamp conversion for the existing persisted deadline.
		sqlx::query("UPDATE auth_tokens SET expires_at=FROM_UNIXTIME(? / 1000) WHERE id=?")
			.bind(legacy_time)
			.bind(&legacy.session_id)
			.execute(database.pool())
			.await?;
		let legacy_reset = auth.create_password_reset_token(&legacy.user).await?;
		let proof_hash = format!("{:x}", Sha256::digest(legacy_reset.token.as_bytes()));
		sqlx::query(
			"UPDATE password_reset_tokens SET expires_at=FROM_UNIXTIME(? / 1000) WHERE token_hash=?",
		)
		.bind(legacy_reset.expires_at)
		.bind(&proof_hash)
		.execute(database.pool())
		.await?;

		let external_pool = MySqlPoolOptions::new()
			.max_connections(1)
			.after_connect(|connection, _| {
				Box::pin(async move {
					sqlx::query("SET time_zone='+05:30'")
						.execute(connection)
						.await?;
					Ok(())
				})
			})
			.connect_with(database.pool().connect_options().as_ref().clone())
			.await?;
		let upgraded = Auth::new(
			Database::from_pool(external_pool.clone()),
			AuthOptions::default(),
			passwords(),
		)?;
		let result: TestResult = async {
			upgraded.install_schema().await?;
			upgraded.install_schema().await?;
			let zone: String = sqlx::query_scalar("SELECT CAST(@@session.time_zone AS CHAR)")
				.fetch_one(&external_pool)
				.await?;
			assert_eq!(zone, "+05:30");
			let column_types: Vec<String> = sqlx::query_scalar(
				"SELECT CAST(COLUMN_TYPE AS CHAR) FROM information_schema.COLUMNS
				 WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN ('auth_tokens','password_reset_tokens')
				 AND COLUMN_NAME='expires_at'",
			)
			.fetch_all(&external_pool)
			.await?;
			assert_eq!(column_types, ["datetime(3)", "datetime(3)"]);
			let proof_deadline: i64 = sqlx::query_scalar(
				"SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',expires_at) DIV 1000
				 FROM password_reset_tokens WHERE token_hash=?",
			)
			.bind(proof_hash)
			.fetch_one(&external_pool)
			.await?;
			assert_eq!(proof_deadline, legacy_reset.expires_at);

			assert_eq!(
				upgraded
					.authenticate_token(&legacy.token)
					.await?
					.unwrap()
					.id,
				legacy.user.id
			);
			assert_eq!(
				upgraded.tokens_for(&legacy.user).await?[0].expires_at,
				Some(legacy_time)
			);
			let future = Utc
				.with_ymd_and_hms(2142, 4, 5, 12, 23, 45)
				.single()
				.unwrap();
			let fixed = upgraded
				.with_session_expiry(Some(future))?
				.create_token(&legacy.user, TokenOptions::default())
				.await?;
			let devices = auth.tokens_for(&legacy.user).await?;
			assert_eq!(
				devices
					.iter()
					.find(|device| device.id == fixed.session_id)
					.unwrap()
					.expires_at,
				Some(future.timestamp_millis()),
			);
			assert!(
				upgraded
					.revoke_token(&legacy.user, &fixed.session_id)
					.await?
			);
			assert!(auth.authenticate_token(&fixed.token).await?.is_none());
			assert!(
				upgraded
					.with_session_expiry(Utc.with_ymd_and_hms(10000, 1, 1, 0, 0, 0).single())
					.is_err()
			);
			assert!(
				upgraded
					.is_password_reset_token_usable(&legacy.user, &legacy_reset.token)
					.await?
			);
			assert!(
				upgraded
					.reset_password(&legacy_reset.token, None, "replacement fixture password")
					.await?
					.is_some()
			);
			Ok(())
		}
		.await;
		external_pool.close().await;
		result
	})
	.await
}
