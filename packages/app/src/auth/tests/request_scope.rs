//! Shared request-local bearer checks on a disposable authentication store.

use super::{
	passwords,
	support::{TestResult, with_database},
};
use db3_app::auth::{Auth, AuthError, AuthOptions, IssuedToken, TokenOptions};
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScopeFixture {
	version: u32,
	owner: String,
	peer: String,
	unissued_bearer: String,
	initial_address: String,
	repeat_address: String,
	next_request_address: String,
}

/// Verifies paired bearer identities, request-local usage and refresh after committed revocation.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_auth_request_scope() -> TestResult {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?);
	let fixture: ScopeFixture = serde_json::from_slice(&std::fs::read(
		root.join("fixtures/auth-request-scope-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	with_database("auth_scope", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		let password = "Shared request scope password!";
		let owner = auth
			.register_with_password(
				"Request owner",
				&fixture.owner,
				password,
				TokenOptions::default(),
			)
			.await?;
		let peer = auth
			.register_with_password(
				"Request peer",
				&fixture.peer,
				password,
				TokenOptions::default(),
			)
			.await?;

		sqlx::query("CREATE TABLE scope_verifications (session_id VARCHAR(26) NOT NULL)")
			.execute(database.executor())
			.await?;
		sqlx::query(
			"CREATE TRIGGER observe_scope_verification AFTER UPDATE ON auth_tokens
			FOR EACH ROW INSERT INTO scope_verifications (session_id) VALUES (NEW.id)",
		)
		.execute(database.executor())
		.await?;

		auth.run(async {
			tokio::try_join!(
				biased;
				expect_scoped_session(&auth, &owner, &fixture.initial_address),
				expect_scoped_session(&auth, &owner, &fixture.repeat_address),
			)?;
			expect_scoped_session(&auth, &peer, &fixture.initial_address).await?;
			expect_scoped_session(&auth, &owner, &fixture.repeat_address).await?;
			expect_scoped_address(&auth, &owner, &fixture.initial_address).await?;
			let writes: i64 =
				sqlx::query_scalar("SELECT COUNT(*) FROM scope_verifications WHERE session_id=?")
					.bind(&owner.session_id)
					.fetch_one(database.executor())
					.await?;
			assert_eq!(writes, 1);

			auth.run(expect_scoped_session(
				&auth,
				&owner,
				&fixture.next_request_address,
			))
			.await?;
			expect_scoped_session(&auth, &owner, &fixture.repeat_address).await?;
			expect_scoped_address(&auth, &owner, &fixture.next_request_address).await?;

			auth.run(async {
				assert!(
					auth.authenticate_token(&fixture.unissued_bearer)
						.await?
						.is_none()
				);
				sqlx::query("RENAME TABLE auth_tokens TO scope_auth_tokens_paused")
					.execute(database.executor())
					.await?;
				let repeated_miss = auth.authenticate_token(&fixture.unissued_bearer).await;
				let storage_failure = auth.authenticate_token(&owner.token).await;
				sqlx::query("RENAME TABLE scope_auth_tokens_paused TO auth_tokens")
					.execute(database.executor())
					.await?;
				assert!(repeated_miss?.is_none());
				assert!(matches!(storage_failure, Err(AuthError::Database(_))));
				expect_scoped_session(&auth, &owner, &fixture.next_request_address).await
			})
			.await?;

			sqlx::query(
				"UPDATE auth_tokens SET created_at=UTC_TIMESTAMP(3)-INTERVAL 2 HOUR WHERE id=?",
			)
			.bind(&owner.session_id)
			.execute(database.executor())
			.await?;
			assert!(matches!(
				auth.authenticate_recent_token(&owner.token, Duration::from_secs(60))
					.await,
				Err(AuthError::SessionStale)
			));
			expect_scoped_session(&auth, &owner, &fixture.repeat_address).await?;

			assert!(auth.revoke_current_token().await?);
			assert!(auth.authenticate_token(&owner.token).await?.is_none());
			assert!(auth.user().is_none());
			assert!(auth.current_token_id().is_none());
			expect_scoped_session(&auth, &peer, &fixture.initial_address).await?;
			assert_eq!(auth.revoke_all_tokens(&peer.user).await?, 1);
			assert!(auth.authenticate_token(&peer.token).await?.is_none());
			assert!(auth.user().is_none());
			assert!(auth.current_token_id().is_none());
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		})
		.await?;

		for revoked in [owner, peer] {
			assert!(
				auth.run(auth.authenticate_token(&revoked.token))
					.await?
					.is_none()
			);
		}
		Ok(())
	})
	.await
}

/// Checks that the ambient account and session refer to the same bearer on every lookup.
async fn expect_scoped_session(auth: &Auth, issued: &IssuedToken, address: &str) -> TestResult {
	let verified = auth
		.authenticate_token_with_usage(&issued.token, Some(address))
		.await?
		.unwrap();
	assert_eq!(verified.id, issued.user.id);
	assert_eq!(auth.require_user()?.id, issued.user.id);
	assert_eq!(
		auth.current_token_id().as_deref(),
		Some(issued.session_id.as_str())
	);
	Ok(())
}

/// Reads the device address committed by the real bearer verification.
async fn expect_scoped_address(auth: &Auth, issued: &IssuedToken, expected: &str) -> TestResult {
	let sessions = auth.tokens_for(&issued.user).await?;
	let session = sessions
		.iter()
		.find(|session| session.id == issued.session_id)
		.unwrap();
	assert_eq!(session.ip_address.as_deref(), Some(expected));
	Ok(())
}
