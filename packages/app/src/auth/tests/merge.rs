//! Shared account merge contract against real MariaDB transactions.

use super::{passwords, with_database, TestResult};
use db3_app::auth::{
	totp_code, Auth, AuthError, AuthOptions, AuthProvider, IssuedToken, MergeSessions,
	MergeUsersOptions, ProviderFuture, ProviderProfile, TokenOptions,
};
use db3_app::security::Security;
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::mysql::{MySqlConnection, MySqlPool};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

/// Identity and password supplied by the portable fixture.
#[derive(Deserialize)]
struct Account {
	name: String,
	email: String,
	password: String,
}

/// Versioned inputs for account proof, provider collisions and app-owned resources.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MergeCase {
	version: u8,
	source: Account,
	destination: Account,
	extra: Account,
	max_age_ms: u64,
	note_id: String,
	attachment: String,
	transfer_provider: String,
	transfer_subject: String,
	conflicting_provider: String,
	conflicting_subject: String,
	destination_subject: String,
}

/// Simulates external proof and uses the real Auth service for provider ownership.
struct MergeProvider(String);

impl AuthProvider for MergeProvider {
	/// Returns the external identity namespace selected by the fixture.
	fn provider(&self) -> &str {
		&self.0
	}

	/// Returns the verified test identity encoded in the supplied response.
	fn verify(&self, input: Value) -> ProviderFuture<'_> {
		Box::pin(async move {
			let (Some(subject), Some(email)) = (input["subject"].as_str(), input["email"].as_str())
			else {
				return Ok(None);
			};
			Ok(Some(ProviderProfile {
				provider: self.0.clone(),
				provider_user_id: subject.into(),
				email: Some(email.into()),
				email_verified_at: None,
				name: Some("External account".into()),
				label: None,
				avatar_url: None,
				profile: None,
			}))
		})
	}
}

/// Verifies safe consolidation of privately owned rows and accounts against the shared case.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_account_merge_preserves_the_surviving_identity_and_data() -> TestResult {
	let root =
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contract directory")?);
	let spec: MergeCase =
		serde_json::from_slice(&std::fs::read(root.join("fixtures/account-merge-v1.json"))?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_merge", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		auth.set_two_factor_security(Arc::new(Security::from_key(&Security::generate_key()?)?))?;
		auth.register_provider(Arc::new(MergeProvider(spec.transfer_provider.clone())))?;
		auth.register_provider(Arc::new(MergeProvider(spec.conflicting_provider.clone())))?;
		let source = auth.register_with_password(&spec.source.name, &spec.source.email, &spec.source.password, TokenOptions::default()).await?;
		let into = auth.register_with_password(&spec.destination.name, &spec.destination.email, &spec.destination.password, TokenOptions::default()).await?;
		let extra = auth.register_with_password(&spec.extra.name, &spec.extra.email, &spec.extra.password, TokenOptions::default()).await?;
		let proof = json!({"subject":spec.transfer_subject,"email":source.user.email});
		auth.link_provider(&source.user, &spec.transfer_provider, proof.clone()).await?.ok_or("first provider missing")?;
		auth.link_provider(&source.user, &spec.conflicting_provider,
			json!({"subject":spec.conflicting_subject,"email":source.user.email})).await?.ok_or("source provider missing")?;
		auth.link_provider(&into.user, &spec.conflicting_provider,
			json!({"subject":spec.destination_subject,"email":into.user.email})).await?.ok_or("destination provider missing")?;
		assert!(matches!(auth.link_provider(&into.user, &spec.conflicting_provider,
			json!({"subject":spec.conflicting_subject,"email":source.user.email})).await,
			Err(AuthError::ProviderLinked { provider, provider_user_id, user_id })
			if provider == spec.conflicting_provider && provider_user_id == spec.conflicting_subject && user_id == source.user.id));
		let secondary = auth.issue_token_for_provider(&spec.transfer_provider, proof.clone(), TokenOptions::default()).await?.ok_or("source provider could not sign in")?;
		let reset = auth.create_password_reset_token(&source.user).await?;
		let setup = auth.start_two_factor(&source.user, "db3 merge").await?;
		let code = totp_code(&setup.secret, chrono::Utc::now().timestamp() / 30)?;
		let codes = auth.confirm_two_factor(&source.user, &code).await?;

		let pool = database.pool();
		sqlx::query(&format!("CREATE TABLE merge_notes (id VARCHAR(64) PRIMARY KEY,
			owner_id CHAR(26) COLLATE ascii_bin NOT NULL,
			FOREIGN KEY(owner_id) REFERENCES `{}`(id) ON DELETE CASCADE) ENGINE=InnoDB", auth.identity_table()))
			.execute(pool).await?;
		sqlx::query("CREATE TABLE merge_attachments (note_id VARCHAR(64) PRIMARY KEY, content TEXT NOT NULL,
			FOREIGN KEY(note_id) REFERENCES merge_notes(id) ON DELETE CASCADE) ENGINE=InnoDB").execute(pool).await?;
		sqlx::query("INSERT INTO merge_notes (id,owner_id) VALUES (?,?)").bind(&spec.note_id).bind(&source.user.id).execute(pool).await?;
		sqlx::query("INSERT INTO merge_attachments (note_id,content) VALUES (?,?)").bind(&spec.note_id).bind(&spec.attachment).execute(pool).await?;

		let age = Duration::from_millis(spec.max_age_ms);
		let proved = |source_token, destination_token| MergeSessions { source_token, destination_token, max_age: age };
		assert!(matches!(auth.merge_users(&source.user.id, &into.user, MergeUsersOptions {
			sessions: Some(proved(&extra.token, &into.token)), move_data: Some(Box::new(move_notes)),
		}).await, Err(AuthError::Unauthenticated)));

		sqlx::query("UPDATE auth_tokens SET created_at=CURRENT_TIMESTAMP(3)-INTERVAL 1 HOUR WHERE user_id=?")
			.bind(&source.user.id).execute(pool).await?;
		assert!(matches!(auth.merge_users(&source.user.id, &into.user, MergeUsersOptions {
			sessions: Some(proved(&source.token, &into.token)), move_data: Some(Box::new(move_notes)),
		}).await, Err(AuthError::SessionStale)));
		let challenge = require_factor(auth.issue_token_for_provider(&spec.transfer_provider, proof.clone(), TokenOptions::default()).await)?;
		assert!(matches!(auth.merge_users(&source.user.id, &into.user, MergeUsersOptions {
			sessions: Some(proved(&challenge, &into.token)), move_data: Some(Box::new(move_notes)),
		}).await, Err(AuthError::Unauthenticated)));
		let fresh = auth.complete_two_factor(&challenge, &codes[0], TokenOptions::default()).await?;
		let pending = require_factor(auth.issue_token_for_password(&source.user.email, &spec.source.password, TokenOptions::default()).await)?;
		assert!(matches!(auth.merge_users(&source.user.id, &into.user, MergeUsersOptions {
			sessions: Some(proved(&fresh.token, &into.token)),
			move_data: Some(Box::new(|connection, from, into| Box::pin(async move {
				move_notes(connection, from, into).await?;
				Err(AuthError::ProviderUnavailable)
			}))),
		}).await, Err(AuthError::ProviderUnavailable)));
		assert_attachment(pool, &spec, &source.user.id).await?;
		assert!(auth.authenticate_token(&source.token).await?.is_some());

		let (entered, wait_for_destination) = oneshot::channel();
		let (resume, wait_for_other) = oneshot::channel();
		let winning = auth.merge_users(&source.user.id, &into.user, MergeUsersOptions {
			sessions: Some(proved(&fresh.token, &into.token)),
			move_data: Some(Box::new(move |connection, from, into| Box::pin(async move {
				let _ = entered.send(());
				wait_for_other.await.map_err(|_| AuthError::InvalidInput)?;
				move_notes(connection, from, into).await
			}))),
		});
		let competing = async {
			wait_for_destination.await?;
			let _ = resume.send(());
			Ok::<_, Box<dyn std::error::Error + Send + Sync>>(auth.merge_users(&source.user.id, &extra.user, MergeUsersOptions {
				sessions: Some(proved(&fresh.token, &extra.token)), move_data: Some(Box::new(move_notes)),
			}).await)
		};
		let (won, competed) = tokio::join!(winning, competing);
		won?;
		assert!(matches!(competed?, Err(AuthError::Unauthenticated)));
		assert_attachment(pool, &spec, &into.user.id).await?;
		for old in [&source.token, &secondary.token, &fresh.token] {
			assert!(auth.authenticate_token(old).await?.is_none());
		}
		let kept = auth.authenticate_token(&into.token).await?.ok_or("destination session was revoked")?;
		assert_eq!(kept.id, into.user.id);
		assert_eq!(kept.email, into.user.email);
		assert_eq!(kept.name, into.user.name);
		assert!(auth.issue_token_for_password(&into.user.email, &spec.destination.password, TokenOptions::default()).await?.is_some());
		assert!(auth.issue_token_for_password(&source.user.email, &spec.source.password, TokenOptions::default()).await?.is_none());
		assert!(auth.reset_password(&reset.token, None, &spec.source.password).await?.is_none());
		assert!(matches!(auth.complete_two_factor(&pending, &codes[1], TokenOptions::default()).await, Err(AuthError::TwoFactorExpired)));
		let moved = auth.issue_token_for_provider(&spec.transfer_provider, proof, TokenOptions::default()).await?.ok_or("moved provider could not sign in")?;
		assert_eq!(moved.user.id, into.user.id);
		let subjects: Vec<String> = sqlx::query_scalar("SELECT CAST(provider_user_id AS CHAR CHARACTER SET utf8mb4)
			FROM auth_providers WHERE provider=?").bind(&spec.conflicting_provider).fetch_all(pool).await?;
		assert_eq!(subjects, vec![spec.destination_subject]);
		Ok(())
	}).await
}

/// Extracts an authenticator challenge from a first-factor sign-in without a bearer token.
fn require_factor(outcome: Result<Option<IssuedToken>, AuthError>) -> Result<String, AuthError> {
	match outcome {
		Err(AuthError::TwoFactorRequired(challenge)) => Ok(challenge.0),
		Err(error) => Err(error),
		Ok(_) => Err(AuthError::InvalidInput),
	}
}

/// Transfers the source's notes without changing their IDs or attached resource keys.
fn move_notes<'tx>(
	connection: &'tx mut MySqlConnection,
	from: &'tx str,
	into: &'tx str,
) -> BoxFuture<'tx, Result<(), AuthError>> {
	Box::pin(async move {
		sqlx::query("UPDATE merge_notes SET owner_id=? WHERE owner_id=?")
			.bind(into)
			.bind(from)
			.execute(connection)
			.await?;
		Ok(())
	})
}

/// Reads the stored attachment through the account that owns its note.
async fn assert_attachment(pool: &MySqlPool, spec: &MergeCase, owner: &str) -> TestResult {
	let content: String = sqlx::query_scalar("SELECT content FROM merge_attachments JOIN merge_notes ON note_id=id WHERE id=? AND owner_id=?")
		.bind(&spec.note_id).bind(owner).fetch_one(pool).await?;
	assert_eq!(content, spec.attachment);
	Ok(())
}
