//! Real disposable-MariaDB authentication, recovery, concurrency and provider ownership tests.

#[path = "../../testing/mod.rs"]
mod support;
mod merge;
mod password_hash;
mod password_provider;
mod password_reset_expiry;
mod persistence;
mod provider_model;
mod recovery_model;
mod two_factor_model;
mod session_expiry;
mod session_model;
mod request_scope;

use db3_app::auth::*;
use db3_app::db::fields::StringField;
use db3_app::db::{ActiveRecord, BehaviorFuture, Field, RecordBehavior, Value};
use db3_app::security::{ScryptOptions, ScryptPasswordHash};
use serde_json::json;
use std::sync::Arc;
use support::{with_database, TestResult};

/// Keeps actual scrypt derivation fast while retaining cryptographic and transactional behavior.
fn passwords() -> Arc<ScryptPasswordHash> {
	Arc::new(
		ScryptPasswordHash::new(ScryptOptions {
			cost: 1024,
			block_size: 1,
			..ScryptOptions::default()
		})
		.unwrap(),
	)
}

struct IdentityLifecycle;

impl RecordBehavior for IdentityLifecycle {
	/// Initializes the application's private lifecycle field for inserted accounts.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			if !record.persisted() {
				record.set("lifecycle", Value::Text("account_created".into()))?;
			}
			Ok(())
		})
	}
}

/// Uses a configured identity table and model through Auth, retaining rollback on failed session issuance.
#[tokio::test]
async fn account_registration_uses_the_application_model() -> TestResult {
	with_database("auth_model", |database| async move {
		let options = AuthOptions { identity_table: "members".into(), ..Default::default() };
		let model = IdentityModel::define("members", vec![Field::new("lifecycle", StringField::new(32)).hidden()])?;
		model.records().attach_behavior("account_created", Arc::new(IdentityLifecycle))?;
		let auth = Auth::new(database.clone(), options, passwords())?.with_identity_model(model)?;
		auth.install_schema().await?;
		sqlx::query("ALTER TABLE members ADD COLUMN lifecycle VARCHAR(32) NULL").execute(database.pool()).await?;
		let user = auth.register_with_password("Owner", "member@example.test", "correct member password", TokenOptions::default()).await?;
		let record = auth.identity_record(&user.user.id).await?.unwrap();
		assert_eq!(record.get("lifecycle")?, Some(&Value::Text("account_created".into())));
		let public = record.to_json();
		assert!(public.get("lifecycle").is_none() && public.get("password").is_none());
		assert_eq!(public["email"], "member@example.test");
		assert!(auth.issue_token_for_password("member@example.test", "correct member password", TokenOptions::default()).await?.is_some());

		sqlx::query("CREATE TRIGGER refuse_identity_session BEFORE INSERT ON auth_tokens FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'")
			.execute(database.pool()).await?;
		let rejected = "rejected-member@example.test";
		assert!(auth.register_with_password("Rejected", rejected, "correct member password", TokenOptions::default()).await.is_err());
		assert!(auth.find_by_email(rejected).await?.is_none());
		let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auth_providers WHERE provider_user_id=?").bind(rejected).fetch_one(database.pool()).await?;
		assert_eq!(remaining, 0);
		Ok(())
	}).await
}

/// Registers an account and proves only digests persist while sessions are revocable and account-owned.
#[tokio::test]
async fn registers_hashes_and_revokes_account_sessions_without_leaking_secrets() -> TestResult {
	with_database("auth_sessions", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		let first = auth
			.register_with_password(
				"Ada",
				" ADA@EXAMPLE.COM ",
				"correct password one",
				TokenOptions {
					user_agent: Some("Macintosh Chrome/142.0 Safari/537.36".into()),
					..Default::default()
				},
			)
			.await?;
		let other = auth
			.register_with_password(
				"Grace",
				"grace@example.com",
				"correct password two",
				TokenOptions::default(),
			)
			.await?;
		let second = auth
			.issue_token_for_password(
				"ada@example.com",
				"correct password one",
				TokenOptions {
					user_agent: Some("iPhone Safari/605.1".into()),
					..Default::default()
				},
			)
			.await?
			.unwrap();
		assert_eq!(first.user.email, "ada@example.com");
		assert!(!first.new_device);
		assert!(second.new_device);
		assert_eq!(auth.tokens_for(&first.user).await?.len(), 2);
		let (stored,): (String,) = sqlx::query_as(
			"SELECT CAST(token_hash AS CHAR CHARACTER SET utf8mb4) FROM auth_tokens WHERE id=?",
		)
		.bind(&first.session_id)
		.fetch_one(database.pool())
		.await?;
		assert_ne!(stored, first.token);
		assert_eq!(stored.len(), 64);
		assert!(!auth.revoke_token(&other.user, &first.session_id).await?);
		auth.run(async {
			assert!(auth.authenticate_token(&first.token).await?.is_some());
			assert_eq!(auth.require_user()?.id, first.user.id);
			assert_eq!(auth.revoke_all_tokens(&first.user).await?, 2);
			assert!(auth.user().is_none());
			Ok::<_, AuthError>(())
		})
		.await?;
		assert!(auth.authenticate_token(&first.token).await?.is_none());
		assert!(auth.authenticate_token(&second.token).await?.is_none());
		assert!(auth.authenticate_token(&other.token).await?.is_some());
		let new = auth
			.issue_token_for_password(
				"ada@example.com",
				"correct password one",
				TokenOptions {
					user_agent: Some("iPhone Safari/605.1".into()),
					..Default::default()
				},
			)
			.await?
			.unwrap();
		assert!(!new.new_device);
		assert!(auth.authenticate_token(&new.token).await?.is_some());
		Ok(())
	})
	.await
}

/// Atomically consumes one recovery link and invalidates every older session and recovery proof.
#[tokio::test]
async fn recovery_serializes_competing_links_and_revokes_every_old_credential() -> TestResult {
	with_database("auth_recovery", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		let first = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?;
		let left = auth.create_password_reset_token(&first.user).await?;
		let right = auth.create_password_reset_token(&first.user).await?;
		assert!(auth
			.reset_password(
				&left.token,
				Some("wrong@example.com"),
				"replacement password"
			)
			.await?
			.is_none());
		assert!(auth
			.reset_password(&left.token, None, "short")
			.await
			.is_err());
		assert!(auth.authenticate_token(&first.token).await?.is_some());
		let (a, b) = tokio::join!(
			auth.reset_password(&left.token, Some("ada@example.com"), "replacement password"),
			auth.reset_password(
				&right.token,
				Some("ada@example.com"),
				"other replacement password"
			)
		);
		assert_eq!(usize::from(a?.is_some()) + usize::from(b?.is_some()), 1);
		assert!(auth
			.reset_password(&left.token, None, "replacement password")
			.await?
			.is_none());
		assert!(auth
			.reset_password(&right.token, None, "replacement password")
			.await?
			.is_none());
		assert!(auth.authenticate_token(&first.token).await?.is_none());
		assert!(auth
			.authenticate_password("ada@example.com", "correct password one")
			.await?
			.is_none());
		Ok(())
	})
	.await
}

/// A downstream SQL failure rolls back password replacement, reset consumption and session revocation.
#[tokio::test]
async fn password_replacement_rolls_back_if_revocation_fails() -> TestResult {
	with_database("auth_rollback",|database|async move{
		let auth=Auth::new(database.clone(),AuthOptions::default(),passwords())?;auth.install_schema().await?;
		let first=auth.register_with_password("Ada","ada@example.com","correct password one",TokenOptions::default()).await?;
		let reset=auth.create_password_reset_token(&first.user).await?;
		sqlx::query("CREATE TRIGGER refuse_revocation BEFORE UPDATE ON auth_tokens FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'").execute(database.pool()).await?;
		assert!(auth.reset_password(&reset.token,None,"replacement password").await.is_err());
		sqlx::query("DROP TRIGGER refuse_revocation").execute(database.pool()).await?;
		assert!(auth.authenticate_token(&first.token).await?.is_some());assert!(auth.authenticate_password("ada@example.com","correct password one").await?.is_some());
		assert!(auth.reset_password(&reset.token,None,"replacement password").await?.is_some());
		Ok(())
	}).await
}

/// Counts known and unknown identities equally and requires verified recovery after suspension.
#[tokio::test]
async fn failures_suspend_exact_identity_until_valid_recovery() -> TestResult {
	with_database("auth_suspension", |database| async move {
		let auth = Auth::new(
			database.clone(),
			AuthOptions {
				max_failed_attempts: Some(2),
				..AuthOptions::default()
			},
			passwords(),
		)?;
		auth.install_schema().await?;
		let issued = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?;
		let mut owner_attempt = None;
		for email in ["ada@example.com", "unknown@example.com"] {
			assert!(auth
				.authenticate_password(email, "incorrect password")
				.await?
				.is_none());
			let failure = auth.authenticate_password(email, "incorrect password").await;
			let Err(AuthError::Suspended { transition: Some(receipt) }) = failure else {
				panic!("threshold request must carry one committed occurrence");
			};
			let saved = auth.find_password_login_attempt(&receipt.attempt_id).await?.unwrap();
			assert_eq!(saved.identity.as_deref(), Some(email));
			assert_eq!(saved.suspension_id.as_deref(), Some(receipt.suspension_id.as_str()));
			assert_eq!(saved.failed_attempts, 2);
			assert!(saved.suspended_at.is_some());
			if email == issued.user.email {
				owner_attempt = Some(receipt.attempt_id);
			}
			assert!(matches!(
				auth.authenticate_password(email, "correct password one")
					.await,
				Err(AuthError::Suspended { transition: None })
			));
		}
		let reset = auth.create_password_reset_token(&issued.user).await?;
		assert!(auth
			.reset_password(
				&reset.token,
				Some("other@example.com"),
				"replacement password"
			)
			.await?
			.is_none());
		assert!(matches!(
			auth.authenticate_password("ada@example.com", "correct password one")
				.await,
			Err(AuthError::Suspended { .. })
		));
		auth.reset_password(
			&reset.token,
			Some("ada@example.com"),
			"replacement password",
		)
		.await?
		.unwrap();
		let saved = auth.find_password_login_attempt(owner_attempt.as_deref().unwrap()).await?.unwrap();
		assert_eq!(saved.failed_attempts, 0);
		assert!(saved.suspension_id.is_none() && saved.suspended_at.is_none());
		assert!(auth
			.authenticate_password("ada@example.com", "replacement password")
			.await?
			.is_some());
		let (count,): (i64,) = sqlx::query_as(
			"SELECT COUNT(*) FROM auth_password_login_attempts WHERE suspended_at IS NOT NULL",
		)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(count, 1);
		Ok(())
	})
	.await
}

/// Test provider verifies proof only and leaves all persistence and merging decisions to Auth.
struct FixtureProvider;
impl AuthProvider for FixtureProvider {
	/// Uses a stable test-only provider namespace.
	fn provider(&self) -> &str {
		"fixture"
	}
	/// Returns a normalized profile only for explicitly accepted external proof.
	fn verify(&self, input: serde_json::Value) -> ProviderFuture<'_> {
		Box::pin(async move {
			if input["proof"] != "verified" {
				return Ok(None);
			}
			Ok(Some(ProviderProfile {
				provider: "fixture".into(),
				provider_user_id: input["subject"].as_str().unwrap_or("subject").into(),
				email: Some(
					input["email"]
						.as_str()
						.unwrap_or("external@example.com")
						.into(),
				),
				email_verified_at: None,
				name: Some("External".into()),
				avatar_url: Some("https://example.com/provider.png".into()),
				label: Some("Fixture".into()),
				profile: None,
			}))
		})
	}
}

/// Replaces provider declarations without removing links or interrupting current sessions.
#[tokio::test]
async fn configured_provider_registry_preserves_existing_accounts() -> TestResult {
	with_database("auth_registry", |database| async move {
		let initial = Auth::new(database, AuthOptions::default(), passwords())?;
		initial.install_schema().await?;
		let email = "registry-owner@example.test";
		let password = "synthetic password for provider policy";
		let owner = initial.register_with_password("Provider policy owner", email, password, TokenOptions::default()).await?;
		let proof = json!({"proof": "verified", "subject": "configured-registry", "email": email});
		let registry = ProviderRegistry::from([
			("password".into(), ProviderConfig::Disabled),
			("fixture".into(), ProviderConfig::Disabled),
			("workspace".into(), ProviderConfig::Driver(Arc::new(FixtureProvider))),
		]);
		let configured = initial.clone().with_provider_registry(registry)?;
		assert_eq!(initial.configured_providers(), ["password"]);
		assert_eq!(configured.configured_providers(), ["workspace"]);
		assert!(matches!(configured.issue_token_for_password(email, password, TokenOptions::default()).await,
			Err(AuthError::ProviderUnavailable)));
		assert!(matches!(configured.register_with_password("Unadmitted owner", "unadmitted@example.test", password, TokenOptions::default()).await,
			Err(AuthError::ProviderUnavailable)));
		assert_eq!(configured.authenticate_token(&owner.token).await?.unwrap().id, owner.user.id);
		assert!(matches!(configured.issue_token_for_provider("fixture", proof.clone(), TokenOptions::default()).await,
			Err(AuthError::ProviderUnavailable)));
		let link = configured.link_provider(&owner.user, "workspace", proof.clone()).await?.unwrap();
		assert_eq!(link.provider, "workspace");
		let resumed = configured.issue_token_for_provider("workspace", proof, TokenOptions::default()).await?.unwrap();
		assert_eq!(resumed.user.id, owner.user.id);
		assert!(matches!(initial.clone().with_provider_registry(ProviderRegistry::from([("invalid".into(), ProviderConfig::Enabled)])),
			Err(AuthError::InvalidInput)));
		let restored = configured.with_provider_registry(ProviderRegistry::from([("password".into(), ProviderConfig::Enabled)]))?;
		assert_eq!(restored.configured_providers(), ["password"]);
		let resumed = restored.issue_token_for_password(email, password, TokenOptions::default()).await?.unwrap();
		assert_eq!(resumed.user.id, owner.user.id);
		assert!(restored.providers_for(&owner.user).await?.iter().any(|saved| saved.id == link.id));
		Ok(())
	}).await
}

/// Prevents email-only automatic linking and protects a canonical account's final login method.
#[tokio::test]
async fn external_providers_require_explicit_linking_and_preserve_final_login() -> TestResult {
	with_database("auth_providers", |database| async move {
		let auth = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		auth.install_schema().await?;
		auth.register_provider(Arc::new(FixtureProvider))?;
		let issued = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?;
		let proof = json!({"proof":"verified","email":"ada@example.com"});
		assert!(matches!(
			auth.issue_token_for_provider("fixture", proof.clone(), TokenOptions::default())
				.await,
			Err(AuthError::IdentityExists)
		));
		assert!(matches!(
			auth.unlink_provider(&issued.user, "password").await,
			Err(AuthError::LastProvider)
		));
		let link = auth
			.link_provider(&issued.user, "fixture", proof.clone())
			.await?
			.unwrap();
		assert_eq!(auth.providers_for(&issued.user).await?.len(), 2);
		let external = auth
			.issue_token_for_provider("fixture", proof.clone(), TokenOptions::default())
			.await?
			.unwrap();
		assert_eq!(external.user.id, issued.user.id);
		assert!(issued.created_user);assert!(!external.created_user);
		assert!(serde_json::to_value(&issued)?.get("createdUser").is_none());
		assert!(auth.unlink_provider(&issued.user, &link.id).await?);
		let other = auth
			.register_with_password(
				"Other",
				"other@example.com",
				"other correct password",
				TokenOptions::default(),
			)
			.await?;
		auth.link_provider(&issued.user, "fixture", proof.clone())
			.await?
			.unwrap();
		assert!(matches!(
			auth.link_provider(&other.user, "fixture", proof).await,
			Err(AuthError::ProviderLinked { user_id, .. }) if user_id == issued.user.id
		));
		let proof=json!({"proof":"verified","subject":"new-source-account","email":"fresh@example.com"});
		let first=auth.issue_token_for_provider("fixture",proof.clone(),TokenOptions::default()).await?.unwrap();
		let returning=auth.issue_token_for_provider("fixture",proof,TokenOptions::default()).await?.unwrap();
		assert!(first.created_user);assert!(!returning.created_user);assert_eq!(first.user.id,returning.user.id);
		Ok(())
	})
	.await
}
