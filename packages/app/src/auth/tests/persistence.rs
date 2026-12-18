//! Shared authentication storage exercised with application-owned MariaDB relations.

use super::{TestResult, passwords, with_database};
use db3_app::auth::{
	Auth, AuthError, AuthOptions, AuthProvider, AuthTables, MergeSessions, MergeUsersOptions,
	ProviderFuture, ProviderProfile, TokenOptions, totp_code,
};
use db3_app::db::Database;
use db3_app::security::Security;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::mysql::MySqlPoolOptions;
use std::{path::PathBuf, sync::Arc, time::Duration};

/// Describes the app-owned relations and records shared with the reference edition.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistenceCase {
	version: u8,
	identity: Credential,
	replacement_password: String,
	provider: FixtureProvider,
	tables: Relations,
	record_purpose: RecordPurpose,
}

/// Carries fixture values for ordinary account registration.
#[derive(Deserialize)]
struct Credential {
	name: String,
	email: String,
	password: String,
}

/// Names four distinct relations commissioned by the host.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Relations {
	providers: String,
	sessions: String,
	recovery: String,
	second_factors: String,
}

impl Relations {
	/// Supplies the native binding without changing the fixture's shared names.
	fn auth_tables(&self) -> AuthTables {
		AuthTables {
			providers: self.providers.clone(),
			sessions: self.sessions.clone(),
			password_resets: self.recovery.clone(),
			second_factors: self.second_factors.clone(),
			..AuthTables::default()
		}
	}
}

/// Holds an application-owned column default and a later update.
#[derive(Deserialize)]
struct RecordPurpose {
	initial: String,
	updated: String,
}

/// Simulates an external verifier for the known fixture account.
#[derive(Clone, Deserialize)]
struct FixtureProvider {
	name: String,
	subject: String,
	proof: String,
}

impl AuthProvider for FixtureProvider {
	/// Uses the same provider namespace before and after reopening.
	fn provider(&self) -> &str { &self.name }

	/// Converts the synthetic proof into the real provider-link contract.
	fn verify(&self, input: Value) -> ProviderFuture<'_> {
		Box::pin(async move {
			Ok((input.as_str() == Some(self.proof.as_str())).then(|| ProviderProfile {
				provider: self.name.clone(),
				provider_user_id: self.subject.clone(),
				email: None,
				email_verified_at: None,
				name: None,
				label: None,
				avatar_url: None,
				profile: None,
			}))
		})
	}
}

/// Opens Auth with the host's relation binding, real cipher and proof fixture.
fn open(database: Database, spec: &PersistenceCase, security: Arc<Security>) -> Result<Auth, AuthError> {
	let auth = Auth::new(database, AuthOptions::default(), passwords())?
		.with_persistence_tables(spec.tables.auth_tables())?;
	auth.set_two_factor_security(security)?;
	auth.register_provider(Arc::new(spec.provider.clone()))?;
	Ok(auth)
}

/// Uses the shared fixture through enrollment, reopening, recovery and account consolidation.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_auth_persistence_uses_app_owned_relations() -> TestResult {
	let contracts = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("missing contracts directory")?);
	let spec: PersistenceCase = serde_json::from_slice(&std::fs::read(contracts.join("fixtures/auth-persistence-v1.json"))?)?;
	assert_eq!(spec.version, 1);
	with_database("auth_records", |database| async move {
		let security = Arc::new(Security::from_key(&Security::generate_key()?)?);
		let auth = open(database.clone(), &spec, Arc::clone(&security))?;
		auth.install_schema().await?;
		let tables = [
			&spec.tables.providers, &spec.tables.sessions, &spec.tables.recovery, &spec.tables.second_factors,
		];
		for table in tables {
			sqlx::query(&format!("ALTER TABLE `{table}` ADD COLUMN record_purpose VARCHAR(32) NOT NULL DEFAULT ?"))
				.bind(&spec.record_purpose.initial)
				.execute(database.pool()).await?;
		}
		let issued = auth.register_with_password(
			&spec.identity.name, &spec.identity.email, &spec.identity.password,
			TokenOptions { name: Some("Notes device".into()), ..Default::default() },
		).await?;
		auth.link_provider(&issued.user, &spec.provider.name, json!(spec.provider.proof))
			.await?.ok_or("missing configured provider link")?;
		let retired = auth.create_token(&issued.user, TokenOptions::default()).await?;
		let setup = auth.start_two_factor(&issued.user, "Notes fixture").await?;
		let code = totp_code(&setup.secret, chrono::Utc::now().timestamp() / 30 - 1)?;
		let codes = auth.confirm_two_factor(&issued.user, &code).await?;
		let reset = auth.create_password_reset_token(&issued.user).await?;
		for table in tables {
			let values: Vec<String> = sqlx::query_scalar(&format!(
				"SELECT record_purpose FROM `{table}` WHERE user_id=?",
			)).bind(&issued.user.id).fetch_all(database.pool()).await?;
			assert!(!values.is_empty() && values.iter().all(|value| value == &spec.record_purpose.initial));
			sqlx::query(&format!("UPDATE `{table}` SET record_purpose=? WHERE user_id=?"))
				.bind(&spec.record_purpose.updated)
				.bind(&issued.user.id)
				.execute(database.pool()).await?;
		}
		let defaults: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()
			 AND TABLE_NAME IN ('auth_providers','auth_tokens','password_reset_tokens','auth_two_factor')",
		).fetch_one(database.pool()).await?;
		assert_eq!(defaults, 0);
		drop(auth);

		let reopened = MySqlPoolOptions::new().max_connections(2)
			.connect_with(database.pool().connect_options().as_ref().clone()).await?;
		let auth = open(Database::from_pool(reopened.clone()), &spec, security)?;
		let current = auth.authenticate_token(&issued.token).await?.ok_or("missing persisted session")?;
		assert_eq!(current.id, issued.user.id);
		assert_eq!(auth.tokens_for(&current).await?.len(), 2);
		let mut providers: Vec<_> = auth.providers_for(&current).await?.into_iter().map(|record| record.provider).collect();
		providers.sort();
		assert_eq!(providers, [spec.provider.name.as_str(), "password"]);
		assert!(auth.revoke_token(&current, &retired.session_id).await?);
		assert!(auth.authenticate_token(&retired.token).await?.is_none());
		assert!(auth.is_password_reset_token_usable(&current, &reset.token).await?);
		let reset_user = auth.reset_password(&reset.token, None, &spec.replacement_password)
			.await?.ok_or("configured recovery proof did not redeem")?;
		assert_eq!(reset_user.id, current.id);
		assert!(!auth.is_password_reset_token_usable(&current, &reset.token).await?);
		assert!(auth.authenticate_token(&issued.token).await?.is_none());
		let challenge = match auth.issue_token_for_password(
			&spec.identity.email, &spec.replacement_password, TokenOptions::default(),
		).await {
			Err(AuthError::TwoFactorRequired(challenge)) => challenge.0,
			_ => return Err("expected configured second-factor challenge".into()),
		};
		let signed_in = auth.complete_two_factor(&challenge, &codes[0], TokenOptions::default()).await?;
		assert_eq!(signed_in.user.id, current.id);
		assert_eq!(auth.two_factor_status(&current).await?.recovery_codes_left, codes.len() - 1);
		let purpose: String = sqlx::query_scalar(&format!(
			"SELECT record_purpose FROM `{}` WHERE user_id=?", spec.tables.second_factors,
		)).bind(&current.id).fetch_one(&reopened).await?;
		assert_eq!(purpose, spec.record_purpose.updated);

		let destination = auth.register_with_password(
			"Destination", "staged-destination@example.test", &spec.identity.password, TokenOptions::default(),
		).await?;
		auth.merge_users(&current.id, &destination.user, MergeUsersOptions {
			sessions: Some(MergeSessions {
				source_token: &signed_in.token,
				destination_token: &destination.token,
				max_age: Duration::from_secs(60),
			}),
			..Default::default()
		}).await?;
		assert!(auth.authenticate_token(&signed_in.token).await?.is_none());
		assert!(auth.authenticate_token(&destination.token).await?.is_some());
		assert!(auth.providers_for(&destination.user).await?.iter().any(|row| row.provider == spec.provider.name));
		for table in tables {
			let remaining: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{table}` WHERE user_id=?"))
				.bind(&current.id).fetch_one(&reopened).await?;
			assert_eq!(remaining, 0);
		}
		reopened.close().await;
		Ok(())
	}).await
}
