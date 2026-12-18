//! Verifies a host-owned password proof driver through the shared Auth persistence contract.

use super::{
	passwords,
	support::{with_database, TestResult},
};
use db3_app::auth::{
	Auth, AuthError, AuthOptions, AuthProvider, ProviderConfig, ProviderFuture, ProviderProfile,
	ProviderRegistry, TokenOptions,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};

/// The identity fields and synthetic proof supplied by the shared test fixture.
#[derive(Clone, Deserialize)]
struct Credentials {
	name: String,
	email: String,
	password: String,
}

/// The fixture identities and the directory's stable issuer and account subject.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	issuer: String,
	subject: String,
	unenrolled_email: String,
	legacy: Credentials,
	managed: Credentials,
	wrong_password: String,
}

/// Simulates a first-party credential directory without issuing accounts or sessions itself.
struct FixtureDirectory {
	issuer: String,
	subject: String,
	managed: Credentials,
}

impl AuthProvider for FixtureDirectory {
	/// Identifies the upstream proof issuer before Auth applies its registry key.
	fn provider(&self) -> &str {
		&self.issuer
	}

	/// Returns the fixture subject only after receiving the configured synthetic proof.
	fn verify(&self, input: Value) -> ProviderFuture<'_> {
		Box::pin(async move {
			if input.get("email").and_then(Value::as_str) != Some(self.managed.email.as_str())
				|| input.get("password").and_then(Value::as_str)
					!= Some(self.managed.password.as_str())
			{
				return Ok(None);
			}
			Ok(Some(ProviderProfile {
				provider: self.issuer.clone(),
				provider_user_id: self.subject.clone(),
				email: Some(self.managed.email.clone()),
				name: Some(self.managed.name.clone()),
				email_verified_at: None,
				avatar_url: None,
				label: None,
				profile: None,
			}))
		})
	}
}

/// Exercises the verified provider, local credential refusal and last-provider protection.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_password_provider() -> TestResult {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(
		root.join("fixtures/auth-password-provider-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	with_database("auth_driver", |database| async move {
		let options = TokenOptions::default();
		let standard = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		standard.install_schema().await?;
		let legacy = standard
			.register_with_password(
				&fixture.legacy.name,
				&fixture.legacy.email,
				&fixture.legacy.password,
				options.clone(),
			)
			.await?;
		let directory = Arc::new(FixtureDirectory {
			issuer: fixture.issuer,
			subject: fixture.subject.clone(),
			managed: fixture.managed.clone(),
		});
		let delegated = standard
			.clone()
			.with_provider_registry(ProviderRegistry::from([
				("password".into(), ProviderConfig::Driver(directory.clone())),
				("alternate".into(), ProviderConfig::Driver(directory)),
			]))?;
		assert_eq!(delegated.configured_providers(), ["alternate", "password"]);
		assert!(delegated
			.issue_token_for_password(
				&fixture.legacy.email,
				&fixture.legacy.password,
				options.clone()
			)
			.await?
			.is_none());
		assert_eq!(
			delegated
				.authenticate_token(&legacy.token)
				.await?
				.unwrap()
				.id,
			legacy.user.id
		);
		assert!(delegated
			.issue_token_for_password(
				&fixture.managed.email,
				&fixture.wrong_password,
				options.clone()
			)
			.await?
			.is_none());
		assert!(standard
			.find_by_email(&fixture.managed.email)
			.await?
			.is_none());
		assert!(matches!(delegated.register_with_password(
			&fixture.managed.name, &fixture.unenrolled_email, &fixture.managed.password, options.clone(),
		).await, Err(AuthError::ProviderUnavailable)));
		assert!(standard.find_by_email(&fixture.unenrolled_email).await?.is_none());

		let verified = delegated
			.authenticate_password(&fixture.managed.email, &fixture.managed.password)
			.await?
			.unwrap();
		assert!(delegated.tokens_for(&verified).await?.is_empty());
		let issued = delegated
			.issue_token_for_password(
				&fixture.managed.email,
				&fixture.managed.password,
				options.clone(),
			)
			.await?
			.unwrap();
		assert_eq!(issued.user.id, verified.id);
		assert_eq!(
			delegated
				.authenticate_token(&issued.token)
				.await?
				.unwrap()
				.id,
			verified.id
		);
		let subject: String = sqlx::query_scalar(
			"SELECT CAST(provider_user_id AS CHAR CHARACTER SET utf8mb4) FROM auth_providers WHERE user_id=? AND provider='password'",
		)
		.bind(&verified.id)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(subject, fixture.subject);
		assert!(matches!(
			delegated
				.add_password_provider(&verified, &fixture.managed.password)
				.await,
			Err(AuthError::ProviderUnavailable)
		));
		assert!(standard
			.issue_token_for_password(
				&fixture.managed.email,
				&fixture.managed.password,
				options.clone()
			)
			.await?
			.is_none());
		assert_eq!(
			standard
				.issue_token_for_password(
					&fixture.legacy.email,
					&fixture.legacy.password,
					options.clone()
				)
				.await?
				.unwrap()
				.user
				.id,
			legacy.user.id
		);

		let links = delegated.providers_for(&verified).await?;
		assert_eq!(links.len(), 1);
		assert_eq!(links[0].provider, "password");
		assert!(matches!(
			delegated.unlink_provider(&verified, &links[0].id).await,
			Err(AuthError::LastProvider)
		));
		let proof = json!({"email": fixture.managed.email, "password": fixture.managed.password});
		assert!(delegated
			.link_provider(&verified, "alternate", proof.clone())
			.await?
			.is_some());
		assert!(delegated.unlink_provider(&verified, &links[0].id).await?);
		assert!(delegated
			.issue_token_for_linked_provider("password", proof, options)
			.await?
			.is_none());
		let remaining = delegated.providers_for(&verified).await?;
		assert_eq!(remaining.len(), 1);
		assert_eq!(remaining[0].provider, "alternate");
		Ok(())
	})
	.await
}
