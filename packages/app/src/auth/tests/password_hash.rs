//! Shared coverage for application-owned password verifiers and existing credentials.

use super::{
	passwords,
	support::{with_database, TestResult},
};
use db3_app::auth::{Auth, AuthOptions, TokenOptions};
use db3_app::db::Database;
use db3_app::security::{PasswordHash, PasswordHashFuture, ScryptPasswordHash};
use serde::Deserialize;
use sqlx::Row;
use std::{
	path::PathBuf,
	sync::{
		atomic::{AtomicUsize, Ordering},
		Arc,
	},
};

#[derive(Deserialize)]
struct Credentials {
	name: String,
	email: String,
	password: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	marker: String,
	legacy: Credentials,
	current: Credentials,
	unknown_email: String,
	wrong_password: String,
	changed_password: String,
	recovered_password: String,
}

/// Adds an application marker while using real scrypt for credential derivation.
struct NotesPasswordHash {
	marker: String,
	underlying: Arc<ScryptPasswordHash>,
	tagged_checks: AtomicUsize,
}

impl PasswordHash for NotesPasswordHash {
	/// Writes the application's tagged credential format.
	fn hash<'a>(&'a self, plaintext: &'a str) -> PasswordHashFuture<'a, String> {
		Box::pin(async move {
			Ok(format!(
				"{}{}",
				self.marker,
				self.underlying.hash(plaintext).await?
			))
		})
	}

	/// Verifies an application credential or an unmodified earlier scrypt credential.
	fn verify<'a>(&'a self, plaintext: &'a str, encoded: &'a str) -> PasswordHashFuture<'a, bool> {
		Box::pin(async move {
			let credential = if let Some(raw) = encoded.strip_prefix(&self.marker) {
				self.tagged_checks.fetch_add(1, Ordering::Relaxed);
				raw
			} else {
				encoded
			};
			self.underlying.verify(plaintext, credential).await
		})
	}
}

/// Reads a verifier from the disposable schema without including it in test diagnostics.
async fn stored(database: &Database, user: &str) -> Result<String, sqlx::Error> {
	let row =
		sqlx::query("SELECT password FROM auth_providers WHERE user_id=? AND provider='password'")
			.bind(user)
			.fetch_one(database.pool())
			.await?;
	Ok(row.try_get_unchecked("password")?)
}

/// Verifies both credential formats and the ordinary Auth lifecycle with a custom provider.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB server"]
async fn shared_application_password_hash() -> TestResult {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(
		root.join("fixtures/auth-password-hash-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	with_database("auth_hash", |database| async move {
		let options = TokenOptions::default();
		let initial = Auth::new(database.clone(), AuthOptions::default(), passwords())?;
		initial.install_schema().await?;
		let legacy = initial
			.register_with_password(
				&fixture.legacy.name,
				&fixture.legacy.email,
				&fixture.legacy.password,
				options.clone(),
			)
			.await?;
		let legacy_hash = stored(&database, &legacy.user.id).await?;
		assert!(legacy_hash.starts_with("scrypt$"));
		let provider = Arc::new(NotesPasswordHash {
			marker: fixture.marker.clone(),
			underlying: passwords(),
			tagged_checks: AtomicUsize::new(0),
		});
		let auth = initial.with_password_hash(provider.clone()).await?;
		let signed_in = auth
			.issue_token_for_password(
				&fixture.legacy.email,
				&fixture.legacy.password,
				options.clone(),
			)
			.await?
			.unwrap();
		assert_eq!(signed_in.user.id, legacy.user.id);
		assert!(stored(&database, &legacy.user.id).await? == legacy_hash);
		let checks = provider.tagged_checks.load(Ordering::Relaxed);
		assert!(auth
			.issue_token_for_password(
				&fixture.unknown_email,
				&fixture.wrong_password,
				options.clone()
			)
			.await?
			.is_none());
		assert_eq!(provider.tagged_checks.load(Ordering::Relaxed), checks + 1);

		let current = auth
			.register_with_password(
				&fixture.current.name,
				&fixture.current.email,
				&fixture.current.password,
				options.clone(),
			)
			.await?;
		assert!(stored(&database, &current.user.id)
			.await?
			.starts_with("scrypt$"));
		let imported = auth.hash_password(&fixture.current.password).await?;
		assert!(imported.starts_with(&fixture.marker));
		// Simulate an existing application's credential import in the disposable test schema.
		sqlx::query("UPDATE auth_providers SET password=? WHERE provider='password' AND user_id=?")
			.bind(&imported)
			.bind(&current.user.id)
			.execute(database.pool())
			.await?;
		assert!(auth
			.issue_token_for_password(
				&fixture.current.email,
				&fixture.wrong_password,
				options.clone()
			)
			.await?
			.is_none());
		let correct = auth
			.issue_token_for_password(
				&fixture.current.email,
				&fixture.current.password,
				options.clone(),
			)
			.await?
			.unwrap();
		assert_eq!(correct.user.id, current.user.id);
		assert!(stored(&database, &current.user.id).await? == imported);
		assert!(
			auth.change_password_provider(
				&current.user,
				&fixture.current.password,
				&fixture.changed_password
			)
			.await?
		);
		assert!(stored(&database, &current.user.id)
			.await?
			.starts_with("scrypt$"));
		assert!(auth.authenticate_token(&current.token).await?.is_none());
		assert!(auth
			.issue_token_for_password(
				&fixture.current.email,
				&fixture.current.password,
				options.clone()
			)
			.await?
			.is_none());
		let changed = auth
			.issue_token_for_password(
				&fixture.current.email,
				&fixture.changed_password,
				options.clone(),
			)
			.await?
			.unwrap();

		let reset = auth.create_password_reset_token(&current.user).await?;
		assert_eq!(
			auth.reset_password(&reset.token, None, &fixture.recovered_password)
				.await?
				.unwrap()
				.id,
			current.user.id
		);
		assert!(auth.authenticate_token(&changed.token).await?.is_none());
		let recovered_hash = stored(&database, &current.user.id).await?;
		assert!(recovered_hash.starts_with("scrypt$"));
		assert!(
			auth.verify_password(&fixture.recovered_password, &recovered_hash)
				.await?
		);
		assert!(auth
			.hash_password(&fixture.recovered_password)
			.await?
			.starts_with(&fixture.marker));
		let recovered = auth
			.issue_token_for_password(&fixture.current.email, &fixture.recovered_password, options)
			.await?
			.unwrap();
		assert_eq!(recovered.user.id, current.user.id);
		Ok(())
	})
	.await
}
