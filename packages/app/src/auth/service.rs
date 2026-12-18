//! Transactional account/provider persistence and request-isolated authenticated state.
//!
//! Known textual columns use UTF-8-validating decoding without SQL type-flag
//! compatibility checks: MariaDB marks binary-collated text as BINARY. Numeric
//! columns remain type-checked; no arbitrary binary payload is treated as text.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Datelike, TimeDelta, Utc};
use rand::RngCore;
use sha2::{Digest, Sha256};
use sqlx::mysql::{MySqlConnection, MySqlRow};
use sqlx::{MySql, Row, Transaction};

use super::*;
use super::session_model::check_session_binding;
use crate::db::{ActiveRecord, Database, DbError, Value};
use crate::security::{PasswordHash, ScryptPasswordHash, Security};
use crate::server::RequestMemo;

#[path = "merge.rs"]
pub(super) mod merge;
#[path = "password_reset_model.rs"]
pub(super) mod password_reset_model;
#[path = "provider_model_write.rs"]
mod provider_model_write;
#[path = "two_factor.rs"]
mod two_factor;
#[cfg(feature = "passkeys")]
#[path = "passkeys.rs"]
pub(super) mod passkeys;
#[cfg(feature = "passkeys")]
#[path = "passkey_records.rs"]
pub(super) mod passkey_records;
#[path = "two_factor_model.rs"]
pub(super) mod two_factor_model;

/// One async scope; owner identity prevents accidental sharing between host applications.
#[derive(Clone, Default)]
struct AuthScope {
	owner: String,
	user: Option<Identity>,
	session: Option<String>,
	bearers: Option<Arc<RequestMemo>>,
}

type BearerCheck = Arc<tokio::sync::OnceCell<Option<VerifiedBearer>>>;

/// Public account and session identifiers returned together by an ordinary bearer check.
#[derive(Clone)]
struct VerifiedBearer {
	user: Identity,
	session: String,
}

tokio::task_local! { static AUTH_SCOPE: RefCell<AuthScope>; }

/// Deferred stream that restores only its explicitly captured authentication scope.
pub struct AuthBoundStream<S> {
	stream: std::pin::Pin<Box<S>>,
	scope: AuthScope,
}
impl<S: futures_util::Stream> futures_util::Stream for AuthBoundStream<S> {
	type Item = S::Item;
	/// Polls under the captured actor and preserves local auth mutations without leaking to the caller.
	fn poll_next(
		self: std::pin::Pin<&mut Self>,
		context: &mut std::task::Context<'_>,
	) -> std::task::Poll<Option<Self::Item>> {
		let this = self.get_mut();
		let scope = std::mem::take(&mut this.scope);
		let (result, scope) = AUTH_SCOPE.sync_scope(RefCell::new(scope), || {
			let result = this.stream.as_mut().poll_next(context);
			let scope = AUTH_SCOPE.with(|scope| scope.borrow().clone());
			(result, scope)
		});
		this.scope = scope;
		result
	}
}

/// Runs request setup without inheriting any application's ambient authenticated actor.
pub(crate) async fn run_empty_auth_scope<F: Future>(future: F) -> F::Output {
	AUTH_SCOPE
		.scope(RefCell::new(AuthScope::default()), future)
		.await
}

/// Masks any unrelated ambient actor when an HTTP body has no explicitly captured authentication.
pub(crate) fn bind_empty_auth_stream<S: futures_util::Stream>(stream: S) -> AuthBoundStream<S> {
	AuthBoundStream {
		stream: Box::pin(stream),
		scope: AuthScope::default(),
	}
}

/// Service-owned account persistence with pluggable proof-only external providers.
#[derive(Clone)]
pub struct Auth {
	database: Database,
	options: AuthOptions,
	passwords: Arc<ScryptPasswordHash>,
	password_verifier: Arc<dyn PasswordHash>,
	dummy_password: Arc<str>,
	password_disabled: bool,
	suspension_duration: Option<Duration>,
	session_expiry: SessionExpiry,
	identities: Option<IdentityModel>,
	sessions: Option<SessionModel>,
	provider_records: Option<ProviderModel>,
	password_reset_records: Option<PasswordResetModel>,
	factor_records: Option<TwoFactorModel>,
	tables: AuthTables,
	providers: Arc<RwLock<HashMap<String, Arc<dyn AuthProvider>>>>,
	allow_provider_registration: Option<Arc<ProviderRegistrationPolicy>>,
	factor_cipher: Arc<OnceLock<Arc<Security>>>,
	#[cfg(feature = "passkeys")]
	passkeys: Arc<OnceLock<passkeys::Passkeys>>,
	owner: String,
}

/// Receives the canonical email when verified external proof would create an account.
type ProviderRegistrationPolicy = dyn Fn(&str) -> bool + Send + Sync;

/// Selects the expiry to use when this Auth instance writes a bearer session.
#[derive(Clone)]
enum SessionExpiry {
	Lifetime,
	Deadline(DateTime<Utc>),
	Never,
}

impl Auth {
	/// Configures authentication without creating tables or performing network work.
	pub fn new(
		database: Database,
		options: AuthOptions,
		passwords: Arc<ScryptPasswordHash>,
	) -> Result<Self, AuthError> {
		if !identifier(&options.identity_table)
			|| options.min_password_length == 0
			|| options.max_failed_attempts == Some(0)
			|| options.max_failed_attempts.is_some_and(|limit| limit > 1_000_000)
			|| options.reset_lifetime.is_zero()
		{
			return Err(AuthError::InvalidInput);
		}
		Ok(Self {
			database,
			options,
			password_verifier: passwords.clone(),
			passwords,
			dummy_password: dummy_hash().into(),
			password_disabled: false,
			suspension_duration: Some(PasswordSuspensionPolicy::default().duration),
			session_expiry: SessionExpiry::Lifetime,
			identities: None,
			sessions: None,
			provider_records: None,
			password_reset_records: None,
			factor_records: None,
			tables: AuthTables::default(),
			providers: Arc::new(RwLock::new(HashMap::new())),
			allow_provider_registration: None,
			factor_cipher: Arc::new(OnceLock::new()),
			#[cfg(feature = "passkeys")]
			passkeys: Arc::new(OnceLock::new()),
			owner: ulid::Ulid::new().to_string(),
		})
	}

	/// Configures a password verifier and prepares the same credential format for unknown accounts.
	pub async fn with_password_hash(mut self, provider: Arc<dyn PasswordHash>) -> Result<Self, AuthError> {
		let dummy = provider.hash(&random_token()?).await.map_err(|_| AuthError::Password)?;
		if dummy.is_empty() {
			return Err(AuthError::Password);
		}
		self.password_verifier = provider;
		self.dummy_password = dummy.into();
		Ok(self)
	}

	/// Produces an opaque verifier with the provider selected by the application.
	pub async fn hash_password(&self, plaintext: &str) -> Result<String, AuthError> {
		self.password_verifier.hash(plaintext).await.map_err(|_| AuthError::Password)
	}

	/// Checks the supplied verifier without issuing or changing an account session.
	pub async fn verify_password(&self, plaintext: &str, encoded: &str) -> Result<bool, AuthError> {
		self.password_verifier.verify(plaintext, encoded).await.map_err(|_| AuthError::Password)
	}

	/// Clones Auth with a bearer deadline, or no expiry when the deadline is None.
	/// Use the clone for issuance. The original service keeps honoring relative lifetimes.
	pub fn with_session_expiry(&self, deadline: Option<DateTime<Utc>>) -> Result<Self, AuthError> {
		let mut configured = self.clone();
		configured.session_expiry = match deadline {
			Some(value) => SessionExpiry::Deadline(checked_auth_deadline(value)?),
			None => SessionExpiry::Never,
		};
		Ok(configured)
	}

	/// Sets a 1-second to 24-hour cooldown, or requires verified recovery when set to `None`.
	/// Use `AuthOptions::max_failed_attempts = None` to disable suspension.
	pub fn with_password_suspension_duration(mut self, duration: Option<Duration>) -> Result<Self, AuthError> {
		if duration.is_some_and(|value| {
			value < Duration::from_secs(1) || value > Duration::from_secs(86_400)
				|| value.subsec_nanos() % 1_000_000 != 0
		}) {
			return Err(AuthError::InvalidInput);
		}
		self.suspension_duration = duration;
		Ok(self)
	}

	/// Applies a host policy before creating a first account from verified external proof.
	/// Sign-in through a saved provider link keeps using the linked owner.
	pub fn with_provider_registration_policy(
		mut self,
		allow: impl Fn(&str) -> bool + Send + Sync + 'static,
	) -> Self {
		self.allow_provider_registration = Some(Arc::new(allow));
		self
	}

	/// Replaces enabled login methods without changing account records or existing sessions.
	pub fn with_provider_registry(mut self, registry: ProviderRegistry) -> Result<Self, AuthError> {
		self.password_disabled = true;
		let mut providers: HashMap<String, Arc<dyn AuthProvider>> = HashMap::new();
		for (name, entry) in registry {
			if matches!(entry, ProviderConfig::Disabled) {
				continue;
			}
			if !provider_name(&name) {
				return Err(AuthError::InvalidInput);
			}
			let driver = match entry {
				ProviderConfig::Enabled if name == "password" => {
					self.password_disabled = false;
					continue;
				}
				ProviderConfig::Password(policy) if name == "password" => {
					self.password_disabled = false;
					match policy {
						None => self.options.max_failed_attempts = None,
						Some(policy) if (1..=1_000_000).contains(&policy.max_failed_attempts) => {
							self.options.max_failed_attempts = Some(policy.max_failed_attempts);
							self = self.with_password_suspension_duration(Some(policy.duration))?;
						}
						Some(_) => return Err(AuthError::InvalidInput),
					}
					continue;
				}
				ProviderConfig::Google(options) => Arc::new(GoogleAuthProvider::new(options)?) as Arc<dyn AuthProvider>,
				ProviderConfig::Driver(driver)
					if provider_name(driver.provider()) && (name == "password" || driver.provider() != "password") => driver,
				_ => return Err(AuthError::InvalidInput),
			};
			providers.insert(name, driver);
		}
		self.providers = Arc::new(RwLock::new(providers));
		Ok(self)
	}

	/// Lists enabled provider namespaces in sorted order.
	pub fn configured_providers(&self) -> Vec<String> {
		let mut names: Vec<_> = self.providers.read().expect("provider registry lock").keys().cloned().collect();
		if !self.password_disabled {
			names.push("password".into());
		}
		names.sort_unstable();
		names
	}

	/// Requires the built-in method before using its first-party credential store.
	fn require_password(&self) -> Result<(), AuthError> {
		if self.password_disabled {
			return Err(AuthError::ProviderUnavailable);
		}
		Ok(())
	}

	/// Checks whether the host registered a proof verifier for the password namespace.
	fn has_password_driver(&self) -> bool {
		self.providers.read().expect("provider registry lock").contains_key("password")
	}

	/// Returns the configured identity table for service-owned foreign-key consumers.
	pub fn identity_table(&self) -> &str {
		&self.options.identity_table
	}

	/// Configures the authenticated record relations before a host opens Auth.
	///
	/// Keep the selected names in app migrations and reuse them when reopening
	/// the database. A new binding opens its own request-local authentication scope.
	pub fn with_persistence_tables(mut self, tables: AuthTables) -> Result<Self, AuthError> {
		let mut names = HashSet::from([
			self.identity_table().to_ascii_lowercase(),
			"auth_password_login_attempts".to_owned(),
		]);
		for table in tables.names() {
			if table.len() > 64 || !identifier(table) || !names.insert(table.to_ascii_lowercase()) {
				return Err(AuthError::InvalidInput);
			}
		}
		if self.sessions.as_ref().is_some_and(|model| model.records().table() != tables.sessions) {
			return Err(AuthError::InvalidInput);
		}
		if self.provider_records.as_ref().is_some_and(|model| model.records().table() != tables.providers) {
			return Err(AuthError::InvalidInput);
		}
		if self.password_reset_records.as_ref().is_some_and(|model| model.records().table() != tables.password_resets) {
			return Err(AuthError::InvalidInput);
		}
		if self.factor_records.as_ref().is_some_and(|model| model.records().table() != tables.second_factors) {
			return Err(AuthError::InvalidInput);
		}
		self.tables = tables;
		self.owner = ulid::Ulid::new().to_string();
		Ok(self)
	}

	/// Selects the ActiveRecord model for session issuance and authenticated usage writes.
	pub fn with_session_model(mut self, model: SessionModel) -> Result<Self, DbError> {
		if model.records().table() != self.tables.sessions {
			return Err(DbError::Definition("session model must use the configured Auth table".into()));
		}
		self.sessions = Some(model);
		Ok(self)
	}

	/// Loads the app's session record by the account and session IDs already authorized by the host.
	pub async fn session_record(&self, user: &Identity, id: &str) -> Result<Option<ActiveRecord>, DbError> {
		let model = self.sessions.as_ref().ok_or_else(|| DbError::Definition("no application session model is configured".into()))?;
		model.records().query(&self.database)
			.where_eq("id", Value::Text(id.into()))?
			.where_eq("userId", Value::Text(user.id.clone()))?.first().await
	}

	/// Selects the field model for both password and verified-provider registration.
	pub fn with_identity_model(mut self, model: IdentityModel) -> Result<Self, DbError> {
		if model.records().table() != self.identity_table() {
			return Err(DbError::Definition("identity model must use the configured Auth table".into()));
		}
		self.identities = Some(model);
		Ok(self)
	}

	/// Loads a configured account record by a trusted, already scoped account ID.
	pub async fn identity_record(&self, id: &str) -> Result<Option<ActiveRecord>, DbError> {
		let model = self.identities.as_ref().ok_or_else(|| DbError::Definition("no application identity model is configured".into()))?;
		model.records().query(&self.database).where_eq("id", Value::Text(id.into()))?.first().await
	}

	/// Returns this service's database for explicit persistence composition.
	pub fn database(&self) -> &Database {
		&self.database
	}

	/// Installs service tables explicitly; consuming apps should retain these statements in migrations.
	pub async fn install_schema(&self) -> Result<(), AuthError> {
		for (expand, statement) in self.schema_plan() {
			if let Some(table) = expand {
				self.expand_expiry(table, &statement).await?;
			} else {
				sqlx::query(&statement).execute(self.database.executor()).await?;
			}
		}
		Ok(())
	}

	/// Returns the schema and compatible upgrades for app-owned migrations on a UTC connection.
	pub fn schema_statements(&self) -> Vec<String> {
		self.schema_plan().into_iter().map(|(_, statement)| statement).collect()
	}

	/// Associates deadline-column upgrades with the relation that needs the UTC-safe conversion.
	fn schema_plan(&self) -> Vec<(Option<&str>, String)> {
		let defaults = AuthTables::default();
		let providers = schema_relation(&self.tables.providers, &defaults.providers);
		let sessions = schema_relation(&self.tables.sessions, &defaults.sessions);
		let factors = schema_relation(&self.tables.second_factors, &defaults.second_factors);
		let recovery = schema_relation(&self.tables.password_resets, &defaults.password_resets);
		let passkeys = schema_relation(&self.tables.passkeys, &defaults.passkeys);
		vec![
			(None, format!("CREATE TABLE IF NOT EXISTS `{}` (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, name VARCHAR(255) NOT NULL, email VARCHAR(255) COLLATE utf8mb4_bin NOT NULL UNIQUE, email_verified_at TIMESTAMP(3) NULL, avatar_url TEXT NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)) ENGINE=InnoDB", self.identity_table())),
			(None, format!("CREATE TABLE IF NOT EXISTS {providers} (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, user_id CHAR(26) COLLATE ascii_bin NOT NULL, provider VARCHAR(80) COLLATE utf8mb4_bin NOT NULL, provider_user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL, email VARCHAR(255) NULL, label VARCHAR(255) NULL, avatar_url TEXT NULL, profile JSON NULL, password VARCHAR(255) NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), last_used_at TIMESTAMP(3) NULL, UNIQUE KEY auth_provider_subject(provider,provider_user_id), KEY auth_provider_user(user_id)) ENGINE=InnoDB")),
			(None, format!("CREATE TABLE IF NOT EXISTS {sessions} (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, user_id CHAR(26) COLLATE ascii_bin NOT NULL, token_hash CHAR(64) COLLATE ascii_bin NOT NULL UNIQUE, name VARCHAR(120) NULL, ip_address VARCHAR(45) NULL, user_agent TEXT NULL, browser VARCHAR(64) NULL, operating_system VARCHAR(64) NULL, device VARCHAR(120) NULL, expires_at DATETIME(3) NULL, last_used_at TIMESTAMP(3) NULL, revoked_at TIMESTAMP(3) NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), KEY auth_token_user(user_id)) ENGINE=InnoDB")),
			(None, format!("CREATE TABLE IF NOT EXISTS {factors} {}", two_factor::TABLE_DEFINITION)),
			(None, format!("ALTER TABLE {providers} ADD COLUMN IF NOT EXISTS name VARCHAR(255) NULL, ADD COLUMN IF NOT EXISTS email_verified_at TIMESTAMP(3) NULL")),
			(None, format!("ALTER TABLE {providers} ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP(3) NULL")),
			(None, format!("ALTER TABLE {sessions} ADD COLUMN IF NOT EXISTS location VARCHAR(160) NULL")),
			(Some(&self.tables.sessions), format!("ALTER TABLE {sessions} MODIFY COLUMN expires_at DATETIME(3) NULL")),
			(None, format!("CREATE TABLE IF NOT EXISTS {recovery} (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, user_id CHAR(26) COLLATE ascii_bin NOT NULL, email VARCHAR(255) COLLATE utf8mb4_bin NOT NULL, token_hash CHAR(64) COLLATE ascii_bin NOT NULL UNIQUE, expires_at DATETIME(3) NOT NULL, used_at TIMESTAMP(3) NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), KEY reset_user(user_id)) ENGINE=InnoDB")),
			(Some(&self.tables.password_resets), format!("ALTER TABLE {recovery} MODIFY COLUMN expires_at DATETIME(3) NOT NULL")),
			(None, "CREATE TABLE IF NOT EXISTS auth_password_login_attempts (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, identity_hash CHAR(64) COLLATE ascii_bin NOT NULL UNIQUE, identity VARCHAR(255) COLLATE utf8mb4_bin NULL, failed_attempts INT UNSIGNED NOT NULL DEFAULT 0, suspended_at TIMESTAMP(3) NULL, suspension_id VARCHAR(36) NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)) ENGINE=InnoDB".into()),
			(None, format!("ALTER TABLE {factors} ADD COLUMN IF NOT EXISTS factor_id CHAR(26) COLLATE ascii_bin NULL, ADD COLUMN IF NOT EXISTS confirmed_at TIMESTAMP(3) NULL, ADD COLUMN IF NOT EXISTS created_at TIMESTAMP(3) NULL")),
			(None, format!("CREATE TABLE IF NOT EXISTS {passkeys} (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, user_id CHAR(26) COLLATE ascii_bin NOT NULL, credential_id VARBINARY(1024) NOT NULL UNIQUE, user_handle BINARY(16) NOT NULL, credential JSON NOT NULL, name VARCHAR(120) CHARACTER SET utf8mb4 NOT NULL, synced BOOLEAN NOT NULL, last_challenge_at BIGINT UNSIGNED NULL, last_used_at DATETIME(3) NULL, removed_at DATETIME(3) NULL, created_at DATETIME(3) NOT NULL, KEY passkey_user(user_id, removed_at)) ENGINE=InnoDB")),
		]
	}

	/// Preserves the UTC instant of legacy timestamps when widening a stored deadline.
	async fn expand_expiry(&self, table: &str, statement: &str) -> Result<(), AuthError> {
		let mut connection = self.database.pool().acquire().await?;
		let data_type: String = sqlx::query_scalar(
			"SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.COLUMNS
			 WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='expires_at'",
		)
		.bind(table)
		.fetch_one(&mut *connection)
		.await?;
		match data_type.as_str() {
			"datetime" => return Ok(()),
			"timestamp" => {}
			_ => return Err(AuthError::InvalidInput),
		}
		// Discard the connection so its UTC setting cannot change the host's pool policy.
		connection.close_on_drop();
		sqlx::query("SET time_zone='+00:00'").execute(&mut *connection).await?;
		sqlx::query(statement).execute(&mut *connection).await?;
		Ok(())
	}

	/// Runs a request in an isolated authentication scope with request-local bearer checks.
	pub async fn run<F: Future>(&self, future: F) -> F::Output {
		AUTH_SCOPE
			.scope(
				RefCell::new(AuthScope {
					owner: self.owner.clone(),
					bearers: Some(Arc::default()),
					..AuthScope::default()
				}),
				future,
			)
			.await
	}

	/// Runs background/application work with an explicitly verified account identity.
	pub async fn run_with_user<F: Future>(&self, user: Identity, future: F) -> F::Output {
		AUTH_SCOPE
			.scope(
				RefCell::new(AuthScope {
					owner: self.owner.clone(),
					user: Some(user),
					..AuthScope::default()
				}),
				future,
			)
			.await
	}

	/// Captures this service's current actor for deferred response-body polling.
	///
	/// Call this while the authenticated setup scope is active. Later polling
	/// restores that actor and never inherits the consumer task's identity. This
	/// preserves request context; it does not revalidate a session on each chunk.
	pub fn bind_stream<S: futures_util::Stream>(&self, stream: S) -> AuthBoundStream<S> {
		let scope = AUTH_SCOPE
			.try_with(|scope| scope.borrow().clone())
			.ok()
			.filter(|scope| scope.owner == self.owner)
			.unwrap_or_else(|| AuthScope {
				owner: self.owner.clone(),
				..AuthScope::default()
			});
		AuthBoundStream {
			stream: Box::pin(stream),
			scope,
		}
	}

	/// Reads only this application's current async-scope identity.
	pub fn user(&self) -> Option<Identity> {
		AUTH_SCOPE
			.try_with(|scope| {
				let scope = scope.borrow();
				if scope.owner == self.owner {
					scope.user.clone()
				} else {
					None
				}
			})
			.ok()
			.flatten()
	}

	/// Requires an identity already authenticated at the consuming application's boundary.
	pub fn require_user(&self) -> Result<Identity, AuthError> {
		self.user().ok_or(AuthError::Unauthenticated)
	}

	/// Returns the current session row identity without exposing its bearer secret.
	pub fn current_token_id(&self) -> Option<String> {
		AUTH_SCOPE
			.try_with(|scope| {
				let scope = scope.borrow();
				if scope.owner == self.owner {
					scope.session.clone()
				} else {
					None
				}
			})
			.ok()
			.flatten()
	}

	/// Clears authenticated state in the current scope only.
	pub fn logout(&self) {
		self.set_current(None, None);
	}

	/// Registers an external proof verifier; provider drivers cannot claim the password namespace.
	pub fn register_provider(&self, driver: Arc<dyn AuthProvider>) -> Result<(), AuthError> {
		if driver.provider() == "password" || !provider_name(driver.provider()) {
			return Err(AuthError::InvalidInput);
		}
		let mut providers = self.providers.write().expect("provider registry lock");
		if providers.contains_key(driver.provider()) {
			return Err(AuthError::InvalidInput);
		}
		providers.insert(driver.provider().into(), driver);
		Ok(())
	}

	/// Creates an account, password provider and initial bearer session atomically.
	pub async fn register_with_password(
		&self,
		name: &str,
		email: &str,
		password: &str,
		options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		self.require_password()?;
		let email = normalized_email(email)?;
		if name.trim().is_empty() || name.encode_utf16().count() > 255 {
			return Err(AuthError::InvalidInput);
		}
		self.validate_password(password)?;
		let hash = self
			.passwords
			.hash(password)
			.await
			.map_err(|_| AuthError::Password)?;
		let user = Identity {
			id: ulid::Ulid::new().to_string(),
			name: name.trim().into(),
			email,
			email_verified_at: None,
			avatar_url: None,
		};
		// The account, password provider and initial bearer are admitted together.
		let mut transaction = self.database.pool().begin().await?;
		let user = self.create_identity(&mut transaction, user).await?;
		self.write_password(&mut transaction, &user, &hash).await?;
		let mut issued = self.insert_token(&mut transaction, user, options).await?;
		issued.created_user=true;
		transaction.commit().await?;
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(issued)
	}

	/// Loads one canonical account by its stable identifier.
	pub async fn find_user(&self, id: &str) -> Result<Option<Identity>, AuthError> {
		let mut connection = self.database.pool().acquire().await?;
		self.read_user(&mut connection, id, false).await
	}

	/// Finds an exactly normalized identity for application-owned recovery routes.
	pub async fn find_by_email(&self, email: &str) -> Result<Option<Identity>, AuthError> {
		let email = normalized_email(email)?;
		let row = sqlx::query(&format!(
			"SELECT id FROM `{}` WHERE email=?",
			self.identity_table()
		))
		.bind(email)
		.fetch_optional(self.database.executor())
		.await?;
		match row {
			Some(row) => {
				self.find_user(&row.try_get_unchecked::<String, _>("id")?)
					.await
			}
			None => Ok(None),
		}
	}

	/// Reads committed attempt state by ID for a trusted application's recovery job.
	/// Check the current occurrence and account identity before delivering any message.
	pub async fn find_password_login_attempt(&self, id: &str) -> Result<Option<PasswordLoginAttempt>, AuthError> {
		let row = sqlx::query("SELECT id,identity,failed_attempts,CAST(UNIX_TIMESTAMP(suspended_at)*1000 AS SIGNED) suspended_ms,suspension_id
			FROM auth_password_login_attempts WHERE id=?")
			.bind(id).fetch_optional(self.database.executor()).await?;
		row.map(|row| Ok(PasswordLoginAttempt {
			id: row.try_get_unchecked("id")?,
			identity: row.try_get_unchecked("identity")?,
			failed_attempts: row.try_get("failed_attempts")?,
			suspended_at: row.try_get("suspended_ms")?,
			suspension_id: row.try_get_unchecked("suspension_id")?,
		})).transpose()
	}

	/// Verifies password proof under a durable normalized-identity lock, including unknown emails.
	pub async fn authenticate_password(
		&self,
		email: &str,
		password: &str,
	) -> Result<Option<Identity>, AuthError> {
		if self.has_password_driver() {
			return self.authenticate_provider(
				"password", serde_json::json!({"email": email, "password": password}),
			).await;
		}
		self.require_password()?;
		let email = normalized_email(email)?;
		if password.is_empty() {
			self.logout();
			return Ok(None);
		}
		let (transaction, user) = self.password_transaction(&email, password).await?;
		transaction.commit().await?;
		self.set_current(user.clone(), None);
		Ok(user)
	}

	/// Verifies password proof and returns one new bearer session on success.
	pub async fn issue_token_for_password(
		&self,
		email: &str,
		password: &str,
		options: TokenOptions,
	) -> Result<Option<IssuedToken>, AuthError> {
		if self.has_password_driver() {
			return self.issue_token_for_provider(
				"password", serde_json::json!({"email": email, "password": password}), options,
			).await;
		}
		self.require_password()?;
		let email = normalized_email(email)?;
		if password.is_empty() {
			self.logout();
			return Ok(None);
		}
		let (transaction, user) = self.password_transaction(&email, password).await?;
		if let Some(user) = user {
			return self.finish_verified_sign_in(transaction, user, options).await.map(Some);
		}
		transaction.commit().await?;
		self.logout();
		Ok(None)
	}

	/// Holds the attempt and account locks until the verified outcome or recovery can commit.
	async fn password_transaction(
		&self,
		email: &str,
		password: &str,
	) -> Result<(Transaction<'_, MySql>, Option<Identity>), AuthError> {
		let mut transaction = self.database.pool().begin().await?;
		match self.verify_password_attempt(&mut transaction, email, password).await {
			Ok(user) => Ok((transaction, user)),
			Err(error @ AuthError::Suspended { .. }) => {
				transaction.commit().await?;
				self.logout();
				Err(error)
			}
			Err(error) => Err(error),
		}
	}

	/// Moves the durable counter under the same identity lock used by verified recovery.
	async fn verify_password_attempt(
		&self,
		connection: &mut MySqlConnection,
		email: &str,
		password: &str,
	) -> Result<Option<Identity>, AuthError> {
		let Some(limit) = self.options.max_failed_attempts else {
			return self.verify_password_credential(connection, email, password).await;
		};
		let attempt = self.lock_attempt(connection, email).await?;
		let suspended_at: Option<i64> = attempt.try_get("suspended_ms")?;
		if suspended_at.is_some_and(|at| {
			self.suspension_duration.is_none_or(|duration| {
				chrono::Utc::now().timestamp_millis().saturating_sub(at) < duration.as_millis() as i64
			})
		}) {
			return Err(AuthError::Suspended { transition: None });
		}
		let user = self.verify_password_credential(connection, email, password).await?;
		let failures = if user.is_some() {
			0
		} else if suspended_at.is_some() {
			1
		} else {
			attempt.try_get::<u32, _>("failed_attempts")?.saturating_add(1)
		};
		let occurrence = (failures >= limit).then(|| ulid::Ulid::new().to_string());
		sqlx::query("UPDATE auth_password_login_attempts SET failed_attempts=?, suspended_at=IF(?,CURRENT_TIMESTAMP(3),NULL), suspension_id=?,updated_at=CURRENT_TIMESTAMP(3) WHERE identity_hash=?")
			.bind(failures).bind(occurrence.is_some()).bind(&occurrence).bind(digest(email))
			.execute(connection).await?;
		if let Some(suspension_id) = occurrence {
			return Err(AuthError::Suspended { transition: Some(Suspension {
				attempt_id: attempt.try_get_unchecked("id")?, suspension_id,
			}) });
		}
		Ok(user)
	}

	/// Verifies one password and rechecks the credential under the account lock before using its proof.
	async fn verify_password_credential(
		&self,
		connection: &mut MySqlConnection,
		email: &str,
		password: &str,
	) -> Result<Option<Identity>, AuthError> {
		let row = sqlx::query(&format!(
			"SELECT id,user_id,password FROM `{}` WHERE provider='password' AND provider_user_id=?",
			self.tables.providers,
		))
			.bind(email).fetch_optional(&mut *connection).await?;
		let hash: Option<String> = row.as_ref().map(|row| row.try_get_unchecked("password")).transpose()?.flatten();
		let valid = self.verify_password(password, hash.as_deref().unwrap_or(self.dummy_password.as_ref())).await?;
		let (Some(row), Some(hash), true) = (row, hash, valid) else {
			return Ok(None);
		};
		let user_id: String = row.try_get_unchecked("user_id")?;
		let Some(user) = self.read_user(connection, &user_id, true).await? else {
			return Ok(None);
		};
		let id: String = row.try_get_unchecked("id")?;
		let current = sqlx::query(&format!(
			"SELECT password FROM `{}` WHERE id=? AND user_id=? AND provider='password' AND provider_user_id=? FOR UPDATE",
			self.tables.providers,
		))
			.bind(&id).bind(user_id).bind(email).fetch_optional(&mut *connection).await?;
		let current: Option<String> = current.map(|row| row.try_get_unchecked("password")).transpose()?.flatten();
		if user.email != email || current.as_deref() != Some(hash.as_str()) {
			return Ok(None);
		}
		if let Some(model) = &self.provider_records {
			self.touch_modeled_password(connection, model, &id, &user, &hash).await?;
		}
		Ok(Some(user))
	}

	/// Persists a hashed bearer secret; plaintext appears only in the returned issuance.
	pub async fn create_token(
		&self,
		user: &Identity,
		options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		let mut transaction = self.database.pool().begin().await?;
		let user = self
			.read_user(&mut transaction, &user.id, true)
			.await?
			.ok_or(AuthError::Unauthenticated)?;
		let issued = self.insert_token(&mut transaction, user, options).await?;
		transaction.commit().await?;
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(issued)
	}

	/// Authenticates only a live bearer session, recording usage without exposing stored hashes.
	pub async fn authenticate_token(&self, token: &str) -> Result<Option<Identity>, AuthError> {
		self.authenticate_token_with_usage(token, None).await
	}

	/// Authenticates a bearer and records a peer address supplied by the host transport.
	pub async fn authenticate_token_with_usage(&self, token: &str, ip_address: Option<&str>) -> Result<Option<Identity>, AuthError> {
		self.authenticate_token_with_age(token, None, ip_address).await
	}

	/// Requires a bearer session issued within the supplied age for a sensitive action.
	pub async fn authenticate_recent_token(&self, token: &str, max_age: std::time::Duration) -> Result<Option<Identity>, AuthError> {
		let milliseconds = i64::try_from(max_age.as_millis()).map_err(|_| AuthError::InvalidInput)?;
		if milliseconds == 0 {
			return Err(AuthError::InvalidInput);
		}
		self.authenticate_token_with_age(token, Some(milliseconds), None).await
	}

	/// Reuses ordinary verification in this request and performs freshness checks against current storage.
	async fn authenticate_token_with_age(&self, token: &str, max_age_ms: Option<i64>, ip_address: Option<&str>) -> Result<Option<Identity>, AuthError> {
		if token.is_empty() || token.len() > 4096 {
			self.logout();
			return Ok(None);
		}
		let digest = digest(token);
		let cached = if max_age_ms.is_none() { self.bearer_check(&digest) } else { None };
		let verify = self.verify_live_bearer(&digest, max_age_ms, ip_address);
		let checked = match cached {
			Some(check) => check.get_or_try_init(|| verify).await.cloned(),
			None => verify.await,
		};
		match checked {
			Ok(Some(verified)) => {
				self.set_current(Some(verified.user.clone()), Some(verified.session));
				Ok(Some(verified.user))
			}
			Ok(None) => {
				self.logout();
				Ok(None)
			}
			Err(AuthError::SessionStale) => {
				self.logout();
				Err(AuthError::SessionStale)
			}
			Err(err) => Err(err),
		}
	}

	/// Reads the bearer identity and updates usage on the same transaction as the live session check.
	async fn verify_live_bearer(&self, digest: &str, max_age_ms: Option<i64>, ip_address: Option<&str>) -> Result<Option<VerifiedBearer>, AuthError> {
		let mut transaction = self.database.pool().begin().await?;
		let row = sqlx::query(&format!(
			"SELECT id,user_id, (? IS NULL OR TIMESTAMPDIFF(MICROSECOND,created_at,CURRENT_TIMESTAMP(3))/1000 BETWEEN 0 AND ?) recent FROM `{}` WHERE token_hash=? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>UTC_TIMESTAMP(3)) FOR UPDATE",
			self.tables.sessions,
		))
			.bind(max_age_ms).bind(max_age_ms).bind(digest).fetch_optional(&mut *transaction).await?;
		let Some(row) = row else {
			transaction.commit().await?;
			return Ok(None);
		};
		if !row.try_get::<bool, _>("recent")? {
			return Err(AuthError::SessionStale);
		}
		let session: String = row.try_get_unchecked("id")?;
		let user = self
			.read_user(
				&mut transaction,
				&row.try_get_unchecked::<String, _>("user_id")?,
				false,
			)
			.await?;
		if let Some(user) = &user {
			if let Some(model) = &self.sessions {
				let mut record = model.records().query(&self.database)
					.where_eq("id", Value::Text(session.clone())).map_err(auth_record_write_error)?
					.first_on_service_connection(&mut transaction).await.map_err(auth_record_write_error)?
					.ok_or(AuthError::Unauthenticated)?;
				record.set("lastUsedAt", Value::Timestamp(Utc::now().to_rfc3339())).map_err(auth_record_write_error)?;
				if let Some(value) = ip_address {
					record.set("ipAddress", Value::Text(value.into())).map_err(auth_record_write_error)?;
				}
				record.save_on_service_connection(&mut transaction).await.map_err(auth_record_write_error)?;
				check_session_binding(&record, &session, &user.id, digest).map_err(auth_record_write_error)?;
			} else {
				sqlx::query(&format!(
					"UPDATE `{}` SET last_used_at=CURRENT_TIMESTAMP(3),ip_address=COALESCE(?,ip_address) WHERE id=?",
					self.tables.sessions,
				))
					.bind(ip_address)
					.bind(&session)
					.execute(&mut *transaction)
					.await?;
			}
		}
		transaction.commit().await?;
		Ok(user.map(|user| VerifiedBearer { user, session }))
	}

	/// Returns only active account-owned sessions in stable newest-first order.
	pub async fn tokens_for(&self, user: &Identity) -> Result<Vec<Session>, AuthError> {
		let rows = sqlx::query(&format!(
			"SELECT id,name,ip_address,browser,operating_system,device,location,
			 CAST(TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',expires_at) DIV 1000 AS SIGNED) expires_at,
			 CAST(UNIX_TIMESTAMP(last_used_at)*1000 AS SIGNED) last_used_at,
			 CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) created_at
			 FROM `{}` WHERE user_id=? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>UTC_TIMESTAMP(3))
			 ORDER BY created_at DESC,id DESC",
			self.tables.sessions,
		))
		.bind(&user.id)
		.fetch_all(self.database.executor())
		.await?;
		rows.into_iter()
			.map(|row| {
				Ok(Session {
					id: row.try_get_unchecked("id")?,
					name: row.try_get_unchecked("name")?,
					ip_address: row.try_get_unchecked("ip_address")?,
					browser: row.try_get_unchecked("browser")?,
					operating_system: row.try_get_unchecked("operating_system")?,
					device: row.try_get_unchecked("device")?,
					location: row.try_get_unchecked("location")?,
					expires_at: row.try_get("expires_at")?,
					last_used_at: row.try_get("last_used_at")?,
					created_at: row.try_get("created_at")?,
				})
			})
			.collect()
	}

	/// Revokes one owned session; another account's identifier reveals no session existence.
	pub async fn revoke_token(&self, user: &Identity, session_id: &str) -> Result<bool, AuthError> {
		let changed = sqlx::query(&format!(
			"UPDATE `{}` SET revoked_at=CURRENT_TIMESTAMP(3) WHERE id=? AND user_id=? AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at>UTC_TIMESTAMP(3))",
			self.tables.sessions,
		))
		.bind(session_id)
		.bind(&user.id)
		.execute(self.database.executor())
		.await?
		.rows_affected() > 0;
		if changed {
			self.forget_request_bearers();
			if self.current_token_id().as_deref() == Some(session_id) {
				self.logout();
			}
		}
		Ok(changed)
	}

	/// Revokes the current verified session and clears only its calling scope.
	pub async fn revoke_current_token(&self) -> Result<bool, AuthError> {
		let user = self.require_user()?;
		match self.current_token_id() {
			Some(session) => self.revoke_token(&user, &session).await,
			None => Ok(false),
		}
	}

	/// Revokes all account sessions, including expired rows, and invalidates local scope state.
	pub async fn revoke_all_tokens(&self, user: &Identity) -> Result<u64, AuthError> {
		let changed = sqlx::query(&format!(
			"UPDATE `{}` SET revoked_at=CURRENT_TIMESTAMP(3) WHERE user_id=? AND revoked_at IS NULL",
			self.tables.sessions,
		))
		.bind(&user.id)
		.execute(self.database.executor())
		.await?
		.rows_affected();
		self.forget_user(&user.id);
		Ok(changed)
	}

	/// Creates an expiring recovery secret for an already resolved canonical account.
	pub async fn create_password_reset_token(
		&self,
		user: &Identity,
	) -> Result<IssuedReset, AuthError> {
		self.create_password_reset_token_with_expiry(user, PasswordResetExpiry::Default).await
	}

	/// Issues a private recovery proof with a per-proof deadline or relative lifetime.
	pub async fn create_password_reset_token_with_expiry(
		&self,
		user: &Identity,
		expiry: PasswordResetExpiry,
	) -> Result<IssuedReset, AuthError> {
		// Issue against a locked account so a competing credential change cannot race registration of the proof.
		let mut transaction = self.database.pool().begin().await?;
		let proof = self.issue_password_reset_token(&mut transaction, user, false, expiry).await?;
		transaction.commit().await?;
		Ok(proof)
	}

	/// Issues a proof inside an app-owned SQL transaction that also prepares private delivery.
	/// The caller commits the transaction before exposing the secret to any transport.
	pub async fn create_password_reset_token_in_transaction(
		&self, transaction: &mut sqlx::Transaction<'_, sqlx::MySql>, user: &Identity,
	) -> Result<IssuedReset, AuthError> {
		self.create_password_reset_token_in_transaction_with_expiry(
			transaction, user, PasswordResetExpiry::Default,
		).await
	}

	/// Sets a proof's expiry inside a caller-owned delivery transaction.
	/// Deliver the secret only after the caller commits the transaction.
	pub async fn create_password_reset_token_in_transaction_with_expiry(
		&self,
		transaction: &mut sqlx::Transaction<'_, sqlx::MySql>,
		user: &Identity,
		expiry: PasswordResetExpiry,
	) -> Result<IssuedReset, AuthError> {
		self.issue_password_reset_token(transaction, user, true, expiry).await
	}

	/// Persists the proof on the caller's connection after locking the current account.
	async fn issue_password_reset_token(
		&self,
		transaction: &mut sqlx::Transaction<'_, sqlx::MySql>,
		expected: &Identity,
		require_address: bool,
		expiry: PasswordResetExpiry,
	) -> Result<IssuedReset, AuthError> {
		let user = self.read_user(transaction, &expected.id, true).await?
			.filter(|user| !require_address || user.email == expected.email)
			.ok_or(AuthError::Unauthenticated)?;
		let token = random_token()?;
		let deadline = match expiry {
			PasswordResetExpiry::Default => {
				let lifetime = TimeDelta::from_std(self.options.reset_lifetime).map_err(|_| AuthError::InvalidInput)?;
				relative_auth_deadline(lifetime)?
			}
			PasswordResetExpiry::Deadline(deadline) => checked_auth_deadline(deadline)?,
			PasswordResetExpiry::Lifetime(lifetime) => relative_auth_deadline(lifetime)?,
		};
		let hash = digest(&token);
		if let Some(model) = &self.password_reset_records {
			self.insert_modeled_password_reset(transaction, model, &user, &hash, deadline).await?;
		} else {
			sqlx::query(&format!(
				"INSERT INTO `{}` (id,user_id,email,token_hash,expires_at) VALUES (?,?,?,?,?)",
				self.tables.password_resets,
			))
				.bind(ulid::Ulid::new().to_string())
				.bind(&user.id)
				.bind(&user.email)
				.bind(hash)
				.bind(stored_auth_deadline(deadline))
				.execute(&mut **transaction)
				.await?;
		}
		Ok(IssuedReset {
			token,
			expires_at: deadline.timestamp_millis(),
			user,
		})
	}

	/// Checks whether an already issued proof can still be sent to the account's current address.
	pub async fn is_password_reset_token_usable(&self, user: &Identity, token: &str) -> Result<bool, AuthError> {
		if token.is_empty() || token.len() > 4096 {
			return Ok(false);
		}
		let statement = format!(
			"SELECT 1 FROM `{}` proof JOIN `{}` account
				ON account.id=proof.user_id AND account.email=proof.email
			WHERE proof.token_hash=? AND proof.user_id=? AND proof.email=?
				AND proof.used_at IS NULL AND proof.expires_at>UTC_TIMESTAMP(3)",
			self.tables.password_resets,
			self.identity_table(),
		);
		Ok(sqlx::query(&statement).bind(digest(token)).bind(&user.id).bind(&user.email)
			.fetch_optional(self.database.executor()).await?.is_some())
	}

	/// Redeems a single-use recovery proof and atomically replaces credentials and revokes sessions.
	pub async fn reset_password(
		&self,
		token: &str,
		email: Option<&str>,
		password: &str,
	) -> Result<Option<Identity>, AuthError> {
		self.require_password()?;
		self.validate_password(password)?;
		if token.is_empty() || token.len() > 4096 {
			return Ok(None);
		}
		let row = sqlx::query(&format!(
			"SELECT user_id,email FROM `{}` WHERE token_hash=? AND used_at IS NULL AND expires_at>UTC_TIMESTAMP(3)",
			self.tables.password_resets,
		))
		.bind(digest(token))
		.fetch_optional(self.database.executor())
		.await?;
		let Some(row) = row else {
			return Ok(None);
		};
		let stored_email: String = row.try_get_unchecked("email")?;
		if email
			.map(normalized_email)
			.transpose()?
			.is_some_and(|email| email != stored_email)
		{
			return Ok(None);
		}
		let hash = self
			.passwords
			.hash(password)
			.await
			.map_err(|_| AuthError::Password)?;
		// Recovery takes the same attempt-to-account lock order as password proof.
		let mut transaction = self.database.pool().begin().await?;
		self.lock_attempt(&mut transaction, &stored_email).await?;
		let Some(user) = self
			.read_user(
				&mut transaction,
				&row.try_get_unchecked::<String, _>("user_id")?,
				true,
			)
			.await?
		else {
			return Ok(None);
		};
		if user.email != stored_email {
			return Ok(None);
		}
		let current = sqlx::query(&format!(
			"SELECT id FROM `{}` WHERE token_hash=? AND user_id=? AND used_at IS NULL AND expires_at>UTC_TIMESTAMP(3) FOR UPDATE",
			self.tables.password_resets,
		))
		.bind(digest(token))
		.bind(&user.id)
		.fetch_optional(&mut *transaction)
		.await?;
		if current.is_none() {
			return Ok(None);
		}
		self.write_password(&mut transaction, &user, &hash).await?;
		self.invalidate_password_state(&mut transaction, &user, true)
			.await?;
		transaction.commit().await?;
		self.forget_user(&user.id);
		Ok(Some(user))
	}

	/// Changes a verified password atomically; incorrect proof preserves sessions and recovery links.
	pub async fn change_password_provider(
		&self,
		user: &Identity,
		current: &str,
		next: &str,
	) -> Result<bool, AuthError> {
		self.require_password()?;
		let mut transaction = self.database.pool().begin().await?;
		let Some(user) = self.change_password_in(&mut transaction, user, current, next, None).await? else {
			return Ok(false);
		};
		transaction.commit().await?;
		self.forget_user(&user.id);
		Ok(true)
	}

	/// Replaces the password of an authenticated account and issues its new bearer atomically.
	pub async fn change_password_and_create_token(
		&self,
		user: &Identity,
		session_id: &str,
		current: &str,
		next: &str,
		options: TokenOptions,
	) -> Result<Option<IssuedToken>, AuthError> {
		self.require_password()?;
		let mut transaction = self.database.pool().begin().await?;
		let Some(user) = self.change_password_in(&mut transaction, user, current, next, Some(session_id)).await? else {
			return Ok(None);
		};
		let issued = self.insert_token(&mut transaction, user, options).await?;
		transaction.commit().await?;
		self.forget_user(&issued.user.id);
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(Some(issued))
	}

	/// Locks the account, verifies its current credential and invalidates all prior proofs.
	async fn change_password_in(
		&self,
		connection: &mut MySqlConnection,
		user: &Identity,
		current: &str,
		next: &str,
		session_id: Option<&str>,
	) -> Result<Option<Identity>, AuthError> {
		let Some(user) = self.read_user(connection, &user.id, true).await? else {
			return Ok(None);
		};
		if let Some(id) = session_id {
			let active = sqlx::query(&format!(
				"SELECT id FROM `{}` WHERE user_id=? AND id=? AND revoked_at IS NULL
				 AND (expires_at IS NULL OR expires_at>UTC_TIMESTAMP(3)) FOR UPDATE",
				self.tables.sessions,
			))
			.bind(&user.id)
			.bind(id)
			.fetch_optional(&mut *connection)
			.await?;
			if active.is_none() {
				return Ok(None);
			}
		}
		let row = sqlx::query(&format!(
			"SELECT password FROM `{}` WHERE user_id=? AND provider='password' FOR UPDATE",
			self.tables.providers,
		))
		.bind(&user.id)
		.fetch_optional(&mut *connection)
		.await?;
		let Some(row) = row else {
			return Ok(None);
		};
		let Some(hash) = row.try_get_unchecked::<Option<String>, _>("password")?
			.filter(|hash| !hash.is_empty())
		else {
			return Ok(None);
		};
		if !self.verify_password(current, &hash).await? {
			return Ok(None);
		}
		self.validate_password(next)?;
		let next_hash = self.passwords.hash(next).await.map_err(|_| AuthError::Password)?;
		self.write_password(connection, &user, &next_hash).await?;
		self.invalidate_password_state(connection, &user, false).await?;
		Ok(Some(user))
	}

	/// Lists safe linked-provider summaries for a canonical account.
	pub async fn providers_for(&self, user: &Identity) -> Result<Vec<ProviderSummary>, AuthError> {
		let rows = sqlx::query(&format!(
			"SELECT id,provider,label,email,avatar_url FROM `{}` WHERE user_id=? ORDER BY id",
			self.tables.providers,
		))
		.bind(&user.id)
		.fetch_all(self.database.executor())
		.await?;
		rows.into_iter().map(provider_summary).collect()
	}

	/// Adds a password provider only when the authorized account has no password login.
	pub async fn add_password_provider(&self, user: &Identity, password: &str) -> Result<ProviderSummary, AuthError> {
		self.require_password()?;
		self.validate_password(password)?;
		let hash = self.passwords.hash(password).await.map_err(|_| AuthError::Password)?;
		// A concurrent add must preserve the first credential instead of replacing it.
		let mut transaction = self.database.pool().begin().await?;
		let user = self.read_user(&mut transaction, &user.id, true).await?.ok_or(AuthError::Unauthenticated)?;
		let exists: i64 = sqlx::query_scalar(&format!(
			"SELECT EXISTS(SELECT 1 FROM `{}` WHERE user_id=? AND provider='password')",
			self.tables.providers,
		))
			.bind(&user.id).fetch_one(&mut *transaction).await?;
		if exists != 0 {
			return Err(AuthError::IdentityExists);
		}
		self.write_password(&mut transaction, &user, &hash).await?;
		let row = sqlx::query(&format!(
			"SELECT id,provider,label,email,avatar_url FROM `{}` WHERE user_id=? AND provider='password'",
			self.tables.providers,
		))
			.bind(&user.id).fetch_one(&mut *transaction).await?;
		let provider = provider_summary(row)?;
		transaction.commit().await?;
		Ok(provider)
	}

	/// Verifies external proof and binds the account to the request scope without issuing a bearer session.
	pub async fn authenticate_provider(
		&self,
		name: &str,
		input: serde_json::Value,
	) -> Result<Option<Identity>, AuthError> {
		let Some((transaction, user, _)) = self.provider_transaction(name, input, true).await? else {
			self.logout();
			return Ok(None);
		};
		transaction.commit().await?;
		self.set_current(Some(user.clone()), None);
		Ok(Some(user))
	}

	/// Verifies external proof, creates an unlinked account safely, and issues a bearer session.
	pub async fn issue_token_for_provider(
		&self,
		name: &str,
		input: serde_json::Value,
		options: TokenOptions,
	) -> Result<Option<IssuedToken>, AuthError> {
		self.issue_provider_token(name, input, options, true).await
	}

	/// Signs in an already linked subject without auto-enrolling an account.
	pub async fn issue_token_for_linked_provider(
		&self,
		name: &str,
		input: serde_json::Value,
		options: TokenOptions,
	) -> Result<Option<IssuedToken>, AuthError> {
		self.issue_provider_token(name, input, options, false).await
	}

	/// Completes a verified provider sign-in under the shared account and factor transaction.
	async fn issue_provider_token(
		&self,
		name: &str,
		input: serde_json::Value,
		options: TokenOptions,
		allow_registration: bool,
	) -> Result<Option<IssuedToken>, AuthError> {
		let Some((transaction, user, created)) = self.provider_transaction(name, input, allow_registration).await? else {
			self.logout();
			return Ok(None);
		};
		let mut issued = self.finish_verified_sign_in(transaction, user, options).await?;
		issued.created_user = created;
		Ok(Some(issued))
	}

	/// Verifies provider proof before locking its account, and resolves concurrent first sign-ins by exact subject.
	async fn provider_transaction(
		&self,
		name: &str,
		input: serde_json::Value,
		allow_registration: bool,
	) -> Result<Option<(Transaction<'_, MySql>, Identity, bool)>, AuthError> {
		let Some(profile) = self.verify_provider(name, input).await? else {
			return Ok(None);
		};
		let owner = self.provider_owner(&profile, self.database.pool()).await?;
		if owner.is_none() && !allow_registration {
			return Ok(None);
		}
		match self.persist_provider_sign_in(&profile, owner.as_deref()).await {
			Err(AuthError::IdentityExists | AuthError::ProviderLinked { .. }) if owner.is_none() => {
				let winner = self.provider_owner(&profile, self.database.pool()).await?.ok_or(AuthError::IdentityExists)?;
				self.persist_provider_sign_in(&profile, Some(&winner)).await
			}
			result => result,
		}
	}

	/// Resolves only the verified provider subject, independently of the supplied email.
	async fn provider_owner<'e>(
		&self,
		profile: &ProviderProfile,
		executor: impl sqlx::MySqlExecutor<'e>,
	) -> Result<Option<String>, AuthError> {
		Ok(sqlx::query_scalar(&format!(
			"SELECT CAST(user_id AS CHAR CHARACTER SET utf8mb4) FROM `{}` WHERE provider=? AND provider_user_id=? AND BINARY provider_user_id=BINARY ?",
			self.tables.providers,
		))
			.bind(&profile.provider).bind(&profile.provider_user_id).bind(&profile.provider_user_id).fetch_optional(executor).await?)
	}

	/// Holds the verified account and link until the caller commits or issues a session.
	async fn persist_provider_sign_in(
		&self,
		profile: &ProviderProfile,
		owner: Option<&str>,
	) -> Result<Option<(Transaction<'_, MySql>, Identity, bool)>, AuthError> {
		let email = profile.email.as_deref().map(normalized_email).transpose()?;
		// Lock an existing owner before its provider so an overlapping removal cannot restore the link.
		let mut transaction = self.database.pool().begin().await?;
		let mut user = if let Some(owner) = owner {
			let user = self.read_user(&mut transaction, owner, true).await?.ok_or(AuthError::Unauthenticated)?;
			let exists: i64 = sqlx::query_scalar(&format!(
				"SELECT EXISTS(SELECT 1 FROM `{}` WHERE user_id=? AND provider=? AND provider_user_id=? AND BINARY provider_user_id=BINARY ?)",
				self.tables.providers,
			))
				.bind(owner).bind(&profile.provider).bind(&profile.provider_user_id).bind(&profile.provider_user_id).fetch_one(&mut *transaction).await?;
			if exists == 0 {
				return Ok(None);
			}
			user
		} else {
			let Some(email) = email else { return Ok(None); };
			if self.allow_provider_registration.as_ref().is_some_and(|allow| !allow(&email)) {
				return Ok(None);
			}
			let user = Identity {
				id: ulid::Ulid::new().to_string(),
				name: profile.name.clone().filter(|name| !name.trim().is_empty())
					.unwrap_or_else(|| email.split('@').next().unwrap_or("User").into()),
				email,
				email_verified_at: profile.email_verified_at,
				avatar_url: profile.avatar_url.clone(),
			};
			self.create_identity(&mut transaction, user).await?
		};
		self.save_profile(&mut transaction, &user.id, profile, true).await?;
		if user.avatar_url.as_deref().is_none_or(str::is_empty) {
			if let Some(avatar) = profile.avatar_url.as_ref().filter(|avatar| !avatar.is_empty()) {
				sqlx::query(&format!(
					"UPDATE `{}` SET avatar_url=?, updated_at=CURRENT_TIMESTAMP(3) WHERE id=?",
					self.identity_table()
				))
				.bind(avatar)
				.bind(&user.id)
				.execute(&mut *transaction)
				.await?;
				user.avatar_url = Some(avatar.clone());
			}
		}
		Ok(Some((transaction, user, owner.is_none())))
	}

	/// Persists the app's account behavior and fields in the transaction that admits its proof.
	async fn create_identity(&self, transaction: &mut Transaction<'_, MySql>, user: Identity) -> Result<Identity, AuthError> {
		let Some(model) = &self.identities else {
			sqlx::query(&format!("INSERT INTO `{}` (id,name,email,email_verified_at,avatar_url) VALUES (?,?,?,FROM_UNIXTIME(?/1000),?)", self.identity_table()))
				.bind(&user.id).bind(&user.name).bind(&user.email).bind(user.email_verified_at).bind(&user.avatar_url)
				.execute(&mut **transaction).await?;
			return Ok(user);
		};
		let mut record = model.records().create(&self.database);
		let verified = match user.email_verified_at {
			Some(milliseconds) => Value::Timestamp(
				chrono::DateTime::from_timestamp_millis(milliseconds).ok_or(AuthError::InvalidInput)?.to_rfc3339(),
			),
			None => Value::Null,
		};
		for (name, value) in [
			("id", Value::Text(user.id.clone())),
			("name", Value::Text(user.name.clone())),
			("email", Value::Text(user.email.clone())),
			("emailVerifiedAt", verified),
			("avatarUrl", user.avatar_url.clone().map(Value::Text).unwrap_or(Value::Null)),
		] {
			record.set(name, value).map_err(auth_record_write_error)?;
		}
		record.insert_on(transaction).await.map_err(auth_record_write_error)?;
		if record.get("id").map_err(auth_record_write_error)? != Some(&Value::Text(user.id.clone())) {
			return Err(AuthError::InvalidInput);
		}
		let created = self.read_user(transaction, &user.id, false).await?.ok_or(AuthError::Unauthenticated)?;
		if created.email != user.email {
			return Err(AuthError::InvalidInput);
		}
		Ok(created)
	}

	/// Links verified external proof to an explicitly authorized account without merging accounts.
	pub async fn link_provider(
		&self,
		user: &Identity,
		name: &str,
		input: serde_json::Value,
	) -> Result<Option<ProviderSummary>, AuthError> {
		let Some(profile) = self.verify_provider(name, input).await? else {
			return Ok(None);
		};
		// Serialize changes to the account's provider set while reserving the verified subject.
		let mut transaction = self.database.pool().begin().await?;
		let user = self
			.read_user(&mut transaction, &user.id, true)
			.await?
			.ok_or(AuthError::Unauthenticated)?;
		let identities = sqlx::query_scalar::<_, String>(&format!(
			"SELECT CAST(provider_user_id AS CHAR CHARACTER SET utf8mb4) FROM `{}` WHERE user_id=? AND provider=?",
			self.tables.providers,
		))
			.bind(&user.id).bind(&profile.provider).fetch_all(&mut *transaction).await?;
		if !identities.is_empty() && !identities.contains(&profile.provider_user_id) {
			if let Some(owner) = self.provider_owner(&profile, &mut *transaction).await? {
				return Err(linked_provider(&profile, owner));
			}
			return Err(AuthError::IdentityExists);
		}
		let linked = self.save_profile(&mut transaction, &user.id, &profile, false).await?;
		transaction.commit().await?;
		Ok(Some(linked))
	}

	/// Prevents provider removal from stranding an account without any login method.
	pub async fn unlink_provider(
		&self,
		user: &Identity,
		id_or_name: &str,
	) -> Result<bool, AuthError> {
		let mut transaction = self.database.pool().begin().await?;
		self.read_user(&mut transaction, &user.id, true)
			.await?
			.ok_or(AuthError::Unauthenticated)?;
		let rows = sqlx::query(&format!(
			"SELECT id,provider FROM `{}` WHERE user_id=? FOR UPDATE",
			self.tables.providers,
		))
			.bind(&user.id)
			.fetch_all(&mut *transaction)
			.await?;
		let target = rows.iter().find(|row| {
			row.try_get_unchecked::<String, _>("id").ok().as_deref() == Some(id_or_name)
				|| row
					.try_get_unchecked::<String, _>("provider")
					.ok()
					.as_deref() == Some(id_or_name)
		});
		let Some(target) = target else {
			transaction.commit().await?;
			return Ok(false);
		};
		if rows.len() <= 1 {
			return Err(AuthError::LastProvider);
		}
		sqlx::query(&format!(
			"DELETE FROM `{}` WHERE id=? AND user_id=?",
			self.tables.providers,
		))
			.bind(target.try_get_unchecked::<String, _>("id")?)
			.bind(&user.id)
			.execute(&mut *transaction)
			.await?;
		self.invalidate_pending_factors(&mut transaction, &user.id).await?;
		transaction.commit().await?;
		Ok(true)
	}

	/// Validates exact owner-scoped profile data after a driver's proof verification.
	async fn verify_provider(
		&self,
		name: &str,
		input: serde_json::Value,
	) -> Result<Option<ProviderProfile>, AuthError> {
		let driver = self
			.providers
			.read()
			.expect("provider registry lock")
			.get(name)
			.cloned()
			.ok_or(AuthError::ProviderUnavailable)?;
		let mut profile = driver.verify(input).await?;
		if let Some(profile) = &mut profile {
			if profile.provider != driver.provider()
				|| profile.provider_user_id.is_empty()
				|| profile.provider_user_id.len() > 255
			{
				return Err(AuthError::ProviderVerification);
			}
			profile.provider = name.to_owned();
			if profile.label.is_none() {
				profile.label = Some(profile.email.as_ref().map_or_else(|| name.into(), |email| format!("{name}: {email}")));
			}
			if profile.email.is_none() {
				profile.email_verified_at = None;
			}
			profile.name = profile.name.take().filter(|name| name.encode_utf16().count() <= 255);
		}
		Ok(profile)
	}

	/// Reserves the provider subject and writes verified metadata only after confirming ownership.
	async fn save_profile(
		&self,
		connection: &mut MySqlConnection,
		owner: &str,
		profile: &ProviderProfile,
		used: bool,
	) -> Result<ProviderSummary, AuthError> {
		if let Some(model) = &self.provider_records {
			return self.save_modeled_profile(connection, model, owner, profile, used).await;
		}
		sqlx::query(&format!(
			"INSERT INTO `{}` (id,user_id,provider,provider_user_id)
			 VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE id=id",
			self.tables.providers,
		))
		.bind(ulid::Ulid::new().to_string())
		.bind(owner)
		.bind(&profile.provider)
		.bind(&profile.provider_user_id)
		.execute(&mut *connection)
		.await?;
		let row: Option<(String, String)> = sqlx::query_as(&format!(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4), CAST(user_id AS CHAR CHARACTER SET utf8mb4)
			 FROM `{}` WHERE provider=? AND provider_user_id=? AND BINARY provider_user_id=BINARY ? FOR UPDATE",
			self.tables.providers,
		))
		.bind(&profile.provider)
		.bind(&profile.provider_user_id)
		.bind(&profile.provider_user_id)
		.fetch_optional(&mut *connection)
		.await?;
		let Some((id, linked_owner)) = row else {
			return Err(AuthError::IdentityExists);
		};
		if linked_owner != owner {
			return Err(linked_provider(profile, linked_owner));
		}
		let profile_json = profile.profile.as_ref().map(serde_json::Value::to_string);
		sqlx::query(&format!(
			"UPDATE `{}` SET email=?, email_verified_at=FROM_UNIXTIME(?/1000),
			 name=?, label=?, avatar_url=?, profile=?, last_used_at=CURRENT_TIMESTAMP(3) WHERE id=?",
			self.tables.providers,
		))
		.bind(&profile.email)
		.bind(profile.email_verified_at)
		.bind(&profile.name)
		.bind(&profile.label)
		.bind(&profile.avatar_url)
		.bind(profile_json)
		.bind(&id)
		.execute(connection)
		.await?;
		Ok(ProviderSummary {
			id,
			provider: profile.provider.clone(),
			label: profile.label.clone(),
			email: profile.email.clone(),
			avatar_url: profile.avatar_url.clone(),
		})
	}

	/// Serializes all failed-password and recovery state for one exact normalized identity.
	async fn lock_attempt(
		&self,
		connection: &mut MySqlConnection,
		email: &str,
	) -> Result<MySqlRow, AuthError> {
		sqlx::query("INSERT INTO auth_password_login_attempts (id,identity_hash,identity) VALUES (?,?,?) ON DUPLICATE KEY UPDATE identity=VALUES(identity),updated_at=CURRENT_TIMESTAMP(3)").bind(ulid::Ulid::new().to_string()).bind(digest(email)).bind(email).execute(&mut *connection).await?;
		Ok(sqlx::query("SELECT id,failed_attempts,CAST(UNIX_TIMESTAMP(suspended_at)*1000 AS SIGNED) suspended_ms FROM auth_password_login_attempts WHERE identity_hash=? FOR UPDATE").bind(digest(email)).fetch_one(connection).await?)
	}

	/// Loads a canonical account, optionally serializing account-changing operations.
	async fn read_user(
		&self,
		connection: &mut MySqlConnection,
		id: &str,
		lock: bool,
	) -> Result<Option<Identity>, AuthError> {
		let sql = format!("SELECT id,name,email,CAST(UNIX_TIMESTAMP(email_verified_at)*1000 AS SIGNED) email_verified_at,avatar_url FROM `{}` WHERE id=?{}", self.identity_table(), if lock { " FOR UPDATE" } else { "" });
		sqlx::query(&sql)
			.bind(id)
			.fetch_optional(connection)
			.await?
			.map(|row| {
				Ok(Identity {
					id: row.try_get_unchecked("id")?,
					name: row.try_get_unchecked("name")?,
					email: row.try_get_unchecked("email")?,
					email_verified_at: row.try_get("email_verified_at")?,
					avatar_url: row.try_get_unchecked("avatar_url")?,
				})
			})
			.transpose()
	}

	/// Inserts a bearer session using a one-time secret and checked expiry metadata.
	async fn insert_token(
		&self,
		connection: &mut MySqlConnection,
		user: Identity,
		mut options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		let described = describe_user_agent(options.user_agent.as_deref().unwrap_or_default());
		options.browser = options.browser.or(described.browser);
		options.operating_system = options.operating_system.or(described.operating_system);
		options.device = options.device.or(described.device);
		for (value, max) in [
			(&options.name, 120),
			(&options.ip_address, 45),
			(&options.browser, 64),
			(&options.operating_system, 64),
			(&options.device, 120),
			(&options.location, 160),
		] {
			if value
				.as_ref()
				.is_some_and(|value| value.encode_utf16().count() > max)
			{
				return Err(AuthError::InvalidInput);
			}
		}
		let token = random_token()?;
		let deadline = self.session_deadline(options.expires_in)?;
		let stored_expiry = deadline.map(stored_auth_deadline);
		let expires_at = deadline.map(|value| value.timestamp_millis());
		let session_id = ulid::Ulid::new().to_string();
		let (known_account, known_device): (bool, bool) = sqlx::query_as(&format!(
			"SELECT COUNT(*) > 0,COALESCE(MAX(BINARY browser <=> BINARY ? AND BINARY operating_system <=> BINARY ? AND BINARY device <=> BINARY ?),0) FROM `{}` WHERE user_id=?",
			self.tables.sessions,
		))
			.bind(&options.browser).bind(&options.operating_system).bind(&options.device).bind(&user.id).fetch_one(&mut *connection).await?;
		let digest = digest(&token);
		if let Some(model) = &self.sessions {
			let mut record = model.records().create(&self.database);
			record.set("id", Value::Text(session_id.clone())).map_err(auth_record_write_error)?;
			record.set("userId", Value::Text(user.id.clone())).map_err(auth_record_write_error)?;
			record.set("tokenHash", Value::Text(digest.clone())).map_err(auth_record_write_error)?;
			for (name, value) in [
				("name", options.name),
				("ipAddress", options.ip_address),
				("userAgent", options.user_agent),
				("browser", options.browser),
				("operatingSystem", options.operating_system),
				("device", options.device),
				("location", options.location),
				("expiresAt", stored_expiry),
			] {
				record.set(name, value.map(Value::Text).unwrap_or(Value::Null)).map_err(auth_record_write_error)?;
			}
			record.save_on_service_connection(connection).await.map_err(auth_record_write_error)?;
			check_session_binding(&record, &session_id, &user.id, &digest).map_err(auth_record_write_error)?;
		} else {
			sqlx::query(&format!(
				"INSERT INTO `{}` (id,user_id,token_hash,name,ip_address,user_agent,browser,operating_system,device,location,expires_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
				self.tables.sessions,
			))
			.bind(&session_id)
			.bind(&user.id)
			.bind(digest)
			.bind(options.name)
			.bind(options.ip_address)
			.bind(options.user_agent)
			.bind(options.browser)
			.bind(options.operating_system)
			.bind(options.device)
			.bind(options.location)
			.bind(stored_expiry)
			.execute(connection)
			.await?;
		}
		Ok(IssuedToken {
			created_user:false,
			token,
			expires_at,
			user,
			session_id,
			new_device: known_account && !known_device,
		})
	}

	/// Resolves the configured deadline to the UTC instant shared by persistence and the receipt.
	fn session_deadline(&self, lifetime: Option<Duration>) -> Result<Option<DateTime<Utc>>, AuthError> {
		match self.session_expiry {
			SessionExpiry::Deadline(deadline) => Ok(Some(deadline)),
			SessionExpiry::Never => Ok(None),
			SessionExpiry::Lifetime => lifetime
				.map(|value| {
					let length = TimeDelta::from_std(value).map_err(|_| AuthError::InvalidInput)?;
					relative_auth_deadline(length)
				})
				.transpose(),
		}
	}

	/// Replaces a password only within the caller's transaction/account lock.
	async fn write_password(
		&self,
		connection: &mut MySqlConnection,
		user: &Identity,
		hash: &str,
	) -> Result<(), AuthError> {
		if let Some(model) = &self.provider_records {
			return self.write_modeled_password(connection, model, user, hash).await;
		}
		sqlx::query(&format!(
			"INSERT INTO `{}` (id,user_id,provider,provider_user_id,email,label,password) VALUES (?,?,'password',?,?,'Password',?) ON DUPLICATE KEY UPDATE password=VALUES(password),email=VALUES(email)",
			self.tables.providers,
		))
		.bind(ulid::Ulid::new().to_string())
		.bind(&user.id)
		.bind(&user.email)
		.bind(&user.email)
		.bind(hash)
		.execute(connection)
		.await?;
		Ok(())
	}

	/// Invalidates every recovery/session credential and clears only verified recovery suspension.
	async fn invalidate_password_state(
		&self,
		connection: &mut MySqlConnection,
		user: &Identity,
		recovery: bool,
	) -> Result<(), AuthError> {
		sqlx::query(&format!(
			"UPDATE `{}` SET used_at=CURRENT_TIMESTAMP(3) WHERE user_id=? AND used_at IS NULL",
			self.tables.password_resets,
		))
		.bind(&user.id)
		.execute(&mut *connection)
		.await?;
		sqlx::query(&format!(
			"UPDATE `{}` SET revoked_at=CURRENT_TIMESTAMP(3) WHERE user_id=? AND revoked_at IS NULL",
			self.tables.sessions,
		))
		.bind(&user.id)
		.execute(&mut *connection)
		.await?;
		self.invalidate_pending_factors(connection, &user.id).await?;
		if recovery {
			sqlx::query("UPDATE auth_password_login_attempts SET failed_attempts=0,suspended_at=NULL,suspension_id=NULL,updated_at=CURRENT_TIMESTAMP(3) WHERE identity_hash=?").bind(digest(&user.email)).execute(connection).await?;
		}

		Ok(())
	}

	/// Enforces password length without echoing protected input.
	fn validate_password(&self, password: &str) -> Result<(), AuthError> {
		if password.encode_utf16().count() < self.options.min_password_length
			|| password.len() > 65_536
		{
			Err(AuthError::InvalidInput)
		} else {
			Ok(())
		}
	}

	/// Updates current-scope state without creating a process-global fallback identity.
	fn set_current(&self, user: Option<Identity>, session: Option<String>) {
		let _ = AUTH_SCOPE.try_with(|scope| {
			let mut scope = scope.borrow_mut();
			if scope.owner == self.owner {
				scope.user = user;
				scope.session = session;
			}
		});
	}

	/// Invalidates account-owned cached identity only in the calling scope.
	fn forget_user(&self, user_id: &str) {
		self.forget_request_bearers();
		if self.user().is_some_and(|user| user.id == user_id) {
			self.logout();
		}
	}

	/// Shares one in-progress or completed bearer check within the owning request.
	fn bearer_check(&self, digest: &str) -> Option<BearerCheck> {
		AUTH_SCOPE.try_with(|scope| {
			let scope = scope.borrow();
			if scope.owner != self.owner {
				return None;
			}
			let bearers = scope.bearers.as_ref()?;
			Some(bearers.get_or_insert(digest, tokio::sync::OnceCell::new()))
		}).ok().flatten()
	}

	/// Clears cached bearer decisions after a committed credential change in the current request.
	fn forget_request_bearers(&self) {
		let _ = AUTH_SCOPE.try_with(|scope| {
			let scope = scope.borrow();
			if scope.owner == self.owner {
				if let Some(bearers) = &scope.bearers {
					bearers.clear();
				}
			}
		});
	}
}

/// Identifies the source of already verified provider proof for trusted account workflows.
fn linked_provider(profile: &ProviderProfile, user_id: String) -> AuthError {
	AuthError::ProviderLinked {
		provider: profile.provider.clone(),
		provider_user_id: profile.provider_user_id.clone(),
		user_id,
	}
}

/// Normalizes a bounded email identity while preserving exact binary SQL equality.
fn normalized_email(input: &str) -> Result<String, AuthError> {
	let email = input.trim().to_lowercase();
	let parts: Vec<_> = email.split('@').collect();
	if email.len() > 255
		|| parts.len() != 2
		|| parts[0].is_empty()
		|| !parts[1].contains('.')
		|| email.chars().any(char::is_whitespace)
	{
		return Err(AuthError::InvalidInput);
	}
	Ok(email)
}

/// Keeps database conflicts distinguishable without exposing fields from an app-owned initializer.
fn auth_record_write_error(error: DbError) -> AuthError {
	match error {
		DbError::Sql(error) => error.into(),
		_ => AuthError::InvalidInput,
	}
}

/// Derives the exact SHA256 key used by existing TypeScript bearer and identity records.
fn digest(input: &str) -> String {
	hex::encode(Sha256::digest(input.as_bytes()))
}

/// Generates thirty-two cryptographically random bytes without retaining the source buffer.
fn random_token() -> Result<String, AuthError> {
	let mut bytes = zeroize::Zeroizing::new([0_u8; 32]);
	rand::rngs::OsRng
		.try_fill_bytes(bytes.as_mut())
		.map_err(|_| AuthError::Password)?;
	Ok(URL_SAFE_NO_PAD.encode(bytes.as_ref()))
}

/// Supplies equivalent default-cost hashing work for unknown account identities.
fn dummy_hash() -> &'static str {
	concat!(
		"scrypt$1$16384$8$1$64$0123456789abcdef0123456789abcdef$",
		"0000000000000000000000000000000000000000000000000000000000000000",
		"0000000000000000000000000000000000000000000000000000000000000000",
	)
}

/// Checks generated SQL table identifiers without accepting arbitrary SQL fragments.
fn identifier(value: &str) -> bool {
	let mut chars = value.bytes();
	chars
		.next()
		.is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
		&& chars.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Quotes validated custom names while preserving the default migration bytes.
fn schema_relation<'a>(table: &'a str, default: &str) -> Cow<'a, str> {
	if table == default {
		Cow::Borrowed(table)
	} else {
		Cow::Owned(format!("`{table}`"))
	}
}

/// Checks normalized provider namespaces before registering a verifier.
fn provider_name(value: &str) -> bool {
	!value.is_empty()
		&& value.len() <= 80
		&& value
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// Converts only public linked-provider columns into settings metadata.
fn provider_summary(row: MySqlRow) -> Result<ProviderSummary, AuthError> {
	Ok(ProviderSummary {
		id: row.try_get_unchecked("id")?,
		provider: row.try_get_unchecked("provider")?,
		label: row.try_get_unchecked("label")?,
		email: row.try_get_unchecked("email")?,
		avatar_url: row.try_get_unchecked("avatar_url")?,
	})
}

/// Validates authentication deadlines against the range of the database's UTC DATETIME.
fn checked_auth_deadline(deadline: DateTime<Utc>) -> Result<DateTime<Utc>, AuthError> {
	if (1000..=9999).contains(&deadline.year()) {
		Ok(deadline)
	} else {
		Err(AuthError::InvalidInput)
	}
}

/// Resolves a duration against the current UTC clock and checks the database's range.
fn relative_auth_deadline(lifetime: TimeDelta) -> Result<DateTime<Utc>, AuthError> {
	let deadline = Utc::now().checked_add_signed(lifetime).ok_or(AuthError::InvalidInput)?;
	checked_auth_deadline(deadline)
}

/// Encodes a UTC deadline at the same millisecond precision as the issued receipt.
fn stored_auth_deadline(deadline: DateTime<Utc>) -> String {
	deadline.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}
