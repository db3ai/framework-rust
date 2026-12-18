//! Transactional authenticator enrollment, challenges and recovery codes.

use super::{
	Auth, AuthError, Identity, IssuedToken, TokenOptions, TwoFactorChallenge, TwoFactorSetup,
	TwoFactorStatus, digest, random_token,
};
use crate::auth::persistence_tables::DEFAULT_SECOND_FACTORS;
use crate::auth::totp;
use crate::security::Security;
use serde::{Deserialize, Serialize};
use sqlx::{MySql, Row, Transaction, mysql::MySqlConnection};
use std::sync::Arc;
use subtle::ConstantTimeEq;

pub(super) const TABLE_DEFINITION: &str = "(user_id CHAR(26) COLLATE ascii_bin PRIMARY KEY, secret LONGTEXT NOT NULL, recovery_codes JSON NOT NULL, last_step BIGINT NULL, confirmed BOOLEAN NOT NULL) ENGINE=InnoDB";
const CHALLENGE_CONTEXT: &[u8] = b"auth:two-factor-challenge";
const WINDOW_MS: i64 = 300_000;
const ATTEMPTS: u8 = 10;
const PENDING_LIMIT: usize = 32;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Challenge {
	user_id: String,
	nonce: String,
	expires_at: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pending {
	hash: String,
	expires_at: i64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FactorSecret {
	key: String,
	#[serde(default)]
	pending: Vec<Pending>,
	#[serde(default)]
	failures: u8,
	#[serde(default)]
	failure_until: i64,
}

pub(super) struct Factor {
	secret: FactorSecret,
	pub(super) recovery: Vec<String>,
	pub(super) last_step: Option<i64>,
	pub(super) confirmed: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Change {
	Confirm,
	Regenerate,
	Disable,
}

impl Auth {
	/// Registers the application cipher before serving authenticator operations.
	pub fn set_two_factor_security(&self, security: Arc<Security>) -> Result<(), AuthError> {
		self.factor_cipher
			.set(security)
			.map_err(|_| AuthError::InvalidInput)
	}

	/// Returns the enrollment flag and count without decrypting the authenticator seed.
	pub async fn two_factor_status(&self, user: &Identity) -> Result<TwoFactorStatus, AuthError> {
		let count: Option<i64> = sqlx::query_scalar(&format!(
			"SELECT CAST(JSON_LENGTH(recovery_codes) AS SIGNED) FROM `{}` WHERE user_id=? AND confirmed=TRUE",
			self.tables.second_factors,
		))
			.bind(&user.id).fetch_optional(self.database.executor()).await?;
		Ok(TwoFactorStatus {
			enabled: count.is_some(),
			recovery_codes_left: count.unwrap_or_default() as usize,
		})
	}

	/// Starts or replaces unfinished enrollment and returns its private setup secret.
	pub async fn start_two_factor(
		&self,
		user: &Identity,
		issuer: &str,
	) -> Result<TwoFactorSetup, AuthError> {
		self.factor_security()?;
		if issuer.trim().is_empty() || issuer.len() > 255 {
			return Err(AuthError::InvalidInput);
		}
		let secret = totp::new_secret()?;
		// A confirmed factor cannot be overwritten by concurrent setup or confirmation.
		let mut transaction = self.database.pool().begin().await?;
		let account = self
			.read_user(&mut transaction, &user.id, true)
			.await?
			.ok_or(AuthError::Unauthenticated)?;
		if let Some(previous) = self.read_factor(&mut transaction, &account.id).await? {
			if previous.confirmed {
				return Err(AuthError::TwoFactorEnabled);
			}
			if self.factor_records.is_some() {
				// A rejected insert must preserve the previous unfinished setup and its app fields.
				self.delete_factor_row(&mut transaction, &account.id).await?;
			}
		}
		let row = Factor {
			secret: FactorSecret {
				key: secret.clone(),
				..Default::default()
			},
			recovery: Vec::new(),
			last_step: None,
			confirmed: false,
		};
		self.save_factor(&mut transaction, &account.id, &row)
			.await?;
		transaction.commit().await?;
		Ok(TwoFactorSetup {
			uri: totp::uri(&secret, issuer, &account.email),
			secret,
		})
	}

	/// Turns enrollment on only after proof from the configured authenticator.
	pub async fn confirm_two_factor(
		&self,
		user: &Identity,
		code: &str,
	) -> Result<Vec<String>, AuthError> {
		self.change_factor(user, code, Change::Confirm).await
	}

	/// Replaces recovery codes after checking a current authenticator or recovery proof.
	pub async fn regenerate_recovery_codes(
		&self,
		user: &Identity,
		code: &str,
	) -> Result<Vec<String>, AuthError> {
		self.change_factor(user, code, Change::Regenerate).await
	}

	/// Removes a confirmed factor and all its outstanding sign-in challenges.
	pub async fn disable_two_factor(&self, user: &Identity, code: &str) -> Result<(), AuthError> {
		self.change_factor(user, code, Change::Disable)
			.await
			.map(|_| ())
	}

	/// Applies proof consumption and the requested settings change in one account transaction.
	async fn change_factor(
		&self,
		user: &Identity,
		code: &str,
		change: Change,
	) -> Result<Vec<String>, AuthError> {
		let mut transaction = self.database.pool().begin().await?;
		self.read_user(&mut transaction, &user.id, true)
			.await?
			.ok_or(AuthError::Unauthenticated)?;
		let Some(mut row) = self
			.read_factor(&mut transaction, &user.id)
			.await?
			.filter(|row| row.confirmed != (change == Change::Confirm))
		else {
			return if change == Change::Disable {
				Ok(Vec::new())
			} else {
				Err(AuthError::TwoFactorCode)
			};
		};
		if let Err(error) = row.use_code(code, chrono::Utc::now().timestamp_millis()) {
			return Err(self
				.record_factor_failure(transaction, &user.id, &row, error)
				.await);
		}
		if change == Change::Disable {
			if let Some(model) = &self.factor_records {
				self.remove_modeled_factor(&mut transaction, model, &user.id, &row).await?;
			} else {
				self.delete_factor_row(&mut transaction, &user.id).await?;
			}
			transaction.commit().await?;
			return Ok(Vec::new());
		}
		let (codes, hashes) = totp::recovery_codes()?;
		row.recovery = hashes;
		row.confirmed = true;
		self.save_factor(&mut transaction, &user.id, &row).await?;
		transaction.commit().await?;
		Ok(codes)
	}

	/// Removes an enrollment with no per-record hook while the caller holds the account lock.
	async fn delete_factor_row(&self, connection: &mut MySqlConnection, user_id: &str) -> Result<(), AuthError> {
		sqlx::query(&format!("DELETE FROM `{}` WHERE user_id=?", self.tables.second_factors))
			.bind(user_id).execute(connection).await?;
		Ok(())
	}

	/// Redeems a pending challenge and a fresh factor before minting a bearer token.
	pub async fn complete_two_factor(
		&self,
		sealed: &str,
		code: &str,
		options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		if sealed.len() > 1000 {
			return Err(AuthError::TwoFactorExpired);
		}
		let challenge: Challenge = serde_json::from_value(
			self.factor_security()?
				.decrypt_json(sealed, CHALLENGE_CONTEXT)
				.map_err(|_| AuthError::TwoFactorExpired)?,
		)
		.map_err(|_| AuthError::TwoFactorExpired)?;
		// Failure to insert a session must leave the challenge and factor proof available for retry.
		let mut transaction = self.database.pool().begin().await?;
		let user = self
			.read_user(&mut transaction, &challenge.user_id, true)
			.await?
			.ok_or(AuthError::TwoFactorExpired)?;
		let mut row = self
			.read_factor(&mut transaction, &user.id)
			.await?
			.filter(|row| row.confirmed)
			.ok_or(AuthError::TwoFactorExpired)?;
		let now = chrono::Utc::now().timestamp_millis();
		let hash = digest(&challenge.nonce);
		let index = row
			.secret
			.pending
			.iter()
			.position(|item| {
				item.expires_at == challenge.expires_at
					&& item.expires_at > now
					&& bool::from(hash.as_bytes().ct_eq(item.hash.as_bytes()))
			})
			.ok_or(AuthError::TwoFactorExpired)?;
		if let Err(error) = row.use_code(code, now) {
			return Err(self
				.record_factor_failure(transaction, &user.id, &row, error)
				.await);
		}
		row.secret.pending.remove(index);
		self.save_factor(&mut transaction, &user.id, &row).await?;
		let issued = self.insert_token(&mut transaction, user, options).await?;
		transaction.commit().await?;
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(issued)
	}

	/// Commits a durable challenge or session after verified primary proof under the account lock.
	pub(super) async fn finish_verified_sign_in(
		&self,
		mut transaction: Transaction<'_, MySql>,
		user: Identity,
		options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		if let Some(mut row) = self
			.read_factor(&mut transaction, &user.id)
			.await?
			.filter(|row| row.confirmed)
		{
			self.logout();
			let now = chrono::Utc::now().timestamp_millis();
			let challenge = Challenge {
				user_id: user.id.clone(),
				nonce: random_token()?,
				expires_at: now + WINDOW_MS,
			};
			let sealed = self
				.factor_security()?
				.encrypt_json(
					&serde_json::to_value(&challenge)
						.map_err(|_| AuthError::TwoFactorUnavailable)?,
					CHALLENGE_CONTEXT,
				)
				.map_err(|_| AuthError::TwoFactorUnavailable)?;
			row.secret.pending.retain(|item| item.expires_at > now);
			let excess = (row.secret.pending.len() + 1).saturating_sub(PENDING_LIMIT);
			row.secret.pending.drain(..excess);
			row.secret.pending.push(Pending {
				hash: digest(&challenge.nonce),
				expires_at: challenge.expires_at,
			});
			self.save_factor(&mut transaction, &user.id, &row).await?;
			transaction.commit().await?;
			return Err(AuthError::TwoFactorRequired(TwoFactorChallenge(sealed)));
		}
		let issued = self.insert_token(&mut transaction, user, options).await?;
		transaction.commit().await?;
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(issued)
	}

	/// Clears pending primary proofs as part of a password recovery or replacement.
	pub(super) async fn invalidate_pending_factors(
		&self,
		connection: &mut MySqlConnection,
		user_id: &str,
	) -> Result<(), AuthError> {
		if let Some(mut row) = self
			.read_factor(connection, user_id)
			.await?
			.filter(|row| !row.secret.pending.is_empty())
		{
			row.secret.pending.clear();
			self.save_factor(connection, user_id, &row).await?;
		}
		Ok(())
	}

	/// Uses the registered persistent application cipher.
	fn factor_security(&self) -> Result<&Security, AuthError> {
		self.factor_cipher
			.get()
			.map(Arc::as_ref)
			.ok_or(AuthError::TwoFactorUnavailable)
	}

	/// Loads and decrypts a factor within the caller's account lock.
	async fn read_factor(
		&self,
		connection: &mut MySqlConnection,
		user_id: &str,
	) -> Result<Option<Factor>, AuthError> {
		let Some(row) = sqlx::query(&format!(
			"SELECT secret, CAST(recovery_codes AS CHAR) AS codes, last_step, confirmed FROM `{}` WHERE user_id=?",
			self.tables.second_factors,
		))
			.bind(user_id).fetch_optional(connection).await? else { return Ok(None); };
		let confirmed: bool = row.try_get("confirmed")?;
		if !confirmed && self.factor_cipher.get().is_none() {
			return Ok(None);
		}
		let sealed: &str = row.try_get_unchecked("secret")?;
		let hashes: &str = row.try_get_unchecked("codes")?;
		let secret = self
			.factor_security()?
			.decrypt_json(sealed, factor_context(&self.tables.second_factors, user_id).as_bytes())
			.map_err(|_| AuthError::TwoFactorUnavailable)?;
		Ok(Some(Factor {
			secret: serde_json::from_value(secret).map_err(|_| AuthError::TwoFactorUnavailable)?,
			recovery: serde_json::from_str(hashes).map_err(|_| AuthError::TwoFactorUnavailable)?,
			last_step: row.try_get("last_step")?,
			confirmed,
		}))
	}

	/// Encrypts the seed and challenge state, writing only digests for recovery codes.
	async fn save_factor(
		&self,
		connection: &mut MySqlConnection,
		user_id: &str,
		row: &Factor,
	) -> Result<(), AuthError> {
		let sealed = self.seal_factor(user_id, row)?;
		if let Some(model) = &self.factor_records {
			return self.save_modeled_factor(connection, model, user_id, sealed, row).await;
		}
		let hashes =
			serde_json::to_string(&row.recovery).map_err(|_| AuthError::TwoFactorUnavailable)?;
		sqlx::query(&format!(
			"INSERT INTO `{}` (user_id,secret,recovery_codes,last_step,confirmed) VALUES (?,?,?,?,?)
			 ON DUPLICATE KEY UPDATE secret=VALUES(secret),recovery_codes=VALUES(recovery_codes),last_step=VALUES(last_step),confirmed=VALUES(confirmed)",
			self.tables.second_factors,
		))
			.bind(user_id).bind(sealed).bind(hashes).bind(row.last_step).bind(row.confirmed).execute(connection).await?;
		Ok(())
	}

	/// Encodes only sealed factor state for the persistence layer and its app hooks.
	pub(super) fn seal_factor(&self, user_id: &str, row: &Factor) -> Result<String, AuthError> {
		let state = serde_json::to_value(&row.secret).map_err(|_| AuthError::TwoFactorUnavailable)?;
		self.factor_security()?
			.encrypt_json(&state, factor_context(&self.tables.second_factors, user_id).as_bytes())
			.map_err(|_| AuthError::TwoFactorUnavailable)
	}

	/// Commits failure accounting while leaving the challenge available for a valid proof.
	async fn record_factor_failure(
		&self,
		mut transaction: Transaction<'_, MySql>,
		user_id: &str,
		row: &Factor,
		failure: AuthError,
	) -> AuthError {
		if matches!(failure, AuthError::TwoFactorLimited) {
			return failure;
		}
		if let Err(error) = self.save_factor(&mut transaction, user_id, row).await {
			return error;
		}
		if let Err(error) = transaction.commit().await {
			return error.into();
		}
		failure
	}
}

impl Factor {
	/// Consumes a fresh step or recovery digest and enforces an account-wide failure budget.
	fn use_code(&mut self, code: &str, now: i64) -> Result<(), AuthError> {
		if self.secret.failure_until > now && self.secret.failures >= ATTEMPTS {
			return Err(AuthError::TwoFactorLimited);
		}
		let step = totp::match_totp(&self.secret.key, code, self.last_step, now);
		let hash = totp::recovery_hash(code);
		let mut used = None;
		for (index, digest) in self.recovery.iter().enumerate() {
			if bool::from(hash.as_bytes().ct_eq(digest.as_bytes())) {
				used = Some(index);
			}
		}
		match (step, used) {
			(Some(step), _) => self.last_step = Some(step),
			(None, Some(index)) if self.confirmed => {
				self.recovery.remove(index);
			}
			_ => {
				if self.secret.failure_until <= now {
					self.secret.failure_until = now + WINDOW_MS;
					self.secret.failures = 0;
				}
				self.secret.failures += 1;
				return Err(AuthError::TwoFactorCode);
			}
		}
		self.secret.failure_until = 0;
		self.secret.failures = 0;
		Ok(())
	}
}

/// Binds ciphertext to the owning relation and account, retaining the default envelope.
fn factor_context(table: &str, user_id: &str) -> String {
	if table == DEFAULT_SECOND_FACTORS {
		format!("auth:two-factor-secret:{user_id}")
	} else {
		format!("auth:two-factor-secret:{table}:{user_id}")
	}
}
