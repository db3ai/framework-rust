//! Wallet admission, active holds and scoped balance reads.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{MySql, Row, Transaction};

use super::{
	account_standing::effective_standing,
	credit_allowance::{credit_month, top_up_allowance},
	invalid,
	invoicing::billing_text,
	pricing::MAX_AMOUNT,
	usage::{date_from_storage, valid_reference},
	AccountStatus, BillingError, CreditMonth, InvoiceProvider, Pricing,
};
use crate::db::Database;

/// The billed owner, optional application wallet and configured credit bucket.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Wallet {
	pub owner_id: String,
	#[serde(default)]
	pub wallet: String,
	pub bucket: String,
}

/// The credits available now and the active reservations and debt against them.
#[derive(Default, Serialize)]
pub struct CreditBalance {
	pub available: i64,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub monthly: Option<CreditMonth>,
	pub extra: i64,
	pub held: i64,
	pub owed: i64,
}

/// One idempotent grant of credits, optionally ending at a UTC instant.
pub struct CreditGrant {
	pub key: String,
	pub source: String,
	pub credits: u32,
	pub expires_at: Option<DateTime<Utc>>,
}

/// One idempotent spend charged to the configured wallet.
pub struct CreditSpend {
	pub key: String,
	pub source: String,
	pub credits: u32,
	pub overdraw: bool,
}

/// The increase charged by a cumulative settlement and the new available credits.
#[derive(Default, Serialize)]
pub struct CreditSettlement {
	pub spent: u32,
	pub balance: CreditBalance,
}

/// One temporary work authorization that reserves credits against competing work.
pub struct CreditHold {
	pub key: String,
	pub credits: u32,
	pub until: DateTime<Utc>,
}

/// Durable prepaid credits using the host's database and configured pricing.
pub struct Credits {
	pub(super) database: Database,
	pub(super) pricing: Arc<Pricing>,
	pub(super) now: Box<dyn Fn() -> DateTime<Utc> + Send + Sync>,
	pub(super) billing_accounts: bool,
	pub(super) pack_provider: Option<Arc<dyn InvoiceProvider>>,
}

pub(super) struct WalletTransaction {
	pub(super) tx: Transaction<'static, MySql>,
	pub(super) id: u64,
	pub(super) now: i64,
	pub(super) account: CreditAccountPolicy,
}

/// Billing flags read with the account row locked before the wallet.
pub(super) struct CreditAccountPolicy {
	pub(super) complimentary: bool,
	standing: AccountStatus,
	past_due: Option<DateTime<Utc>>,
}

impl Credits {
	/// Composes the credit service after the host installs its schema.
	pub fn new(database: Database, pricing: Pricing) -> Self {
		Self {
			database,
			pricing: Arc::new(pricing),
			now: Box::new(Utc::now),
			billing_accounts: false,
			pack_provider: None,
		}
	}

	/// Applies billing account policy using the same database after invoicing schema setup.
	pub fn with_billing_accounts(mut self) -> Self {
		self.billing_accounts = true;
		self
	}

	/// Enables automatic purchases with the invoice provider selected by the host.
	pub fn with_pack_payments(mut self, provider: Arc<dyn InvoiceProvider>) -> Self {
		self.billing_accounts = true;
		self.pack_provider = Some(provider);
		self
	}

	/// Supplies a trusted clock for explicit operations and repeatable tests.
	pub fn with_clock(mut self, now: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
		self.now = Box::new(now);
		self
	}

	/// Installs the credit wallet tables during the host's schema setup.
	pub async fn install(database: &Database) -> Result<(), BillingError> {
		for sql in [
			"CREATE TABLE IF NOT EXISTS db3_credit_wallets (
				id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
				owner_id VARBINARY(1020) NOT NULL,
				wallet VARBINARY(1020) NOT NULL,
				bucket VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				UNIQUE KEY (owner_id,wallet,bucket)
			) ENGINE=InnoDB",
			"ALTER TABLE db3_credit_wallets ADD COLUMN IF NOT EXISTS auto_top_up_pack VARBINARY(1020) NULL",
			"CREATE TABLE IF NOT EXISTS db3_credit_grants (
				id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
				wallet_id BIGINT UNSIGNED NOT NULL,
				receipt VARBINARY(1020) NOT NULL UNIQUE,
				credits INT UNSIGNED NOT NULL,
				remaining INT UNSIGNED NOT NULL,
				source_name VARCHAR(255) CHARACTER SET utf8mb4 NOT NULL,
				expires_ms BIGINT NULL,
				INDEX (wallet_id,expires_ms,id),
				FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_credit_holds (
				receipt VARBINARY(1020) NOT NULL PRIMARY KEY,
				wallet_id BIGINT UNSIGNED NOT NULL,
				credits INT UNSIGNED NOT NULL,
				until_ms BIGINT NOT NULL,
				INDEX (wallet_id,until_ms),
				FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_credit_spends (
				id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
				wallet_id BIGINT UNSIGNED NOT NULL,
				receipt VARBINARY(1020) NOT NULL UNIQUE,
				credits INT UNSIGNED NOT NULL,
				owed INT UNSIGNED NOT NULL,
				source_name VARCHAR(255) CHARACTER SET utf8mb4 NOT NULL,
				allocations JSON NOT NULL,
				created_ms BIGINT NOT NULL,
				refunded_ms BIGINT NULL,
				INDEX (wallet_id,created_ms,id),
				FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_credit_allowances (
				wallet_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
				credits INT UNSIGNED NOT NULL,
				anchor_ms BIGINT NULL,
				started_ms BIGINT NOT NULL,
				paused_ms BIGINT NULL,
				prorated BOOLEAN NOT NULL,
				resumed BOOLEAN NOT NULL DEFAULT FALSE,
				FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_credit_allowance_periods (
				wallet_id BIGINT UNSIGNED NOT NULL,
				period_start_ms BIGINT NOT NULL,
				grant_id BIGINT UNSIGNED NOT NULL UNIQUE,
				PRIMARY KEY (wallet_id,period_start_ms),
				FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id),
				FOREIGN KEY (grant_id) REFERENCES db3_credit_grants(id)
			) ENGINE=InnoDB",
		] {
			sqlx::query(sql).execute(database.executor()).await?;
		}
		Ok(())
	}

	/// Reads spendable credits and any deductions for the supplied wallet.
	pub async fn balance(&self, wallet: &Wallet) -> Result<CreditBalance, BillingError> {
		let Some(mut scope) = self.open_wallet(wallet, false).await? else {
			return Ok(CreditBalance::default());
		};
		let balance = credit_balance(&mut scope.tx, scope.id, scope.now).await?;
		scope.tx.commit().await?;
		Ok(balance)
	}

	/// Admits new work when billing standing and the spendable balance allow it.
	pub async fn can_start(&self, wallet: &Wallet) -> Result<bool, BillingError> {
		// Keep the account policy and any due grants stable until the admission check finishes.
		let mut tx = self.database.pool().begin().await?;
		let allowed = self.can_start_in_transaction(&mut tx, wallet).await?;
		tx.commit().await?;
		Ok(allowed)
	}

	/// Checks spendable credits using an admission transaction from the same database.
	pub async fn can_start_in_transaction(
		&self,
		tx: &mut Transaction<'_, MySql>,
		wallet: &Wallet,
	) -> Result<bool, BillingError> {
		self.validate_wallet(wallet)?;
		let account = self.lock_account_policy(tx, &wallet.owner_id).await?;
		if self.account_suspended(&account, (self.now)()) {
			return Ok(false);
		}
		if account.complimentary {
			return Ok(true);
		}
		let Some((id, now)) = self.lock_wallet(tx, wallet, false).await? else {
			return Ok(false);
		};
		Ok(credit_balance(tx, id, now).await?.available > 0
			&& !self.account_suspended(&account, date_from_storage(now)?))
	}

	/// Places or replaces a hold. A refused replacement keeps the prior reservation.
	pub async fn hold(
		&self,
		wallet: &Wallet,
		hold: &CreditHold,
	) -> Result<CreditBalance, BillingError> {
		if !valid_reference(&hold.key) || hold.credits == 0 {
			return Err(invalid("credit hold requires a key and positive amount"));
		}
		let mut scope = self.require_wallet(wallet).await?;
		let spent_wallet: Option<u64> =
			sqlx::query_scalar("SELECT wallet_id FROM db3_credit_spends WHERE receipt=?")
				.bind(&hold.key)
				.fetch_optional(&mut *scope.tx)
				.await?;
		if spent_wallet.is_some_and(|wallet| wallet != scope.id) {
			return Err(BillingError::CreditKeyScope);
		}
		let active = find_credit_hold(&mut scope.tx, scope.id, &hold.key, scope.now).await?;
		let balance = credit_balance(&mut scope.tx, scope.id, scope.now).await?;
		if balance.available + i64::from(active) < i64::from(hold.credits)
			&& !scope.account.complimentary
		{
			scope.tx.commit().await?;
			let topped_up = self
				.top_up_if_low(wallet, &format!("hold:{}", hold.key), balance.available)
				.await;
			return Err(BillingError::credit_exhaustion(topped_up));
		}
		delete_hold(&mut scope.tx, scope.id, &hold.key).await?;
		sqlx::query(
			"INSERT INTO db3_credit_holds(receipt,wallet_id,credits,until_ms) VALUES (?,?,?,?)",
		)
		.bind(&hold.key)
		.bind(scope.id)
		.bind(hold.credits)
		.bind(hold.until.timestamp() * 1000)
		.execute(&mut *scope.tx)
		.await?;
		let balance = credit_balance(&mut scope.tx, scope.id, scope.now).await?;
		scope.tx.commit().await?;
		Ok(balance)
	}

	/// Releases the reservation associated with a trusted work key.
	pub async fn release(&self, key: &str) -> Result<(), BillingError> {
		if !valid_reference(key) {
			return Err(invalid("credit release requires a key"));
		}
		sqlx::query("DELETE FROM db3_credit_holds WHERE receipt=?")
			.bind(key)
			.execute(self.database.executor())
			.await?;
		Ok(())
	}

	/// Uses the configured bucket's rate to convert measured provider cost in minor units.
	pub fn for_cost(&self, bucket: &str, minor: f64) -> Result<u32, BillingError> {
		self.pricing.credits_for_cost(bucket, minor)
	}

	/// Creates and locks the wallet before a hold, grant or debit changes its state.
	pub(super) async fn require_wallet(
		&self,
		wallet: &Wallet,
	) -> Result<WalletTransaction, BillingError> {
		self.open_wallet(wallet, true)
			.await?
			.ok_or_else(|| invalid("credit wallet is unavailable"))
	}

	/// Resolves and locks one wallet so its balance and allocations cannot race.
	pub(super) async fn open_wallet(
		&self,
		wallet: &Wallet,
		create: bool,
	) -> Result<Option<WalletTransaction>, BillingError> {
		self.validate_wallet(wallet)?;
		let mut tx = self.database.pool().begin().await?;
		let account = self.lock_account_policy(&mut tx, &wallet.owner_id).await?;
		let Some((id, now)) = self.lock_wallet(&mut tx, wallet, create).await? else {
			return Ok(None);
		};
		Ok(Some(WalletTransaction {
			tx,
			id,
			now,
			account,
		}))
	}

	/// Checks that the host selected a valid wallet and bucket before locking either row.
	fn validate_wallet(&self, wallet: &Wallet) -> Result<(), BillingError> {
		if !valid_reference(&wallet.owner_id)
			|| !wallet.wallet.is_empty() && !valid_reference(&wallet.wallet)
		{
			return Err(invalid("credits require a valid owner and wallet"));
		}
		if !self.pricing.credit_buckets.contains_key(&wallet.bucket) {
			return Err(invalid(format!(
				"credit bucket {:?} is not in db3/billing.json",
				wallet.bucket
			)));
		}
		Ok(())
	}

	/// Reads the account row before locking any wallet against the same owner.
	async fn lock_account_policy(
		&self,
		tx: &mut Transaction<'_, MySql>,
		owner: &str,
	) -> Result<CreditAccountPolicy, BillingError> {
		if self.billing_accounts {
			let row = sqlx::query(
				"SELECT complimentary,standing,past_due_ms
				FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE",
			)
			.bind(owner)
			.fetch_optional(&mut **tx)
			.await?;
			if let Some(row) = row {
				return Ok(CreditAccountPolicy {
					complimentary: row.try_get("complimentary")?,
					standing: AccountStatus::from_storage(&billing_text(
						row.try_get("standing")?,
					)?)?,
					past_due: row
						.try_get::<Option<i64>, _>("past_due_ms")?
						.map(date_from_storage)
						.transpose()?,
				});
			}
		}
		Ok(CreditAccountPolicy {
			complimentary: false,
			standing: AccountStatus::None,
			past_due: None,
		})
	}

	/// Evaluates a saved hold or the account's grace deadline using the trusted clock.
	pub(super) fn account_suspended(
		&self,
		account: &CreditAccountPolicy,
		at: DateTime<Utc>,
	) -> bool {
		effective_standing(
			account.standing,
			account.past_due,
			self.pricing.grace_days,
			at,
		)
		.0 == AccountStatus::Suspended
	}

	/// Serializes accounting for the validated wallet and applies any due monthly grant.
	async fn lock_wallet(
		&self,
		tx: &mut Transaction<'_, MySql>,
		wallet: &Wallet,
		create: bool,
	) -> Result<Option<(u64, i64)>, BillingError> {
		let now = (self.now)().timestamp_millis();
		Ok(lock_credit_wallet(tx, wallet, create, now)
			.await?
			.map(|id| (id, now)))
	}
}

/// Locks a wallet and applies its due allowance in the caller's transaction.
pub(super) async fn lock_credit_wallet(
	tx: &mut Transaction<'_, MySql>,
	wallet: &Wallet,
	create: bool,
	now: i64,
) -> Result<Option<u64>, BillingError> {
	let id = if create {
		let result = sqlx::query(
			"INSERT INTO db3_credit_wallets(owner_id,wallet,bucket) VALUES (?,?,?)
				ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)",
		)
		.bind(&wallet.owner_id)
		.bind(&wallet.wallet)
		.bind(&wallet.bucket)
		.execute(&mut **tx)
		.await?;
		result.last_insert_id()
	} else {
		let existing: Option<u64> = sqlx::query_scalar(
			"SELECT id FROM db3_credit_wallets
				WHERE owner_id=? AND wallet=? AND bucket=? FOR UPDATE",
		)
		.bind(&wallet.owner_id)
		.bind(&wallet.wallet)
		.bind(&wallet.bucket)
		.fetch_optional(&mut **tx)
		.await?;
		let Some(id) = existing else { return Ok(None) };
		id
	};
	if create {
		sqlx::query("DELETE FROM db3_credit_holds WHERE wallet_id=? AND until_ms<=?")
			.bind(id)
			.bind(now)
			.execute(&mut **tx)
			.await?;
	}
	top_up_allowance(tx, id, now).await?;
	Ok(Some(id))
}

/// Loads live lots, holds and debt from the same serialized wallet snapshot.
pub(super) async fn credit_balance(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	now: i64,
) -> Result<CreditBalance, BillingError> {
	let (extra, held, owed): (i64, i64, i64) = sqlx::query_as("SELECT
		CAST(COALESCE((SELECT SUM(remaining) FROM db3_credit_grants WHERE wallet_id=? AND (expires_ms IS NULL OR expires_ms>?)),0) AS SIGNED),
		CAST(COALESCE((SELECT SUM(credits) FROM db3_credit_holds WHERE wallet_id=? AND until_ms>?),0) AS SIGNED),
		CAST(COALESCE((SELECT SUM(owed) FROM db3_credit_spends WHERE wallet_id=? AND refunded_ms IS NULL),0) AS SIGNED)")
		.bind(wallet).bind(now).bind(wallet).bind(now).bind(wallet).fetch_one(&mut **tx).await?;
	let limit = MAX_AMOUNT as i64;
	if [extra, held, owed]
		.into_iter()
		.any(|value| !(0..=limit).contains(&value))
	{
		return Err(invalid("credit balance exceeds the portable integer range"));
	}
	let available = extra - held - owed;
	if available < -limit {
		return Err(invalid("credit balance exceeds the portable integer range"));
	}
	let monthly = credit_month(tx, wallet, now).await?;
	let recurring = monthly.as_ref().map_or(0, |month| i64::from(month.left));
	Ok(CreditBalance {
		available,
		monthly,
		extra: extra - recurring,
		held,
		owed,
	})
}

/// Checks receipt ownership while reading the reservation that remains active.
pub(super) async fn find_credit_hold(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	key: &str,
	now: i64,
) -> Result<u32, BillingError> {
	let found: Option<(u64, u32, i64)> =
		sqlx::query_as("SELECT wallet_id,credits,until_ms FROM db3_credit_holds WHERE receipt=?")
			.bind(key)
			.fetch_optional(&mut **tx)
			.await?;
	match found {
		Some((id, _, _)) if id != wallet => Err(BillingError::CreditKeyScope),
		Some((_, credits, until)) if until > now => Ok(credits),
		_ => Ok(0),
	}
}

/// Removes a reservation only from its proven wallet.
pub(super) async fn delete_hold(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	key: &str,
) -> Result<(), BillingError> {
	sqlx::query("DELETE FROM db3_credit_holds WHERE wallet_id=? AND receipt=?")
		.bind(wallet)
		.bind(key)
		.execute(&mut **tx)
		.await?;
	Ok(())
}
