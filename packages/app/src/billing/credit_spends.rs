//! Idempotent spend and cumulative settlement with reversible grant allocations.

use sqlx::{MySql, Row, Transaction};

use super::credit_allowance::top_up_allowance;
use super::credit_grants::{
	allocate_grants, decode_allocations, encode_allocations, CreditAllocation,
};
use super::credits::{credit_balance, delete_hold, find_credit_hold};
use super::{
	invalid,
	usage::{date_from_storage, valid_reference},
	BillingError, CreditBalance, CreditSettlement, CreditSpend, Credits, Wallet,
};

#[derive(Default)]
struct SavedSpend {
	id: u64,
	wallet: u64,
	credits: u32,
	owed: u32,
	allocations: Vec<CreditAllocation>,
	refunded: Option<i64>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum DebitMode {
	Once,
	Admission,
	Cumulative,
}

impl Credits {
	/// Charges an ordinary spend once, or records completed work with `overdraw` enabled.
	pub async fn spend(
		&self,
		wallet: &Wallet,
		input: &CreditSpend,
	) -> Result<CreditBalance, BillingError> {
		Ok(self.debit(wallet, input, DebitMode::Once).await?.balance)
	}

	/// Checks standing while creating a one-time debit and accepts a matching saved receipt on replay.
	pub async fn spend_for_admission(
		&self,
		wallet: &Wallet,
		input: &CreditSpend,
	) -> Result<CreditBalance, BillingError> {
		Ok(self
			.debit(wallet, input, DebitMode::Admission)
			.await?
			.balance)
	}

	/// Raises a receipt to its measured total and releases any matching reservation.
	pub async fn settle(
		&self,
		wallet: &Wallet,
		key: &str,
		source: &str,
		total: u32,
	) -> Result<CreditSettlement, BillingError> {
		self.debit(
			wallet,
			&CreditSpend {
				key: key.into(),
				source: source.into(),
				credits: total,
				overdraw: true,
			},
			DebitMode::Cumulative,
		)
		.await
	}

	/// Commits the debit, hold release and lot allocation together so retries cannot charge twice.
	async fn debit(
		&self,
		wallet: &Wallet,
		input: &CreditSpend,
		mode: DebitMode,
	) -> Result<CreditSettlement, BillingError> {
		if mode != DebitMode::Cumulative && input.credits == 0 {
			return Err(invalid("credit spend requires a positive amount"));
		}
		if !valid_reference(&input.key) || !valid_reference(&input.source) {
			return Err(invalid("credit spend requires a key and source"));
		}
		let mut scope = self.require_wallet(wallet).await?;
		find_credit_hold(&mut scope.tx, scope.id, &input.key, scope.now).await?;
		let mut saved = read_spend(&mut scope.tx, &input.key)
			.await?
			.unwrap_or_default();
		if saved.id != 0 && saved.wallet != scope.id {
			return Err(BillingError::CreditKeyScope);
		}
		if mode == DebitMode::Admission
			&& saved.id == 0
			&& self.account_suspended(&scope.account, date_from_storage(scope.now)?)
		{
			return Err(BillingError::CreditsExhausted);
		}
		delete_hold(&mut scope.tx, scope.id, &input.key).await?;
		let balance = credit_balance(&mut scope.tx, scope.id, scope.now).await?;
		let trigger = if mode == DebitMode::Cumulative {
			format!("settle:{}:{}", input.credits, input.key)
		} else {
			format!("spend:{}", input.key)
		};
		if saved.refunded.is_some()
			|| saved.id != 0 && mode != DebitMode::Cumulative
			|| input.credits <= saved.credits
		{
			scope.tx.commit().await?;
			if mode != DebitMode::Cumulative {
				self.top_up_if_low(wallet, &trigger, balance.available)
					.await;
			}
			return Ok(CreditSettlement { spent: 0, balance });
		}
		let due = input.credits - saved.credits;
		if (mode == DebitMode::Admission || !input.overdraw)
			&& !scope.account.complimentary
			&& balance.available < i64::from(due)
		{
			scope.tx.commit().await?;
			let topped_up = self
				.top_up_if_low(wallet, &trigger, balance.available)
				.await;
			return Err(BillingError::credit_exhaustion(topped_up));
		}
		let (allocated, owed) = allocate_grants(&mut scope.tx, scope.id, scope.now, due).await?;
		saved.allocations.extend(allocated);
		let allocations = encode_allocations(&saved.allocations)?;
		if saved.id == 0 {
			sqlx::query("INSERT INTO db3_credit_spends(wallet_id,receipt,credits,owed,source_name,allocations,created_ms)
				VALUES (?,?,?,?,?,?,?)")
				.bind(scope.id).bind(&input.key).bind(due).bind(owed).bind(&input.source)
				.bind(allocations).bind(scope.now).execute(&mut *scope.tx).await?;
		} else {
			sqlx::query("UPDATE db3_credit_spends SET credits=?,owed=?,allocations=? WHERE id=?")
				.bind(input.credits)
				.bind(saved.owed + owed)
				.bind(allocations)
				.bind(saved.id)
				.execute(&mut *scope.tx)
				.await?;
		}
		let balance = credit_balance(&mut scope.tx, scope.id, scope.now).await?;
		scope.tx.commit().await?;
		self.top_up_if_low(wallet, &trigger, balance.available)
			.await;
		Ok(CreditSettlement {
			spent: due,
			balance,
		})
	}

	/// Restores the exact lots that paid a receipt. A repeated refund does not add credits.
	pub async fn refund(&self, key: &str) -> Result<(), BillingError> {
		if !valid_reference(key) {
			return Err(invalid("credit refund requires a key"));
		}
		let wallet: Option<u64> =
			sqlx::query_scalar("SELECT wallet_id FROM db3_credit_spends WHERE receipt=?")
				.bind(key)
				.fetch_optional(self.database.executor())
				.await?;
		let Some(wallet) = wallet else { return Ok(()) };
		// A refund's lot restoration must share its commit with the mark that prevents another refund.
		let mut tx = self.database.pool().begin().await?;
		sqlx::query_scalar::<_, u64>("SELECT id FROM db3_credit_wallets WHERE id=? FOR UPDATE")
			.bind(wallet)
			.fetch_one(&mut *tx)
			.await?;
		let now = (self.now)().timestamp_millis();
		top_up_allowance(&mut tx, wallet, now).await?;
		let Some(spend) = read_spend(&mut tx, key).await? else {
			tx.commit().await?;
			return Ok(());
		};
		if spend.refunded.is_some() {
			tx.commit().await?;
			return Ok(());
		}
		for allocation in spend.allocations {
			sqlx::query(
				"UPDATE db3_credit_grants SET remaining=LEAST(credits,remaining+?) WHERE id=? AND wallet_id=?",
			)
			.bind(allocation.credits)
			.bind(allocation.grant_id)
			.bind(wallet)
			.execute(&mut *tx)
			.await?;
		}
		sqlx::query("UPDATE db3_credit_spends SET refunded_ms=? WHERE id=?")
			.bind(now)
			.bind(spend.id)
			.execute(&mut *tx)
			.await?;
		tx.commit().await?;
		Ok(())
	}
}

/// Reads the stored receipt and its grant provenance before changing a wallet.
async fn read_spend(
	tx: &mut Transaction<'_, MySql>,
	key: &str,
) -> Result<Option<SavedSpend>, BillingError> {
	let row = sqlx::query("SELECT id,wallet_id,credits,owed,CAST(allocations AS CHAR CHARACTER SET utf8mb4) AS allocations,refunded_ms
		FROM db3_credit_spends WHERE receipt=?")
		.bind(key).fetch_optional(&mut **tx).await?;
	let Some(row) = row else { return Ok(None) };
	Ok(Some(SavedSpend {
		id: row.try_get("id")?,
		wallet: row.try_get("wallet_id")?,
		credits: row.try_get("credits")?,
		owed: row.try_get("owed")?,
		allocations: decode_allocations(row.try_get("allocations")?)?,
		refunded: row.try_get("refunded_ms")?,
	}))
}
