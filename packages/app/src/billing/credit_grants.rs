//! Grant receipts, debt repayment and allocation from expiring credit lots.

use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use sqlx::{MySql, Transaction};

use super::{invalid, usage::valid_reference, BillingError, CreditGrant, Credits, Wallet};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CreditAllocation {
	pub(super) grant_id: u64,
	pub(super) credits: u32,
}

impl Credits {
	/// Credits a wallet once and applies the grant to prior debt before making its remainder spendable.
	pub async fn grant(&self, wallet: &Wallet, grant: &CreditGrant) -> Result<(), BillingError> {
		if !valid_reference(&grant.key) || !valid_reference(&grant.source) || grant.credits == 0 {
			return Err(invalid(
				"credit grant requires a key, source and positive amount",
			));
		}
		let mut scope = self.require_wallet(wallet).await?;
		let found: Option<u64> =
			sqlx::query_scalar("SELECT wallet_id FROM db3_credit_grants WHERE receipt=?")
				.bind(&grant.key)
				.fetch_optional(&mut *scope.tx)
				.await?;
		if let Some(id) = found {
			if id != scope.id {
				return Err(BillingError::CreditKeyScope);
			}
			return Ok(());
		}
		insert_grant(&mut scope.tx, scope.id, grant).await?;
		scope.tx.commit().await?;
		Ok(())
	}
}

/// Stores the grant and pays prior debt in the wallet transaction of its caller.
pub(super) async fn insert_grant(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	grant: &CreditGrant,
) -> Result<u64, BillingError> {
	let inserted = sqlx::query(
		"INSERT INTO db3_credit_grants(wallet_id,receipt,credits,remaining,source_name,expires_ms)
		VALUES (?,?,?,?,?,?)",
	)
	.bind(wallet)
	.bind(&grant.key)
	.bind(grant.credits)
	.bind(grant.credits)
	.bind(&grant.source)
	.bind(grant.expires_at.map(|time| time.timestamp() * 1000))
	.execute(&mut **tx)
	.await?;
	let id = inserted.last_insert_id();
	repay_debt(tx, wallet, id, grant.credits).await?;
	Ok(id)
}
/// Restores the oldest outstanding spend first and records which grant paid it.
async fn repay_debt(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	grant: u64,
	amount: u32,
) -> Result<(), BillingError> {
	let mut owing = sqlx::query_as::<_, (u64, u32, String)>(
		"SELECT id,owed,CAST(allocations AS CHAR CHARACTER SET utf8mb4) FROM db3_credit_spends
			WHERE wallet_id=? AND owed>0 AND refunded_ms IS NULL ORDER BY created_ms,id",
	)
	.bind(wallet)
	.fetch(&mut **tx);
	let mut left = amount;
	let mut repayments = Vec::new();
	while left > 0 {
		let Some((id, owed, saved)) = owing.try_next().await? else {
			break;
		};
		let paid = left.min(owed);
		left -= paid;
		let mut allocations = decode_allocations(&saved)?;
		allocations.push(CreditAllocation {
			grant_id: grant,
			credits: paid,
		});
		repayments.push((id, owed - paid, encode_allocations(&allocations)?));
	}
	drop(owing);
	for (id, owed, allocations) in repayments {
		sqlx::query("UPDATE db3_credit_spends SET owed=?,allocations=? WHERE id=?")
			.bind(owed)
			.bind(allocations)
			.bind(id)
			.execute(&mut **tx)
			.await?;
	}
	if left != amount {
		sqlx::query("UPDATE db3_credit_grants SET remaining=? WHERE id=?")
			.bind(left)
			.bind(grant)
			.execute(&mut **tx)
			.await?;
	}
	Ok(())
}

/// Reads exactly the lot references stored by a debit or grant repayment.
pub(super) fn decode_allocations(data: &str) -> Result<Vec<CreditAllocation>, BillingError> {
	serde_json::from_str(data).map_err(|_| invalid("invalid stored credit allocations"))
}

/// Saves grant provenance through the existing JSON serializer.
pub(super) fn encode_allocations(items: &[CreditAllocation]) -> Result<String, BillingError> {
	serde_json::to_string(items).map_err(|_| invalid("could not store credit allocations"))
}

/// Debits the soonest-expiring grants and returns the uncovered amount as debt.
pub(super) async fn allocate_grants(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	now: i64,
	amount: u32,
) -> Result<(Vec<CreditAllocation>, u32), BillingError> {
	let mut available = sqlx::query_as::<_, (u64, u32)>(
		"SELECT id,remaining FROM db3_credit_grants
		WHERE wallet_id=? AND remaining>0 AND (expires_ms IS NULL OR expires_ms>?)
		ORDER BY expires_ms IS NULL, expires_ms,id",
	)
	.bind(wallet)
	.bind(now)
	.fetch(&mut **tx);
	let mut left = amount;
	let mut allocations = Vec::new();
	while left > 0 {
		let Some((id, remaining)) = available.try_next().await? else {
			break;
		};
		let take = left.min(remaining);
		allocations.push(CreditAllocation {
			grant_id: id,
			credits: take,
		});
		left -= take;
	}
	drop(available);
	for allocation in &allocations {
		sqlx::query("UPDATE db3_credit_grants SET remaining=remaining-? WHERE id=?")
			.bind(allocation.credits)
			.bind(allocation.grant_id)
			.execute(&mut **tx)
			.await?;
	}
	Ok((allocations, left))
}
