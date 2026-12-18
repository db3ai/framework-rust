//! Wallet refill selections and post-commit automatic collection.

use std::sync::Arc;

use serde::Serialize;
use sqlx::Row;

use super::{
	credit_checkout::valid_pack_wallet, invalid, invoicing::billing_text, usage::valid_reference,
	BillingError, Credits, Invoicing, Usage, Wallet,
};

/// A configured automatic purchase for one owner wallet and bucket.
#[derive(Serialize)]
pub struct CreditAutoTopUp {
	pub wallet: Option<String>,
	pub bucket: String,
	pub pack: String,
}

impl Credits {
	/// Selects a configured refill pack, or disables automatic purchase for the authorized wallet.
	pub async fn set_auto_top_up(
		&self,
		wallet: &Wallet,
		pack: Option<&str>,
	) -> Result<(), BillingError> {
		if !wallet.wallet.is_empty() && !valid_pack_wallet(&wallet.wallet) {
			return Err(invalid("provide a valid credit wallet"));
		}
		if let Some(pack) = pack {
			if !self
				.pricing
				.credit_buckets
				.get(&wallet.bucket)
				.is_some_and(|bucket| bucket.packs.contains_key(pack))
			{
				return Err(invalid(format!(
					"credit pack {pack:?} is not in db3/billing.json credits.{}",
					wallet.bucket
				)));
			}
		}
		if let Some(mut scope) = self.open_wallet(wallet, pack.is_some()).await? {
			sqlx::query("UPDATE db3_credit_wallets SET auto_top_up_pack=? WHERE id=?")
				.bind(pack)
				.bind(scope.id)
				.execute(&mut *scope.tx)
				.await?;
			scope.tx.commit().await?;
		}
		Ok(())
	}

	/// Lists the enabled refill selections of an authorized owner.
	pub async fn auto_top_ups(&self, owner: &str) -> Result<Vec<CreditAutoTopUp>, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("credits require a valid owner"));
		}
		let rows = sqlx::query(
			"SELECT NULLIF(wallet,'') AS wallet,bucket,auto_top_up_pack FROM db3_credit_wallets
			WHERE owner_id=? AND auto_top_up_pack IS NOT NULL ORDER BY id",
		)
		.bind(owner)
		.fetch_all(self.database.executor())
		.await?;
		rows.into_iter()
			.map(|row| {
				Ok(CreditAutoTopUp {
					wallet: row
						.try_get::<Option<Vec<u8>>, _>("wallet")?
						.map(billing_text)
						.transpose()?,
					bucket: billing_text(row.try_get("bucket")?)?,
					pack: billing_text(row.try_get("auto_top_up_pack")?)?,
				})
			})
			.collect()
	}

	/// Reconciles a low balance after the wallet transaction commits and preserves its result on provider failure.
	pub(super) async fn top_up_if_low(
		&self,
		wallet: &Wallet,
		trigger: &str,
		available: i64,
	) -> bool {
		if !self.billing_accounts
			|| available >= self.pricing.credit_buckets[&wallet.bucket].top_up_below
		{
			return false;
		}
		let usage = Usage {
			database: self.database.clone(),
			pricing: Arc::clone(&self.pricing),
		};
		let service = Invoicing::new(&usage, self.pack_provider.as_deref());
		service
			.automatic_pack(wallet, trigger, (self.now)())
			.await
			.unwrap_or(false)
	}
}
