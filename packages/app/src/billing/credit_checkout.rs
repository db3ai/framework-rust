//! Opens a hosted checkout for a configured prepaid credit pack.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{
	hosted::valid_billing_url, invalid, pricing::valid_credit_key, usage::valid_reference,
	AccountStatus, BillingError, CardSetupOptions, InvoiceRisk, Invoicing,
};

/// The wallet and credit quantity frozen when a pack is offered.
#[derive(Deserialize, Serialize)]
pub struct CreditPackPurchase {
	pub bucket: String,
	pub wallet: Option<String>,
	pub credits: u32,
}

/// Provider input for hosted checkout of one credit pack.
pub struct CreditPackCheckout<'a> {
	pub customer_id: &'a str,
	pub currency: &'a str,
	pub amount: u64,
	pub description: &'a str,
	pub purchase: &'a CreditPackPurchase,
	pub return_url: &'a str,
	pub idempotency_key: &'a str,
	pub risk: &'a InvoiceRisk,
}

/// The authorized owner, configured pack and destination wallet for Checkout.
pub struct PackCheckoutOptions<'a> {
	pub customer: CardSetupOptions<'a>,
	pub bucket: &'a str,
	pub pack: &'a str,
	pub wallet: Option<&'a str>,
}

impl Invoicing<'_> {
	/// Opens hosted Checkout using a configured pack and the owner's stable provider customer.
	pub async fn pack_checkout_url(
		&self,
		input: PackCheckoutOptions<'_>,
		at: DateTime<Utc>,
	) -> Result<String, BillingError> {
		let (bucket, pack) = self
			.usage
			.pricing
			.credit_buckets
			.get(input.bucket)
			.and_then(|bucket| bucket.packs.get(input.pack).map(|pack| (bucket, pack)))
			.ok_or_else(|| {
				invalid(format!(
					"credit pack {:?} is not in db3/billing.json credits.{}",
					input.pack, input.bucket
				))
			})?;
		let provider = self.hosted_provider()?;
		if !valid_billing_url(input.customer.return_url)
			|| input
				.wallet
				.is_some_and(|wallet| !valid_pack_wallet(wallet))
		{
			return Err(invalid(
				"provide a valid credit wallet and billing return URL",
			));
		}
		let (customer_id, risk) = self.ensure_customer(provider, &input.customer, at).await?;
		if self.standing(input.customer.owner_id, at).await?.status == AccountStatus::Suspended {
			return Err(invalid("billing is suspended for this owner"));
		}
		let purchase = CreditPackPurchase {
			bucket: input.bucket.into(),
			wallet: input.wallet.map(str::to_owned),
			credits: pack.credits,
		};
		let description = format!("{}: {}", bucket.label, pack.credits);
		let key = format!("pack-checkout:{}:{}", risk.account_id, ulid::Ulid::new());
		provider
			.pack_checkout_url(CreditPackCheckout {
				customer_id: &customer_id,
				currency: &self.usage.pricing.currency,
				amount: pack.amount,
				description: &description,
				purchase: &purchase,
				return_url: input.customer.return_url,
				idempotency_key: &key,
				risk: &risk,
			})
			.await
	}
}

/// Checks verified identifiers and the quantity without requiring a previously offered pack to remain in the catalogue.
pub(super) fn valid_pack_purchase(purchase: &CreditPackPurchase) -> bool {
	purchase.credits > 0
		&& purchase.bucket.len() <= 120
		&& valid_credit_key(&purchase.bucket)
		&& purchase.wallet.as_deref().is_none_or(valid_pack_wallet)
}

/// Bounds a wallet name to the shared purchase record's storage range.
pub(super) fn valid_pack_wallet(wallet: &str) -> bool {
	valid_reference(wallet) && wallet.encode_utf16().count() <= 191
}
