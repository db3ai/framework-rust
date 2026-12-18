//! Opens hosted first-month payment for an authorized billing plan.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{
	hosted::valid_billing_url, invalid, pricing::valid_credit_key, AccountStatus, BillingError,
	CardSetupOptions, CreditPackPurchase, InvoiceRisk, Invoicing,
};

/// Provider request for a plan's prepaid first month.
pub struct PlanCheckout<'a> {
	pub customer_id: &'a str,
	pub currency: &'a str,
	pub amount: u64,
	pub description: &'a str,
	pub return_url: &'a str,
	pub idempotency_key: &'a str,
	pub plan: &'a str,
	pub risk: &'a InvoiceRisk,
}

/// An authorized owner and the configured plan selected for upfront payment.
pub struct PlanCheckoutOptions<'a> {
	pub customer: CardSetupOptions<'a>,
	pub plan: &'a str,
}

/// The pack or plan identified by a verified Checkout Session.
#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum CheckoutPurchase {
	Plan { plan: String },
	Pack(CreditPackPurchase),
}

impl Invoicing<'_> {
	/// Opens first-month payment and keeps the provider's customer binding stable.
	pub async fn plan_checkout_url(
		&self,
		input: PlanCheckoutOptions<'_>,
		at: DateTime<Utc>,
	) -> Result<String, BillingError> {
		let plan = self.usage.pricing.plans.get(input.plan).ok_or_else(|| {
			invalid(format!(
				"billing plan {:?} is not in db3/billing.json plans",
				input.plan
			))
		})?;
		if !plan.upfront {
			return Err(invalid(format!(
				"billing plan {:?} is not paid up front",
				input.plan
			)));
		}
		if !valid_billing_url(input.customer.return_url) {
			return Err(invalid("provide an HTTP or HTTPS billing return URL"));
		}
		let provider = self.hosted_provider()?;
		let (customer, risk) = self.ensure_customer(provider, &input.customer, at).await?;
		if self.standing(input.customer.owner_id, at).await?.status == AccountStatus::Suspended {
			return Err(invalid("billing is suspended for this owner"));
		}
		let description = format!("{}: first month", plan.label);
		let key = format!("plan-checkout:{}:{}", risk.account_id, ulid::Ulid::new());
		provider
			.plan_checkout_url(PlanCheckout {
				customer_id: &customer,
				currency: &self.usage.pricing.currency,
				amount: self.usage.pricing.price(&plan.price)?.amount,
				description: &description,
				return_url: input.customer.return_url,
				idempotency_key: &key,
				plan: input.plan,
				risk: &risk,
			})
			.await
	}
}

/// Bounds the shared plan key to the catalogue's alphabet and stored length.
pub(super) fn valid_plan_key(key: &str) -> bool {
	key.len() <= 120 && valid_credit_key(key)
}
