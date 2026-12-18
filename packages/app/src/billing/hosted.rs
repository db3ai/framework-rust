//! Owns the billed customer's provider link and hosted billing page requests.

use std::{future::Future, pin::Pin};

use chrono::{DateTime, Utc};
use sqlx::Row;

use super::{
	invalid,
	invoicing::billing_text,
	usage::{date_from_storage, valid_reference},
	BillingError, CreditPackCheckout, InvoiceRisk, Invoicing,
};

/// Input to the payment provider for a new customer record.
pub struct BillingCustomer<'a> {
	pub account_id: &'a str,
	pub name: &'a str,
	pub email: &'a str,
	pub idempotency_key: &'a str,
}

/// Input to the payment provider for a hosted card setup session.
pub struct CardSetup<'a> {
	pub customer_id: &'a str,
	pub return_url: &'a str,
	pub idempotency_key: &'a str,
}

/// The owner, customer details and return location selected by the application.
pub struct CardSetupOptions<'a> {
	pub owner_id: &'a str,
	pub name: &'a str,
	pub email: &'a str,
	pub return_url: &'a str,
}

/// An asynchronous payment provider result containing a customer reference or hosted URL.
pub type HostedBillingResult<'a> =
	Pin<Box<dyn Future<Output = Result<String, BillingError>> + Send + 'a>>;

/// Extends an invoice provider with customer creation and hosted billing pages.
pub trait HostedBillingProvider: Send + Sync {
	/// Creates or retrieves the customer for the account's stable idempotency key.
	fn create_customer<'a>(&'a self, input: BillingCustomer<'a>) -> HostedBillingResult<'a>;
	/// Opens a hosted session for saving the customer's default card.
	fn card_setup_url<'a>(&'a self, input: CardSetup<'a>) -> HostedBillingResult<'a>;
	/// Opens hosted billing settings for an established customer.
	fn portal_url<'a>(
		&'a self,
		customer_id: &'a str,
		return_url: &'a str,
	) -> HostedBillingResult<'a>;
	/// Opens one hosted prepaid credit pack purchase when supported by the adapter.
	fn pack_checkout_url<'a>(&'a self, _input: CreditPackCheckout<'a>) -> HostedBillingResult<'a> {
		Box::pin(async { Err(invalid("credit pack checkout is not configured")) })
	}
	/// Opens first-month Checkout when the adapter supports billing plans.
	fn plan_checkout_url<'a>(&'a self, _input: super::PlanCheckout<'a>) -> HostedBillingResult<'a> {
		Box::pin(async { Err(invalid("plan checkout is not configured")) })
	}
}

impl Invoicing<'_> {
	/// Binds one customer and opens card setup for the authorized owner.
	pub async fn card_setup_url(
		&self,
		input: CardSetupOptions<'_>,
		at: DateTime<Utc>,
	) -> Result<String, BillingError> {
		let provider = self.hosted_provider()?;
		if !valid_billing_url(input.return_url) {
			return Err(invalid("provide an HTTP or HTTPS billing return URL"));
		}
		let (customer_id, risk) = self.ensure_customer(provider, &input, at).await?;
		let key = format!("card-setup:{}:{}", risk.account_id, ulid::Ulid::new());
		provider
			.card_setup_url(CardSetup {
				customer_id: &customer_id,
				return_url: input.return_url,
				idempotency_key: &key,
			})
			.await
	}

	/// Opens Stripe's customer settings for an authorized owner after a customer has been linked.
	pub async fn portal_url(&self, owner: &str, return_url: &str) -> Result<String, BillingError> {
		let provider = self.hosted_provider()?;
		if !valid_reference(owner) || !valid_billing_url(return_url) {
			return Err(invalid("provide a billed owner and a billing return URL"));
		}
		let customer: Option<Vec<u8>> = sqlx::query_scalar("SELECT customer_id FROM db3_billing_invoice_accounts WHERE owner_id=? AND customer_id IS NOT NULL")
			.bind(owner).fetch_optional(self.usage.database.executor()).await?;
		let customer =
			billing_text(customer.ok_or_else(|| invalid("billing customer is not set up"))?)?;
		provider.portal_url(&customer, return_url).await
	}

	/// Finds the active payment adapter's hosted operations.
	pub(super) fn hosted_provider(&self) -> Result<&dyn HostedBillingProvider, BillingError> {
		self.provider
			.and_then(|provider| provider.hosted_billing())
			.ok_or_else(|| invalid("hosted billing provider is not configured"))
	}

	/// Uses the first verified customer reference and releases SQL before any provider call.
	pub(super) async fn ensure_customer(
		&self,
		provider: &dyn HostedBillingProvider,
		input: &CardSetupOptions<'_>,
		at: DateTime<Utc>,
	) -> Result<(String, InvoiceRisk), BillingError> {
		self.ensure_account(input.owner_id, at).await?;
		let pool = self.usage.database.pool();
		let row = sqlx::query(
			"SELECT id,customer_id,created_ms FROM db3_billing_invoice_accounts WHERE owner_id=?",
		)
		.bind(input.owner_id)
		.fetch_one(pool)
		.await?;
		let risk = InvoiceRisk {
			account_id: billing_text(row.try_get("id")?)?,
			account_created_at: date_from_storage(row.try_get("created_ms")?)?,
		};
		if let Some(customer) = row.try_get::<Option<Vec<u8>>, _>("customer_id")? {
			return Ok((billing_text(customer)?, risk));
		}
		let key = format!("customer:{}", risk.account_id);
		let customer = provider
			.create_customer(BillingCustomer {
				account_id: &risk.account_id,
				name: input.name,
				email: input.email,
				idempotency_key: &key,
			})
			.await?;
		if !valid_reference(&customer) {
			return Err(invalid("invalid provider customer reference"));
		}
		sqlx::query("UPDATE db3_billing_invoice_accounts SET customer_id=? WHERE id=? AND customer_id IS NULL")
			.bind(customer).bind(&risk.account_id).execute(pool).await?;
		let saved =
			sqlx::query_scalar("SELECT customer_id FROM db3_billing_invoice_accounts WHERE id=?")
				.bind(&risk.account_id)
				.fetch_one(pool)
				.await?;
		Ok((billing_text(saved)?, risk))
	}
}

/// Accepts a server-selected web URL without embedded credentials.
pub(super) fn valid_billing_url(raw: &str) -> bool {
	raw.len() <= 2048
		&& url::Url::parse(raw).is_ok_and(|url| {
			matches!(url.scheme(), "https" | "http")
				&& url.host().is_some()
				&& url.username().is_empty()
				&& url.password().is_none()
		})
}
