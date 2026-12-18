//! Provider-independent usage, credits and metered invoice collection.

mod account_standing;
mod credit_allowance;
mod credit_checkout;
mod credit_grants;
mod credit_purchases;
mod credit_spends;
mod credit_top_up;
mod credits;
mod hosted;
mod invoice;
mod invoice_adjustment;
mod invoice_schema;
mod invoicing;
mod paid_plan;
mod plan_checkout;
mod plan_pricing;
mod plans;
mod pricing;
mod saved_card_packs;
mod stripe_api;
mod stripe_checkout_events;
mod stripe_customer;
mod stripe_event_lookups;
mod stripe_invoice_webhook;
mod stripe_invoices;
mod usage;
mod webhook;

pub use account_standing::{AccountStanding, AccountStatus, CardSummary, SpendCheck, SpendDenial};
pub use credit_allowance::{CreditAllowance, CreditMonth};
pub use credit_checkout::{CreditPackCheckout, CreditPackPurchase, PackCheckoutOptions};
pub use credit_purchases::CreditPurchase;
pub use credit_top_up::CreditAutoTopUp;
pub use credits::{
	CreditBalance, CreditGrant, CreditHold, CreditSettlement, CreditSpend, Credits, Wallet,
};
pub use hosted::{
	BillingCustomer, CardSetup, CardSetupOptions, HostedBillingProvider, HostedBillingResult,
};
pub use invoice::{InvoiceLine, InvoicePreview, Period, Span, Use};
pub use invoice_adjustment::InvoiceAdjustment;
pub use invoicing::{
	Invoice, InvoiceCharge, InvoiceDraftBinding, InvoicePayment, InvoiceProvider, InvoiceRisk,
	InvoiceStatus, InvoiceTally, Invoicing,
};
pub use paid_plan::PlanStarted;
pub use plan_checkout::{CheckoutPurchase, PlanCheckout, PlanCheckoutOptions};
pub use plans::PlanSelection;
pub use pricing::Pricing;
pub use saved_card_packs::{PackPayment, PackPurchaseOptions};
pub use stripe_api::StripeApi;
pub use stripe_invoice_webhook::StripeInvoiceWebhook;
pub use usage::Usage;
pub use webhook::{
	AuthenticatedWebhook, VerifiedCard, WebhookError, WebhookEvent, WebhookKind, WebhookVerifier,
};

/// A billing input or persistence error from the metering service.
#[derive(Debug)]
pub enum BillingError {
	Invalid(String),
	Database(sqlx::Error),
	CreditsExhausted,
	/// The refused operation started or found an automatic refill.
	CreditTopUpStarted,
	CreditKeyScope,
}

impl BillingError {
	/// Reports an insufficient balance with the outcome of any automatic refill attempt.
	pub(super) fn credit_exhaustion(top_up_started: bool) -> Self {
		if top_up_started {
			Self::CreditTopUpStarted
		} else {
			Self::CreditsExhausted
		}
	}
}

impl std::fmt::Display for BillingError {
	/// Reports the invalid input or the failing database operation.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid(message) => formatter.write_str(message),
			Self::CreditsExhausted => formatter.write_str("not enough credits are available"),
			Self::CreditTopUpStarted => formatter
				.write_str("not enough credits are available. An automatic top-up has started"),
			Self::CreditKeyScope => formatter.write_str("credit key belongs to another wallet"),
			Self::Database(error) => {
				write!(formatter, "billing database operation failed: {error}")
			}
		}
	}
}

impl std::error::Error for BillingError {
	/// Returns the database error when the failure came from the storage adapter.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Database(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for BillingError {
	/// Preserves the SQL operation's cause for the caller.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

/// Builds an input error without discarding the domain validation message.
fn invalid(message: impl Into<String>) -> BillingError {
	BillingError::Invalid(message.into())
}
