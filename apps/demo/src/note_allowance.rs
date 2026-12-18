//! Account-level AI admission and explicit Notes summary pricing.

use std::sync::Arc;

use db3_app::ai::{
	AiError, AiFuture, Allowance, CallContext, ErrorKind, ProviderRequest, ALLOWANCE_EXCEEDED_CODE,
};
use db3_app::billing::{BillingError, CreditSpend, Credits, Pricing, StripeApi, Wallet};
use db3_app::db::Database;

use super::DemoResult;

/// Reports whether this Notes host opted into the shared account wallet policy.
pub(super) fn enabled() -> bool {
	std::env::var("DB3_NOTES_AI_ACCOUNT_ALLOWANCE").as_deref() == Ok("1")
}

/// Opens one wallet service for the account allowance and ordinary note credits.
pub(super) fn wallet_credits(database: &Database) -> DemoResult<Option<Arc<Credits>>> {
	if !enabled() && std::env::var("DB3_NOTES_AI_CREDITS").as_deref() != Ok("1") {
		return Ok(None);
	}
	let pricing = Pricing::parse(&std::fs::read("db3/billing.json")?)?;
	Ok(Some(Arc::new(configured_credit_payments(Credits::new(
		database.clone(),
		pricing,
	))?)))
}

/// Gives web, workers and the console the same explicitly selected billing adapter.
pub fn configured_credit_payments(credits: Credits) -> DemoResult<Credits> {
	Ok(if let Some(provider) = notes_stripe_api()? {
		credits.with_pack_payments(Arc::new(provider))
	} else {
		credits.with_billing_accounts()
	})
}

/// Uses the explicit Stripe adapter selection shared by Notes billing roles.
pub fn notes_stripe_api() -> DemoResult<Option<StripeApi>> {
	if std::env::var("DB3_NOTES_INVOICE_PROVIDER").as_deref() != Ok("stripe") {
		return Ok(None);
	}
	let key = std::env::var("DB3_NOTES_STRIPE_API_KEY").unwrap_or_default();
	let origin = std::env::var("DB3_NOTES_STRIPE_API_ORIGIN")
		.ok()
		.filter(|origin| !origin.is_empty());
	Ok(Some(StripeApi::new(&key, origin.as_deref())?))
}

/// Uses the owner's wallet shared by all of their Notes operations.
pub(super) struct NoteAccountAllowance(pub(super) Arc<Credits>);

impl Allowance for NoteAccountAllowance {
	/// Checks eligibility for unpriced work, or applies one debit for the saved logical request.
	fn check<'a>(
		&'a self,
		_provider: &'a str,
		_request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, ()> {
		Box::pin(async move {
			let Some(owner) = context.user.as_ref() else {
				return if context.usage.is_none() {
					Ok(())
				} else {
					Err(AiError::new(
						ErrorKind::Request,
						"An account is required for priced Notes AI work.",
					))
				};
			};
			let wallet = Wallet {
				owner_id: owner.clone(),
				wallet: "notes-ai".into(),
				bucket: context
					.usage
					.as_ref()
					.map_or("ai", |charge| charge.bucket.as_str())
					.into(),
			};
			let Some(charge) = context.usage.as_ref() else {
				return if self.0.can_start(&wallet).await.map_err(billing_failure)? {
					Ok(())
				} else {
					Err(exhausted())
				};
			};
			let key = charge
				.idempotency_key
				.as_deref()
				.map(str::trim)
				.filter(|key| !key.is_empty())
				.map(str::to_owned)
				.or_else(|| {
					context
						.root_request_id
						.as_ref()
						.map(|id| format!("ai-request:{id}"))
				})
				.ok_or_else(|| {
					AiError::new(
						ErrorKind::Request,
						"Priced Notes AI work requires a saved request or an explicit key.",
					)
				})?;
			self.0
				.spend_for_admission(
					&wallet,
					&CreditSpend {
						key,
						source: "notes-ai".into(),
						credits: charge.credits,
						overdraw: false,
					},
				)
				.await
				.map(|_| ())
				.map_err(billing_failure)
		})
	}
}

/// Preserves the stable allowance error for the guarded request, even in a separate worker.
fn exhausted() -> AiError {
	let mut failure = AiError::new(
		ErrorKind::Request,
		"AI allowance has been reached for this period.",
	);
	failure.code = Some(ALLOWANCE_EXCEEDED_CODE.into());
	failure
}

/// Keeps database errors private and distinguishes transient failure from a known refusal.
fn billing_failure(error: BillingError) -> AiError {
	match error {
		BillingError::CreditsExhausted | BillingError::CreditTopUpStarted => exhausted(),
		_ => AiError::new(
			ErrorKind::Persistence,
			"The AI allowance could not be checked.",
		),
	}
}
