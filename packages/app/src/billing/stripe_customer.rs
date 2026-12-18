//! Creates Stripe customers and hosted sessions for authorized billing owners.

use chrono::SecondsFormat;

use super::{
	credit_checkout::valid_pack_purchase,
	hosted::valid_billing_url,
	invalid,
	plan_checkout::valid_plan_key,
	pricing::MAX_AMOUNT,
	stripe_api::{resource_id, StripeFailure},
	BillingCustomer, BillingError, CardSetup, CreditPackCheckout, HostedBillingProvider,
	HostedBillingResult, InvoiceRisk, PlanCheckout, StripeApi,
};

struct CheckoutDetails<'a> {
	customer: &'a str,
	currency: &'a str,
	amount: u64,
	description: &'a str,
	return_url: &'a str,
	key: &'a str,
	risk: &'a InvoiceRisk,
}

impl HostedBillingProvider for StripeApi {
	/// Opens payment-mode Checkout with a hosted invoice and promotion codes enabled.
	fn pack_checkout_url<'a>(&'a self, input: CreditPackCheckout<'a>) -> HostedBillingResult<'a> {
		Box::pin(async move {
			if !valid_pack_purchase(input.purchase) {
				return Err(invalid("invalid Stripe credit pack checkout"));
			}
			let credits = input.purchase.credits.to_string();
			let mut metadata = vec![
				("metadata[db3_bucket]", input.purchase.bucket.as_str()),
				("metadata[db3_credits]", credits.as_str()),
			];
			if let Some(wallet) = input.purchase.wallet.as_deref() {
				metadata.push(("metadata[db3_wallet]", wallet));
			}
			self.payment_checkout(
				CheckoutDetails {
					customer: input.customer_id,
					currency: input.currency,
					amount: input.amount,
					description: input.description,
					return_url: input.return_url,
					key: input.idempotency_key,
					risk: input.risk,
				},
				&metadata,
			)
			.await
		})
	}

	/// Charges the first month using the shared payment-mode Checkout form.
	fn plan_checkout_url<'a>(&'a self, input: PlanCheckout<'a>) -> HostedBillingResult<'a> {
		Box::pin(async move {
			if !valid_plan_key(input.plan) {
				return Err(invalid("invalid Stripe plan checkout"));
			}
			self.payment_checkout(
				CheckoutDetails {
					customer: input.customer_id,
					currency: input.currency,
					amount: input.amount,
					description: input.description,
					return_url: input.return_url,
					key: input.idempotency_key,
					risk: input.risk,
				},
				&[("metadata[db3_plan]", input.plan)],
			)
			.await
		})
	}

	/// Creates or recovers the Stripe customer for one db3 billing account.
	fn create_customer<'a>(&'a self, input: BillingCustomer<'a>) -> HostedBillingResult<'a> {
		Box::pin(async move {
			let result = self
				.post(
					&["customers"],
					&[
						("name", input.name),
						("email", input.email),
						("metadata[db3_account_id]", input.account_id),
					],
					Some(input.idempotency_key),
				)
				.await?;
			let customer = result["id"]
				.as_str()
				.and_then(|id| resource_id(id).ok())
				.ok_or(StripeFailure::Unavailable)?;
			Ok(customer.into())
		})
	}

	/// Opens Stripe Checkout in setup mode for the linked customer.
	fn card_setup_url<'a>(&'a self, input: CardSetup<'a>) -> HostedBillingResult<'a> {
		Box::pin(async move {
			self.hosted_url(
				&["checkout", "sessions"],
				input.customer_id,
				input.return_url,
				&[
					("mode", "setup"),
					("customer", input.customer_id),
					("payment_method_types[0]", "card"),
					("success_url", input.return_url),
					("cancel_url", input.return_url),
				],
				Some(input.idempotency_key),
			)
			.await
		})
	}

	/// Opens Stripe's hosted billing settings for the linked customer.
	fn portal_url<'a>(&'a self, customer: &'a str, return_url: &'a str) -> HostedBillingResult<'a> {
		Box::pin(async move {
			self.hosted_url(
				&["billing_portal", "sessions"],
				customer,
				return_url,
				&[("customer", customer), ("return_url", return_url)],
				None,
			)
			.await
		})
	}
}

impl StripeApi {
	/// Builds the common request for packs and first-month plan purchases.
	async fn payment_checkout(
		&self,
		input: CheckoutDetails<'_>,
		metadata: &[(&str, &str)],
	) -> Result<String, BillingError> {
		if input.amount > MAX_AMOUNT {
			return Err(invalid("invalid Stripe checkout amount"));
		}
		let amount = input.amount.to_string();
		let created = input
			.risk
			.account_created_at
			.to_rfc3339_opts(SecondsFormat::Millis, true);
		let mut form = vec![
			("mode", "payment"),
			("customer", input.customer),
			("payment_method_types[0]", "card"),
			("line_items[0][quantity]", "1"),
			("line_items[0][price_data][currency]", input.currency),
			("line_items[0][price_data][unit_amount]", &amount),
			(
				"line_items[0][price_data][product_data][name]",
				input.description,
			),
			("allow_promotion_codes", "true"),
			("payment_intent_data[setup_future_usage]", "off_session"),
			("invoice_creation[enabled]", "true"),
			(
				"invoice_creation[invoice_data][description]",
				input.description,
			),
			(
				"invoice_creation[invoice_data][metadata][db3_account_id]",
				&input.risk.account_id,
			),
			(
				"invoice_creation[invoice_data][metadata][db3_account_created_at]",
				&created,
			),
			("success_url", input.return_url),
			("cancel_url", input.return_url),
		];
		form.extend_from_slice(metadata);
		self.hosted_url(
			&["checkout", "sessions"],
			input.customer,
			input.return_url,
			&form,
			Some(input.key),
		)
		.await
	}
}

impl StripeApi {
	/// Sends a session request using a trusted return URL and accepts Stripe's HTTPS link.
	async fn hosted_url(
		&self,
		path: &[&str],
		customer: &str,
		return_url: &str,
		form: &[(&str, &str)],
		key: Option<&str>,
	) -> Result<String, BillingError> {
		if resource_id(customer).is_err() || !valid_billing_url(return_url) {
			return Err(invalid("invalid Stripe customer or billing return URL"));
		}
		let session = self.post(path, form, key).await?;
		let url = session["url"]
			.as_str()
			.filter(|url| valid_billing_url(url) && url.starts_with("https:"))
			.ok_or(StripeFailure::Unavailable)?;
		Ok(url.into())
	}
}
