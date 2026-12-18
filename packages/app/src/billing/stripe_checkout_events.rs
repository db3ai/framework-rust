//! Resolves a paid credit pack through Stripe's expanded Checkout snapshot.

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
	credit_checkout::valid_pack_purchase,
	pricing::MAX_AMOUNT,
	stripe_api::resource_id,
	stripe_event_lookups::{read_stripe_card, reference, snapshot_id},
	CreditPackPurchase, StripeApi, WebhookError, WebhookEvent, WebhookKind,
};

/// Resolves the paid or no-cost checkout and attaches only the fields needed for wallet fulfillment.
pub(super) async fn checkout_payment_event(
	api: &StripeApi,
	mut event: WebhookEvent,
	snapshot: &Value,
) -> Result<WebhookEvent, WebhookError> {
	let checkout = resource_id(snapshot_id(&snapshot["id"])?)?;
	let session = api
		.get(
			&["checkout", "sessions", checkout],
			&[
				("expand[0]", "payment_intent"),
				("expand[1]", "discounts.coupon"),
				("expand[2]", "discounts.promotion_code"),
			],
		)
		.await?;
	let customer = reference(&session["customer"]);
	if session["id"].as_str() != Some(checkout)
		|| session["mode"].as_str() != Some("payment")
		|| reference(&snapshot["customer"]).is_some_and(|signed| customer != Some(signed))
	{
		return Err(WebhookError::ProviderUnavailable);
	}
	let payment_status = session["payment_status"].as_str();
	if session["status"].as_str() != Some("complete")
		|| !matches!(payment_status, Some("paid" | "no_payment_required"))
	{
		return Ok(event);
	}
	let amount = session["amount_total"]
		.as_u64()
		.filter(|amount| {
			*amount <= MAX_AMOUNT && (payment_status != Some("no_payment_required") || *amount == 0)
		})
		.ok_or(WebhookError::ProviderUnavailable)?;
	let customer = customer
		.and_then(|customer| resource_id(customer).ok())
		.ok_or(WebhookError::ProviderUnavailable)?;
	let provider_id = match reference(&session["invoice"]) {
		Some(invoice) => invoice.into(),
		None if amount == 0 => format!("checkout:{checkout}"),
		None => return Err(WebhookError::ProviderUnavailable),
	};
	let metadata = &session["metadata"];
	let expected_plan = snapshot["metadata"]["db3_plan"]
		.as_str()
		.unwrap_or_default();
	let plan = metadata["db3_plan"].as_str().unwrap_or_default();
	if plan != expected_plan {
		return Err(WebhookError::Payload);
	}
	let purchase = if plan.is_empty() {
		let pack = CreditPackPurchase {
			credits: metadata["db3_credits"]
				.as_str()
				.and_then(|value| value.trim().parse().ok())
				.ok_or(WebhookError::Payload)?,
			bucket: metadata["db3_bucket"].as_str().unwrap_or_default().into(),
			wallet: metadata["db3_wallet"]
				.as_str()
				.filter(|value| !value.is_empty())
				.map(str::to_owned),
		};
		if !valid_pack_purchase(&pack) {
			return Err(WebhookError::Payload);
		}
		super::CheckoutPurchase::Pack(pack)
	} else {
		if !super::plan_checkout::valid_plan_key(plan)
			|| metadata["db3_credits"]
				.as_str()
				.is_some_and(|value| !value.is_empty())
		{
			return Err(WebhookError::Payload);
		}
		super::CheckoutPurchase::Plan { plan: plan.into() }
	};
	let mut bonus = 0u32;
	if let Some(discounts) = session["discounts"].as_array() {
		for discount in discounts {
			let direct = &discount["coupon"];
			let coupon = if direct.is_null() {
				&discount["promotion_code"]["promotion"]["coupon"]
			} else {
				direct
			};
			bonus = bonus
				.checked_add(coupon_credits(api, coupon).await?)
				.ok_or(WebhookError::Payload)?;
		}
	}
	if let Some(method) = reference(&session["payment_intent"]["payment_method"]) {
		event.card = Some(read_stripe_card(api, method).await?);
		let key = format!(
			"db3:checkout:{}",
			hex::encode(Sha256::digest(checkout.as_bytes()))
		);
		api.post(
			&["customers", customer],
			&[("invoice_settings[default_payment_method]", method)],
			Some(&key),
		)
		.await?;
	}
	event.kind = WebhookKind::PackPaid;
	event.customer_id = customer.into();
	event.provider_id = Some(provider_id);
	event.provider_type = None;
	event.checkout_id = Some(checkout.into());
	event.amount = Some(amount);
	event.purchase = Some(purchase);
	event.bonus_credits = Some(bonus);
	Ok(event)
}

/// Reads one promotion bonus, retrieving the coupon when Stripe only returned an ID.
async fn coupon_credits(api: &StripeApi, value: &Value) -> Result<u32, WebhookError> {
	let fetched;
	let coupon = if let Some(id) = value.as_str() {
		fetched = api.get(&["coupons", resource_id(id)?], &[]).await?;
		&fetched
	} else {
		value
	};
	Ok(coupon["metadata"]["db3_credits"]
		.as_str()
		.and_then(|value| value.trim().parse().ok())
		.unwrap_or(0))
}
