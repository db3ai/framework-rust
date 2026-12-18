//! Resolves verified Stripe events that require access to provider objects.

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
	stripe_api::resource_id, usage::valid_reference, CardSummary, StripeApi, VerifiedCard,
	WebhookError, WebhookEvent, WebhookKind,
};

/// Resolves the default card from a setup session or a change to the customer's invoice settings.
pub(super) async fn card_event(
	api: &StripeApi,
	mut event: WebhookEvent,
	data: &Value,
) -> Result<WebhookEvent, WebhookError> {
	let object = &data["object"];
	if event.provider_type.as_deref() == Some("checkout.session.completed") {
		if object["mode"].as_str() == Some("payment")
			&& ["db3_credits", "db3_plan"].iter().any(|key| {
				object["metadata"][*key]
					.as_str()
					.is_some_and(|value| !value.is_empty())
			}) {
			return super::stripe_checkout_events::checkout_payment_event(api, event, object).await;
		}
		return setup_event(api, event, object).await;
	}
	if data["previous_attributes"]["invoice_settings"].is_null() {
		return Ok(event);
	}
	let customer = snapshot_id(&object["id"])?;
	match reference(&object["invoice_settings"]["default_payment_method"]) {
		Some(method) => saved_card(api, event, customer, method).await,
		None => {
			event.kind = WebhookKind::CardRemoved;
			event.customer_id = customer.into();
			event.provider_type = None;
			Ok(event)
		}
	}
}

/// Resolves the setup intent and makes its card the default once per intent.
async fn setup_event(
	api: &StripeApi,
	event: WebhookEvent,
	session: &Value,
) -> Result<WebhookEvent, WebhookError> {
	let (Some("setup"), Some(customer), Some(intent)) = (
		session["mode"].as_str(),
		reference(&session["customer"]),
		reference(&session["setup_intent"]),
	) else {
		return Ok(event);
	};
	let customer = resource_id(customer)?;
	let intent = resource_id(intent)?;
	let setup = api.get(&["setup_intents", intent], &[]).await?;
	let Some(method) = reference(&setup["payment_method"]) else {
		return Ok(event);
	};
	let saved = saved_card(api, event, customer, method).await?;
	let key = format!(
		"db3:setup:{}",
		hex::encode(Sha256::digest(intent.as_bytes()))
	);
	api.post(
		&["customers", customer],
		&[("invoice_settings[default_payment_method]", method)],
		Some(&key),
	)
	.await?;
	Ok(saved)
}

/// Maps a default-card change with the resolved display fields and provider identity.
async fn saved_card(
	api: &StripeApi,
	mut event: WebhookEvent,
	customer: &str,
	method: &str,
) -> Result<WebhookEvent, WebhookError> {
	event.card = Some(read_stripe_card(api, method).await?);
	event.kind = WebhookKind::CardSaved;
	event.customer_id = customer.into();
	event.provider_type = None;
	Ok(event)
}

/// Retrieves only the display card and private provider identity needed for a billing record.
pub(super) async fn read_stripe_card(
	api: &StripeApi,
	method: &str,
) -> Result<VerifiedCard, WebhookError> {
	#[derive(Deserialize)]
	struct Method {
		id: String,
		card: Card,
	}
	#[derive(Deserialize)]
	struct Card {
		brand: String,
		last4: String,
		exp_month: u32,
		exp_year: u32,
		fingerprint: Option<String>,
		country: Option<String>,
	}
	let method = resource_id(method)?;
	let value = api.get(&["payment_methods", method], &[]).await?;
	let stored: Method =
		serde_json::from_value(value).map_err(|_| WebhookError::ProviderUnavailable)?;
	if stored.id != method {
		return Err(WebhookError::ProviderUnavailable);
	}
	let card = stored.card;
	Ok(VerifiedCard {
		summary: CardSummary {
			brand: card.brand,
			last4: card.last4,
			exp_month: card.exp_month,
			exp_year: card.exp_year,
		},
		fingerprint: Some(
			card.fingerprint
				.filter(|value| !value.is_empty())
				.unwrap_or(stored.id),
		),
		country: card.country,
	})
}

/// Finds the invoice associated with a refunded, disputed or flagged charge.
pub(super) async fn reversal_event(
	api: &StripeApi,
	mut event: WebhookEvent,
	object: &Value,
) -> Result<WebhookEvent, WebhookError> {
	let retrieved;
	let (charge, kind, amount) = match event.provider_type.as_deref() {
		Some("charge.refunded") => (
			object,
			WebhookKind::Refunded,
			Some(amount(&object["amount_refunded"])?),
		),
		Some(provider_type) => {
			let id = resource_id(snapshot_id(&object["charge"])?)?;
			retrieved = api.get(&["charges", id], &[]).await?;
			if provider_type == "charge.dispute.created" {
				(
					&retrieved,
					WebhookKind::Disputed,
					Some(amount(&object["amount"])?),
				)
			} else {
				(&retrieved, WebhookKind::FraudWarning, None)
			}
		}
		None => return Err(WebhookError::Payload),
	};
	let (Some(customer), Some(intent)) = (
		reference(&charge["customer"]),
		reference(&charge["payment_intent"]),
	) else {
		return Ok(event);
	};
	let payments = api
		.get(
			&["invoice_payments"],
			&[
				("payment[type]", "payment_intent"),
				("payment[payment_intent]", intent),
				("limit", "1"),
			],
		)
		.await?;
	let data = payments["data"]
		.as_array()
		.ok_or(WebhookError::ProviderUnavailable)?;
	let Some(first) = data.first() else {
		return Ok(event);
	};
	let invoice = reference(&first["invoice"]).ok_or(WebhookError::ProviderUnavailable)?;
	event.kind = kind;
	event.customer_id = customer.into();
	event.provider_id = Some(invoice.into());
	event.provider_type = None;
	event.amount = amount;
	Ok(event)
}

/// Takes an ID from a plain or expanded Stripe reference.
pub(super) fn reference(value: &Value) -> Option<&str> {
	value
		.as_str()
		.or_else(|| value["id"].as_str())
		.filter(|id| valid_reference(id))
}

/// Requires a verified snapshot field to contain a provider reference.
pub(super) fn snapshot_id(value: &Value) -> Result<&str, WebhookError> {
	reference(value).ok_or(WebhookError::Payload)
}

/// Reads a nonnegative amount from a Stripe snapshot.
fn amount(value: &Value) -> Result<u64, WebhookError> {
	value.as_u64().ok_or(WebhookError::Payload)
}
