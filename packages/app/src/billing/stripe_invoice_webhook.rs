//! Stripe snapshot verification for billing outcomes and saved cards.

use std::{future::Future, pin::Pin};

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;

use super::{
	invalid,
	stripe_event_lookups::{card_event, reversal_event, snapshot_id},
	usage::valid_reference,
	AuthenticatedWebhook, BillingError, StripeApi, WebhookError, WebhookEvent, WebhookKind,
	WebhookVerifier,
};

const SIGNATURE_TOLERANCE_SECONDS: u64 = 300;

/// Stripe snapshot verifier for metered invoice outcomes, cards and reversals.
pub struct StripeInvoiceWebhook {
	secrets: Vec<String>,
	api: Option<StripeApi>,
}

impl StripeInvoiceWebhook {
	/// Accepts the active endpoint signing secrets, including overlaps during rotation.
	pub fn new(secrets: Vec<String>) -> Result<Self, BillingError> {
		if secrets.is_empty()
			|| secrets
				.iter()
				.any(|secret| secret.is_empty() || secret.trim() != secret)
		{
			return Err(invalid("provide nonempty Stripe webhook endpoint secrets"));
		}
		Ok(Self { secrets, api: None })
	}

	/// Enables Stripe object lookups for authenticated card and reversal events.
	pub fn with_api(mut self, api: StripeApi) -> Self {
		self.api = Some(api);
		self
	}

	/// Checks all active v1 signatures against the exact signed bytes.
	fn verify(&self, raw: &[u8], header: &str, now: DateTime<Utc>) -> bool {
		let mut timestamp = None;
		let mut signatures = Vec::new();
		for (key, value) in header
			.split(',')
			.filter_map(|entry| entry.trim().split_once('='))
		{
			match key {
				"t" if timestamp.is_none() && !value.is_empty() => timestamp = Some(value),
				"t" => return false,
				"v1" if value.len() == 64 => {
					if let Ok(signature) = hex::decode(value) {
						signatures.push(signature);
					}
				}
				_ => {}
			}
		}
		let Some(timestamp) = timestamp.filter(|time| time.bytes().all(|ch| ch.is_ascii_digit()))
		else {
			return false;
		};
		let Ok(unix) = timestamp.parse::<i64>() else {
			return false;
		};
		if now.timestamp().abs_diff(unix) > SIGNATURE_TOLERANCE_SECONDS {
			return false;
		}
		for secret in &self.secrets {
			let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
				return false;
			};
			mac.update(timestamp.as_bytes());
			mac.update(b".");
			mac.update(raw);
			if signatures
				.iter()
				.any(|signature| mac.clone().verify_slice(signature).is_ok())
			{
				return true;
			}
		}
		false
	}

	/// Verifies an ID and defers remote work until billing confirms there is no receipt yet.
	fn authenticate(
		&self,
		raw: &[u8],
		signature: &str,
		at: DateTime<Utc>,
	) -> Result<AuthenticatedWebhook<'_>, WebhookError> {
		if !self.verify(raw, signature, at) {
			return Err(WebhookError::Signature);
		}
		let mut envelope: Value = serde_json::from_slice(raw).map_err(|_| WebhookError::Payload)?;
		let event_id = envelope["id"]
			.as_str()
			.filter(|id| valid_reference(id))
			.ok_or(WebhookError::Payload)?
			.to_owned();
		let provider_type = envelope["type"]
			.as_str()
			.filter(|kind| valid_reference(kind))
			.ok_or(WebhookError::Payload)?
			.to_owned();
		let data = envelope["data"].take();
		let receipt_id = event_id.clone();
		let resolve = Box::pin(async move {
			let event = WebhookEvent {
				event_id: receipt_id,
				kind: WebhookKind::Ignored,
				customer_id: String::new(),
				provider_type: Some(provider_type.clone()),
				provider_id: None,
				reason: None,
				amount: None,
				card: None,
				checkout_id: None,
				purchase: None,
				bonus_credits: None,
			};
			match (provider_type.as_str(), self.api.as_ref()) {
				("invoice.paid" | "invoice.payment_failed", _) => {
					invoice_event(event, &data["object"])
				}
				("checkout.session.completed" | "customer.updated", Some(api)) => {
					card_event(api, event, &data).await
				}
				(
					"charge.refunded"
					| "charge.dispute.created"
					| "radar.early_fraud_warning.created",
					Some(api),
				) => reversal_event(api, event, &data["object"]).await,
				_ => Ok(event),
			}
		});
		Ok(AuthenticatedWebhook { event_id, resolve })
	}
}

impl WebhookVerifier for StripeInvoiceWebhook {
	/// Authenticates the raw Stripe body and returns the ID before any lookups.
	fn authenticate_webhook(
		&self,
		raw: &[u8],
		signature: &str,
		at: DateTime<Utc>,
	) -> Result<Option<AuthenticatedWebhook<'_>>, WebhookError> {
		self.authenticate(raw, signature, at).map(Some)
	}

	/// Authenticates and resolves one delivery for callers without a receipt store.
	fn verify_webhook<'a>(
		&'a self,
		raw: &'a [u8],
		signature: &'a str,
		at: DateTime<Utc>,
	) -> Pin<Box<dyn Future<Output = Result<WebhookEvent, WebhookError>> + Send + 'a>> {
		Box::pin(async move { self.authenticate(raw, signature, at)?.resolve.await })
	}
}

/// Maps invoice outcomes that need only the signed Stripe snapshot.
fn invoice_event(mut event: WebhookEvent, invoice: &Value) -> Result<WebhookEvent, WebhookError> {
	event.customer_id = snapshot_id(&invoice["customer"])?.into();
	event.provider_id = Some(snapshot_id(&invoice["id"])?.into());
	if event.provider_type.as_deref() == Some("invoice.paid") {
		event.kind = WebhookKind::Paid;
		event.amount = Some(if invoice["amount_paid"].is_null() {
			0
		} else {
			invoice["amount_paid"]
				.as_u64()
				.ok_or(WebhookError::Payload)?
		});
	} else {
		event.kind = WebhookKind::Failed;
		event.reason = Some(
			invoice["last_finalization_error"]["message"]
				.as_str()
				.filter(|reason| !reason.is_empty())
				.unwrap_or("payment failed")
				.into(),
		);
	}
	event.provider_type = None;
	Ok(event)
}
