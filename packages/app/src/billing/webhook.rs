//! Durable handling of authenticated, normalized payment events.

use std::{future::Future, pin::Pin};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{MySql, MySqlConnection, Row, Transaction};

use super::{
	account_standing::valid_card_summary, credit_checkout::valid_pack_purchase,
	credit_purchases::PackReversal, invoice_adjustment::store_invoice_adjustment,
	invoicing::billing_text, pricing::MAX_AMOUNT, saved_card_packs::store_pack_payment,
	usage::valid_reference, BillingError, CardSummary, CheckoutPurchase, InvoicePayment,
	InvoiceStatus, Invoicing,
};

/// Rejection or processing failure at the verified webhook boundary.
#[derive(Debug)]
pub enum WebhookError {
	Signature,
	Payload,
	AwaitingInvoice,
	ProviderUnavailable,
	Billing(BillingError),
}

impl std::fmt::Display for WebhookError {
	/// Formats an internal error without including the raw event or signing material.
	fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Signature => output.write_str("billing webhook signature did not verify"),
			Self::Payload => output.write_str("invalid billing webhook event"),
			Self::AwaitingInvoice => {
				output.write_str("billing webhook is waiting for the invoice reference")
			}
			Self::ProviderUnavailable => {
				output.write_str("Stripe API could not resolve the billing event")
			}
			Self::Billing(error) => error.fmt(output),
		}
	}
}

impl std::error::Error for WebhookError {}

impl From<BillingError> for WebhookError {
	/// Preserves the domain operation that failed.
	fn from(error: BillingError) -> Self {
		Self::Billing(error)
	}
}

impl From<sqlx::Error> for WebhookError {
	/// Preserves the underlying persistence error.
	fn from(error: sqlx::Error) -> Self {
		Self::Billing(error.into())
	}
}

/// Normalized event kinds understood by local invoice and card accounting.
#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum WebhookKind {
	#[serde(rename = "card.saved")]
	CardSaved,
	#[serde(rename = "card.removed")]
	CardRemoved,
	#[serde(rename = "checkout.paid")]
	PackPaid,
	#[serde(rename = "charge.paid")]
	Paid,
	#[serde(rename = "charge.failed")]
	Failed,
	#[serde(rename = "charge.refunded")]
	Refunded,
	#[serde(rename = "charge.disputed")]
	Disputed,
	#[serde(rename = "charge.fraud_warning")]
	FraudWarning,
	#[serde(rename = "ignored")]
	Ignored,
}

impl WebhookKind {
	/// Returns the event name used in the shared receipt store.
	fn as_str(self) -> &'static str {
		match self {
			Self::CardSaved => "card.saved",
			Self::CardRemoved => "card.removed",
			Self::PackPaid => "checkout.paid",
			Self::Paid => "charge.paid",
			Self::Failed => "charge.failed",
			Self::Refunded => "charge.refunded",
			Self::Disputed => "charge.disputed",
			Self::FraudWarning => "charge.fraud_warning",
			Self::Ignored => "ignored",
		}
	}
}

/// A display card and its private provider identity, kept in the billing record.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedCard {
	#[serde(flatten)]
	pub summary: CardSummary,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub fingerprint: Option<String>,
	pub country: Option<String>,
}

/// The mapped event, including only fields needed for owner matching and event history.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookEvent {
	pub event_id: String,
	#[serde(rename = "type")]
	pub kind: WebhookKind,
	pub customer_id: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub provider_id: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub provider_type: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub reason: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub amount: Option<u64>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub card: Option<VerifiedCard>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub checkout_id: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub purchase: Option<CheckoutPurchase>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub bonus_credits: Option<u32>,
}

/// A signed delivery whose provider lookups can be deferred until the receipt is known to be new.
pub struct AuthenticatedWebhook<'a> {
	pub event_id: String,
	pub resolve: Pin<Box<dyn Future<Output = Result<WebhookEvent, WebhookError>> + Send + 'a>>,
}

/// Authenticates raw webhook bytes and normalizes the provider event before any transaction starts.
pub trait WebhookVerifier: Send + Sync {
	/// Optionally verifies the event ID without running lookups so redelivery can reuse a saved receipt.
	fn authenticate_webhook(
		&self,
		_raw: &[u8],
		_signature: &str,
		_at: DateTime<Utc>,
	) -> Result<Option<AuthenticatedWebhook<'_>>, WebhookError> {
		Ok(None)
	}

	/// Verifies one delivery using a trusted current time.
	fn verify_webhook<'a>(
		&'a self,
		raw: &'a [u8],
		signature: &'a str,
		at: DateTime<Utc>,
	) -> Pin<Box<dyn Future<Output = Result<WebhookEvent, WebhookError>> + Send + 'a>>;
}

impl Invoicing<'_> {
	/// Authenticates and saves an event before applying its durable billing changes.
	pub async fn handle_webhook(
		&self,
		verifier: &dyn WebhookVerifier,
		raw: &[u8],
		signature: &str,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		if let Some(delivery) = verifier.authenticate_webhook(raw, signature, at)? {
			return self.apply_authenticated_webhook(delivery, at).await;
		}
		let event = verifier.verify_webhook(raw, signature, at).await?;
		self.save_webhook(event, at).await
	}

	/// Uses a saved receipt after authenticating the ID, keeping redelivery independent of provider lookups.
	async fn apply_authenticated_webhook(
		&self,
		delivery: AuthenticatedWebhook<'_>,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		if !valid_reference(&delivery.event_id) {
			return Err(WebhookError::Payload);
		}
		let saved = sqlx::query_scalar::<_, Option<i64>>(
			"SELECT processed_ms FROM db3_billing_events WHERE event_id=?",
		)
		.bind(&delivery.event_id)
		.fetch_optional(self.usage.database.executor())
		.await?;
		match saved {
			Some(Some(_)) => return Ok(()),
			Some(None) => return self.replay_webhook(&delivery.event_id, at).await,
			None => {}
		}
		let event = delivery.resolve.await?;
		if event.event_id != delivery.event_id {
			return Err(WebhookError::Payload);
		}
		self.save_webhook(event, at).await
	}

	/// Persists the first mapped event and applies it through the common replay transaction.
	async fn save_webhook(
		&self,
		event: WebhookEvent,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		validate_event(&event)?;
		let payload = serde_json::to_string(&event).map_err(|_| WebhookError::Payload)?;
		sqlx::query(
			"INSERT INTO db3_billing_events(event_id,event_type,event_payload,received_ms)
			VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE event_id=event_id",
		)
		.bind(&event.event_id)
		.bind(event.kind.as_str())
		.bind(payload)
		.bind(at.timestamp_millis())
		.execute(self.usage.database.executor())
		.await?;
		self.replay_webhook(&event.event_id, at).await
	}

	/// Retries a previously verified event by its saved ID.
	pub async fn replay_webhook(
		&self,
		event_id: &str,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		if !valid_reference(event_id) {
			return Err(WebhookError::Payload);
		}
		let result = self.apply_saved_webhook(event_id, at).await;
		if let Err(error) = &result {
			let reason = if matches!(error, WebhookError::AwaitingInvoice) {
				"invoice_unbound"
			} else {
				"apply_failed"
			};
			sqlx::query("UPDATE db3_billing_events SET last_error=? WHERE event_id=? AND processed_ms IS NULL")
				.bind(reason).bind(event_id).execute(self.usage.database.executor()).await?;
		}
		result
	}

	/// Locks the saved receipt so local changes and the processed timestamp commit together.
	async fn apply_saved_webhook(
		&self,
		event_id: &str,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		// Keep failed billing updates retryable and ensure a second delivery cannot repeat committed effects.
		let mut tx = self.usage.database.pool().begin().await?;
		let row = sqlx::query(
			"SELECT event_payload,processed_ms FROM db3_billing_events WHERE event_id=? FOR UPDATE",
		)
		.bind(event_id)
		.fetch_one(&mut *tx)
		.await?;
		if row.try_get::<Option<i64>, _>("processed_ms")?.is_some() {
			return Ok(());
		}
		let event: WebhookEvent = serde_json::from_slice(row.try_get("event_payload")?)
			.map_err(|_| WebhookError::Payload)?;
		self.apply_webhook_event(&mut tx, &event, at).await?;
		if let Some(CheckoutPurchase::Plan { plan }) = &event.purchase {
			return self.notify_paid_plan(tx, &event, plan, at).await;
		}
		sqlx::query(
			"UPDATE db3_billing_events SET processed_ms=?,last_error=NULL WHERE event_id=?",
		)
		.bind(at.timestamp_millis())
		.bind(event_id)
		.execute(&mut *tx)
		.await?;
		tx.commit().await?;
		Ok(())
	}

	/// Locks the matching customer's account and applies one normalized outcome.
	async fn apply_webhook_event(
		&self,
		tx: &mut Transaction<'_, MySql>,
		event: &WebhookEvent,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		if matches!(event.kind, WebhookKind::Ignored) {
			return Ok(());
		}
		let account = sqlx::query(
			"SELECT id,owner_id FROM db3_billing_invoice_accounts WHERE customer_id=? FOR UPDATE",
		)
		.bind(&event.customer_id)
		.fetch_optional(&mut **tx)
		.await?;
		let Some(row) = account else {
			return Ok(());
		};
		let account = billing_text(row.try_get("id")?)?;
		let owner = billing_text(row.try_get("owner_id")?)?;
		match event.kind {
			WebhookKind::PackPaid => {
				if let Some(CheckoutPurchase::Plan { plan }) = &event.purchase {
					return self
						.apply_paid_plan(tx, &account, &owner, event, plan, at)
						.await;
				}
				return self
					.apply_pack_purchase(tx, &account, &owner, event, at)
					.await;
			}
			WebhookKind::CardSaved => {
				return store_webhook_card(
					tx,
					&account,
					event.card.as_ref().ok_or(WebhookError::Payload)?,
				)
				.await;
			}
			WebhookKind::CardRemoved => {
				sqlx::query("UPDATE db3_billing_invoice_accounts SET card_summary=NULL WHERE id=?")
					.bind(&account)
					.execute(&mut **tx)
					.await?;
				return Ok(());
			}
			_ => {}
		}
		let reference = event.provider_id.as_deref().ok_or(WebhookError::Payload)?;
		if matches!(event.kind, WebhookKind::Paid | WebhookKind::Failed) {
			let purchase: Option<Vec<u8>> = sqlx::query_scalar(
				"SELECT id FROM db3_billing_credit_purchases WHERE account_id=? AND customer_id=? AND provider_id=? FOR UPDATE",
			).bind(&account).bind(&event.customer_id).bind(reference).fetch_optional(&mut **tx).await?;
			if let Some(purchase) = purchase {
				let status = if matches!(event.kind, WebhookKind::Paid) {
					InvoiceStatus::Paid
				} else {
					InvoiceStatus::Failed
				};
				let payment = InvoicePayment {
					provider_id: reference.into(),
					status,
					pay_url: None,
				};
				store_pack_payment(tx, &owner, &billing_text(purchase)?, &payment, at).await?;
				return Ok(());
			}
		}
		if let Some(reversal) = PackReversal::from_kind(event.kind) {
			if reversal
				.apply(tx, &account, &owner, &event.customer_id, reference, at)
				.await?
			{
				return Ok(());
			}
		}
		let connection = &mut **tx;
		let invoice: Option<Vec<u8>> = sqlx::query_scalar(
			"SELECT id FROM db3_billing_invoices WHERE account_id=? AND routed_customer_id=? AND provider_id=? FOR UPDATE",
		).bind(&account).bind(&event.customer_id).bind(reference).fetch_optional(&mut *connection).await?;
		let Some(invoice) = invoice.map(billing_text).transpose()? else {
			let unbound: bool = sqlx::query_scalar(
				"SELECT EXISTS(SELECT 1 FROM db3_billing_invoices WHERE account_id=? AND routed_customer_id=?
					AND state='pending' AND provider_id IS NULL)
				OR EXISTS(SELECT 1 FROM db3_billing_credit_purchases WHERE account_id=? AND customer_id=?
					AND state='pending' AND provider_id IS NULL)",
			)
			.bind(&account)
			.bind(&event.customer_id)
			.bind(&account)
			.bind(&event.customer_id)
			.fetch_one(connection)
			.await?;
			return if unbound {
				Err(WebhookError::AwaitingInvoice)
			} else {
				Ok(())
			};
		};
		match event.kind {
			WebhookKind::Paid | WebhookKind::Failed => {
				let status = if matches!(event.kind, WebhookKind::Paid) {
					InvoiceStatus::Paid
				} else {
					InvoiceStatus::Failed
				};
				let payment = InvoicePayment {
					status,
					provider_id: reference.into(),
					pay_url: None,
				};
				self.store_invoice_outcome(connection, &account, &invoice, &payment, at)
					.await?;
			}
			WebhookKind::Refunded => {
				store_invoice_adjustment(
					connection,
					&account,
					&invoice,
					InvoiceStatus::Refunded,
					None,
				)
				.await?
			}
			WebhookKind::Disputed | WebhookKind::FraudWarning => {
				let reason = if matches!(event.kind, WebhookKind::Disputed) {
					"dispute"
				} else {
					"fraud_warning"
				};
				store_invoice_adjustment(
					connection,
					&account,
					&invoice,
					InvoiceStatus::Disputed,
					Some(reason),
				)
				.await?;
			}
			_ => return Err(WebhookError::Payload),
		}
		Ok(())
	}
}

/// Rejects malformed provider results before storing a receipt.
fn validate_event(event: &WebhookEvent) -> Result<(), WebhookError> {
	if !valid_reference(&event.event_id)
		|| !matches!(event.kind, WebhookKind::Ignored) && !valid_reference(&event.customer_id)
	{
		return Err(WebhookError::Payload);
	}
	let valid = match event.kind {
		WebhookKind::Ignored => event.provider_type.as_deref().is_some_and(valid_reference),
		WebhookKind::CardRemoved => true,
		WebhookKind::CardSaved => event.card.as_ref().is_some_and(valid_webhook_card),
		WebhookKind::PackPaid => {
			event.checkout_id.as_deref().is_some_and(valid_reference)
				&& event.provider_id.as_deref().is_some_and(valid_reference)
				&& event.amount.is_some_and(|amount| amount <= MAX_AMOUNT)
				&& event
					.purchase
					.as_ref()
					.is_some_and(|purchase| match purchase {
						CheckoutPurchase::Pack(pack) => valid_pack_purchase(pack),
						CheckoutPurchase::Plan { plan } => {
							super::plan_checkout::valid_plan_key(plan)
						}
					}) && event.card.as_ref().is_none_or(valid_webhook_card)
		}
		_ => {
			event.provider_id.as_deref().is_some_and(valid_reference)
				&& event.amount.is_none_or(|amount| amount <= MAX_AMOUNT)
		}
	};
	if valid {
		Ok(())
	} else {
		Err(WebhookError::Payload)
	}
}

/// Bounds the display fields and provider identity supplied in a verified event.
fn valid_webhook_card(card: &VerifiedCard) -> bool {
	valid_card_summary(&card.summary)
		&& card.fingerprint.as_deref().is_none_or(valid_reference)
		&& card
			.country
			.as_ref()
			.is_none_or(|country| country.len() == 2)
}

/// Saves the card and initial standing using the receipt's already locked account row.
pub(super) async fn store_webhook_card(
	connection: &mut MySqlConnection,
	account: &str,
	card: &VerifiedCard,
) -> Result<(), WebhookError> {
	let data = serde_json::to_string(card).map_err(|_| WebhookError::Payload)?;
	sqlx::query("UPDATE db3_billing_invoice_accounts SET card_summary=?,standing=IF(standing='none','active',standing) WHERE id=?")
		.bind(data).bind(account).execute(connection).await?;
	Ok(())
}
