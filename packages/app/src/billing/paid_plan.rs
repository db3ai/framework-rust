//! Commits upfront plan payment before delivering app notifications.

use std::{future::Future, pin::Pin};

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{MySql, Row, Transaction};

use super::{
	account_standing::update_invoice_standing, credit_grants::insert_grant,
	credit_purchases::early_checkout_reversals, credits::lock_credit_wallet,
	invoice_adjustment::store_invoice_adjustment, invoicing::billing_text, plans::next_plan_month,
	webhook::store_webhook_card, BillingError, CreditGrant, InvoiceLine, InvoiceStatus, Invoicing,
	PlanSelection, Wallet, WebhookError, WebhookEvent,
};

/// The owner and plan activated by a verified first-month payment.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanStarted {
	pub owner_id: String,
	pub plan: String,
}

pub(super) type PlanListener<'a> = Box<
	dyn Fn(PlanStarted) -> Pin<Box<dyn Future<Output = Result<(), BillingError>> + Send + 'a>>
		+ Send
		+ Sync
		+ 'a,
>;

impl<'a> Invoicing<'a> {
	/// Installs an idempotent post-commit callback for upfront plan purchases.
	pub fn with_plan_started<F, Output>(mut self, listener: F) -> Self
	where
		F: Fn(PlanStarted) -> Output + Send + Sync + 'a,
		Output: Future<Output = Result<(), BillingError>> + Send + 'a,
	{
		self.plan_started = Some(Box::new(move |event| Box::pin(listener(event))));
		self
	}

	/// Records the paid period and applies its plan under the caller's account lock.
	pub(super) async fn apply_paid_plan(
		&self,
		tx: &mut Transaction<'_, MySql>,
		account: &str,
		owner: &str,
		event: &WebhookEvent,
		key: &str,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		let checkout = event.checkout_id.as_deref().ok_or(WebhookError::Payload)?;
		let reference = event.provider_id.as_deref().ok_or(WebhookError::Payload)?;
		let amount = event.amount.ok_or(WebhookError::Payload)?;
		let existing = sqlx::query_as::<_, (Vec<u8>, Vec<u8>, Vec<u8>)>(
			"SELECT account_id,routed_customer_id,provider_id FROM db3_billing_invoices WHERE checkout_id=? FOR UPDATE",
		).bind(checkout).fetch_optional(&mut **tx).await?;
		if let Some((saved_account, saved_customer, saved_reference)) = existing {
			if saved_account != account.as_bytes()
				|| saved_customer != event.customer_id.as_bytes()
				|| saved_reference != reference.as_bytes()
			{
				return Err(WebhookError::Payload);
			}
			return Ok(());
		}
		let plan = self
			.usage
			.pricing
			.plans
			.get(key)
			.ok_or(WebhookError::Payload)?;
		let id = ulid::Ulid::new().to_string();
		let line = InvoiceLine {
			price: plan.price.clone(),
			label: format!("{}: first month", plan.label),
			resource_id: None,
			unit: "month",
			quantity: 1,
			amount,
		};
		let lines = serde_json::to_string(&vec![line]).map_err(|_| WebhookError::Payload)?;
		let millis = at.timestamp_millis();
		sqlx::query("INSERT INTO db3_billing_invoices
			(id,account_id,checkout_id,period_start_ms,state,amount,currency,line_items,routed_customer_id,provider_id,complimentary,paid_ms,created_ms)
			VALUES (?,?,?,?,'paid',?,?,?,?,?,false,?,?)")
			.bind(&id).bind(account).bind(checkout).bind(millis).bind(amount).bind(&self.usage.pricing.currency)
			.bind(lines).bind(&event.customer_id).bind(reference).bind(millis).bind(millis).execute(&mut **tx).await?;
		update_invoice_standing(&mut **tx, account, InvoiceStatus::Paid, at).await?;
		if let Some(card) = &event.card {
			store_webhook_card(tx, account, card).await?;
		} else {
			sqlx::query("UPDATE db3_billing_invoice_accounts SET standing='active' WHERE id=? AND standing='none'")
				.bind(account).execute(&mut **tx).await?;
		}
		self.store_plan(
			tx,
			account,
			PlanSelection {
				owner_id: owner,
				plan: Some(key),
				bill_from: Some(next_plan_month(at)?),
			},
			at,
		)
		.await?;
		if let (Some(bucket), Some(bonus)) = (
			plan.bonus_bucket.as_ref(),
			event.bonus_credits.filter(|bonus| *bonus > 0),
		) {
			let wallet = Wallet {
				owner_id: owner.into(),
				wallet: String::new(),
				bucket: bucket.clone(),
			};
			let wallet_id = lock_credit_wallet(tx, &wallet, true, millis)
				.await?
				.ok_or(WebhookError::Payload)?;
			insert_grant(
				tx,
				wallet_id,
				&CreditGrant {
					key: format!("coupon:{id}"),
					source: "coupon".into(),
					credits: bonus,
					expires_at: None,
				},
			)
			.await?;
		}
		for kind in early_checkout_reversals(tx, &event.customer_id, reference, at).await? {
			let (status, reason) = match kind.as_slice() {
				b"charge.refunded" => (InvoiceStatus::Refunded, None),
				b"charge.disputed" => (InvoiceStatus::Disputed, Some("dispute")),
				b"charge.fraud_warning" => (InvoiceStatus::Disputed, Some("fraud_warning")),
				_ => return Err(WebhookError::Payload),
			};
			store_invoice_adjustment(&mut **tx, account, &id, status, reason).await?;
		}
		Ok(())
	}

	/// Acknowledges the Checkout and delivery after any post-commit listener finishes.
	pub(super) async fn notify_paid_plan(
		&self,
		mut tx: Transaction<'_, MySql>,
		event: &WebhookEvent,
		key: &str,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		let row = sqlx::query(
			"SELECT i.id,a.owner_id,i.plan_notified_ms
			FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
			WHERE i.checkout_id=? AND i.routed_customer_id=? FOR UPDATE",
		)
		.bind(&event.checkout_id)
		.bind(&event.customer_id)
		.fetch_optional(&mut *tx)
		.await?;
		let notification = row
			.map(|row| -> Result<_, BillingError> {
				Ok((
					billing_text(row.try_get("id")?)?,
					billing_text(row.try_get("owner_id")?)?,
					row.try_get::<Option<i64>, _>("plan_notified_ms")?,
				))
			})
			.transpose()?;
		if let Some((id, owner, None)) = notification {
			if let Some(listener) = &self.plan_started {
				tx.commit().await?;
				listener(PlanStarted {
					owner_id: owner,
					plan: key.into(),
				})
				.await?;
				// Save the notification and delivery acknowledgements in one commit after the listener finishes.
				tx = self.usage.database.pool().begin().await?;
				sqlx::query(
					"SELECT processed_ms FROM db3_billing_events WHERE event_id=? FOR UPDATE",
				)
				.bind(&event.event_id)
				.fetch_one(&mut *tx)
				.await?;
			}
			sqlx::query("UPDATE db3_billing_invoices SET plan_notified_ms=? WHERE id=? AND plan_notified_ms IS NULL")
				.bind(at.timestamp_millis()).bind(id).execute(&mut *tx).await?;
		}
		sqlx::query("UPDATE db3_billing_events SET processed_ms=?,last_error=NULL WHERE event_id=? AND processed_ms IS NULL")
			.bind(at.timestamp_millis()).bind(&event.event_id).execute(&mut *tx).await?;
		tx.commit().await?;
		Ok(())
	}
}
