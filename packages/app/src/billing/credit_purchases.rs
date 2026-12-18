//! Applies hosted pack receipts and reversals in the account and wallet transaction.

use chrono::{DateTime, Days, Utc};
use serde::Serialize;
use sqlx::{MySql, Row, Transaction};

use super::{
	credit_grants::insert_grant, credits::lock_credit_wallet, invalid, invoicing::billing_text,
	usage::valid_reference, webhook::store_webhook_card, BillingError, CreditGrant, InvoiceStatus,
	Invoicing, Wallet, WebhookError, WebhookEvent, WebhookKind,
};

/// Owner-visible pack receipt with its current payment state.
#[derive(Serialize)]
pub struct CreditPurchase {
	pub state: InvoiceStatus,
	pub amount: u64,
	pub currency: String,
	pub bucket: String,
	pub wallet: Option<String>,
	pub credits: u32,
	#[serde(rename = "payUrl", skip_serializing_if = "Option::is_none")]
	pub pay_url: Option<String>,
}

impl Invoicing<'_> {
	/// Lists hosted and saved-card credit packs for the authorized owner.
	pub async fn credit_purchases(&self, owner: &str) -> Result<Vec<CreditPurchase>, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		let rows = sqlx::query(
			"SELECT p.state,p.amount,p.currency,p.bucket,NULLIF(p.wallet,'') AS wallet,p.credits,
			CASE WHEN p.state IN ('pending','failed') THEN p.pay_url END AS pay_url
			FROM db3_billing_credit_purchases p JOIN db3_billing_invoice_accounts a ON a.id=p.account_id
			WHERE a.owner_id=? ORDER BY COALESCE(p.created_ms,p.paid_ms) DESC,p.id DESC LIMIT 24",
		)
		.bind(owner)
		.fetch_all(self.usage.database.executor())
		.await?;
		rows.into_iter()
			.map(|row| {
				Ok(CreditPurchase {
					state: InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?,
					amount: row.try_get("amount")?,
					currency: billing_text(row.try_get("currency")?)?,
					bucket: billing_text(row.try_get("bucket")?)?,
					wallet: row
						.try_get::<Option<Vec<u8>>, _>("wallet")?
						.map(billing_text)
						.transpose()?,
					credits: row.try_get("credits")?,
					pay_url: row
						.try_get::<Option<Vec<u8>>, _>("pay_url")?
						.map(billing_text)
						.transpose()?,
				})
			})
			.collect()
	}

	/// Records the checkout, grants and card with the processed marker under the receipt's account lock.
	pub(super) async fn apply_pack_purchase(
		&self,
		tx: &mut Transaction<'_, MySql>,
		account: &str,
		owner: &str,
		event: &WebhookEvent,
		at: DateTime<Utc>,
	) -> Result<(), WebhookError> {
		let checkout = event.checkout_id.as_deref().ok_or(WebhookError::Payload)?;
		let reference = event.provider_id.as_deref().ok_or(WebhookError::Payload)?;
		let Some(super::CheckoutPurchase::Pack(purchase)) = &event.purchase else {
			return Err(WebhookError::Payload);
		};
		let amount = event.amount.ok_or(WebhookError::Payload)?;
		let existing = sqlx::query_as::<_, (Vec<u8>, Vec<u8>, Vec<u8>)>(
			"SELECT account_id,customer_id,provider_id
			FROM db3_billing_credit_purchases WHERE checkout_id=? FOR UPDATE",
		)
		.bind(checkout)
		.fetch_optional(&mut **tx)
		.await?;
		if let Some((saved_account, saved_customer, saved_reference)) = existing {
			if saved_account != account.as_bytes()
				|| saved_customer != event.customer_id.as_bytes()
				|| saved_reference != reference.as_bytes()
			{
				return Err(WebhookError::Payload);
			}
			return Ok(());
		}
		let id = ulid::Ulid::new().to_string();
		let wallet = Wallet {
			owner_id: owner.into(),
			bucket: purchase.bucket.clone(),
			wallet: purchase.wallet.clone().unwrap_or_default(),
		};
		sqlx::query("INSERT INTO db3_billing_credit_purchases
			(id,account_id,checkout_id,provider_id,customer_id,state,amount,currency,wallet,bucket,credits,paid_ms)
			VALUES (?,?,?,?,?,'paid',?,?,?,?,?,?)")
			.bind(&id).bind(account).bind(checkout).bind(reference).bind(&event.customer_id).bind(amount).bind(&self.usage.pricing.currency)
			.bind(&wallet.wallet).bind(&wallet.bucket).bind(purchase.credits).bind(at.timestamp_millis()).execute(&mut **tx).await?;
		let wallet_id = lock_credit_wallet(tx, &wallet, true, at.timestamp_millis())
			.await?
			.ok_or(WebhookError::Payload)?;
		grant_paid_pack(tx, wallet_id, &id, purchase.credits).await?;
		if let Some(credits) = event.bonus_credits.filter(|credits| *credits > 0) {
			insert_grant(
				tx,
				wallet_id,
				&CreditGrant {
					key: format!("coupon:{id}"),
					source: "coupon".into(),
					credits,
					expires_at: None,
				},
			)
			.await?;
		}
		if let Some(card) = &event.card {
			store_webhook_card(tx, account, card).await?;
		}
		replay_pack_reversals(tx, account, owner, &event.customer_id, reference, at).await
	}
}

/// Deposits the base lot using the reference later used for refunds and disputes.
pub(super) async fn grant_paid_pack(
	tx: &mut Transaction<'_, MySql>,
	wallet_id: u64,
	purchase: &str,
	credits: u32,
) -> Result<(), BillingError> {
	insert_grant(
		tx,
		wallet_id,
		&CreditGrant {
			key: format!("charge:{purchase}"),
			source: "pack".into(),
			credits,
			expires_at: None,
		},
	)
	.await?;
	Ok(())
}

/// Recognized provider adjustments to the paid pack lot.
pub(super) enum PackReversal {
	Refund,
	Dispute,
	FraudWarning,
}

impl PackReversal {
	/// Selects a reversal from a verified provider event.
	pub(super) fn from_kind(kind: WebhookKind) -> Option<Self> {
		match kind {
			WebhookKind::Refunded => Some(Self::Refund),
			WebhookKind::Disputed => Some(Self::Dispute),
			WebhookKind::FraudWarning => Some(Self::FraudWarning),
			_ => None,
		}
	}

	/// Revokes the paid lot and records a hold for disputes or fraud inside the account transaction.
	pub(super) async fn apply(
		&self,
		tx: &mut Transaction<'_, MySql>,
		account: &str,
		owner: &str,
		customer: &str,
		reference: &str,
		at: DateTime<Utc>,
	) -> Result<bool, WebhookError> {
		let row = sqlx::query(
			"SELECT id,state,wallet,bucket FROM db3_billing_credit_purchases
			WHERE provider_id=? AND account_id=? AND customer_id=? FOR UPDATE",
		)
		.bind(reference)
		.bind(account)
		.bind(customer)
		.fetch_optional(&mut **tx)
		.await?;
		let Some(row) = row else { return Ok(false) };
		let id = billing_text(row.try_get("id")?)?;
		if InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?
			== InvoiceStatus::Paid
		{
			let wallet = Wallet {
				owner_id: owner.into(),
				bucket: billing_text(row.try_get("bucket")?)?,
				wallet: billing_text(row.try_get("wallet")?)?,
			};
			revoke_pack_lot(tx, &wallet, &id, at).await?;
		}
		let (status, reason) = match self {
			Self::Refund => ("refunded", None),
			Self::Dispute => ("disputed", Some("dispute")),
			Self::FraudWarning => ("disputed", Some("fraud_warning")),
		};
		sqlx::query("UPDATE db3_billing_credit_purchases SET state=? WHERE id=?")
			.bind(status)
			.bind(&id)
			.execute(&mut **tx)
			.await?;
		if let Some(reason) = reason {
			sqlx::query("UPDATE db3_billing_invoice_accounts SET standing='suspended',suspension_reason=? WHERE id=?")
				.bind(reason).bind(account).execute(&mut **tx).await?;
		}
		Ok(true)
	}
}

/// Applies verified reversals saved before the corresponding Checkout receipt.
async fn replay_pack_reversals(
	tx: &mut Transaction<'_, MySql>,
	account: &str,
	owner: &str,
	customer: &str,
	reference: &str,
	at: DateTime<Utc>,
) -> Result<(), WebhookError> {
	for kind in early_checkout_reversals(tx, customer, reference, at).await? {
		let reversal = match kind.as_slice() {
			b"charge.refunded" => PackReversal::Refund,
			b"charge.disputed" => PackReversal::Dispute,
			b"charge.fraud_warning" => PackReversal::FraudWarning,
			_ => return Err(WebhookError::Payload),
		};
		reversal
			.apply(tx, account, owner, customer, reference, at)
			.await?;
	}
	Ok(())
}

/// Finds the verified reversals that arrived before their Checkout receipt.
pub(super) async fn early_checkout_reversals(
	tx: &mut Transaction<'_, MySql>,
	customer: &str,
	reference: &str,
	at: DateTime<Utc>,
) -> Result<Vec<Vec<u8>>, WebhookError> {
	let since = at
		.checked_sub_days(Days::new(90))
		.unwrap_or(DateTime::<Utc>::MIN_UTC);
	let kinds = sqlx::query_scalar(
		"SELECT event_type FROM db3_billing_events WHERE received_ms>=?
		AND event_type IN ('charge.refunded','charge.disputed','charge.fraud_warning')
		AND CAST(JSON_VALUE(event_payload,'$.customerId') AS BINARY)=?
		AND CAST(JSON_VALUE(event_payload,'$.providerId') AS BINARY)=? ORDER BY received_ms,event_id",
	)
	.bind(since.timestamp_millis())
	.bind(customer)
	.bind(reference)
	.fetch_all(&mut **tx)
	.await?;
	Ok(kinds)
}

/// Removes unused paid credits and records the already spent quantity as debt in the same wallet.
async fn revoke_pack_lot(
	tx: &mut Transaction<'_, MySql>,
	wallet: &Wallet,
	purchase: &str,
	at: DateTime<Utc>,
) -> Result<(), WebhookError> {
	let wallet_id = lock_credit_wallet(tx, wallet, false, at.timestamp_millis())
		.await?
		.ok_or(WebhookError::Payload)?;
	let (id, credits, remaining): (u64, u32, u32) = sqlx::query_as(
		"SELECT id,credits,remaining FROM db3_credit_grants WHERE wallet_id=? AND receipt=?",
	)
	.bind(wallet_id)
	.bind(format!("charge:{purchase}"))
	.fetch_one(&mut **tx)
	.await?;
	sqlx::query("UPDATE db3_credit_grants SET remaining=0 WHERE id=?")
		.bind(id)
		.execute(&mut **tx)
		.await?;
	if let Some(used) = credits.checked_sub(remaining).filter(|used| *used > 0) {
		sqlx::query("INSERT INTO db3_credit_spends(wallet_id,receipt,credits,owed,source_name,allocations,created_ms)
			VALUES (?,?,?,?,'reversal','[]',?)").bind(wallet_id).bind(format!("reversal:{purchase}")).bind(used).bind(used)
			.bind(at.timestamp_millis()).execute(&mut **tx).await?;
	}
	Ok(())
}
