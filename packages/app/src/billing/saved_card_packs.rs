//! Issues saved-card pack payments and commits the verified result with its wallet grant.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{mysql::MySqlRow, MySql, Row, Transaction};

use super::{
	account_standing::effective_standing,
	credit_checkout::valid_pack_wallet,
	credit_purchases::grant_paid_pack,
	credits::{credit_balance, lock_credit_wallet},
	invalid,
	invoice_adjustment::lock_invoice_account,
	invoicing::billing_text,
	usage::{date_from_storage, valid_reference},
	AccountStatus, BillingError, InvoiceCharge, InvoiceDraftBinding, InvoiceLine, InvoicePayment,
	InvoiceRisk, InvoiceStatus, Invoicing, Wallet,
};

/// The authorized wallet, configured pack and optional owner-scoped purchase key.
pub struct PackPurchaseOptions<'a> {
	pub wallet: &'a Wallet,
	pub pack: &'a str,
	pub key: Option<&'a str>,
}

/// The current purchase outcome and any hosted page for completing payment.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PackPayment {
	pub status: InvoiceStatus,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub pay_url: Option<String>,
}

struct SavedPack {
	id: String,
	customer: String,
	description: String,
	currency: String,
	amount: u64,
	reference: Option<String>,
	payment: PackPayment,
	pack: String,
	wallet: String,
	bucket: String,
	automatic: bool,
}

enum PackAdmission {
	Skip,
	Covered,
	Saved(SavedPack, InvoiceRisk),
}

const SELECT_SAVED_PACK: &str =
	"SELECT id,customer_id,description,currency,amount,provider_id,state,pay_url,
	pack_key,wallet,bucket,auto_trigger IS NOT NULL AS automatic FROM db3_billing_credit_purchases";

impl Invoicing<'_> {
	/// Charges the saved card for a configured pack and grants credits only after confirmed payment.
	pub async fn buy_pack(
		&self,
		input: PackPurchaseOptions<'_>,
		at: DateTime<Utc>,
	) -> Result<PackPayment, BillingError> {
		let owner = &input.wallet.owner_id;
		let key = input.key.filter(|key| !key.is_empty());
		if !valid_reference(owner)
			|| (!input.wallet.wallet.is_empty() && !valid_pack_wallet(&input.wallet.wallet))
			|| key.is_some_and(|key| !valid_pack_wallet(key))
		{
			return Err(invalid(
				"provide a valid owner, credit wallet and purchase key",
			));
		}
		let PackAdmission::Saved(purchase, risk) =
			self.open_saved_pack(&input, key, None, at).await?
		else {
			return Err(invalid("could not open a saved-card purchase"));
		};
		self.collect_saved_pack(owner, purchase, risk, at).await
	}

	/// Claims or resumes an eligible refill after the wallet operation commits.
	pub(super) async fn automatic_pack(
		&self,
		wallet: &Wallet,
		trigger: &str,
		at: DateTime<Utc>,
	) -> Result<bool, BillingError> {
		let input = PackPurchaseOptions {
			wallet,
			pack: "",
			key: None,
		};
		match self
			.open_saved_pack(&input, None, Some(trigger), at)
			.await?
		{
			PackAdmission::Skip => Ok(false),
			PackAdmission::Covered => Ok(true),
			PackAdmission::Saved(purchase, risk) => {
				let result = self
					.collect_saved_pack(&wallet.owner_id, purchase, risk, at)
					.await?;
				Ok(matches!(
					result.status,
					InvoiceStatus::Paid | InvoiceStatus::Pending
				))
			}
		}
	}

	/// Collects the frozen invoice outside SQL and commits its result with the wallet grant.
	async fn collect_saved_pack(
		&self,
		owner: &str,
		purchase: SavedPack,
		risk: InvoiceRisk,
		at: DateTime<Utc>,
	) -> Result<PackPayment, BillingError> {
		if purchase.payment.status != InvoiceStatus::Pending || purchase.payment.pay_url.is_some() {
			return Ok(purchase.payment);
		}
		let account = risk.account_id.clone();
		let payment = if purchase.customer.is_empty() {
			InvoicePayment {
				provider_id: format!("complimentary:{}", purchase.id),
				status: InvoiceStatus::Paid,
				pay_url: None,
			}
		} else {
			let provider = self
				.provider
				.ok_or_else(|| invalid("billing payment provider is not configured"))?;
			provider
				.charge_invoice(InvoiceCharge {
					customer_id: purchase.customer,
					currency: purchase.currency,
					lines: vec![InvoiceLine {
						price: purchase.pack,
						label: purchase.description.clone(),
						resource_id: None,
						quantity: 1,
						unit: "pack",
						amount: purchase.amount,
					}],
					description: purchase.description,
					idempotency_key: format!("credits:{}", purchase.id),
					risk,
					provider_id: purchase.reference,
					draft_binding: Some(InvoiceDraftBinding::for_pack(
						self.usage.database.clone(),
						purchase.id.clone(),
					)),
				})
				.await?
		};
		payment.validate()?;
		// The paid receipt and its grant must commit together. The account lock serializes webhook outcomes.
		let mut tx = self.usage.database.pool().begin().await?;
		lock_invoice_account(&mut tx, &account).await?;
		let result = store_pack_payment(&mut tx, owner, &purchase.id, &payment, at).await?;
		tx.commit().await?;
		Ok(result)
	}

	/// Freezes the pack and customer under the same account lock used for payment results.
	async fn open_saved_pack(
		&self,
		input: &PackPurchaseOptions<'_>,
		key: Option<&str>,
		trigger: Option<&str>,
		at: DateTime<Utc>,
	) -> Result<PackAdmission, BillingError> {
		let wallet = input.wallet;
		// Concurrent calls with one key must agree on a single receipt and the billed customer.
		let mut tx = self.usage.database.pool().begin().await?;
		let account = sqlx::query(
			"SELECT id,customer_id,complimentary,card_summary,standing,past_due_ms,created_ms
			FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE",
		)
		.bind(&wallet.owner_id)
		.fetch_optional(&mut *tx)
		.await?
		.ok_or_else(|| invalid("billing requires a saved card"))?;
		let risk = InvoiceRisk {
			account_id: billing_text(account.try_get("id")?)?,
			account_created_at: date_from_storage(account.try_get("created_ms")?)?,
		};
		let keyed = format!("{SELECT_SAVED_PACK} WHERE account_id=? AND request_key=? FOR UPDATE");
		let existing = sqlx::query(&keyed)
			.bind(&risk.account_id)
			.bind(key)
			.fetch_optional(&mut *tx)
			.await?;
		if let Some(row) = existing {
			let purchase = read_saved_pack(&row)?;
			if purchase.pack != input.pack
				|| purchase.wallet != wallet.wallet
				|| purchase.bucket != wallet.bucket
			{
				return Err(invalid(
					"credit purchase key belongs to another pack or wallet",
				));
			}
			tx.commit().await?;
			return Ok(PackAdmission::Saved(purchase, risk));
		}
		let status = AccountStatus::from_storage(&billing_text(account.try_get("standing")?)?)?;
		let past_due = account
			.try_get::<Option<i64>, _>("past_due_ms")?
			.map(date_from_storage)
			.transpose()?;
		if effective_standing(status, past_due, self.usage.pricing.grace_days, at).0
			== AccountStatus::Suspended
		{
			return Err(invalid("billing is suspended for this owner"));
		}
		let mut auto_trigger = None;
		let pack_key = if let Some(trigger) = trigger {
			let Some(wallet_id) =
				lock_credit_wallet(&mut tx, wallet, false, at.timestamp_millis()).await?
			else {
				return Ok(PackAdmission::Skip);
			};
			let selection: Option<Vec<u8>> =
				sqlx::query_scalar("SELECT auto_top_up_pack FROM db3_credit_wallets WHERE id=?")
					.bind(wallet_id)
					.fetch_one(&mut *tx)
					.await?;
			let Some(selection) = selection else {
				return Ok(PackAdmission::Skip);
			};
			let digest = Sha256::digest(format!("{wallet_id}:{trigger}"));
			let replay =
				format!("{SELECT_SAVED_PACK} WHERE account_id=? AND auto_trigger=? FOR UPDATE");
			let existing = sqlx::query(&replay)
				.bind(&risk.account_id)
				.bind(&digest[..])
				.fetch_optional(&mut *tx)
				.await?;
			if let Some(row) = existing {
				tx.commit().await?;
				return Ok(PackAdmission::Saved(read_saved_pack(&row)?, risk));
			}
			let pending = format!("{SELECT_SAVED_PACK} WHERE account_id=? AND bucket=? AND wallet=? AND state='pending' ORDER BY id LIMIT 1 FOR UPDATE");
			let pending = sqlx::query(&pending)
				.bind(&risk.account_id)
				.bind(&wallet.bucket)
				.bind(&wallet.wallet)
				.fetch_optional(&mut *tx)
				.await?;
			if let Some(row) = pending {
				let purchase = read_saved_pack(&row)?;
				tx.commit().await?;
				return Ok(if purchase.automatic {
					PackAdmission::Saved(purchase, risk)
				} else {
					PackAdmission::Covered
				});
			}
			let balance = credit_balance(&mut tx, wallet_id, at.timestamp_millis()).await?;
			if balance.available >= self.usage.pricing.credit_buckets[&wallet.bucket].top_up_below {
				tx.commit().await?;
				return Ok(PackAdmission::Skip);
			}
			auto_trigger = Some(digest.to_vec());
			billing_text(selection)?
		} else {
			input.pack.into()
		};
		let complimentary: bool = account.try_get("complimentary")?;
		let customer = if complimentary {
			String::new()
		} else {
			let customer: Option<Vec<u8>> = account.try_get("customer_id")?;
			let card: Option<Vec<u8>> = account.try_get("card_summary")?;
			billing_text(
				customer
					.filter(|_| card.is_some())
					.ok_or_else(|| invalid("billing requires a saved card"))?,
			)?
		};
		if !complimentary && self.provider.is_none() {
			return Err(invalid("billing payment provider is not configured"));
		}
		let (bucket, pack) = self
			.usage
			.pricing
			.credit_buckets
			.get(&wallet.bucket)
			.and_then(|bucket| bucket.packs.get(&pack_key).map(|pack| (bucket, pack)))
			.ok_or_else(|| {
				invalid(format!(
					"credit pack {:?} is not in db3/billing.json credits.{}",
					pack_key, wallet.bucket
				))
			})?;
		let purchase = SavedPack {
			id: ulid::Ulid::new().to_string(),
			customer,
			description: format!("{}: {}", bucket.label, pack.credits),
			currency: self.usage.pricing.currency.clone(),
			amount: pack.amount,
			reference: None,
			payment: purchase_result(InvoiceStatus::Pending, None),
			pack: pack_key,
			wallet: wallet.wallet.clone(),
			bucket: wallet.bucket.clone(),
			automatic: auto_trigger.is_some(),
		};
		sqlx::query("INSERT INTO db3_billing_credit_purchases
			(id,account_id,request_key,pack_key,customer_id,state,amount,currency,wallet,bucket,credits,description,created_ms,auto_trigger)
			VALUES (?,?,?,?,?,'pending',?,?,?,?,?,?,?,?)")
			.bind(&purchase.id).bind(&risk.account_id).bind(key).bind(&purchase.pack).bind(&purchase.customer)
			.bind(purchase.amount).bind(&purchase.currency).bind(&wallet.wallet).bind(&wallet.bucket).bind(pack.credits)
			.bind(&purchase.description).bind(at.timestamp_millis()).bind(auto_trigger).execute(&mut *tx).await?;
		tx.commit().await?;
		Ok(PackAdmission::Saved(purchase, risk))
	}
}

/// Decodes a saved off-session receipt, including the originating wallet and pack.
fn read_saved_pack(row: &MySqlRow) -> Result<SavedPack, BillingError> {
	Ok(SavedPack {
		id: billing_text(row.try_get("id")?)?,
		customer: billing_text(row.try_get("customer_id")?)?,
		description: billing_text(row.try_get("description")?)?,
		currency: billing_text(row.try_get("currency")?)?,
		amount: row.try_get("amount")?,
		reference: row
			.try_get::<Option<Vec<u8>>, _>("provider_id")?
			.map(billing_text)
			.transpose()?,
		payment: purchase_result(
			InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?,
			row.try_get::<Option<Vec<u8>>, _>("pay_url")?
				.map(billing_text)
				.transpose()?,
		),
		pack: billing_text(row.try_get("pack_key")?)?,
		wallet: billing_text(row.try_get("wallet")?)?,
		bucket: billing_text(row.try_get("bucket")?)?,
		automatic: row.try_get("automatic")?,
	})
}

/// Applies a direct or verified outcome under the account lock without regranting a reversed purchase.
pub(super) async fn store_pack_payment(
	tx: &mut Transaction<'_, MySql>,
	owner: &str,
	id: &str,
	payment: &InvoicePayment,
	at: DateTime<Utc>,
) -> Result<PackPayment, BillingError> {
	let row = sqlx::query(
		"SELECT state,provider_id,pay_url,wallet,bucket,credits
		FROM db3_billing_credit_purchases WHERE id=? FOR UPDATE",
	)
	.bind(id)
	.fetch_one(&mut **tx)
	.await?;
	let reference: Option<Vec<u8>> = row.try_get("provider_id")?;
	if reference
		.as_deref()
		.is_some_and(|stored| stored != payment.provider_id.as_bytes())
	{
		return Err(invalid(
			"provider changed the reference of an existing pack purchase",
		));
	}
	let mut state = InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?;
	if matches!(
		state,
		InvoiceStatus::Paid | InvoiceStatus::Refunded | InvoiceStatus::Disputed
	) {
		return Ok(purchase_result(state, None));
	}
	if state != InvoiceStatus::Failed || payment.status == InvoiceStatus::Paid {
		state = payment.status;
	}
	let mut pay_url = match &payment.pay_url {
		Some(url) => Some(url.clone()),
		None => row
			.try_get::<Option<Vec<u8>>, _>("pay_url")?
			.map(billing_text)
			.transpose()?,
	};
	let paid_at = if state == InvoiceStatus::Paid {
		let millis = at.timestamp_millis();
		pay_url = None;
		let wallet = Wallet {
			owner_id: owner.into(),
			wallet: billing_text(row.try_get("wallet")?)?,
			bucket: billing_text(row.try_get("bucket")?)?,
		};
		let wallet_id = lock_credit_wallet(tx, &wallet, true, millis)
			.await?
			.ok_or_else(|| invalid("could not open the funded wallet"))?;
		grant_paid_pack(tx, wallet_id, id, row.try_get("credits")?).await?;
		Some(millis)
	} else {
		None
	};
	sqlx::query("UPDATE db3_billing_credit_purchases SET state=?,provider_id=?,pay_url=?,paid_ms=? WHERE id=?")
		.bind(state.as_str()).bind(&payment.provider_id).bind(&pay_url).bind(paid_at).bind(id).execute(&mut **tx).await?;
	Ok(purchase_result(state, pay_url))
}

/// Maps a terminal reversal to a failed purchase while history retains the reversal state.
fn purchase_result(state: InvoiceStatus, pay_url: Option<String>) -> PackPayment {
	match state {
		InvoiceStatus::Paid => PackPayment {
			status: state,
			pay_url: None,
		},
		InvoiceStatus::Pending | InvoiceStatus::Failed => PackPayment {
			status: state,
			pay_url,
		},
		InvoiceStatus::Refunded | InvoiceStatus::Disputed => PackPayment {
			status: InvoiceStatus::Failed,
			pay_url: None,
		},
	}
}
