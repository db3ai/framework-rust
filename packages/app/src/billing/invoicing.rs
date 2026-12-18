//! Freezes metered invoices and collects them through a host-supplied payment adapter.

use std::{future::Future, pin::Pin};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlConnection, Row};

use crate::db::Database;

use super::{
	account_standing::update_invoice_standing,
	invalid,
	invoice_adjustment::lock_invoice_account,
	invoice_schema,
	usage::{date_from_storage, valid_reference},
	BillingError, InvoiceLine, Period, Usage,
};

/// Collection state of a saved metered invoice.
#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InvoiceStatus {
	Pending,
	Paid,
	Failed,
	Refunded,
	Disputed,
}

impl InvoiceStatus {
	/// Returns the stable value used by native invoice storage.
	pub(super) fn as_str(self) -> &'static str {
		match self {
			Self::Pending => "pending",
			Self::Paid => "paid",
			Self::Failed => "failed",
			Self::Refunded => "refunded",
			Self::Disputed => "disputed",
		}
	}

	/// Rejects unrecognized invoice states when loading persisted records.
	pub(super) fn from_storage(value: &str) -> Result<Self, BillingError> {
		match value {
			"pending" => Ok(Self::Pending),
			"paid" => Ok(Self::Paid),
			"failed" => Ok(Self::Failed),
			"refunded" => Ok(Self::Refunded),
			"disputed" => Ok(Self::Disputed),
			_ => Err(invalid("unknown stored invoice status")),
		}
	}
}

/// Context for the provider's payment risk checks.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvoiceRisk {
	pub account_id: String,
	pub account_created_at: DateTime<Utc>,
}

/// Frozen provider inputs for one billed account and month.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvoiceCharge {
	pub customer_id: String,
	pub currency: String,
	pub lines: Vec<InvoiceLine>,
	pub description: String,
	pub idempotency_key: String,
	pub risk: InvoiceRisk,
	/// Provider reference of a saved draft or pending payment.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub provider_id: Option<String>,
	/// Checkpoint a new provider draft before adding items or attempting payment.
	#[serde(skip)]
	pub draft_binding: Option<InvoiceDraftBinding>,
}

/// Owns the database checkpoint used to bind an issued invoice to one provider draft.
pub struct InvoiceDraftBinding {
	database: Database,
	table: &'static str,
	id: String,
}

impl InvoiceDraftBinding {
	/// Targets the saved pack receipt using the ordinary invoice draft checkpoint.
	pub(super) fn for_pack(database: Database, id: String) -> Self {
		Self {
			database,
			table: "db3_billing_credit_purchases",
			id,
		}
	}

	/// Keeps the first provider reference even if two collection attempts overlap.
	pub async fn bind(&self, reference: &str) -> Result<(), BillingError> {
		if !valid_reference(reference) {
			return Err(invalid("invalid provider invoice reference"));
		}
		let pool = self.database.pool();
		let update = format!(
			"UPDATE {} SET provider_id=? WHERE id=? AND provider_id IS NULL",
			self.table
		);
		sqlx::query(&update)
			.bind(reference)
			.bind(&self.id)
			.execute(pool)
			.await?;
		let select = format!("SELECT provider_id FROM {} WHERE id=?", self.table);
		let stored: Option<Vec<u8>> = sqlx::query_scalar(&select)
			.bind(&self.id)
			.fetch_one(pool)
			.await?;
		if stored.as_deref() != Some(reference.as_bytes()) {
			return Err(invalid(
				"provider changed the reference of an existing invoice",
			));
		}
		Ok(())
	}
}

/// A provider's stable payment reference and its current outcome.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvoicePayment {
	pub provider_id: String,
	pub status: InvoiceStatus,
	pub pay_url: Option<String>,
}

impl InvoicePayment {
	/// Checks a direct provider response before it can change a saved purchase or invoice.
	pub(super) fn validate(&self) -> Result<(), BillingError> {
		if matches!(
			self.status,
			InvoiceStatus::Refunded | InvoiceStatus::Disputed
		) {
			return Err(invalid("unexpected invoice payment status"));
		}
		if !valid_reference(&self.provider_id)
			|| self
				.pay_url
				.as_ref()
				.is_some_and(|url| url.chars().count() > 2048)
		{
			return Err(invalid("invalid invoice payment reference"));
		}
		Ok(())
	}
}

/// Collects one metered invoice. The adapter must use the same provider object
/// for a repeated idempotency key, even if calls overlap or the first response is lost.
pub trait InvoiceProvider: Send + Sync {
	/// Exposes a provider's optional customer and hosted payment page operations.
	fn hosted_billing(&self) -> Option<&dyn super::HostedBillingProvider> {
		None
	}

	/// Sends a saved invoice and awaits its current outcome.
	fn charge_invoice(
		&self,
		charge: InvoiceCharge,
	) -> Pin<Box<dyn Future<Output = Result<InvoicePayment, BillingError>> + Send + '_>>;
}

/// One owner-visible invoice with the original amount and itemized usage.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Invoice {
	pub id: String,
	pub period_start: DateTime<Utc>,
	pub state: InvoiceStatus,
	pub amount: u64,
	pub currency: String,
	pub lines: Vec<InvoiceLine>,
	pub pay_url: Option<String>,
	pub complimentary: bool,
	pub paid_at: Option<DateTime<Utc>>,
	pub created_at: DateTime<Utc>,
}

/// Counts a batch's complimentary or provider-handled invoices and reported failures.
#[derive(Default, Serialize)]
pub struct InvoiceTally {
	pub invoiced: usize,
	pub failed: usize,
}

/// Closes metered periods using the same store and catalogue as the usage service.
pub struct Invoicing<'a> {
	pub(super) usage: &'a Usage,
	pub(super) provider: Option<&'a dyn InvoiceProvider>,
	pub(super) plan_started: Option<super::paid_plan::PlanListener<'a>>,
}

/// A newly settled invoice, or a frozen invoice that still needs a provider outcome.
enum Issued {
	Settled(InvoiceStatus),
	Collect(String, InvoiceCharge),
}

impl<'a> Invoicing<'a> {
	/// Composes billing with the application's optional payment provider.
	pub fn new(usage: &'a Usage, provider: Option<&'a dyn InvoiceProvider>) -> Self {
		Self {
			usage,
			provider,
			plan_started: None,
		}
	}

	/// Installs the additive invoice tables in the application's migration role.
	pub async fn install(database: &Database) -> Result<(), BillingError> {
		invoice_schema::install(database).await
	}

	/// Associates an owner with a customer already verified by the host's payment adapter.
	pub async fn set_customer(
		&self,
		owner: &str,
		customer: &str,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !valid_reference(customer) {
			return Err(invalid("billing requires a valid provider customer"));
		}
		self.ensure_account(owner, at).await?;
		sqlx::query(
			"UPDATE db3_billing_invoice_accounts
			SET card_summary=IF(customer_id=?,card_summary,NULL),customer_id=? WHERE owner_id=?",
		)
		.bind(customer)
		.bind(customer)
		.bind(owner)
		.execute(self.usage.database.executor())
		.await?;
		Ok(())
	}

	/// Waives payment on subsequently issued invoices for one billed owner.
	pub async fn set_complimentary(
		&self,
		owner: &str,
		enabled: bool,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		self.ensure_account(owner, at).await?;
		sqlx::query("UPDATE db3_billing_invoice_accounts SET complimentary=? WHERE owner_id=?")
			.bind(enabled)
			.bind(owner)
			.execute(self.usage.database.executor())
			.await?;
		Ok(())
	}

	/// Reserves a stable account and idempotency namespace for this owner.
	pub(super) async fn ensure_account(
		&self,
		owner: &str,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		sqlx::query(
			"INSERT INTO db3_billing_invoice_accounts(id,owner_id,created_ms)
			VALUES (?,?,?) ON DUPLICATE KEY UPDATE id=id",
		)
		.bind(ulid::Ulid::new().to_string())
		.bind(owner)
		.bind(at.timestamp_millis())
		.execute(self.usage.database.executor())
		.await?;
		Ok(())
	}

	/// Saves and collects at most one usage invoice per owner and UTC start month.
	pub async fn invoice_period(
		&self,
		period: Period,
		at: DateTime<Utc>,
	) -> Result<InvoiceTally, BillingError> {
		if period.end <= period.start {
			return Err(invalid("billing period must have a positive duration"));
		}
		let month = period.start.format("%Y-%m").to_string();
		let mut tally = InvoiceTally::default();
		for owner in self.period_owners(&period, &month).await? {
			let status = match self.issue(&owner, &month, &period, at).await? {
				None => continue,
				Some(Issued::Settled(status)) => status,
				Some(Issued::Collect(id, charge)) => {
					let provider = self
						.provider
						.ok_or_else(|| invalid("no invoice payment provider is configured"))?;
					let account = charge.risk.account_id.clone();
					let payment = provider.charge_invoice(charge).await?;
					self.save_outcome(&account, &id, &payment, at).await?;
					payment.status
				}
			};
			match status {
				InvoiceStatus::Paid | InvoiceStatus::Pending => tally.invoiced += 1,
				InvoiceStatus::Failed => tally.failed += 1,
				InvoiceStatus::Refunded | InvoiceStatus::Disputed => {
					return Err(invalid("unexpected initial invoice result"))
				}
			}
		}
		Ok(tally)
	}

	/// Includes pending invoices even if their historical usage has been archived.
	async fn period_owners(
		&self,
		period: &Period,
		month: &str,
	) -> Result<Vec<String>, BillingError> {
		let rows: Vec<Vec<u8>> = sqlx::query_scalar("SELECT owner_id FROM db3_billing_meter_spans
			WHERE started_ms<? AND (ended_ms IS NULL OR ended_ms>?)
			UNION SELECT owner_id FROM db3_billing_meter_uses WHERE recorded_ms>=? AND recorded_ms<?
			UNION SELECT a.owner_id FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
			WHERE i.month=? AND i.state='pending' ORDER BY owner_id")
			.bind(period.end.timestamp_millis())
			.bind(period.start.timestamp_millis())
			.bind(period.start.timestamp_millis())
			.bind(period.end.timestamp_millis())
			.bind(month)
			.fetch_all(self.usage.database.executor()).await?;
		rows.into_iter().map(billing_text).collect()
	}

	/// Commits the first usage and routing decision before calling the provider.
	async fn issue(
		&self,
		owner: &str,
		month: &str,
		period: &Period,
		at: DateTime<Utc>,
	) -> Result<Option<Issued>, BillingError> {
		self.ensure_account(owner, at).await?;
		// The account lock prevents competing closes from freezing different amounts or routes for this month.
		let mut tx = self.usage.database.pool().begin().await?;
		let account = sqlx::query(
			"SELECT id,customer_id,complimentary,created_ms
			FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE",
		)
		.bind(owner)
		.fetch_one(&mut *tx)
		.await?;
		let account_id = billing_text(account.try_get("id")?)?;
		let account_created_at = date_from_storage(account.try_get("created_ms")?)?;
		let existing = sqlx::query(
			"SELECT id,state,currency,line_items,routed_customer_id,provider_id FROM db3_billing_invoices
			WHERE account_id=? AND month=? FOR UPDATE",
		)
		.bind(&account_id)
		.bind(month)
		.fetch_optional(&mut *tx)
		.await?;

		let (id, customer_id, currency, lines, provider_id) = if let Some(row) = existing {
			if InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?
				!= InvoiceStatus::Pending
			{
				return Ok(None);
			}
			let customer_id = billing_text(row.try_get("routed_customer_id")?)?;
			let lines = invoice_lines(row.try_get("line_items")?)?;
			(
				billing_text(row.try_get("id")?)?,
				customer_id,
				billing_text(row.try_get("currency")?)?,
				lines,
				row.try_get::<Option<Vec<u8>>, _>("provider_id")?
					.map(billing_text)
					.transpose()?,
			)
		} else {
			let preview = self
				.usage
				.preview_period(
					&mut *tx,
					owner,
					Period {
						start: period.start,
						end: period.end,
					},
				)
				.await?;
			if preview.amount == 0 {
				return Ok(None);
			}
			let id = ulid::Ulid::new().to_string();
			let complimentary: bool = account.try_get("complimentary")?;
			let customer_id = account
				.try_get::<Option<Vec<u8>>, _>("customer_id")?
				.map(billing_text)
				.transpose()?;
			let (state, routed_customer_id, paid_at) = match (complimentary, customer_id.as_deref())
			{
				(true, _) => (InvoiceStatus::Paid, None, Some(at.timestamp_millis())),
				(false, None) => (InvoiceStatus::Failed, None, None),
				(false, Some(customer)) => (InvoiceStatus::Pending, Some(customer), None),
			};
			let snapshot = serde_json::to_string(&preview.lines)
				.map_err(|error| invalid(format!("write invoice lines: {error}")))?;
			sqlx::query("INSERT INTO db3_billing_invoices
				(id,account_id,month,period_start_ms,state,amount,currency,line_items,routed_customer_id,complimentary,paid_ms,created_ms)
				VALUES (?,?,?,?,?,?,?,?,?,?,?,?)")
				.bind(&id).bind(&account_id).bind(month).bind(period.start.timestamp_millis())
				.bind(state.as_str()).bind(preview.amount).bind(&preview.currency).bind(snapshot)
				.bind(routed_customer_id).bind(complimentary).bind(paid_at).bind(at.timestamp_millis())
				.execute(&mut *tx).await?;
			let Some(customer_id) = routed_customer_id else {
				update_invoice_standing(&mut tx, &account_id, state, at).await?;
				tx.commit().await?;
				return Ok(Some(Issued::Settled(state)));
			};
			(
				id,
				customer_id.to_owned(),
				preview.currency,
				preview.lines,
				None,
			)
		};

		tx.commit().await?;
		let draft_binding = Some(InvoiceDraftBinding {
			database: self.usage.database.clone(),
			table: "db3_billing_invoices",
			id: id.clone(),
		});
		Ok(Some(Issued::Collect(
			id,
			InvoiceCharge {
				customer_id,
				currency,
				lines,
				description: format!("Usage for {month}"),
				idempotency_key: format!("invoice:{account_id}:{month}"),
				risk: InvoiceRisk {
					account_id,
					account_created_at,
				},
				provider_id,
				draft_binding,
			},
		)))
	}

	/// Applies an authenticated adapter event for the matching customer and invoice.
	pub async fn apply_verified_payment(
		&self,
		customer: &str,
		payment: &InvoicePayment,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !matches!(payment.status, InvoiceStatus::Paid | InvoiceStatus::Failed) {
			return Err(invalid(
				"billing requires a customer and a final verified payment outcome",
			));
		}
		if let Some((account, id)) = self
			.verified_invoice(customer, &payment.provider_id)
			.await?
		{
			self.save_outcome(&account, &id, payment, at).await?;
		}
		Ok(())
	}

	/// Protects a confirmed payment and the provider object binding from a stale outcome.
	async fn save_outcome(
		&self,
		account: &str,
		id: &str,
		payment: &InvoicePayment,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		payment.validate()?;
		// Invoice results and admission standing commit together ahead of later responses for this account.
		let mut tx = self.usage.database.pool().begin().await?;
		lock_invoice_account(&mut tx, account).await?;
		self.store_invoice_outcome(&mut tx, account, id, payment, at)
			.await?;
		tx.commit().await?;
		Ok(())
	}

	/// Applies an invoice outcome using the caller's account lock and transaction.
	pub(super) async fn store_invoice_outcome(
		&self,
		connection: &mut MySqlConnection,
		account: &str,
		id: &str,
		payment: &InvoicePayment,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		let row =
			sqlx::query("SELECT state,provider_id FROM db3_billing_invoices WHERE id=? FOR UPDATE")
				.bind(id)
				.fetch_one(&mut *connection)
				.await?;
		let reference: Option<Vec<u8>> = row.try_get("provider_id")?;
		if reference.is_some_and(|reference| reference != payment.provider_id.as_bytes()) {
			return Err(invalid(
				"provider changed the reference of an existing invoice",
			));
		}
		let state = InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?;
		if state != InvoiceStatus::Pending
			&& !(state == InvoiceStatus::Failed && payment.status == InvoiceStatus::Paid)
		{
			// A decline webhook can save the state before collection receives the hosted payment URL.
			if let Some(url) = payment
				.pay_url
				.as_deref()
				.filter(|url| !url.is_empty() && state == InvoiceStatus::Failed)
			{
				sqlx::query("UPDATE db3_billing_invoices SET pay_url=? WHERE id=?")
					.bind(url)
					.bind(id)
					.execute(&mut *connection)
					.await?;
			}
			return Ok(());
		}
		sqlx::query(
			"UPDATE db3_billing_invoices
			SET state=?,provider_id=?,pay_url=COALESCE(NULLIF(?,''),pay_url),paid_ms=? WHERE id=?",
		)
		.bind(payment.status.as_str())
		.bind(&payment.provider_id)
		.bind(payment.pay_url.as_deref())
		.bind((payment.status == InvoiceStatus::Paid).then_some(at.timestamp_millis()))
		.bind(id)
		.execute(&mut *connection)
		.await?;
		update_invoice_standing(connection, account, payment.status, at).await
	}

	/// Reads up to 100 invoices for one owner, most recently issued first.
	pub async fn history(&self, owner: &str, limit: u32) -> Result<Vec<Invoice>, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		let rows = sqlx::query("SELECT i.id,i.period_start_ms,i.state,i.amount,i.currency,i.line_items,
			CASE WHEN i.state='paid' THEN NULL ELSE i.pay_url END AS pay_url,i.complimentary,i.paid_ms,i.created_ms
			FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
			WHERE a.owner_id=? ORDER BY i.created_ms DESC,i.id DESC LIMIT ?")
			.bind(owner).bind(limit.min(100)).fetch_all(self.usage.database.executor()).await?;
		rows.into_iter()
			.map(|row| {
				Ok(Invoice {
					id: billing_text(row.try_get("id")?)?,
					period_start: date_from_storage(row.try_get("period_start_ms")?)?,
					state: InvoiceStatus::from_storage(&billing_text(row.try_get("state")?)?)?,
					amount: row.try_get("amount")?,
					currency: billing_text(row.try_get("currency")?)?,
					lines: invoice_lines(row.try_get("line_items")?)?,
					pay_url: row
						.try_get::<Option<Vec<u8>>, _>("pay_url")?
						.map(billing_text)
						.transpose()?,
					complimentary: row.try_get("complimentary")?,
					paid_at: row
						.try_get::<Option<i64>, _>("paid_ms")?
						.map(date_from_storage)
						.transpose()?,
					created_at: date_from_storage(row.try_get("created_ms")?)?,
				})
			})
			.collect()
	}
}

/// Reads UTF-8 text from MariaDB columns that can report a binary type.
pub(super) fn billing_text(bytes: Vec<u8>) -> Result<String, BillingError> {
	String::from_utf8(bytes).map_err(|_| invalid("invalid stored billing text"))
}

/// Decodes the original JSON snapshot without consulting the current price catalogue.
fn invoice_lines(raw: &[u8]) -> Result<Vec<InvoiceLine>, BillingError> {
	serde_json::from_slice(raw)
		.map_err(|error| invalid(format!("read saved billing lines: {error}")))
}
