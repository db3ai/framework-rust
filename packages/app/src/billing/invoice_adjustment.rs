//! Applies verified refunds, disputes and fraud warnings to saved meter invoices.

use serde::Deserialize;
use sqlx::{MySqlConnection, Row};

use super::{
	invalid, invoicing::billing_text, usage::valid_reference, BillingError, InvoiceStatus,
	Invoicing,
};

/// A verified payment provider update after the initial collection attempt.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvoiceAdjustment {
	Refunded,
	Disputed,
	FraudWarning,
}

impl Invoicing<'_> {
	/// Records a verified reversal for the matching customer and suspends the account for a dispute or fraud warning.
	pub async fn apply_verified_adjustment(
		&self,
		customer: &str,
		provider_id: &str,
		adjustment: InvoiceAdjustment,
	) -> Result<(), BillingError> {
		let Some((account, id)) = self.verified_invoice(customer, provider_id).await? else {
			return Ok(());
		};
		let (state, reason) = match adjustment {
			InvoiceAdjustment::Refunded => (InvoiceStatus::Refunded, None),
			InvoiceAdjustment::Disputed => (InvoiceStatus::Disputed, Some("dispute")),
			InvoiceAdjustment::FraudWarning => (InvoiceStatus::Disputed, Some("fraud_warning")),
		};
		// The invoice reversal and associated suspension must commit together.
		let mut tx = self.usage.database.pool().begin().await?;
		lock_invoice_account(&mut tx, &account).await?;
		store_invoice_adjustment(&mut tx, &account, &id, state, reason).await?;
		tx.commit().await?;
		Ok(())
	}

	/// Resolves a verified provider object only for its frozen customer route.
	pub(super) async fn verified_invoice(
		&self,
		customer: &str,
		provider_id: &str,
	) -> Result<Option<(String, String)>, BillingError> {
		if !valid_reference(customer) || !valid_reference(provider_id) {
			return Err(invalid(
				"billing requires a verified customer and invoice reference",
			));
		}
		let row = sqlx::query("SELECT account_id,id FROM db3_billing_invoices WHERE provider_id=? AND routed_customer_id=?")
			.bind(provider_id).bind(customer).fetch_optional(self.usage.database.executor()).await?;
		row.map(|row| {
			Ok((
				billing_text(row.try_get("account_id")?)?,
				billing_text(row.try_get("id")?)?,
			))
		})
		.transpose()
	}
}

/// Updates the reversal and any account hold using the caller's lock.
pub(super) async fn store_invoice_adjustment(
	connection: &mut MySqlConnection,
	account: &str,
	id: &str,
	state: InvoiceStatus,
	reason: Option<&str>,
) -> Result<(), BillingError> {
	sqlx::query("UPDATE db3_billing_invoices SET state=? WHERE id=?")
		.bind(state.as_str())
		.bind(id)
		.execute(&mut *connection)
		.await?;
	if let Some(reason) = reason {
		sqlx::query("UPDATE db3_billing_invoice_accounts SET standing='suspended',suspension_reason=? WHERE id=?")
			.bind(reason).bind(account).execute(connection).await?;
	}
	Ok(())
}

/// Takes the common account lock before any of its invoice rows change.
pub(super) async fn lock_invoice_account(
	connection: &mut MySqlConnection,
	account: &str,
) -> Result<(), BillingError> {
	sqlx::query("SELECT id FROM db3_billing_invoice_accounts WHERE id=? FOR UPDATE")
		.bind(account)
		.fetch_one(connection)
		.await?;
	Ok(())
}
