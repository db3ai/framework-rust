//! Applies an owner's active plan to its metered price and credit allowances.

use std::collections::BTreeSet;

use chrono::{DateTime, Months, Timelike, Utc};
use sqlx::{MySql, Transaction};

use super::{
	credit_allowance::store_allowance, credits::lock_credit_wallet, invalid,
	invoicing::billing_text, usage::valid_reference, BillingError, CreditAllowance, Invoicing,
	Usage, Wallet,
};

const PLAN_RESOURCE: &str = "plan";

/// Selects a plan or cancels future billing and allowances for the authorized owner.
pub struct PlanSelection<'a> {
	pub owner_id: &'a str,
	pub plan: Option<&'a str>,
	pub bill_from: Option<DateTime<Utc>>,
}

impl Invoicing<'_> {
	/// Reads the active plan for an authorized billing owner.
	pub async fn plan(&self, owner: &str) -> Result<Option<String>, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		let key: Option<Option<Vec<u8>>> = sqlx::query_scalar(
			"SELECT plan_key FROM db3_billing_invoice_accounts WHERE owner_id=?",
		)
		.bind(owner)
		.fetch_optional(self.usage.database.executor())
		.await?;
		key.flatten().map(billing_text).transpose()
	}

	/// Changes the recurring price and allowances while retaining credits already issued.
	pub async fn set_plan(
		&self,
		selection: PlanSelection<'_>,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if let Some(key) = selection.plan {
			if !self.usage.pricing.plans.contains_key(key) {
				return Err(invalid(format!(
					"billing plan {key:?} is not in db3/billing.json plans"
				)));
			}
		}
		self.ensure_account(selection.owner_id, at).await?;
		// The plan choice, usage span and allowance settings must commit together.
		let mut tx = self.usage.database.pool().begin().await?;
		let account: Vec<u8> = sqlx::query_scalar(
			"SELECT id FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE",
		)
		.bind(selection.owner_id)
		.fetch_one(&mut *tx)
		.await?;
		self.store_plan(&mut tx, &billing_text(account)?, selection, at)
			.await?;
		tx.commit().await?;
		Ok(())
	}

	/// Stores plan effects in the caller's locked account transaction.
	pub(super) async fn store_plan(
		&self,
		tx: &mut Transaction<'_, MySql>,
		account: &str,
		selection: PlanSelection<'_>,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		let plans = &self.usage.pricing.plans;
		let next = selection.plan.and_then(|key| plans.get(key));
		let previous: Option<Vec<u8>> =
			sqlx::query_scalar("SELECT plan_key FROM db3_billing_invoice_accounts WHERE id=?")
				.bind(account)
				.fetch_one(&mut **tx)
				.await?;
		let previous = previous.map(billing_text).transpose()?;
		let previous = previous.as_deref().and_then(|key| plans.get(key));
		let start = next.and(selection.bill_from).unwrap_or(at);
		Usage::store_span(
			&mut **tx,
			selection.owner_id,
			PLAN_RESOURCE,
			next.map(|plan| plan.price.as_str()),
			start,
		)
		.await?;
		let keys: BTreeSet<_> = previous
			.into_iter()
			.chain(next)
			.flat_map(|plan| plan.credits.keys())
			.collect();
		let now = at.timestamp_millis();
		for bucket in keys {
			let allowance = next
				.and_then(|plan| plan.credits.get(bucket))
				.map(|credits| CreditAllowance {
					credits: *credits,
					anchor: None,
					prorated: false,
				});
			let wallet = Wallet {
				owner_id: selection.owner_id.into(),
				wallet: String::new(),
				bucket: bucket.clone(),
			};
			if let Some(id) = lock_credit_wallet(tx, &wallet, allowance.is_some(), now).await? {
				store_allowance(tx, id, now, allowance.as_ref()).await?;
			}
		}
		sqlx::query("UPDATE db3_billing_invoice_accounts SET plan_key=? WHERE id=?")
			.bind(selection.plan)
			.bind(account)
			.execute(&mut **tx)
			.await?;
		Ok(())
	}
}

/// Advances the paid-through date by a UTC month and keeps its minute, clamping a short month.
pub(super) fn next_plan_month(paid: DateTime<Utc>) -> Result<DateTime<Utc>, BillingError> {
	paid.with_second(0)
		.and_then(|at| at.with_nanosecond(0))
		.and_then(|at| at.checked_add_months(Months::new(1)))
		.ok_or_else(|| invalid("invalid date for the next plan month"))
}
