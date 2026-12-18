//! Resolves paid-work admission from saved cards, account standing and metered spend.

use chrono::{DateTime, Datelike, Days, Months, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlConnection, Row};

use super::{
	invalid,
	invoicing::billing_text,
	pricing::MAX_AMOUNT,
	usage::{date_from_storage, month_start, valid_reference},
	BillingError, InvoiceStatus, Invoicing, Period,
};

/// Effective standing of one billed owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
	None,
	Active,
	PastDue,
	Suspended,
}

impl AccountStatus {
	/// Reads the stored standing before applying the configured grace period.
	pub(super) fn from_storage(value: &str) -> Result<Self, BillingError> {
		match value {
			"none" => Ok(Self::None),
			"active" => Ok(Self::Active),
			"past_due" => Ok(Self::PastDue),
			"suspended" => Ok(Self::Suspended),
			_ => Err(invalid("unknown stored billing standing")),
		}
	}
}

/// Display information supplied by a verified card provider.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CardSummary {
	pub brand: String,
	pub last4: String,
	pub exp_month: u32,
	pub exp_year: u32,
}

/// The owner's current billing standing, metered spend and limit.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountStanding {
	pub owner_id: String,
	pub status: AccountStatus,
	pub card: Option<CardSummary>,
	pub month_to_date: u64,
	pub spend_limit: Option<u64>,
	pub grace_ends_at: Option<DateTime<Utc>>,
	pub complimentary: bool,
}

/// Why an owner cannot start or resize a paid resource.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpendDenial {
	NoCard,
	Suspended,
	SpendLimit,
}

/// Admission outcome and the metered amounts used to decide it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SpendCheck {
	pub allowed: bool,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub reason: Option<SpendDenial>,
	pub month_to_date: u64,
	pub projected: i64,
	pub spend_limit: Option<u64>,
}

impl Invoicing<'_> {
	/// Saves a verified customer's card display and keeps its current standing.
	pub async fn save_verified_card(
		&self,
		owner: &str,
		customer: &str,
		card: &CardSummary,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !valid_reference(customer) || !valid_card_summary(card) {
			return Err(invalid("invalid verified billing card"));
		}
		self.ensure_account(owner, at).await?;
		let snapshot = serde_json::to_string(card)
			.map_err(|error| invalid(format!("write billing card summary: {error}")))?;
		sqlx::query("UPDATE db3_billing_invoice_accounts
			SET customer_id=?,card_summary=?,standing=IF(standing='none','active',standing) WHERE owner_id=?")
			.bind(customer).bind(snapshot).bind(owner).execute(self.usage.database.executor()).await?;
		Ok(())
	}

	/// Removes the matching customer's card while keeping invoice history and standing.
	pub async fn remove_verified_card(
		&self,
		owner: &str,
		customer: &str,
	) -> Result<(), BillingError> {
		if !valid_reference(owner) || !valid_reference(customer) {
			return Err(invalid("billing requires an owner and verified customer"));
		}
		sqlx::query("UPDATE db3_billing_invoice_accounts SET card_summary=NULL WHERE owner_id=? AND customer_id=?")
			.bind(owner).bind(customer).execute(self.usage.database.executor()).await?;
		Ok(())
	}

	/// Overrides the owner's spend limit, or restores the default policy with None.
	pub async fn set_spend_limit(
		&self,
		owner: &str,
		limit: Option<u64>,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if limit.is_some_and(|limit| limit > MAX_AMOUNT) {
			return Err(invalid(
				"billing spend limit must be a nonnegative minor-unit amount",
			));
		}
		self.ensure_account(owner, at).await?;
		sqlx::query("UPDATE db3_billing_invoice_accounts SET spend_limit=? WHERE owner_id=?")
			.bind(limit)
			.bind(owner)
			.execute(self.usage.database.executor())
			.await?;
		Ok(())
	}

	/// Reports effective standing and the same month-to-date amount as the usage preview.
	pub async fn standing(
		&self,
		owner: &str,
		at: DateTime<Utc>,
	) -> Result<AccountStanding, BillingError> {
		let mut account = self.read_standing(owner, at).await?;
		account.month_to_date = self.usage.preview(owner, at).await?.amount;
		Ok(account)
	}

	/// Checks a saved card and account standing without reading usage or calling a provider.
	pub async fn has_billing(&self, owner: &str, at: DateTime<Utc>) -> Result<bool, BillingError> {
		let account = self.read_standing(owner, at).await?;
		if account.complimentary {
			return Ok(account.status != AccountStatus::Suspended);
		}
		Ok(account.card.is_some()
			&& matches!(
				account.status,
				AccountStatus::Active | AccountStatus::PastDue
			))
	}

	/// Checks whether this owner can take on a signed monthly change, such as a server resize.
	pub async fn check_spend(
		&self,
		owner: &str,
		monthly: i64,
		at: DateTime<Utc>,
	) -> Result<SpendCheck, BillingError> {
		if monthly.unsigned_abs() > MAX_AMOUNT {
			return Err(invalid(
				"billing monthly change must be a safe minor-unit amount",
			));
		}
		let account = self.read_standing(owner, at).await?;
		let start = month_start(at)?;
		let month = Period {
			start,
			end: start
				.checked_add_months(Months::new(1))
				.ok_or_else(|| invalid("invalid billing month"))?,
		};
		let (spans, uses) = self
			.usage
			.snapshot(self.usage.database.pool(), owner, &month)
			.await?;
		let prices = &self.usage.pricing;
		let total = prices.preview(month, &spans, &uses)?.amount;
		let month_to_date = prices
			.preview(Period { start, end: at }, &spans, &uses)?
			.amount;
		let fee = if total == 0 && monthly > 0 {
			prices.fee.as_ref().map_or(0, |fee| fee.amount)
		} else {
			0
		};
		let projected = total as i64 + monthly + fee as i64;
		if projected > MAX_AMOUNT as i64 {
			return Err(invalid(
				"billing projected spend exceeds the portable integer range",
			));
		}
		let mut spend_limit = account.spend_limit;
		let reason = if account.complimentary && account.status != AccountStatus::Suspended {
			spend_limit = None;
			None
		} else if !account.complimentary && account.card.is_none() {
			Some(SpendDenial::NoCard)
		} else if account.status == AccountStatus::Suspended {
			Some(SpendDenial::Suspended)
		} else if spend_limit.is_some_and(|limit| projected > limit as i64) {
			Some(SpendDenial::SpendLimit)
		} else {
			None
		};
		Ok(SpendCheck {
			allowed: reason.is_none(),
			reason,
			month_to_date,
			projected,
			spend_limit,
		})
	}

	/// Resolves standing and recognizes first payments from invoices predating the account expansion.
	async fn read_standing(
		&self,
		owner: &str,
		at: DateTime<Utc>,
	) -> Result<AccountStanding, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		let pricing = &self.usage.pricing;
		let mut account = AccountStanding {
			owner_id: owner.into(),
			status: AccountStatus::None,
			card: None,
			month_to_date: 0,
			spend_limit: Some(pricing.new_account_spend_limit),
			grace_ends_at: None,
			complimentary: false,
		};
		let row = sqlx::query("SELECT a.standing,a.card_summary,a.past_due_ms,a.spend_limit,a.complimentary,
			CAST((a.first_paid_ms IS NOT NULL OR EXISTS (SELECT 1 FROM db3_billing_invoices i WHERE i.account_id=a.id AND i.paid_ms IS NOT NULL)) AS SIGNED) AS has_paid
			FROM db3_billing_invoice_accounts a WHERE a.owner_id=?")
			.bind(owner).fetch_optional(self.usage.database.executor()).await?;
		let Some(row) = row else {
			return Ok(account);
		};
		account.status = AccountStatus::from_storage(&billing_text(row.try_get("standing")?)?)?;
		account.complimentary = row.try_get("complimentary")?;
		account.card = row
			.try_get::<Option<Vec<u8>>, _>("card_summary")?
			.map(|bytes| {
				serde_json::from_slice(&bytes)
					.map_err(|error| invalid(format!("read billing card summary: {error}")))
			})
			.transpose()?;
		account.spend_limit = match row.try_get::<Option<u64>, _>("spend_limit")? {
			Some(limit) => Some(limit),
			None if row.try_get::<i64, _>("has_paid")? != 0 => None,
			None => account.spend_limit,
		};
		let past_due = row
			.try_get::<Option<i64>, _>("past_due_ms")?
			.map(date_from_storage)
			.transpose()?;
		(account.status, account.grace_ends_at) =
			effective_standing(account.status, past_due, pricing.grace_days, at);
		Ok(account)
	}
}

/// Validates display details shared by verified events and direct setup.
pub(super) fn valid_card_summary(card: &CardSummary) -> bool {
	valid_reference(&card.brand)
		&& card.brand.chars().count() <= 40
		&& card.last4.len() == 4
		&& card.last4.bytes().all(|byte| byte.is_ascii_digit())
		&& (1..=12).contains(&card.exp_month)
		&& (1..=9999).contains(&card.exp_year)
}

/// Resolves the same grace deadline for resource provisioning and credit admission.
pub(super) fn effective_standing(
	mut status: AccountStatus,
	past_due: Option<DateTime<Utc>>,
	days: u64,
	at: DateTime<Utc>,
) -> (AccountStatus, Option<DateTime<Utc>>) {
	let mut ends_at = None;
	if status == AccountStatus::PastDue {
		ends_at = past_due
			.and_then(|date| date.checked_add_days(Days::new(days)))
			.filter(|date| date.year() <= 9999);
		if ends_at.is_some_and(|end| at >= end) {
			status = AccountStatus::Suspended;
		}
	}
	(status, ends_at)
}

/// Updates admission in the invoice's transaction while holding the account lock.
pub(super) async fn update_invoice_standing(
	connection: &mut MySqlConnection,
	account: &str,
	status: InvoiceStatus,
	at: DateTime<Utc>,
) -> Result<(), BillingError> {
	match status {
		InvoiceStatus::Failed => {
			sqlx::query(
				"UPDATE db3_billing_invoice_accounts SET standing='past_due',past_due_ms=?
				WHERE id=? AND standing='active'",
			)
			.bind(at.timestamp_millis())
			.bind(account)
			.execute(connection)
			.await?;
		}
		InvoiceStatus::Paid => {
			sqlx::query("UPDATE db3_billing_invoice_accounts SET first_paid_ms=? WHERE id=? AND first_paid_ms IS NULL")
				.bind(at.timestamp_millis()).bind(account).execute(&mut *connection).await?;
			sqlx::query(
				"UPDATE db3_billing_invoice_accounts SET standing='active',past_due_ms=NULL
				WHERE id=? AND standing='past_due'
				AND NOT EXISTS (SELECT 1 FROM db3_billing_invoices WHERE account_id=? AND state='failed')",
			)
			.bind(account)
			.bind(account)
			.execute(connection)
			.await?;
		}
		_ => {}
	}
	Ok(())
}
