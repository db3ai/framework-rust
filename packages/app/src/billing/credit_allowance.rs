//! Calendar- or renewal-anchored allowances materialized by wallet activity.

use chrono::{DateTime, Datelike, Months, SecondsFormat, Utc};
use serde::{Serialize, Serializer};
use sqlx::{MySql, Transaction};

use super::credit_grants::insert_grant;
use super::{invalid, BillingError, CreditGrant, Credits, Wallet};

/// Credits granted once per calendar month or subscription period.
pub struct CreditAllowance {
	pub credits: u32,
	pub anchor: Option<DateTime<Utc>>,
	/// Prorates the first period based on the time remaining.
	pub prorated: bool,
}

/// The active monthly grant, remaining credits and expiry.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CreditMonth {
	pub credits: u32,
	pub left: u32,
	#[serde(serialize_with = "serialize_credit_time")]
	pub ends_at: DateTime<Utc>,
}

impl Credits {
	/// Configures a refill or cancels it while preserving grants already issued.
	pub async fn set_allowance(
		&self,
		wallet: &Wallet,
		allowance: Option<&CreditAllowance>,
	) -> Result<(), BillingError> {
		if allowance.is_some_and(|allowance| allowance.credits == 0) {
			return Err(invalid("monthly allowance requires positive credits"));
		}
		let Some(mut scope) = self.open_wallet(wallet, allowance.is_some()).await? else {
			return Ok(());
		};
		store_allowance(&mut scope.tx, scope.id, scope.now, allowance).await?;
		scope.tx.commit().await?;
		Ok(())
	}

	/// Stops future refills and keeps issued credits until their expiry.
	pub async fn pause_allowance(&self, wallet: &Wallet) -> Result<(), BillingError> {
		let Some(mut scope) = self.open_wallet(wallet, false).await? else {
			return Ok(());
		};
		sqlx::query(
			"UPDATE db3_credit_allowances SET paused_ms=? WHERE wallet_id=? AND paused_ms IS NULL",
		)
		.bind(scope.now)
		.bind(scope.id)
		.execute(&mut *scope.tx)
		.await?;
		scope.tx.commit().await?;
		Ok(())
	}

	/// Resumes refills and prorates an as-yet unissued grant for the remainder of this period.
	pub async fn resume_allowance(&self, wallet: &Wallet) -> Result<(), BillingError> {
		let Some(mut scope) = self.open_wallet(wallet, false).await? else {
			return Ok(());
		};
		let updated = sqlx::query(
			"UPDATE db3_credit_allowances SET paused_ms=NULL, started_ms=?, resumed=TRUE
			WHERE wallet_id=? AND paused_ms IS NOT NULL",
		)
		.bind(scope.now.div_euclid(1000) * 1000)
		.bind(scope.id)
		.execute(&mut *scope.tx)
		.await?;
		if updated.rows_affected() > 0 {
			top_up_allowance(&mut scope.tx, scope.id, scope.now).await?;
		}
		scope.tx.commit().await?;
		Ok(())
	}
}

/// Changes an allowance and saves its due grant while the caller holds the wallet lock.
pub(super) async fn store_allowance(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	now: i64,
	allowance: Option<&CreditAllowance>,
) -> Result<(), BillingError> {
	if let Some(allowance) = allowance {
		sqlx::query("INSERT INTO db3_credit_allowances(wallet_id,credits,anchor_ms,started_ms,prorated)
			VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE credits=VALUES(credits), anchor_ms=VALUES(anchor_ms), prorated=VALUES(prorated)")
			.bind(wallet).bind(allowance.credits).bind(allowance.anchor.map(|time| time.timestamp()*1000))
			.bind(now.div_euclid(1000)*1000).bind(allowance.prorated).execute(&mut **tx).await?;
		top_up_allowance(tx, wallet, now).await?;
	} else {
		sqlx::query("DELETE FROM db3_credit_allowances WHERE wallet_id=?")
			.bind(wallet)
			.execute(&mut **tx)
			.await?;
	}
	Ok(())
}

/// Issues at most one grant per wallet and period before the caller changes the wallet.
pub(super) async fn top_up_allowance(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	now: i64,
) -> Result<(), BillingError> {
	let config: Option<(u32, Option<i64>, i64, Option<i64>, bool, bool)> = sqlx::query_as(
		"SELECT credits,anchor_ms,started_ms,paused_ms,prorated,resumed FROM db3_credit_allowances WHERE wallet_id=?")
		.bind(wallet).fetch_optional(&mut **tx).await?;
	let Some((mut credits, anchor, started, None, prorated, resumed)) = config else {
		return Ok(());
	};
	let anchor = anchor.map(credit_time).transpose()?;
	let (start, end) = allowance_period(credit_time(now)?, anchor)
		.ok_or_else(|| invalid("invalid monthly credit period"))?;
	let from = start.timestamp_millis();
	let to = end.timestamp_millis();
	if started > from && (prorated || resumed) {
		if started >= to {
			return Ok(());
		}
		credits = (u64::from(credits) * (to - started) as u64 / (to - from) as u64) as u32;
	}
	if credits == 0 {
		return Ok(());
	}
	let existing: Option<u64> = sqlx::query_scalar(
		"SELECT grant_id FROM db3_credit_allowance_periods WHERE wallet_id=? AND period_start_ms=?",
	)
	.bind(wallet)
	.bind(from)
	.fetch_optional(&mut **tx)
	.await?;
	if existing.is_some() {
		return Ok(());
	}
	let grant = insert_grant(
		tx,
		wallet,
		&CreditGrant {
			key: format!("allowance:{}", ulid::Ulid::new()),
			source: "allowance".into(),
			credits,
			expires_at: Some(end),
		},
	)
	.await?;
	sqlx::query("INSERT INTO db3_credit_allowance_periods(wallet_id,period_start_ms,grant_id) VALUES (?,?,?)")
		.bind(wallet).bind(from).bind(grant).execute(&mut **tx).await?;
	Ok(())
}

/// Calculates each renewal from the original anchor so February does not shift future renewal dates.
fn allowance_period(
	at: DateTime<Utc>,
	anchor: Option<DateTime<Utc>>,
) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
	let Some(anchor) = anchor else {
		let first = at.date_naive().with_day(1)?.and_hms_opt(0, 0, 0)?.and_utc();
		return Some((first, first.checked_add_months(Months::new(1))?));
	};
	let mut offset = (at.year() - anchor.year()) * 12 + at.month() as i32 - anchor.month() as i32;
	let mut start = anchored_month(anchor, offset)?;
	if start > at {
		offset -= 1;
		start = anchored_month(anchor, offset)?;
	}
	Some((start, anchored_month(anchor, offset + 1)?))
}

/// Moves an anchor by whole months with the day clamped to the target month's final day.
fn anchored_month(anchor: DateTime<Utc>, offset: i32) -> Option<DateTime<Utc>> {
	if offset < 0 {
		anchor.checked_sub_months(Months::new(offset.unsigned_abs()))
	} else {
		anchor.checked_add_months(Months::new(offset as u32))
	}
}

/// Projects the earliest live allowance separately from other credits.
pub(super) async fn credit_month(
	tx: &mut Transaction<'_, MySql>,
	wallet: u64,
	now: i64,
) -> Result<Option<CreditMonth>, BillingError> {
	let result: Option<(u32, u32, i64)> = sqlx::query_as(
		"SELECT g.credits,g.remaining,g.expires_ms
		FROM db3_credit_grants g JOIN db3_credit_allowance_periods p ON p.grant_id=g.id
		WHERE g.wallet_id=? AND g.expires_ms>? AND g.remaining>0 ORDER BY g.expires_ms,g.id LIMIT 1",
	)
	.bind(wallet)
	.bind(now)
	.fetch_optional(&mut **tx)
	.await?;
	result
		.map(|(credits, left, expires)| {
			Ok(CreditMonth {
				credits,
				left,
				ends_at: credit_time(expires)?,
			})
		})
		.transpose()
}

/// Converts a persisted UTC instant and refuses values outside the supported date range.
fn credit_time(millis: i64) -> Result<DateTime<Utc>, BillingError> {
	DateTime::from_timestamp_millis(millis).ok_or_else(|| invalid("invalid stored credit period"))
}

/// Writes the allowance expiry in the same UTC representation as the Notes console.
fn serialize_credit_time<S: Serializer>(
	time: &DateTime<Utc>,
	serializer: S,
) -> Result<S::Ok, S::Error> {
	serializer.serialize_str(&time.to_rfc3339_opts(SecondsFormat::Millis, true))
}
