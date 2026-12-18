//! Stores owner-scoped usage intervals and idempotent counted events.

use std::sync::Arc;

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use sqlx::{Executor, MySql, MySqlConnection, Row};

use crate::db::Database;

use super::{invalid, BillingError, InvoicePreview, Period, Pricing, Span, Use};

/// Binds metered billing to the host's existing database and trusted price file.
pub struct Usage {
	pub(super) database: Database,
	pub(super) pricing: Arc<Pricing>,
}

impl Usage {
	/// Composes the service with the database installed by the application's migration role.
	pub fn new(database: Database, pricing: Pricing) -> Self {
		Self {
			database,
			pricing: Arc::new(pricing),
		}
	}

	/// Installs the reviewed metering tables during host maintenance.
	pub async fn install(database: &Database) -> Result<(), BillingError> {
		for sql in [
			"CREATE TABLE IF NOT EXISTS db3_billing_meter_owners (
				id VARBINARY(1020) NOT NULL PRIMARY KEY
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_billing_meter_spans (
				id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
				owner_id VARBINARY(1020) NOT NULL,
				resource_id VARBINARY(1020) NOT NULL,
				price VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				started_ms BIGINT NOT NULL,
				ended_ms BIGINT NULL,
				INDEX (owner_id,resource_id,ended_ms),
				INDEX (owner_id,started_ms)
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_billing_meter_uses (
				receipt_key VARBINARY(1020) NOT NULL PRIMARY KEY,
				owner_id VARBINARY(1020) NOT NULL,
				price VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				quantity INT UNSIGNED NOT NULL,
				recorded_ms BIGINT NOT NULL,
				INDEX (owner_id,recorded_ms)
			) ENGINE=InnoDB",
		] {
			sqlx::query(sql).execute(database.executor()).await?;
		}
		Ok(())
	}

	/// Starts or reprices a metered resource. Same-price retries keep the first start.
	pub async fn start(
		&self,
		owner: &str,
		resource: &str,
		price: &str,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !matches!(self.pricing.price(price)?.per.as_str(), "month" | "day") {
			return Err(invalid(format!(
				"billing price {price} must be per month or day"
			)));
		}
		self.set_span(owner, resource, Some(price), at).await
	}

	/// Closes the open span while preserving an earlier stop on retry.
	pub async fn stop(
		&self,
		owner: &str,
		resource: &str,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		self.set_span(owner, resource, None, at).await
	}

	/// Serializes the transition for an owner so closing and replacing a price cannot split across commits.
	async fn set_span(
		&self,
		owner: &str,
		resource: &str,
		price: Option<&str>,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		if !valid_reference(owner) || !valid_reference(resource) {
			return Err(invalid(
				"billing requires a valid owner and resource identity",
			));
		}
		// Commit both ends of the price transition so a failure cannot leave a gap.
		let mut transaction = self.database.pool().begin().await?;
		Self::store_span(&mut transaction, owner, resource, price, at).await?;
		transaction.commit().await?;
		Ok(())
	}

	/// Changes a metered resource under the owner lock inside the caller's transaction.
	pub(super) async fn store_span(
		transaction: &mut MySqlConnection,
		owner: &str,
		resource: &str,
		price: Option<&str>,
		at: DateTime<Utc>,
	) -> Result<(), BillingError> {
		let recorded = at.timestamp() * 1000;
		if price.is_some() {
			sqlx::query(
				"INSERT INTO db3_billing_meter_owners(id) VALUES (?) ON DUPLICATE KEY UPDATE id=id",
			)
			.bind(owner)
			.execute(&mut *transaction)
			.await?;
		} else {
			let existing: Option<Vec<u8>> =
				sqlx::query_scalar("SELECT id FROM db3_billing_meter_owners WHERE id=? FOR UPDATE")
					.bind(owner)
					.fetch_optional(&mut *transaction)
					.await?;
			if existing.is_none() {
				return Ok(());
			}
		}
		let active: Option<(u64, Vec<u8>)> = sqlx::query_as(
			"SELECT id,price FROM db3_billing_meter_spans
			WHERE owner_id=? AND resource_id=? AND ended_ms IS NULL FOR UPDATE",
		)
		.bind(owner)
		.bind(resource)
		.fetch_optional(&mut *transaction)
		.await?;
		if active.as_ref().map(|(_, price)| price.as_slice()) == price.map(str::as_bytes) {
			return Ok(());
		}
		if let Some((id, _)) = active {
			sqlx::query("UPDATE db3_billing_meter_spans SET ended_ms=? WHERE id=?")
				.bind(recorded)
				.bind(id)
				.execute(&mut *transaction)
				.await?;
		}
		if let Some(price) = price {
			sqlx::query(
				"INSERT INTO db3_billing_meter_spans(owner_id,resource_id,price,started_ms) VALUES (?,?,?,?)",
			)
			.bind(owner)
			.bind(resource)
			.bind(price)
			.bind(recorded)
			.execute(&mut *transaction)
			.await?;
		}
		Ok(())
	}

	/// Accepts a counted use under a globally unique application event key. The first committed receipt wins.
	pub async fn record(&self, owner: &str, entry: &Use) -> Result<(), BillingError> {
		if !valid_reference(owner) || !valid_reference(&entry.key) {
			return Err(invalid("billing requires a valid owner and usage key"));
		}
		if self.pricing.price(&entry.price)?.per != "use" {
			return Err(invalid(format!(
				"billing price {} is not per use",
				entry.price
			)));
		}
		sqlx::query(
			"INSERT INTO db3_billing_meter_uses(receipt_key,owner_id,price,quantity,recorded_ms)
			VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE receipt_key=receipt_key",
		)
		.bind(&entry.key)
		.bind(owner)
		.bind(&entry.price)
		.bind(entry.quantity)
		.bind(entry.at.timestamp() * 1000)
		.execute(self.database.executor())
		.await?;
		Ok(())
	}

	/// Previews the UTC month to date from a consistent snapshot of the owner's spans and receipts.
	pub async fn preview(
		&self,
		owner: &str,
		end: DateTime<Utc>,
	) -> Result<InvoicePreview, BillingError> {
		if !valid_reference(owner) {
			return Err(invalid("billing requires a valid owner"));
		}
		let start = month_start(end)?;
		self.preview_period(self.database.pool(), owner, Period { start, end })
			.await
	}

	/// Reads usage in the caller's transaction when freezing an invoice.
	pub(super) async fn preview_period<'executor>(
		&self,
		executor: impl Executor<'executor, Database = MySql>,
		owner: &str,
		period: Period,
	) -> Result<InvoicePreview, BillingError> {
		let (spans, uses) = self.snapshot(executor, owner, &period).await?;
		self.pricing.preview(period, &spans, &uses)
	}

	/// Loads all observations for cutoffs in one billed period from the same database snapshot.
	pub(super) async fn snapshot<'executor>(
		&self,
		executor: impl Executor<'executor, Database = MySql>,
		owner: &str,
		period: &Period,
	) -> Result<(Vec<Span>, Vec<Use>), BillingError> {
		let Period { start, end } = period;
		let rows = sqlx::query("SELECT resource_id,price,started_ms,ended_ms,NULL AS quantity
			FROM db3_billing_meter_spans WHERE owner_id=? AND started_ms<? AND (ended_ms IS NULL OR ended_ms>?)
			UNION ALL
			SELECT receipt_key,price,recorded_ms,NULL,CAST(quantity AS SIGNED) FROM db3_billing_meter_uses
			WHERE owner_id=? AND recorded_ms>=? AND recorded_ms<?")
			.bind(owner).bind(end.timestamp_millis()).bind(start.timestamp_millis()).bind(owner)
			.bind(start.timestamp_millis()).bind(end.timestamp_millis())
			.fetch_all(executor).await?;
		let mut spans = Vec::new();
		let mut uses = Vec::new();
		for row in rows {
			let reference = String::from_utf8(row.try_get::<Vec<u8>, _>(0)?)
				.map_err(|_| invalid("invalid stored billing identity"))?;
			let price = String::from_utf8(row.try_get::<Vec<u8>, _>("price")?)
				.map_err(|_| invalid("invalid stored billing price"))?;
			let started = date_from_storage(row.try_get("started_ms")?)?;
			if let Some(quantity) = row.try_get::<Option<i64>, _>("quantity")? {
				let quantity = u32::try_from(quantity)
					.map_err(|_| invalid("invalid stored billing quantity"))?;
				uses.push(Use {
					key: reference,
					price,
					quantity,
					at: started,
				});
			} else {
				let ended_at = row
					.try_get::<Option<i64>, _>("ended_ms")?
					.map(date_from_storage)
					.transpose()?;
				spans.push(Span {
					resource_id: reference,
					price,
					started_at: started,
					ended_at,
				});
			}
		}
		Ok((spans, uses))
	}
}

/// Finds the beginning of the UTC calendar month containing the supplied instant.
pub(super) fn month_start(at: DateTime<Utc>) -> Result<DateTime<Utc>, BillingError> {
	NaiveDate::from_ymd_opt(at.year(), at.month(), 1)
		.and_then(|date| date.and_hms_opt(0, 0, 0))
		.map(|date| date.and_utc())
		.ok_or_else(|| invalid("invalid billing month"))
}

/// Decodes a stored UTC instant independently of database session time settings.
pub(super) fn date_from_storage(millis: i64) -> Result<DateTime<Utc>, BillingError> {
	DateTime::from_timestamp_millis(millis).ok_or_else(|| invalid("invalid stored billing time"))
}

/// Bounds a trusted domain identifier to the storage contract's 255 Unicode characters.
pub(super) fn valid_reference(value: &str) -> bool {
	!value.trim().is_empty() && value.chars().count() <= 255
}
