//! Calculates invoice lines from clipped and deduplicated usage.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::pricing::{Price, MAX_AMOUNT};
use super::{invalid, BillingError, Pricing};

const MONTH_HOURS: u64 = 672;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;

/// Invoice unit labels come from the billing vocabulary, including when restored from storage.
type InvoiceUnit = &'static str;

/// A half-open UTC invoice period.
pub struct Period {
	pub start: DateTime<Utc>,
	pub end: DateTime<Utc>,
}

/// One resource's run interval at a monthly or daily price.
pub struct Span {
	pub resource_id: String,
	pub price: String,
	pub started_at: DateTime<Utc>,
	pub ended_at: Option<DateTime<Utc>>,
}

/// One globally keyed receipt at a counted price.
pub struct Use {
	pub key: String,
	pub price: String,
	pub quantity: u32,
	pub at: DateTime<Utc>,
}

/// One resource charge, counted price total or platform fee.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvoiceLine {
	pub price: String,
	pub label: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub resource_id: Option<String>,
	pub quantity: u64,
	#[serde(deserialize_with = "invoice_unit")]
	pub unit: InvoiceUnit,
	pub amount: u64,
}

/// Reads a stored unit using the same vocabulary as live invoice calculation.
fn invoice_unit<'de, D: serde::Deserializer<'de>>(source: D) -> Result<&'static str, D::Error> {
	match String::deserialize(source)?.as_str() {
		"hour" => Ok("hour"),
		"day" => Ok("day"),
		"use" => Ok("use"),
		"pack" => Ok("pack"),
		"month" => Ok("month"),
		_ => Err(serde::de::Error::custom("unknown invoice unit")),
	}
}

/// A calculated period with its itemized amount in minor units.
pub struct InvoicePreview {
	pub period: Period,
	pub lines: Vec<InvoiceLine>,
	pub amount: u64,
	pub currency: String,
}

impl Pricing {
	/// Calculates the invoice preview without creating an invoice or contacting a payment provider.
	pub fn preview(
		&self,
		period: Period,
		spans: &[Span],
		uses: &[Use],
	) -> Result<InvoicePreview, BillingError> {
		if period.end < period.start {
			return Err(invalid("billing period ends before it starts"));
		}
		let start = period.start.timestamp_millis();
		let end = period.end.timestamp_millis();
		let mut groups: BTreeMap<(&str, &str), Vec<(i64, i64)>> = BTreeMap::new();
		for span in spans {
			let from = start.max(span.started_at.timestamp_millis());
			let to = span
				.ended_at
				.map_or(end, |at| end.min(at.timestamp_millis()));
			if from < to {
				groups
					.entry((&span.price, &span.resource_id))
					.or_default()
					.push((from, to));
			}
		}
		let mut lines = Vec::new();
		for ((key, resource), ranges) in &mut groups {
			let line = span_line(key, resource, self.price(key)?, ranges)?;
			if line.amount > 0 {
				lines.push(line);
			}
		}
		let mut use_totals = BTreeMap::new();
		let mut seen = HashSet::new();
		for entry in uses {
			let at = entry.at.timestamp_millis();
			if at < start || at >= end || !seen.insert(&entry.key) {
				continue;
			}
			if self.price(&entry.price)?.per != "use" {
				return Err(invalid(format!(
					"billing price {} is not per use",
					entry.price
				)));
			}
			let total = use_totals.entry(entry.price.as_str()).or_insert(0u64);
			*total = checked_amount(total.checked_add(u64::from(entry.quantity)))?;
		}
		for (key, quantity) in use_totals {
			let price = self.price(key)?;
			let amount = checked_amount(price.amount.checked_mul(quantity))?;
			if amount > 0 {
				lines.push(InvoiceLine {
					price: key.into(),
					label: price.label.clone(),
					resource_id: None,
					quantity,
					unit: "use",
					amount,
				});
			}
		}
		// UTF-16 code-unit order agrees with the TypeScript comparator independently of locale.
		lines.sort_by(|a, b| {
			a.price
				.encode_utf16()
				.cmp(b.price.encode_utf16())
				.then_with(|| {
					a.resource_id
						.as_deref()
						.unwrap_or_default()
						.encode_utf16()
						.cmp(b.resource_id.as_deref().unwrap_or_default().encode_utf16())
				})
		});
		if let Some(fee) = self
			.fee
			.as_ref()
			.filter(|fee| fee.amount > 0 && !lines.is_empty())
		{
			lines.push(InvoiceLine {
				price: "platform-fee".into(),
				label: fee.label.clone(),
				resource_id: None,
				quantity: 1,
				unit: "month",
				amount: fee.amount,
			});
		}
		let amount = lines.iter().try_fold(0u64, |total, line| {
			checked_amount(total.checked_add(line.amount))
		})?;
		Ok(InvoicePreview {
			period,
			lines,
			amount,
			currency: self.currency.clone(),
		})
	}
}

/// Prices the union of a resource's intervals before rounding the billed quantity.
fn span_line(
	key: &str,
	resource: &str,
	price: &Price,
	ranges: &mut [(i64, i64)],
) -> Result<InvoiceLine, BillingError> {
	let (unit, quantity, amount) = match price.per.as_str() {
		"month" => {
			let millis = total_duration(ranges);
			let hours = (millis as u64).div_ceil(HOUR_MS as u64).min(MONTH_HOURS);
			let amount = (price.amount / MONTH_HOURS) * hours
				+ ((price.amount % MONTH_HOURS) * hours + MONTH_HOURS / 2) / MONTH_HOURS;
			("hour", hours, amount)
		}
		"day" => {
			for (from, to) in ranges.iter_mut() {
				(*from, *to) = (from.div_euclid(DAY_MS), (*to - 1).div_euclid(DAY_MS) + 1);
			}
			let days = total_duration(ranges) as u64;
			("day", days, checked_amount(price.amount.checked_mul(days))?)
		}
		_ => return Err(invalid(format!("billing price {key} is per use"))),
	};
	Ok(InvoiceLine {
		price: key.into(),
		label: price.label.clone(),
		resource_id: Some(resource.into()),
		quantity,
		unit,
		amount,
	})
}

/// Measures the union of nonempty half-open intervals.
fn total_duration(ranges: &mut [(i64, i64)]) -> i64 {
	ranges.sort_unstable_by_key(|range| range.0);
	let (mut from, mut to) = ranges[0];
	let mut total = 0;
	for &(next_from, next_to) in &ranges[1..] {
		if next_from > to {
			total += to - from;
			(from, to) = (next_from, next_to);
		} else {
			to = to.max(next_to);
		}
	}
	total + to - from
}

/// Bounds a portable money or quantity result to the JSON safe-integer range.
fn checked_amount(amount: Option<u64>) -> Result<u64, BillingError> {
	amount
		.filter(|amount| *amount <= MAX_AMOUNT)
		.ok_or_else(|| invalid("billing amount exceeds the portable integer range"))
}
