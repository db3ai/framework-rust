//! Reads the metered prices and credit conversion from the billing file.

use std::collections::BTreeMap;

use serde_json::Value;

use super::{invalid, BillingError};

pub(super) const MAX_AMOUNT: u64 = (1u64 << 53) - 1;

pub(super) struct Price {
	pub(super) per: String,
	pub(super) amount: u64,
	pub(super) label: String,
}

pub(super) struct CreditRate {
	minor_per_credit: f64,
	markup: f64,
}

pub(super) struct CreditBucket {
	pub(super) label: String,
	pub(super) packs: BTreeMap<String, CreditPack>,
	pub(super) top_up_below: i64,
	rate: Option<CreditRate>,
}

pub(super) struct CreditPack {
	pub(super) amount: u64,
	pub(super) credits: u32,
}

/// Validated prices, optional fee and credit rates from `db3/billing.json`.
pub struct Pricing {
	pub(super) currency: String,
	pub(super) prices: BTreeMap<String, Price>,
	pub(super) fee: Option<Price>,
	pub(super) credit_buckets: BTreeMap<String, CreditBucket>,
	pub(super) plans: BTreeMap<String, super::plan_pricing::BillingPlan>,
	pub(super) grace_days: u64,
	pub(super) new_account_spend_limit: u64,
}

impl Pricing {
	/// Reads monthly, daily and counted prices with exact, nonnegative integer amounts.
	pub fn parse(input: &[u8]) -> Result<Self, BillingError> {
		let config: Value = serde_json::from_slice(input)
			.map_err(|_| invalid("db3/billing.json must be an object"))?;
		let config = config
			.as_object()
			.ok_or_else(|| invalid("db3/billing.json must be an object"))?;
		let currency = config
			.get("currency")
			.and_then(Value::as_str)
			.filter(|currency| {
				currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_lowercase())
			})
			.ok_or_else(|| {
				invalid("db3/billing.json currency must be a lower-case three-letter code")
			})?;
		let prices = config
			.get("prices")
			.and_then(Value::as_object)
			.ok_or_else(|| invalid("db3/billing.json prices must be an object"))?;
		let mut result = BTreeMap::new();
		for (key, value) in prices {
			let mut bytes = key.bytes();
			if !bytes.next().is_some_and(slug_alphanumeric)
				|| !bytes.all(|byte| slug_alphanumeric(byte) || matches!(byte, b'.' | b'_' | b'-'))
			{
				return Err(invalid(format!("invalid billing price key {key}")));
			}
			let price = parse_price(value, key)?;
			if !matches!(price.per.as_str(), "month" | "day" | "use") {
				return Err(invalid(format!(
					"billing price {key} must be per month, day or use"
				)));
			}
			result.insert(key.clone(), price);
		}
		let fee = config
			.get("platformFee")
			.map(|value| parse_price(value, "platform-fee"))
			.transpose()?;
		let credit_buckets = parse_credit_buckets(config.get("credits"))?;
		let plans = super::plan_pricing::read_plans(input, &result, &credit_buckets)?;
		Ok(Self {
			currency: currency.into(),
			prices: result,
			fee,
			credit_buckets,
			plans,
			grace_days: policy_amount(config.get("graceDays"), "graceDays")?,
			new_account_spend_limit: policy_amount(
				config.get("newAccountSpendLimit"),
				"newAccountSpendLimit",
			)?,
		})
	}

	/// Rounds the measured cost of work in minor units up to the configured credit amount.
	pub fn credits_for_cost(&self, bucket: &str, minor: f64) -> Result<u32, BillingError> {
		let rate = self
			.credit_buckets
			.get(bucket)
			.and_then(|bucket| bucket.rate.as_ref())
			.ok_or_else(|| invalid(format!("credit bucket {bucket:?} has no cost conversion")))?;
		if !minor.is_finite() || minor < 0.0 {
			return Err(invalid(
				"cost must be a finite number of minor units, 0 or more",
			));
		}
		if minor == 0.0 {
			return Ok(0);
		}
		let credits = (minor * (1.0 + rate.markup) / rate.minor_per_credit - 1e-9)
			.ceil()
			.max(1.0);
		if credits > u32::MAX as f64 {
			return Err(invalid("cost exceeds the supported credit receipt range"));
		}
		Ok(credits as u32)
	}

	/// Resolves a priced item so a missing price cannot silently lower the preview.
	pub(super) fn price(&self, key: &str) -> Result<&Price, BillingError> {
		self.prices
			.get(key)
			.ok_or_else(|| invalid(format!("billing price {key} is not in db3/billing.json")))
	}
}

/// Reads a nonnegative portable amount, retaining zero for older native catalogues without this policy.
fn policy_amount(value: Option<&Value>, name: &str) -> Result<u64, BillingError> {
	let Some(value) = value else {
		return Ok(0);
	};
	value
		.as_f64()
		.filter(|number| *number >= 0.0 && *number <= MAX_AMOUNT as f64 && number.fract() == 0.0)
		.map(|number| number as u64)
		.ok_or_else(|| {
			invalid(format!(
				"db3/billing.json {name} must be a nonnegative integer"
			))
		})
}

/// Reads credit buckets, their packs and any configured markup and credit unit.
fn parse_credit_buckets(
	value: Option<&Value>,
) -> Result<BTreeMap<String, CreditBucket>, BillingError> {
	let Some(value) = value.filter(|value| !value.is_null()) else {
		return Ok(BTreeMap::new());
	};
	let entries = value
		.as_object()
		.ok_or_else(|| invalid("db3/billing.json credits must be an object"))?;
	let mut buckets = BTreeMap::new();
	for (bucket, config) in entries {
		if !config.is_object() || bucket.len() > 120 || !valid_credit_key(bucket) {
			return Err(invalid(format!("invalid credit bucket {bucket:?}")));
		}
		let rate = if let Some(rate) = config.get("fromCost") {
			let unit = rate
				.get("minorPerCredit")
				.and_then(Value::as_f64)
				.filter(|value| {
					*value > 0.0 && *value <= MAX_AMOUNT as f64 && value.fract() == 0.0
				});
			let markup = rate
				.get("markup")
				.and_then(Value::as_f64)
				.filter(|value| (0.0..=10.0).contains(value));
			let (Some(minor_per_credit), Some(markup)) = (unit, markup) else {
				return Err(invalid(format!(
					"invalid credit cost conversion for {bucket:?}"
				)));
			};
			Some(CreditRate {
				minor_per_credit,
				markup,
			})
		} else {
			None
		};
		let label = config
			.get("label")
			.map(|value| {
				value
					.as_str()
					.ok_or_else(|| invalid(format!("invalid credit bucket label for {bucket:?}")))
			})
			.transpose()?
			.unwrap_or_default();
		let packs = parse_credit_packs(config.get("packs"), bucket, label)?;
		let top_up_below = config
			.get("autoTopUp")
			.map(|rule| {
				rule.get("below")
					.and_then(Value::as_f64)
					.filter(|value| {
						*value >= 0.0 && *value <= MAX_AMOUNT as f64 && value.fract() == 0.0
					})
					.filter(|_| {
						rule.get("pack")
							.and_then(Value::as_str)
							.is_some_and(|pack| packs.contains_key(pack))
					})
					.map(|value| value as i64)
					.ok_or_else(|| invalid(format!("invalid credit top-up rule for {bucket:?}")))
			})
			.transpose()?
			.unwrap_or_default();
		buckets.insert(
			bucket.clone(),
			CreditBucket {
				label: label.into(),
				packs,
				top_up_below,
				rate,
			},
		);
	}
	Ok(buckets)
}

/// Validates each pack's minor-unit amount and prepaid quantity.
fn parse_credit_packs(
	value: Option<&Value>,
	bucket: &str,
	label: &str,
) -> Result<BTreeMap<String, CreditPack>, BillingError> {
	let Some(value) = value else {
		return Ok(BTreeMap::new());
	};
	let entries = value
		.as_object()
		.filter(|entries| entries.is_empty() || !label.trim().is_empty())
		.ok_or_else(|| invalid(format!("invalid credit packs for {bucket:?}")))?;
	entries
		.iter()
		.map(|(key, pack)| {
			let amount = pack.get("amount").and_then(Value::as_f64).filter(|amount| {
				*amount >= 0.0 && *amount <= MAX_AMOUNT as f64 && amount.fract() == 0.0
			});
			let credits = pack
				.get("credits")
				.and_then(Value::as_f64)
				.filter(|credits| {
					*credits >= 1.0 && *credits <= u32::MAX as f64 && credits.fract() == 0.0
				});
			match (amount, credits) {
				(Some(amount), Some(credits)) if key.len() <= 255 && valid_credit_key(key) => Ok((
					key.clone(),
					CreditPack {
						amount: amount as u64,
						credits: credits as u32,
					},
				)),
				_ => Err(invalid(format!("invalid credit pack {key} in {bucket:?}"))),
			}
		})
		.collect()
}

/// Checks the portable bucket and pack key alphabet.
pub(super) fn valid_credit_key(key: &str) -> bool {
	let mut bytes = key.bytes();
	bytes.next().is_some_and(slug_alphanumeric)
		&& bytes.all(|byte| slug_alphanumeric(byte) || matches!(byte, b'.' | b'_' | b'-'))
}

/// Tests a byte in the portable ASCII price key alphabet.
fn slug_alphanumeric(byte: u8) -> bool {
	byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

/// Reads the shared validation fields of a price or a platform fee.
fn parse_price(value: &Value, key: &str) -> Result<Price, BillingError> {
	let amount = value
		.get("amount")
		.and_then(Value::as_f64)
		.filter(|amount| *amount >= 0.0 && *amount <= MAX_AMOUNT as f64 && amount.fract() == 0.0);
	let label = value
		.get("label")
		.and_then(Value::as_str)
		.filter(|label| !label.trim().is_empty());
	let (Some(amount), Some(label)) = (amount, label) else {
		return Err(invalid(format!(
			"billing price {key} requires a label and a nonnegative integer amount"
		)));
	};
	let per = value
		.get("per")
		.and_then(Value::as_str)
		.unwrap_or_default()
		.to_owned();
	Ok(Price {
		per,
		amount: amount as u64,
		label: label.into(),
	})
}
