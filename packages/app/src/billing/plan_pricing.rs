//! Reads monthly plan prices and their ordered credit allowances.

use std::collections::BTreeMap;
use std::fmt;

use serde::{
	de::{self, MapAccess, Visitor},
	Deserialize, Deserializer,
};

use super::{
	invalid,
	pricing::{valid_credit_key, CreditBucket, Price},
	BillingError,
};

pub(super) struct BillingPlan {
	pub(super) label: String,
	pub(super) price: String,
	pub(super) credits: BTreeMap<String, u32>,
	pub(super) bonus_bucket: Option<String>,
	pub(super) upfront: bool,
}

#[derive(Deserialize)]
struct PlanFile {
	plans: Option<BTreeMap<String, PlanConfig>>,
}

#[derive(Deserialize)]
struct PlanConfig {
	label: String,
	price: String,
	credits: Option<OrderedCredits>,
	#[serde(default)]
	upfront: bool,
}

#[derive(Default)]
struct OrderedCredits {
	values: BTreeMap<String, u32>,
	first: Option<String>,
}

impl<'de> Deserialize<'de> for OrderedCredits {
	/// Keeps the first bucket in the same order as the TypeScript catalogue.
	fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
		struct CreditEntries;
		impl<'de> Visitor<'de> for CreditEntries {
			type Value = OrderedCredits;

			/// Describes the accepted object when the file contains a different value.
			fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
				formatter.write_str("credit bucket names and positive whole quantities")
			}

			/// Gives canonical integer keys priority and preserves encounter order for other keys.
			fn visit_map<M: MapAccess<'de>>(self, mut entries: M) -> Result<Self::Value, M::Error> {
				let mut credits = OrderedCredits::default();
				let mut first_index = u32::MAX;
				while let Some((bucket, amount)) = entries.next_entry::<String, f64>()? {
					if amount < 1.0 || amount > f64::from(u32::MAX) || amount.fract() != 0.0 {
						return Err(de::Error::custom(format!(
							"credits.{bucket} must be a positive integer"
						)));
					}
					let index = bucket
						.parse::<u32>()
						.ok()
						.filter(|index| index.to_string() == bucket);
					if let Some(index) = index.filter(|index| *index < first_index) {
						first_index = index;
						credits.first = Some(bucket.clone());
					} else if credits.first.is_none() {
						credits.first = Some(bucket.clone());
					}
					credits.values.insert(bucket, amount as u32);
				}
				Ok(credits)
			}
		}
		input.deserialize_map(CreditEntries)
	}
}

/// Resolves plan config against the validated meter and wallet catalogue.
pub(super) fn read_plans(
	file: &[u8],
	prices: &BTreeMap<String, Price>,
	buckets: &BTreeMap<String, CreditBucket>,
) -> Result<BTreeMap<String, BillingPlan>, BillingError> {
	let file: PlanFile = serde_json::from_slice(file)
		.map_err(|error| invalid(format!("invalid billing plan: {error}")))?;
	file.plans
		.unwrap_or_default()
		.into_iter()
		.map(|(key, plan)| {
			if !valid_credit_key(&key)
				|| key.len() > 120
				|| plan.label.trim().is_empty()
				|| !prices
					.get(&plan.price)
					.is_some_and(|price| price.per == "month")
			{
				return Err(invalid(format!(
					"billing plan {key:?} requires a label and a configured month price"
				)));
			}
			let credits = plan.credits.unwrap_or_default();
			if let Some(bucket) = credits
				.values
				.keys()
				.find(|bucket| !buckets.contains_key(*bucket))
			{
				return Err(invalid(format!(
					"billing plan {key:?} credits.{bucket} requires a configured bucket"
				)));
			}
			Ok((
				key,
				BillingPlan {
					label: plan.label,
					price: plan.price,
					credits: credits.values,
					bonus_bucket: credits.first,
					upfront: plan.upfront,
				},
			))
		})
		.collect()
}
