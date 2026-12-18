//! Account-scoped Notes paging and calendar-day filters.

use std::collections::HashSet;

use chrono::NaiveDate;
use db3_app::db::{ActiveRecord, Value};
use db3_app::http::Response;
use serde_json::json;

use super::{
	DemoResult, DemoServices,
	provider_routes::{error, response},
};

const MAXIMUM_LIMIT: u32 = 100;
const MAXIMUM_OFFSET: u64 = (1 << 53) - 1;

struct Filters {
	limit: u32,
	offset: u64,
	from: Option<NaiveDate>,
	before: Option<NaiveDate>,
	filtered: bool,
}

/// Reads a stable page and counts the same owner and date predicates when options were supplied.
pub(super) async fn list(
	services: &DemoServices,
	owner: &str,
	parameters: Option<&str>,
) -> DemoResult<Response> {
	let Some(filters) = parse_filters(parameters.unwrap_or_default()) else {
		return Ok(error(400, "Check the Notes list filters."));
	};
	let mut query = services
		.model
		.query(&services.database)
		.where_eq("owner", Value::Text(owner.into()))?;
	if let Some(from) = filters.from {
		query = query.where_gte("createdAt", utc_boundary(from))?;
	}
	if let Some(before) = filters.before {
		query = query.where_lt("createdAt", utc_boundary(before))?;
	}
	let query = query
		.order_by("createdAt", true)?
		.order_by("id", true)?
		.limit(filters.limit)
		.offset(filters.offset);
	let total = if filters.filtered {
		Some(query.clone().count().await?)
	} else {
		None
	};
	let notes: Vec<_> = query
		.all()
		.await?
		.iter()
		.map(ActiveRecord::to_json)
		.collect();
	let body = match total {
		Some(total) => json!({ "notes": notes, "total": total }),
		None => json!({ "notes": notes }),
	};
	Ok(response(200, body))
}

/// Reads unique, recognized filters and keeps the ordinary unfiltered list defaults.
fn parse_filters(parameters: &str) -> Option<Filters> {
	let mut filters = Filters {
		limit: MAXIMUM_LIMIT,
		offset: 0,
		from: None,
		before: None,
		filtered: false,
	};
	let mut seen = HashSet::new();
	for (key, value) in url::form_urlencoded::parse(parameters.as_bytes()) {
		match key.as_ref() {
			"limit" => filters.limit = parse_count(&value, u64::from(MAXIMUM_LIMIT))? as u32,
			"offset" => filters.offset = parse_count(&value, MAXIMUM_OFFSET)?,
			"from" => filters.from = Some(parse_day(&value)?),
			"before" => filters.before = Some(parse_day(&value)?),
			_ => continue,
		}
		if !seen.insert(key) {
			return None;
		}
		filters.filtered = true;
	}
	Some(filters)
}

/// Parses a nonnegative decimal value that remains within the portable API range.
fn parse_count(text: &str, maximum: u64) -> Option<u64> {
	if !text.bytes().all(|byte| byte.is_ascii_digit()) {
		return None;
	}
	text.parse::<u64>().ok().filter(|value| *value <= maximum)
}

/// Parses the canonical year, month and day without accepting calendar rollover.
fn parse_day(text: &str) -> Option<NaiveDate> {
	NaiveDate::parse_from_str(text, "%Y-%m-%d")
		.ok()
		.filter(|day| day.to_string() == text && text.len() == 10)
}

/// Passes midnight UTC through the model's timestamp field conversion.
fn utc_boundary(day: NaiveDate) -> Value {
	Value::Timestamp(format!("{day}T00:00:00Z"))
}
