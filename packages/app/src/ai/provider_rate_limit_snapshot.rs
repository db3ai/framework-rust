//! Selects auditable provider headers and shares their parsed quotas with admission.

use chrono::{DateTime, SecondsFormat};
use regex::Regex;
use reqwest::header::HeaderMap;
use serde_json::{json, Map, Value};
use std::{
	cell::RefCell,
	future::Future,
	sync::{Arc, LazyLock},
};

const DIMENSIONS: [(&str, &str, &str); 3] = [
	("requests", "Requests", "requests"),
	("tokens", "Tokens", "tokens"),
	("project-tokens", "ProjectTokens", "projectTokens"),
];

static RESET_PART: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"(\d+(?:\.\d+)?)(ms|s|m|h)").expect("fixed provider reset pattern")
});

/// The valid numeric fields of one reported quota dimension.
#[derive(Clone, Copy, Default)]
pub(super) struct QuotaObservation {
	pub limit: Option<u64>,
	pub remaining: Option<u64>,
	/// Delay from receipt in milliseconds.
	pub reset_ms: Option<u64>,
}

/// One HTTP response with at least one of the shared contract's quota headers.
pub(super) struct Observation {
	at: u64,
	headers: Map<String, Value>,
	pub dimensions: [QuotaObservation; 3],
}

impl Observation {
	/// Projects the provider evidence into the shared flat JSON snapshot.
	fn snapshot(&self) -> Value {
		let mut snapshot = Map::from_iter([
			("observedAt".into(), json!(iso_time(self.at))),
			("headers".into(), Value::Object(self.headers.clone())),
		]);
		for ((_, count, reset), quota) in DIMENSIONS.into_iter().zip(self.dimensions) {
			snapshot.insert(format!("limit{count}"), json!(quota.limit));
			snapshot.insert(format!("remaining{count}"), json!(quota.remaining));
			snapshot.insert(format!("{reset}ResetAfterMs"), json!(quota.reset_ms));
			snapshot.insert(
				format!("{reset}ResetAt"),
				json!(quota.reset_ms.map(|delay| iso_time(self.at + delay))),
			);
		}
		Value::Object(snapshot)
	}
}

tokio::task_local! {
	static ATTEMPT: RefCell<Option<Arc<Observation>>>;
}

/// Collects the snapshot within the current provider future without changing caller-owned context.
pub(super) async fn capture_attempt<F: Future>(call: F) -> (F::Output, Option<String>) {
	ATTEMPT
		.scope(RefCell::new(None), async {
			let result = call.await;
			let snapshot = ATTEMPT.with(|audit| {
				audit
					.borrow_mut()
					.take()
					.map(|observation| observation.snapshot().to_string())
			});
			(result, snapshot)
		})
		.await
}

/// Records an HTTP response before body processing, including unsuccessful HTTP statuses.
pub(super) fn capture_response(headers: &HeaderMap, at: u64) -> Option<Arc<Observation>> {
	let observation = read_headers(headers, at).map(Arc::new);
	let _ = ATTEMPT.try_with(|audit| audit.replace(observation.clone()));
	observation
}

/// Selects the quota allowlist and parses each dimension once for audit and admission.
fn read_headers(headers: &HeaderMap, at: u64) -> Option<Observation> {
	let mut observation = Observation {
		at,
		headers: Map::new(),
		dimensions: Default::default(),
	};
	for (quota, (dimension, _, _)) in observation.dimensions.iter_mut().zip(DIMENSIONS) {
		for prefix in ["limit", "remaining", "reset"] {
			let name = format!("x-ratelimit-{prefix}-{dimension}");
			let mut values = headers
				.get_all(&name)
				.iter()
				.filter_map(|value| value.to_str().ok());
			let Some(first) = values.next() else { continue };
			let combined = values.fold(first.to_owned(), |mut value, next| {
				value.push_str(", ");
				value.push_str(next);
				value
			});
			let value = combined.trim();
			if value.is_empty() {
				continue;
			}
			match prefix {
				"limit" => quota.limit = value.parse().ok(),
				"remaining" => quota.remaining = value.parse().ok(),
				_ => quota.reset_ms = reset_ms(value, at),
			}
			observation.headers.insert(name, json!(value));
		}
	}
	(!observation.headers.is_empty()).then_some(observation)
}

/// Computes the same millisecond-rounded compound reset as the provider wire contract.
fn reset_ms(value: &str, at: u64) -> Option<u64> {
	let value = value.to_ascii_lowercase();
	let mut parts = RESET_PART.captures_iter(&value).peekable();
	parts.peek()?;
	let mut total = 0.0;
	for part in parts {
		let amount: f64 = part[1].parse().ok()?;
		total += amount
			* match &part[2] {
				"s" => 1_000.0,
				"m" => 60_000.0,
				"h" => 3_600_000.0,
				_ => 1.0,
			};
	}
	let total = total.ceil();
	(total <= 253_402_300_799_999_u64.saturating_sub(at) as f64).then_some(total as u64)
}

/// Retains UTC millisecond precision when storing observation and reset timestamps.
fn iso_time(ms: u64) -> String {
	DateTime::from_timestamp_millis(ms as i64)
		.expect("provider observation dates are bounded")
		.to_rfc3339_opts(SecondsFormat::Millis, true)
}
