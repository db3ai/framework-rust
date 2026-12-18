//! The executable input contract of the Notes workspace memo.

use db3_app::apps::RouteInputIssue;
use serde_json::{Value, json};

pub(super) const LINE_PATTERN: &str = r"^\d+$";

/// Projects the bound workspace field into the declared path object.
pub(super) fn scope(input: Option<Value>) -> Result<Option<Value>, RouteInputIssue> {
	let id = input.as_ref().and_then(|value| value.get("organization"));
	let Some(id) = id.and_then(Value::as_str) else {
		return Err(RouteInputIssue::expected(&["organization"], "string", id));
	};
	Ok(Some(json!({"organization": id})))
}

/// Parses decimal line options, supplies the start default and drops undeclared query fields.
pub(super) fn window(input: Option<Value>) -> Result<Option<Value>, RouteInputIssue> {
	let mut output = json!({"start": 1});
	for (field, maximum) in [("limit", 50), ("start", 4097)] {
		if let Some(value) = input.as_ref().and_then(|value| value.get(field)) {
			output[field] = json!(line(field, value, maximum)?);
		}
	}
	Ok(Some(output))
}

/// Transforms decimal text into a bounded line index.
fn line(field: &str, value: &Value, maximum: usize) -> Result<usize, RouteInputIssue> {
	let Some(text) = value.as_str() else {
		return Err(RouteInputIssue::expected(&[field], "string", Some(value)));
	};
	if text.is_empty() || !text.bytes().all(|digit| digit.is_ascii_digit()) {
		return Err(RouteInputIssue::new(
			&[field],
			format!("Invalid string: must match pattern /{LINE_PATTERN}/"),
		));
	}
	let number = text.parse::<f64>().unwrap_or(f64::INFINITY);
	let message = if !number.is_finite() {
		"Invalid input: expected number, received Infinity".to_owned()
	} else if number > 9_007_199_254_740_991.0 {
		"Too big: expected int to be <=9007199254740991".to_owned()
	} else if number < 1.0 {
		"Too small: expected number to be >=1".to_owned()
	} else if number > maximum as f64 {
		format!("Too big: expected number to be <={maximum}")
	} else {
		return Ok(number as usize);
	};
	Err(RouteInputIssue::new(&[field], message))
}

/// Checks the JSON memo shape before the business operation applies its byte limit.
pub(super) fn body(input: Option<Value>) -> Result<Option<Value>, RouteInputIssue> {
	let Some(fields) = input.as_ref().and_then(Value::as_object) else {
		return Err(RouteInputIssue::expected(&[], "object", input.as_ref()));
	};
	let value = fields.get("text");
	let Some(text) = value.and_then(Value::as_str) else {
		return Err(RouteInputIssue::expected(&["text"], "string", value));
	};
	if text.chars().take(4097).count() > 4096 {
		return Err(RouteInputIssue::new(
			&["text"],
			"Too big: expected string to have <=4096 characters",
		));
	}
	if fields.len() != 1 {
		return Err(RouteInputIssue::new(&[], "Unrecognized memo fields."));
	}
	Ok(input)
}

/// Preserves line breaks within a one-based window of the saved text.
pub(super) fn render_window(text: String, query: &Value) -> String {
	let start = query["start"].as_u64().unwrap_or(1) as usize;
	let limit = query["limit"].as_u64().map(|limit| limit as usize);
	if start == 1 && limit.is_none() {
		return text;
	}
	text.split('\n')
		.skip(start - 1)
		.take(limit.unwrap_or(usize::MAX))
		.collect::<Vec<_>>()
		.join("\n")
}
