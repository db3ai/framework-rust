//! Ordered model JSON for persistence and field-aware predicates.

use std::{collections::BTreeMap, fmt::Write};

use serde_json::{Number, Value, value::RawValue};

use crate::ecmascript::property_index;

/// Decodes authored text using TypeScript's number precision and retains the document's object order.
pub(super) fn parse_document(text: &str) -> Result<Value, serde_json::Error> {
	let mut value = serde_json::from_str(text)?;
	normalize_text_integers(&mut value);
	Ok(value)
}

/// Serializes an application value, preserving the full precision of native integer values.
pub(super) fn serialize_value(value: &Value) -> Result<String, serde_json::Error> {
	let mut document = String::new();
	append_value(&mut document, value)?;
	Ok(document)
}

/// Applies ECMAScript string conversion to a decoded JSON token, including array joining.
pub(super) fn coerce_json_text(item: &RawValue, depth: usize) -> Option<String> {
	if depth >= 128 {
		return None;
	}
	let text = item.get();
	match *text.as_bytes().first()? {
		b'"' => serde_json::from_str(text).ok(),
		b'[' => {
			let array: Vec<&RawValue> = serde_json::from_str(text).ok()?;
			let parts = array
				.into_iter()
				.map(|item| {
					if item.get() == "null" {
						Some(String::new())
					} else {
						coerce_json_text(item, depth + 1)
					}
				})
				.collect::<Option<Vec<_>>>()?;
			Some(parts.join(","))
		}
		b'{' => {
			let object: BTreeMap<String, &RawValue> = serde_json::from_str(text).ok()?;
			(!object.contains_key("toString")).then(|| "[object Object]".into())
		}
		b'n' | b't' | b'f' => Some(text.into()),
		_ => Some(ecmascript_number_text(text.parse().ok()?)),
	}
}

/// Formats a binary64 JavaScript number for string coercion.
pub(super) fn ecmascript_number_text(value: f64) -> String {
	match Number::from_f64(value) {
		Some(number) => {
			let mut result = String::new();
			append_number(&mut result, &number);
			result
		}
		None if value.is_nan() => "NaN".into(),
		None if value.is_sign_negative() => "-Infinity".into(),
		None => "Infinity".into(),
	}
}

/// Rounds large integers from textual assignment to binary64, as JavaScript JSON parsing does.
fn normalize_text_integers(value: &mut Value) {
	const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
	match value {
		Value::Object(fields) => fields.values_mut().for_each(normalize_text_integers),
		Value::Array(items) => items.iter_mut().for_each(normalize_text_integers),
		Value::Number(number) => {
			let magnitude = number
				.as_u64()
				.or_else(|| number.as_i64().map(i64::unsigned_abs));
			if magnitude.is_some_and(|magnitude| magnitude > MAX_SAFE_INTEGER) {
				*number = Number::from_f64(number.as_f64().expect("integer has a binary64 value"))
					.expect("integer converts to a finite number");
			}
		}
		_ => {}
	}
}

/// Encodes one value using the model field's ordering, escaping and number rules.
fn append_value(document: &mut String, value: &Value) -> Result<(), serde_json::Error> {
	match value {
		Value::Object(fields) => {
			let mut properties: Vec<_> = fields.iter().collect();
			properties.sort_by_cached_key(|(key, _)| property_index(key));
			document.push('{');
			for (position, (key, value)) in properties.into_iter().enumerate() {
				if position != 0 {
					document.push(',');
				}
				document.push_str(&serde_json::to_string(key)?);
				document.push(':');
				append_value(document, value)?;
			}
			document.push('}');
		}
		Value::Array(array) => {
			document.push('[');
			for (position, value) in array.into_iter().enumerate() {
				if position != 0 {
					document.push(',');
				}
				append_value(document, value)?;
			}
			document.push(']');
		}
		Value::String(text) => document.push_str(&serde_json::to_string(text)?),
		Value::Number(number) => append_number(document, number),
		Value::Bool(true) => document.push_str("true"),
		Value::Bool(false) => document.push_str("false"),
		Value::Null => document.push_str("null"),
	}
	Ok(())
}

/// Writes native integers exactly and formats floating values with ECMAScript's exponent cutoffs.
pub(super) fn append_number(document: &mut String, number: &Number) {
	if !number.is_f64() {
		write!(document, "{number}").expect("formatting into String is infallible");
		return;
	}
	if number.as_f64() == Some(0.0) {
		document.push('0');
		return;
	}
	let shortest = number.to_string();
	let shortest = if let Some(unsigned) = shortest.strip_prefix('-') {
		document.push('-');
		unsigned
	} else {
		&shortest
	};
	let (mantissa, exponent) = match shortest.split_once('e') {
		Some((mantissa, exponent)) => (
			mantissa,
			exponent.parse::<i32>().expect("binary64 exponent"),
		),
		None => (shortest, 0),
	};
	let digits: String = mantissa.chars().filter(|digit| *digit != '.').collect();
	let significant = digits.trim_start_matches('0');
	let point = mantissa.find('.').unwrap_or(mantissa.len()) as i32 + exponent
		- (digits.len() - significant.len()) as i32;
	let significant = significant.trim_end_matches('0');
	match point {
		-5..=0 => {
			document.push_str("0.");
			document.extend(std::iter::repeat_n('0', (-point) as usize));
			document.push_str(significant);
		}
		1..=21 => {
			let point = point as usize;
			let (left, right) = significant.split_at(point.min(significant.len()));
			document.push_str(left);
			document.extend(std::iter::repeat_n('0', point.saturating_sub(left.len())));
			if !right.is_empty() {
				document.push('.');
				document.push_str(right);
			}
		}
		_ => {
			let (left, right) = significant.split_at(1);
			document.push_str(left);
			if !right.is_empty() {
				document.push('.');
				document.push_str(right);
			}
			write!(document, "e{:+}", point - 1).expect("formatting into String is infallible");
		}
	}
}
