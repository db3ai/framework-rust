//! Pure, non-coercing validation for explicit request boundaries.

use regex::{Regex, RegexBuilder};
use std::sync::LazyLock;

static EMAIL: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+$")
		.expect("static email expression")
});
static ULID: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"(?i-u)^[0-7][0-9A-HJKMNP-TV-Z]{25}$").expect("static ULID expression")
});
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Accepts either ASCII case in a 128-bit Crockford ULID.
pub(crate) fn valid_ulid(text: &str) -> bool {
	ULID.is_match(text)
}

/// All supported request rules; model fields remain responsible for conversion.
#[derive(Clone, Debug)]
pub enum Rule {
	Required,
	Nullable,
	String,
	Number,
	Integer,
	Boolean,
	Email,
	Url,
	Array,
	Object,
	Ulid,
	Uuid,
	Min(f64),
	Max(f64),
	MinLength(usize),
	MaxLength(usize),
	In(Vec<Value>),
	Regex(Regex),
	Message(Box<Rule>, String),
}
/// Ordered rules keyed by a top-level application field name.
pub type Rules = BTreeMap<String, Vec<Rule>>;
/// Safe validation error intentionally omitting submitted data.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Failure {
	pub field: String,
	pub rule: String,
	pub message: String,
}
/// Original, untransformed data and aggregate failures.
#[derive(Clone, Debug, PartialEq)]
pub struct ValidationResult {
	pub data: Map<String, Value>,
	pub errors: Vec<Failure>,
}
impl ValidationResult {
	/// Reports whether every declared rule passed.
	pub fn valid(&self) -> bool {
		self.errors.is_empty()
	}
}
/// Aggregate exception suitable for an HTTP422 response with safe failures.
#[derive(Clone, Debug)]
pub struct ValidationError(pub Vec<Failure>);
impl std::fmt::Display for ValidationError {
	/// Avoids embedding original request data in error text.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("request validation failed")
	}
}
impl std::error::Error for ValidationError {}
impl Rule {
	/// Adds a public application-owned message to a typed rule.
	pub fn message(self, message: impl Into<String>) -> Self {
		Self::Message(Box::new(self), message.into())
	}
	/// Parses the TypeScript shorthand without silently accepting unknown names.
	pub fn parse(input: &str) -> Result<Self, String> {
		let (name, arg) = input.split_once(':').unwrap_or((input, ""));
		Ok(match name {
			"required" => Self::Required,
			"nullable" => Self::Nullable,
			"string" => Self::String,
			"number" => Self::Number,
			"integer" => Self::Integer,
			"boolean" => Self::Boolean,
			"email" => Self::Email,
			"url" => Self::Url,
			"array" => Self::Array,
			"object" => Self::Object,
			"ulid" => Self::Ulid,
			"uuid" => Self::Uuid,
			"min" => Self::Min(number_text(arg).ok_or("invalid minimum")?),
			"max" => Self::Max(number_text(arg).ok_or("invalid maximum")?),
			"minLength" => Self::MinLength(
				trim_text(arg)
					.parse()
					.map_err(|_| "invalid minimum length")?,
			),
			"maxLength" => Self::MaxLength(
				trim_text(arg)
					.parse()
					.map_err(|_| "invalid maximum length")?,
			),
			"in" => Self::In(
				arg.split(',')
					.map(|part| Value::String(trim_text(part).into()))
					.collect(),
			),
			"regex" => Self::Regex(parse_regex(arg)?),
			_ => return Err("unknown validation rule".into()),
		})
	}
	/// Unwraps message overrides for presence handling and evaluation.
	fn base(&self) -> &Rule {
		match self {
			Self::Message(rule, _) => rule.base(),
			rule => rule,
		}
	}
	/// Returns the stable public rule name.
	fn name(&self) -> &'static str {
		match self.base() {
			Self::Required => "required",
			Self::Nullable => "nullable",
			Self::String => "string",
			Self::Number => "number",
			Self::Integer => "integer",
			Self::Boolean => "boolean",
			Self::Email => "email",
			Self::Url => "url",
			Self::Array => "array",
			Self::Object => "object",
			Self::Ulid => "ulid",
			Self::Uuid => "uuid",
			Self::Min(_) => "min",
			Self::Max(_) => "max",
			Self::MinLength(_) => "minLength",
			Self::MaxLength(_) => "maxLength",
			Self::In(_) => "in",
			Self::Regex(_) => "regex",
			Self::Message(_, _) => unreachable!(),
		}
	}
	/// Evaluates one non-presence rule without modifying its input.
	fn passes(&self, value: &Value) -> bool {
		match self.base() {
			Self::Required => !empty(value),
			Self::Nullable => true,
			Self::String => value.is_string(),
			Self::Number => number(value).is_some(),
			Self::Integer => number(value).is_some_and(|number| number.fract() == 0.0),
			Self::Boolean => {
				value.is_boolean()
					|| value
						.as_f64()
						.is_some_and(|number| number == 0.0 || number == 1.0)
					|| value.as_str().is_some_and(|text| {
						matches!(
							trim_text(text).to_lowercase().as_str(),
							"true" | "false" | "1" | "0" | "yes" | "no" | "on" | "off"
						)
					})
			}
			Self::Email => value
				.as_str()
				.is_some_and(|text| text.encode_utf16().count() <= 254 && EMAIL.is_match(text)),
			Self::Url => value.as_str().is_some_and(|text| {
				crate::url::parse_form(text, "https").is_ok_and(|url| {
					matches!(url.scheme(), "http" | "https")
						&& url.host_str().is_some_and(|host| host.contains('.'))
				})
			}),
			Self::Array => value.is_array(),
			Self::Object => value.is_object(),
			Self::Ulid => value.as_str().is_some_and(valid_ulid),
			Self::Uuid => value.as_str().is_some_and(crate::uuid::valid_text),
			Self::Min(min) => size(value).is_some_and(|size| size >= *min),
			Self::Max(max) => size(value).is_some_and(|size| size <= *max),
			Self::MinLength(min) => length(value).is_some_and(|length| length >= *min),
			Self::MaxLength(max) => length(value).is_some_and(|length| length <= *max),
			Self::In(choices) => {
				let value = choice_text(value);
				choices.iter().any(|choice| choice_text(choice) == value)
			}
			Self::Regex(pattern) => value.as_str().is_some_and(|text| pattern.is_match(text)),
			Self::Message(_, _) => unreachable!(),
		}
	}

	/// Formats a failure using the same labels and messages as the reference service.
	fn failure(&self, field: &str) -> Failure {
		let message = match self {
			Self::Message(_, message) => message.clone(),
			Self::Required => format!("{field} is required"),
			Self::Email => format!("{field} must be a valid email address"),
			Self::Url => format!("{field} must be a valid URL"),
			Self::In(_) => format!("{field} must be one of the allowed values"),
			_ => format!("{field} is invalid"),
		};
		Failure {
			field: field.into(),
			rule: self.name().into(),
			message,
		}
	}
}
/// Validates explicit top-level rules and returns detached original data without coercion.
pub fn validate(data: &Value, rules: &Rules) -> ValidationResult {
	let input = data.as_object().cloned().unwrap_or_default();
	let mut errors = Vec::new();
	for (field, rules) in rules {
		let value = input.get(field);
		let nullable = rules
			.iter()
			.any(|rule| matches!(rule.base(), Rule::Nullable));
		for rule in rules {
			let required = matches!(rule.base(), Rule::Required);
			let failed = if required {
				value.is_none_or(empty)
			} else if value.is_none_or(Value::is_null)
				|| (nullable && value == Some(&Value::String(String::new())))
			{
				false
			} else {
				!rule.passes(value.expect("present validation value"))
			};
			if failed {
				errors.push(rule.failure(field));
			}
		}
	}
	ValidationResult {
		data: input,
		errors,
	}
}
/// Returns original data on success or structured failures on invalid input.
pub fn assert_valid(data: &Value, rules: &Rules) -> Result<Map<String, Value>, ValidationError> {
	let result = validate(data, rules);
	if result.valid() {
		Ok(result.data)
	} else {
		Err(ValidationError(result.errors))
	}
}
/// Implements request-presence emptiness without trimming whitespace.
fn empty(value: &Value) -> bool {
	value.is_null()
		|| value.as_str().is_some_and(str::is_empty)
		|| value.as_array().is_some_and(Vec::is_empty)
}
/// Parses finite numeric strings for validation while preserving their stored input type.
fn number(value: &Value) -> Option<f64> {
	value
		.as_f64()
		.or_else(|| value.as_str().and_then(number_text))
		.filter(|number| number.is_finite())
}
/// Trims ECMAScript whitespace from rule arguments and form spellings.
fn trim_text(text: &str) -> &str {
	text.trim_matches(|character: char| {
		character == '\u{feff}' || character.is_whitespace() && character != '\u{85}'
	})
}
/// Validates finite decimal and unsigned radix notation from text.
fn number_text(text: &str) -> Option<f64> {
	let text = trim_text(text);
	let radix = match text.as_bytes() {
		[b'0', b'x' | b'X', ..] => 16,
		[b'0', b'o' | b'O', ..] => 8,
		[b'0', b'b' | b'B', ..] => 2,
		_ => return crate::config::parse_number(text),
	};
	let digits = text.get(2..).filter(|digits| !digits.is_empty())?;
	let number = digits.chars().try_fold(0.0_f64, |value, character| {
		Some(value * f64::from(radix) + f64::from(character.to_digit(radix)?))
	})?;
	number.is_finite().then_some(number)
}
/// Measures TypeScript-compatible string length or array length.
fn length(value: &Value) -> Option<usize> {
	value
		.as_str()
		.map(|text| text.encode_utf16().count())
		.or_else(|| value.as_array().map(Vec::len))
}
/// Applies numeric comparison first, otherwise string/array length comparison.
fn size(value: &Value) -> Option<f64> {
	number(value).or_else(|| length(value).map(|length| length as f64))
}
/// Implements the reference string comparison for JSON choice values.
fn choice_text(value: &Value) -> String {
	match value {
		Value::String(text) => text.clone(),
		Value::Number(number) => {
			let number = number.as_f64().expect("JSON number");
			if number == 0.0 {
				return "0".into();
			}
			if (1e-6..1e21).contains(&number.abs()) {
				return number.to_string();
			}
			let text = format!("{number:e}");
			let (mantissa, exponent) = text.split_once('e').expect("scientific notation");
			if exponent.starts_with('-') {
				text
			} else {
				format!("{mantissa}e+{exponent}")
			}
		}
		Value::Bool(value) => value.to_string(),
		Value::Null => "null".into(),
		Value::Array(values) => values
			.iter()
			.map(|value| {
				if value.is_null() {
					String::new()
				} else {
					choice_text(value)
				}
			})
			.collect::<Vec<_>>()
			.join(","),
		Value::Object(_) => "[object Object]".into(),
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

/// Parses stateless slash-delimited regex flags while rejecting unsupported/stateful JS semantics.
fn parse_regex(input: &str) -> Result<Regex, String> {
	let (pattern, flags) = if let Some(body) = input.strip_prefix('/') {
		body.rsplit_once('/').unwrap_or((input, ""))
	} else {
		(input, "")
	};
	let mut builder = RegexBuilder::new(pattern);
	let mut seen = std::collections::HashSet::new();
	for flag in flags.chars() {
		if !seen.insert(flag) {
			return Err("duplicate regular expression flag".into());
		}
		match flag {
			'i' => {
				builder.case_insensitive(true);
			}
			'm' => {
				builder.multi_line(true);
			}
			's' => {
				builder.dot_matches_new_line(true);
			}
			'u' => {}
			_ => return Err("unsupported or stateful regular expression flag".into()),
		}
	}
	builder
		.build()
		.map_err(|_| "invalid regular expression".into())
}
