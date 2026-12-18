//! Exact base-ten decimal values without binary floating point persistence.

use std::cmp::Ordering;

use super::core::*;
use super::string::{literal_default, primitive_input};
use crate::config::{parse_number, trim_ecmascript};
use crate::db::DbError;

/// An exact DECIMAL column whose application representation is canonical decimal text.
#[derive(Clone)]
pub struct DecimalField {
	precision: usize,
	scale: usize,
	min: Option<String>,
	max: Option<String>,
	json_number: bool,
	numeric: bool,
	options: FieldOptions,
}

impl Default for DecimalField {
	/// Creates an optional exact DECIMAL(12,4) field.
	fn default() -> Self {
		Self {
			precision: 12,
			scale: 4,
			min: None,
			max: None,
			json_number: false,
			numeric: false,
			options: FieldOptions::default(),
		}
	}
}

impl DecimalField {
	/// Creates exact storage with explicit total precision and fractional scale.
	pub fn new(precision: usize, scale: usize) -> Self {
		Self {
			precision,
			scale,
			..Self::default()
		}
	}
	/// Sets an exact minimum; malformed bounds are rejected when schema is resolved.
	pub fn min(mut self, value: impl ToString) -> Self {
		self.min = Some(value.to_string());
		self
	}
	/// Sets an exact maximum; malformed bounds are rejected when schema is resolved.
	pub fn max(mut self, value: impl ToString) -> Self {
		self.max = Some(value.to_string());
		self
	}
	/// Chooses numeric JSON for an exact field with a number-based client contract.
	///
	/// Typed values and SQL remain exact decimal text. JSON numbers use finite f64
	/// precision, so consumers requiring exact decimal wire values should retain
	/// the default string representation instead.
	pub fn json_number(mut self, enabled: bool) -> Self {
		self.json_number = enabled;
		self
	}
	/// Uses numeric application values and lets MariaDB round to the declared column scale.
	pub fn numeric(mut self) -> Self {
		self.numeric = true;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Rejects invalid or unsupported MariaDB decimal schema constraints.
	fn check_config(&self) -> Result<(), DbError> {
		if self.precision == 0
			|| self.precision > 65
			|| self.scale > 38
			|| self.scale > self.precision
		{
			return Err(DbError::Definition("decimal precision must be 1..=65 and scale must be 0..=38 and no greater than precision".into()));
		}
		let minimum_exceeds_maximum = if self.numeric {
			let min = numeric_bound(self.min.as_deref(), "minimum")?;
			let max = numeric_bound(self.max.as_deref(), "maximum")?;
			min.zip(max).is_some_and(|(min, max)| min > max)
		} else {
			let min = self
				.min
				.as_deref()
				.map(normalize_decimal)
				.transpose()
				.map_err(|_| DbError::Definition("decimal minimum is invalid".into()))?;
			let max = self
				.max
				.as_deref()
				.map(normalize_decimal)
				.transpose()
				.map_err(|_| DbError::Definition("decimal maximum is invalid".into()))?;
			min.zip(max)
				.is_some_and(|(min, max)| compare_decimal(&min, &max) == Ordering::Greater)
		};
		if minimum_exceeds_maximum {
			return Err(DbError::Definition(
				"decimal minimum exceeds maximum".into(),
			));
		}
		Ok(())
	}
}

impl ScalarCodec for DecimalField {
	/// Projects numeric application values or the selected wire format for exact decimals.
	fn display_value(&self, value: &Value, context: &FieldContext) -> serde_json::Value {
		if self.numeric && matches!(value, Value::Null) {
			return self
				.initial_value(context)
				.map_or(serde_json::Value::Null, |value| {
					numeric_input(value).to_json()
				});
		}
		if self.json_number {
			if let Value::Decimal(value) = value {
				if let Some(number) = value
					.parse::<f64>()
					.ok()
					.and_then(serde_json::Number::from_f64)
				{
					return serde_json::Value::Number(number);
				}
			}
		}
		value.to_json()
	}
	/// Returns reusable decimal defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Applies a configured numeric default when reading a legacy SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		if self.numeric {
			self.initial_value(context)
		} else {
			None
		}
	}
	/// Normalizes application input using the field's declared numeric or exact representation.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		if self.numeric {
			return Ok(numeric_input(value));
		}
		let input = match value {
			Value::Null => return Ok(Value::Null),
			Value::Text(value) | Value::Decimal(value) if value.is_empty() => {
				return Ok(Value::Null)
			}
			Value::Text(value) | Value::Decimal(value) => value,
			Value::Integer(value) => value.to_string(),
			Value::Unsigned(value) => value.to_string(),
			Value::Float(value) if value.is_finite() => value.to_string(),
			Value::Json(serde_json::Value::Number(value)) => value.to_string(),
			Value::Json(serde_json::Value::String(value)) => {
				return self.parse(Value::Text(value), context)
			}
			_ => return Ok(Value::Null),
		};
		match normalize_decimal(&input) {
			Ok(value) => Ok(Value::Decimal(value)),
			Err(DecimalParseError::Invalid) => Ok(Value::Null),
			Err(DecimalParseError::TooLarge) => Err(DbError::Fields(vec![context.error(
				"decimalRange",
				"decimal input exceeds supported numeric bounds",
			)])),
		}
	}
	/// Reads the driver's decimal text through the field's application conversion.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Binds decimal text, avoiding binary-float comparisons and premature scale rounding.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Decimal(value) => Ok(DbValue::Text(value.clone())),
			Value::Float(value) if self.numeric && value.is_finite() => {
				Ok(DbValue::Text(value.to_string()))
			}
			_ => Err(DbError::Fields(vec![
				context.error("decimal", "value must be a normalized decimal")
			])),
		}
	}
	/// Enforces numeric write bounds, or exact bounds, precision and scale for exact fields.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		if let Value::Float(value) = value {
			let mut errors = Vec::new();
			if self
				.min
				.as_deref()
				.and_then(numeric_text)
				.is_some_and(|min| *value < min)
			{
				errors.push(context.error("min", "decimal value is below its minimum"));
			}
			if self
				.max
				.as_deref()
				.and_then(numeric_text)
				.is_some_and(|max| *value > max)
			{
				errors.push(context.error("max", "decimal value exceeds its maximum"));
			}
			return errors;
		}
		let Value::Decimal(value) = value else {
			return vec![];
		};
		let mut errors = vec![];
		let unsigned = value.trim_start_matches('-');
		let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
		if integer.trim_start_matches('0').len() > self.precision.saturating_sub(self.scale) {
			errors.push(context.error(
				"precision",
				"decimal integer digits exceed the column precision",
			));
		}
		if fraction.len() > self.scale {
			errors
				.push(context.error("scale", "decimal fractional digits exceed the column scale"));
		}
		if self
			.min
			.as_deref()
			.and_then(|min| normalize_decimal(min).ok())
			.is_some_and(|min| compare_decimal(value, &min) == Ordering::Less)
		{
			errors.push(context.error("min", "decimal value is below its minimum"));
		}
		if self
			.max
			.as_deref()
			.and_then(|max| normalize_decimal(max).ok())
			.is_some_and(|max| compare_decimal(value, &max) == Ordering::Greater)
		{
			errors.push(context.error("max", "decimal value exceeds its maximum"));
		}
		errors
	}
	/// Keeps numeric query predicates independent of the current assignment bounds.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		let value = self.parse(input, context)?;
		if !self.numeric {
			let errors = self.validate_value(&value, context);
			if !errors.is_empty() {
				return Err(DbError::Fields(errors));
			}
		}
		self.encode(&value, context)
	}
	/// Describes DECIMAL storage and the literal default after MariaDB scale rounding.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		self.check_config()?;
		let mut schema = literal_default(
			FieldSchema::column(
				context,
				format!("decimal({},{})", self.precision, self.scale),
				StorageType::Text,
			),
			self,
			context,
		)?;
		if let (true, Some(DbValue::Text(value))) =
			(self.numeric, schema.columns[0].default.as_mut())
		{
			*value = round_default(value, self.scale);
			let whole = value
				.trim_start_matches('-')
				.split('.')
				.next()
				.unwrap_or("0");
			if whole.trim_start_matches('0').len() > self.precision - self.scale {
				return Err(DbError::Fields(vec![context.error(
					"precision",
					"decimal default exceeds the column precision",
				)]));
			}
		}
		Ok(schema)
	}
	/// Uses the database editor's number control for decimal values.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Number))
	}

	/// Publishes bounds in the application's decimal representation.
	fn ui(&self) -> FieldUi {
		let mut ui = FieldUi {
			form: Some("DomNumberInput".into()),
			search: Some("DomNumberInput".into()),
			..FieldUi::default()
		};
		ui.props.insert("step".into(), "any".into());
		for (key, bound) in [("min", &self.min), ("max", &self.max)] {
			if let Some(bound) = bound {
				let value = if self.numeric {
					serde_json::json!(numeric_text(bound))
				} else {
					bound.clone().into()
				};
				ui.props.insert(key.into(), value);
			}
		}
		ui
	}
}

/// Parses numeric form text while distinguishing absent input from whitespace representing zero.
fn numeric_text(input: &str) -> Option<f64> {
	if input.is_empty() {
		return None;
	}
	let trimmed = trim_ecmascript(input);
	if trimmed.is_empty() {
		Some(0.0)
	} else {
		parse_number(trimmed)
	}
}

/// Converts native numbers or decoded JSON numbers and strings into finite application values.
fn numeric_input(input: Value) -> Value {
	let result = match input {
		Value::Text(value) | Value::Decimal(value) => numeric_text(&value),
		Value::Float(value) => Some(value),
		Value::Integer(value) => Some(value as f64),
		Value::Unsigned(value) => Some(value as f64),
		Value::Json(value) => value
			.as_f64()
			.or_else(|| value.as_str().and_then(numeric_text)),
		_ => None,
	};
	result
		.filter(|value| value.is_finite())
		.map_or(Value::Null, Value::Float)
}

/// Rejects malformed declared limits during model schema resolution.
fn numeric_bound(value: Option<&str>, label: &str) -> Result<Option<f64>, DbError> {
	value
		.map(|value| {
			numeric_text(value)
				.ok_or_else(|| DbError::Definition(format!("decimal {label} is invalid")))
		})
		.transpose()
}

/// Rounds a finite decimal literal to the SQL scale with ties away from zero.
fn round_default(value: &str, scale: usize) -> String {
	let unsigned = value.trim_start_matches('-');
	let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
	if fraction.len() <= scale {
		return value.into();
	}
	let mut digits = format!("{whole}{}", &fraction[..scale]).into_bytes();
	let mut carry = fraction.as_bytes()[scale] >= b'5';
	for digit in digits.iter_mut().rev() {
		if !carry {
			break;
		}
		carry = *digit == b'9';
		*digit = if carry { b'0' } else { *digit + 1 };
	}
	if carry {
		digits.insert(0, b'1');
	}
	if scale > 0 {
		digits.insert(digits.len() - scale, b'.');
	}
	if value.starts_with('-') {
		digits.insert(0, b'-');
	}
	String::from_utf8(digits).expect("numeric literal is ASCII")
}

/// Distinguishes malformed numeric input from explicit overflow/resource bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DecimalParseError {
	Invalid,
	TooLarge,
}

/// Canonicalizes signed decimal/scientific notation with bounded allocation and no float math.
pub(crate) fn normalize_decimal(input: &str) -> Result<String, DecimalParseError> {
	let input = input.trim();
	if input.is_empty() {
		return Ok("0".into());
	}
	if input.len() > 4096 {
		return Err(DecimalParseError::TooLarge);
	}
	let (negative, input) = match input.as_bytes().first() {
		Some(b'-') => (true, &input[1..]),
		Some(b'+') => (false, &input[1..]),
		_ => (false, input),
	};
	let mut parts = input.split(['e', 'E']);
	let mantissa = parts.next().ok_or(DecimalParseError::Invalid)?;
	let exponent = if let Some(value) = parts.next() {
		let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
		if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
			return Err(DecimalParseError::Invalid);
		}
		value
			.parse::<i32>()
			.map_err(|_| DecimalParseError::TooLarge)?
	} else {
		0
	};
	if parts.next().is_some() || mantissa.is_empty() {
		return Err(DecimalParseError::Invalid);
	}
	let mut decimal_parts = mantissa.split('.');
	let whole = decimal_parts.next().unwrap_or("");
	let fraction = decimal_parts.next().unwrap_or("");
	if decimal_parts.next().is_some()
		|| (whole.is_empty() && fraction.is_empty())
		|| !whole
			.bytes()
			.chain(fraction.bytes())
			.all(|byte| byte.is_ascii_digit())
	{
		return Err(DecimalParseError::Invalid);
	}
	if exponent.unsigned_abs() > 4096 {
		return Err(DecimalParseError::TooLarge);
	}
	let digits = format!("{whole}{fraction}");
	if digits.bytes().all(|byte| byte == b'0') {
		return Ok("0".into());
	}
	let position =
		i64::try_from(whole.len()).map_err(|_| DecimalParseError::TooLarge)? + i64::from(exponent);
	let expanded = if position <= 0 {
		format!("0.{}{digits}", "0".repeat((-position) as usize))
	} else if position >= digits.len() as i64 {
		format!("{digits}{}", "0".repeat(position as usize - digits.len()))
	} else {
		format!(
			"{}.{}",
			&digits[..position as usize],
			&digits[position as usize..]
		)
	};
	let (integer, fraction) = expanded.split_once('.').unwrap_or((&expanded, ""));
	let integer = integer.trim_start_matches('0');
	let integer = if integer.is_empty() { "0" } else { integer };
	let fraction = fraction.trim_end_matches('0');
	if integer.len() > 65 || fraction.len() > 65 {
		return Err(DecimalParseError::TooLarge);
	}
	let normalized = if fraction.is_empty() {
		integer.to_owned()
	} else {
		format!("{integer}.{fraction}")
	};
	Ok(if negative {
		format!("-{normalized}")
	} else {
		normalized
	})
}

/// Compares canonical signed decimals by sign, whole digits, and padded fractions.
pub(crate) fn compare_decimal(left: &str, right: &str) -> Ordering {
	let left_negative = left.starts_with('-');
	let right_negative = right.starts_with('-');
	if left_negative != right_negative {
		return if left_negative {
			Ordering::Less
		} else {
			Ordering::Greater
		};
	}
	let left = left.trim_start_matches('-');
	let right = right.trim_start_matches('-');
	let (left_integer, left_fraction) = left.split_once('.').unwrap_or((left, ""));
	let (right_integer, right_fraction) = right.split_once('.').unwrap_or((right, ""));
	let mut ordering = left_integer
		.len()
		.cmp(&right_integer.len())
		.then_with(|| left_integer.cmp(right_integer));
	if ordering == Ordering::Equal {
		let width = left_fraction.len().max(right_fraction.len());
		ordering = left_fraction
			.bytes()
			.chain(std::iter::repeat(b'0'))
			.take(width)
			.cmp(
				right_fraction
					.bytes()
					.chain(std::iter::repeat(b'0'))
					.take(width),
			);
	}
	if left_negative {
		ordering.reverse()
	} else {
		ordering
	}
}
