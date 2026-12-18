//! Exact signed/unsigned integer conversion and storage-range validation.

use super::core::*;
use super::decimal::{normalize_decimal, DecimalParseError};
use super::string::{literal_default, primitive_input};
use crate::config::trim_ecmascript;
use crate::db::DbError;

/// A SQL integer with exact input conversion and configurable range constraints.
#[derive(Clone, Default)]
pub struct IntegerField {
	min: Option<i128>,
	max: Option<i128>,
	unsigned: bool,
	big: bool,
	options: FieldOptions,
}

impl IntegerField {
	/// Sets a minimum without reducing large unsigned values to floating point.
	pub fn min(mut self, value: impl Into<i128>) -> Self {
		self.min = Some(value.into());
		self
	}
	/// Sets a maximum without reducing large unsigned values to floating point.
	pub fn max(mut self, value: impl Into<i128>) -> Self {
		self.max = Some(value.into());
		self
	}
	/// Selects an unsigned SQL column and rejects negative values before persistence.
	pub fn unsigned(mut self, unsigned: bool) -> Self {
		self.unsigned = unsigned;
		self
	}
	/// Selects BIGINT instead of the default 32-bit SQL INTEGER.
	pub fn big(mut self, big: bool) -> Self {
		self.big = big;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
}

impl ScalarCodec for IntegerField {
	/// Returns reusable integer defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Applies a configured default when legacy storage contains SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		self.initial_value(context)
	}
	/// Converts integer/numeric text exactly and truncates fractional parts toward zero.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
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
		let number = match integer_literal(trim_ecmascript(&input)) {
			Ok(value) => value,
			Err(DecimalParseError::Invalid) => return Ok(Value::Null),
			Err(DecimalParseError::TooLarge) => {
				return Err(DbError::Fields(vec![context.error(
					"integerRange",
					"integer input exceeds supported numeric bounds",
				)]))
			}
		};
		if self.unsigned {
			u64::try_from(number).map(Value::Unsigned).map_err(|_| {
				DbError::Fields(vec![
					context.error("integerRange", "integer must fit an unsigned 64-bit value")
				])
			})
		} else {
			i64::try_from(number).map(Value::Integer).map_err(|_| {
				DbError::Fields(vec![
					context.error("integerRange", "integer must fit a signed 64-bit value")
				])
			})
		}
	}
	/// Converts stored integer primitives without losing their exact bits.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Encodes typed signed or unsigned values as corresponding SQL parameters.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Integer(value) => Ok(DbValue::Integer(*value)),
			Value::Unsigned(value) => Ok(DbValue::Unsigned(*value)),
			_ => Err(DbError::Fields(vec![
				context.error("integer", "value must be a normalized integer")
			])),
		}
	}
	/// Normalizes predicates while allowing lookups of values written before a tighter bound.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Validates configured bounds and the SQL integer width before issuing SQL.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let number = match value {
			Value::Integer(value) => i128::from(*value),
			Value::Unsigned(value) => i128::from(*value),
			_ => return vec![],
		};
		let mut errors = vec![];
		if self.min.is_some_and(|min| number < min) {
			errors.push(context.error("min", "integer value is below its minimum"));
		}
		if self.max.is_some_and(|max| number > max) {
			errors.push(context.error("max", "integer value exceeds its maximum"));
		}
		let (minimum, maximum) = match (self.big, self.unsigned) {
			(true, true) => (0, i128::from(u64::MAX)),
			(true, false) => (i128::from(i64::MIN), i128::from(i64::MAX)),
			(false, true) => (0, i128::from(u32::MAX)),
			(false, false) => (i128::from(i32::MIN), i128::from(i32::MAX)),
		};
		if number < minimum || number > maximum {
			errors.push(context.error("integerRange", "integer does not fit its SQL column type"));
		}
		errors
	}
	/// Describes the configured SQL integer width and signedness.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if self.min.zip(self.max).is_some_and(|(min, max)| min > max) {
			return Err(DbError::Definition(
				"integer minimum exceeds maximum".into(),
			));
		}
		let sql_type = format!(
			"{}{}",
			if self.big { "bigint" } else { "integer" },
			if self.unsigned { " unsigned" } else { "" }
		);
		literal_default(
			FieldSchema::column(
				context,
				sql_type,
				if self.unsigned {
					StorageType::Unsigned
				} else {
					StorageType::Integer
				},
			),
			self,
			context,
		)
	}
	/// Uses the database editor's number control for integer values.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Number))
	}

	/// Publishes numeric form/search hints with exact bound metadata.
	fn ui(&self) -> FieldUi {
		let mut ui = FieldUi {
			form: Some("DomNumberInput".into()),
			search: Some("DomNumberInput".into()),
			..FieldUi::default()
		};
		if let Some(value) = self.min {
			ui.props.insert(
				"min".into(),
				serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into()),
			);
		}
		if let Some(value) = self.max {
			ui.props.insert(
				"max".into(),
				serde_json::to_value(value).unwrap_or_else(|_| value.to_string().into()),
			);
		}
		ui
	}
}

/// Reads decimal or unsigned radix form text without rounding through binary floating point.
fn integer_literal(input: &str) -> Result<i128, DecimalParseError> {
	let radix = match input.as_bytes().get(..2) {
		Some(b"0x" | b"0X") => 16,
		Some(b"0o" | b"0O") => 8,
		Some(b"0b" | b"0B") => 2,
		_ => {
			if input.trim() != input {
				return Err(DecimalParseError::Invalid);
			}
			if input.parse::<f64>().is_ok_and(|number| number.abs() < 1.0) {
				return Ok(0);
			}
			let decimal = normalize_decimal(input)?;
			return decimal
				.split('.')
				.next()
				.unwrap_or("0")
				.parse()
				.map_err(|_| DecimalParseError::TooLarge);
		}
	};
	let digits = &input[2..];
	if digits.is_empty() || !digits.chars().all(|character| character.is_digit(radix)) {
		return Err(DecimalParseError::Invalid);
	}
	i128::from_str_radix(digits, radix).map_err(|_| DecimalParseError::TooLarge)
}
