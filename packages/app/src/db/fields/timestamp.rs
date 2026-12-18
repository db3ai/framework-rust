//! UTC timestamp normalization and field-owned create/update generation.

use std::sync::LazyLock;

use chrono::{DateTime, SecondsFormat, Utc};
use regex::Regex;
use serde_json::Value as JsonValue;

use super::core::*;
use super::string::{literal_default, primitive_input};
use crate::config::trim_ecmascript;
use crate::db::DbError;
use crate::validation::Rule;

static MODEL_TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"^([0-9]{4}-[0-9]{2}-[0-9]{2})(?:[T ]([0-9]{2}:[0-9]{2}:[0-5][0-9])(?:\.([0-9]{1,6}))?(Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])?)?$")
		.expect("static timestamp expression")
});

/// Lifecycle event that supplies the current UTC timestamp automatically.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TimestampAuto {
	Create,
	Update,
	Both,
}

/// A UTC timestamp with optional automatic creation/update values.
#[derive(Clone, Default)]
pub struct TimestampField {
	precision: u8,
	auto: Option<TimestampAuto>,
	options: FieldOptions,
}

impl TimestampField {
	/// Selects fractional SQL precision between zero and six digits.
	pub fn precision(mut self, precision: u8) -> Self {
		self.precision = precision;
		self
	}
	/// Supplies current UTC time at the selected persistence lifecycle events.
	pub fn auto(mut self, auto: TimestampAuto) -> Self {
		self.auto = Some(auto);
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Formats the common application representation with UTC milliseconds.
	fn application_value(value: DateTime<Utc>) -> Value {
		Value::Timestamp(value.to_rfc3339_opts(SecondsFormat::Millis, true))
	}
}

impl ScalarCodec for TimestampField {
	/// Exposes exactly the configured create/update timestamp generation phases.
	fn automatic_timestamp(&self, mode: WriteMode) -> bool {
		matches!(
			(self.auto, mode),
			(Some(TimestampAuto::Both), _)
				| (Some(TimestampAuto::Create), WriteMode::Insert)
				| (Some(TimestampAuto::Update), WriteMode::Update)
		)
	}

	/// Returns reusable timestamp defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Parses ISO offsets and naive SQL date/time input as UTC, rejecting invalid dates.
	fn parse(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(match value {
			Value::Text(value) | Value::Timestamp(value) | Value::Json(JsonValue::String(value)) => parse_timestamp(&value)
				.map(Self::application_value)
				.unwrap_or(Value::Null),
			_ => Value::Null,
		})
	}
	/// Treats timezone-free database values as UTC components.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Resolves a literal or factory value when the stored column contains SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Preserves an explicitly cleared value until a subsequent load applies a default.
	fn display_value(&self, value: &Value, _context: &FieldContext) -> JsonValue {
		value.to_json()
	}
	/// Sends UTC calendar components as bound text, independent from process time zone.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Timestamp(value) => {
				let value = parse_timestamp(value).ok_or_else(|| {
					DbError::Fields(vec![
						context.error("timestamp", "value must be a valid UTC timestamp")
					])
				})?;
				let encoded = value.format("%Y-%m-%d %H:%M:%S%.3f").to_string();
				Ok(DbValue::Text(encoded))
			}
			_ => {
				Err(DbError::Fields(vec![context.error(
					"timestamp",
					"value must be a normalized timestamp",
				)]))
			}
		}
	}
	/// Supplies the automatic value to a staged write.
	fn before_write(
		&self,
		value: &mut Option<Value>,
		_context: &FieldContext,
		mode: WriteMode,
	) -> Result<(), DbError> {
		if ScalarCodec::automatic_timestamp(self, mode) {
			*value = Some(Self::application_value(Utc::now()));
		}
		Ok(())
	}
	/// Describes a timestamp column with validated fractional precision.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if self.precision > 6 {
			return Err(DbError::Definition(
				"timestamp precision must be between 0 and 6".into(),
			));
		}
		literal_default(
			FieldSchema::column(
				context,
				if self.precision == 0 {
					"timestamp".into()
				} else {
					format!("timestamp({})", self.precision)
				},
				StorageType::Text,
			),
			self,
			context,
		)
	}
	/// Uses the database editor's date and time control.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Datetime))
	}

	/// Applies the request presence rule before the model parses the instant.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		Ok(vec![if context.options.required || context.options.primary {
			Rule::Required
		} else {
			Rule::Nullable
		}])
	}

	/// Publishes date editing and date-range search hints.
	fn ui(&self) -> FieldUi {
		FieldUi {
			form: Some("DomDatePicker".into()),
			search: Some("DomDateRange".into()),
			..FieldUi::default()
		}
	}
}

/// Parses a supported timestamp while interpreting naive components exclusively as UTC.
fn parse_timestamp(input: &str) -> Option<DateTime<Utc>> {
	let parts = MODEL_TIMESTAMP.captures(trim_ecmascript(input))?;
	let clock = parts.get(2).map_or("00:00:00", |part| part.as_str());
	let fraction = format!("{}000", parts.get(3).map_or("", |part| part.as_str()));
	let offset = parts.get(4).map_or("Z", |part| part.as_str());
	let offset = if offset.len() == 5 {
		format!("{}:{}", &offset[..3], &offset[3..])
	} else {
		offset.to_owned()
	};
	DateTime::parse_from_rfc3339(&format!("{}T{clock}.{}{offset}", &parts[1], &fraction[..3]))
		.ok()
		.map(|value| value.with_timezone(&Utc))
}
