//! Permissive JSON application values with explicit text-document parsing.

use serde_json::Value as JsonValue;

use super::core::*;
use super::json_document::{parse_document, serialize_value};
use super::string::primitive_input;
use crate::db::DbError;

/// Any JSON value stored in a native JSON-compatible column.
#[derive(Clone, Default)]
pub struct JsonField {
	options: FieldOptions,
}

impl JsonField {
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
}

impl ScalarCodec for JsonField {
	/// Returns reusable JSON options.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Parses text documents and preserves already decoded JSON, including scalar shapes.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		let json = match value {
			Value::Null => return Ok(Value::Null),
			Value::Text(value) if value.is_empty() => return Ok(Value::Null),
			Value::Text(value) => parse_document(&value).map_err(|_| {
				DbError::Fields(vec![
					context.error("json", "input must contain a valid JSON document")
				])
			})?,
			Value::Json(value) => value,
			Value::Float(value) if !value.is_finite() => {
				return Err(DbError::Fields(vec![
					context.error("json", "JSON numbers must be finite")
				]))
			}
			value => value.to_json(),
		};
		Ok(decoded_json(json))
	}
	/// Treats a model default as an application value, including a decoded string.
	fn parse_default(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(decoded_json(value.to_json()))
	}
	/// Resolves application defaults for existing SQL NULLs.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Loads database JSON in storage order and retains the precision of native integers.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		match value {
			DbValue::Text(text) if !text.is_empty() => {
				serde_json::from_str(text).map(decoded_json).map_err(|_| {
					DbError::Fields(vec![
						context.error("json", "storage must contain a valid JSON document")
					])
				})
			}
			_ => self.parse(primitive_input(value), context),
		}
	}
	/// Projects empty JSON scalars through the model's public default when present.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		if matches!(value, Value::Null) || empty_json_string(value) {
			if let Some(default) = self.default_for_null(context) {
				return default.to_json();
			}
		}
		value.to_json()
	}
	/// Applies required-field validation to decoded empty strings as well as SQL nulls.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		if context.options.required && empty_json_string(value) {
			return vec![context.error("required", "value is required")];
		}
		vec![]
	}
	/// Encodes JSON exactly once; application strings remain JSON-quoted scalars.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Json(value) => serialize_value(value).map(DbValue::Text).map_err(|_| {
				DbError::Fields(vec![
					context.error("json", "value could not be serialized as JSON")
				])
			}),
			_ => Err(DbError::Fields(vec![
				context.error("json", "value must be normalized JSON")
			])),
		}
	}
	/// Uses the same document conversion for predicates without applying write-only required checks.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Describes native JSON-compatible storage without SQL defaults.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		Ok(FieldSchema::column(context, "json", StorageType::Text))
	}
	/// Describes the logical JSON value to the database editor.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Json))
	}

	/// Publishes a JSON editor and disables the default scalar search filter.
	fn ui(&self) -> FieldUi {
		FieldUi {
			form: Some("DomJsonInput".into()),
			search: None,
			..FieldUi::default()
		}
	}
}

/// Wraps an application JSON value, with JSON null represented as model null.
fn decoded_json(value: JsonValue) -> Value {
	if value.is_null() {
		Value::Null
	} else {
		Value::Json(value)
	}
}

/// Identifies empty strings without treating empty JSON collections as null.
fn empty_json_string(value: &Value) -> bool {
	matches!(value, Value::Json(JsonValue::String(text)) if text.is_empty())
}

/// Extracts a normalized JSON array for other structured field codecs.
pub(crate) fn json_array(value: &Value) -> Option<&[JsonValue]> {
	match value {
		Value::Json(JsonValue::Array(values)) => Some(values),
		_ => None,
	}
}
