//! Checkbox/form-friendly boolean coercion and database-safe defaults.

use super::core::*;
use super::string::{input_string, literal_default, primitive_input};
use crate::config::trim_ecmascript;
use crate::db::DbError;

/// A nullable boolean accepting the framework's common HTML-form spellings.
#[derive(Clone, Default)]
pub struct BooleanField {
	options: FieldOptions,
}

impl BooleanField {
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
}

impl ScalarCodec for BooleanField {
	/// Returns reusable boolean defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Applies a configured default when legacy storage contains SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		self.initial_value(context)
	}
	/// Coerces booleans, numeric values, and true/false form strings into nullable booleans.
	fn parse(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		let value = match value {
			Value::Null => return Ok(Value::Null),
			Value::Boolean(value) => return Ok(Value::Boolean(value)),
			Value::Integer(value) => return Ok(Value::Boolean(value != 0)),
			Value::Unsigned(value) => return Ok(Value::Boolean(value != 0)),
			Value::Float(value) if value.is_finite() => return Ok(Value::Boolean(value != 0.0)),
			Value::Json(serde_json::Value::Number(value)) => {
				return Ok(value
					.as_f64()
					.map_or(Value::Null, |value| Value::Boolean(value != 0.0)));
			}
			value => input_string(&value),
		};
		Ok(
			match trim_ecmascript(&value).to_ascii_lowercase().as_str() {
				"true" | "1" | "yes" | "on" => Value::Boolean(true),
				"false" | "0" | "no" | "off" => Value::Boolean(false),
				_ => Value::Null,
			},
		)
	}
	/// Converts SQL booleans or tinyint values through the same coercion policy.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Encodes a normalized bool as a typed SQL parameter.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Boolean(value) => Ok(DbValue::Boolean(*value)),
			_ => Err(DbError::Fields(vec![
				context.error("boolean", "value must be a normalized boolean")
			])),
		}
	}
	/// Describes BOOLEAN with MariaDB-compatible numeric default metadata.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let mut schema = literal_default(
			FieldSchema::column(context, "boolean", StorageType::Boolean),
			self,
			context,
		)?;
		if let Some(DbValue::Boolean(value)) = schema.columns[0].default {
			schema.columns[0].default = Some(DbValue::Integer(i64::from(value)));
		}
		Ok(schema)
	}
	/// Uses the database editor's Boolean control.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Boolean))
	}

	/// Publishes a toggle for forms and search filtering.
	fn ui(&self) -> FieldUi {
		FieldUi {
			form: Some("DomToggle".into()),
			search: Some("DomToggle".into()),
			..FieldUi::default()
		}
	}
}
