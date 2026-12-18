//! Reusable string coercion, validation, storage, and frontend metadata.

use serde_json::Value as JsonValue;

use super::core::*;
use super::json_document::{coerce_json_text, ecmascript_number_text};
use crate::config::trim_ecmascript;
use crate::db::DbError;

/// A nullable string stored in a bounded VARCHAR column.
#[derive(Clone)]
pub struct StringField {
	length: Option<usize>,
	max_length: Option<usize>,
	trim: bool,
	options: FieldOptions,
}

impl Default for StringField {
	/// Creates a trimmed, optional VARCHAR(255) definition.
	fn default() -> Self {
		Self {
			length: None,
			max_length: None,
			trim: true,
			options: FieldOptions::default(),
		}
	}
}

impl StringField {
	/// Creates a VARCHAR definition with the supplied storage and validation length.
	pub fn new(length: usize) -> Self {
		Self {
			length: Some(length),
			..Self::default()
		}
	}
	/// Overrides the application length limit independently from an explicit storage length.
	pub fn max_length(mut self, length: usize) -> Self {
		self.max_length = Some(length);
		self
	}
	/// Updates the VARCHAR length and retains the field's other configured options.
	pub(crate) fn with_length(mut self, length: usize) -> Self {
		self.length = Some(length);
		self
	}
	/// Controls surrounding-whitespace removal before empty-string normalization.
	pub fn trim(mut self, trim: bool) -> Self {
		self.trim = trim;
		self
	}
	/// Replaces reusable common defaults before model-level overrides are applied.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Returns the configured validation limit, retaining TypeScript's 255 default.
	pub(crate) fn effective_max_length(&self) -> usize {
		self.max_length.or(self.length).unwrap_or(255)
	}
	/// Returns the number of characters allocated by the physical column.
	fn storage_length(&self) -> usize {
		self.length.or(self.max_length).unwrap_or(255)
	}
	/// Describes the physical column before its concrete codec contributes a literal default.
	pub(crate) fn column_schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let length = self.storage_length();
		if length > 65_535 {
			return Err(DbError::Definition(
				"varchar length cannot exceed 65535".into(),
			));
		}
		Ok(FieldSchema::column(
			context,
			format!("varchar({length})"),
			StorageType::Text,
		))
	}
}

impl ScalarCodec for StringField {
	/// Returns reusable common string options.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Coerces supported values to text, optionally trims, and converts empty text to null.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		text_input(value, self.trim, context)
	}
	/// Preserves literal application defaults, including surrounding whitespace and empty text.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		configured_text(value, context)
	}
	/// Preserves text exactly as stored on existing rows.
	fn decode(&self, value: &DbValue, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(primitive_input(value))
	}
	/// Encodes canonical nullable text without exposing raw SQL.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Binds the application default or null on new records.
	fn initial_value(&self, context: &FieldContext) -> Option<Value> {
		Some(self.default_for_null(context).unwrap_or(Value::Null))
	}
	/// Evaluates the configured literal or factory for SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Applies the configured fallback in public projections of empty text.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		display_text(value, context)
	}
	/// Normalizes predicates without applying the validation limit for new writes.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Checks the effective maximum in UTF-16 code units for TypeScript compatibility.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		length_errors(value, Some(self.effective_max_length()), context)
	}
	/// Describes VARCHAR storage, common keys, and a literal default when configured.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let mut schema = self.column_schema(context)?;
		if let Some(FieldDefault::Value(value)) = &context.options.default {
			let value = self.parse_default(value.clone(), context)?;
			let fits = match &value {
				Value::Text(text) => text.chars().count() <= self.storage_length(),
				Value::Null => !context.options.required && !context.options.primary,
				_ => false,
			};
			if !fits {
				return Err(DbError::Fields(vec![context.error(
					"default",
					"the literal default does not fit the VARCHAR column",
				)]));
			}
			schema.columns[0].default = Some(self.encode(&value, context)?);
		}
		Ok(schema)
	}
	/// Publishes a text input with a matching client-side maximum length.
	fn ui(&self) -> FieldUi {
		text_ui("DomTextInput", Some(self.effective_max_length()))
	}
}

/// Converts a SQL transport primitive back into caller-input form for scalar codecs.
pub(crate) fn primitive_input(value: &DbValue) -> Value {
	match value {
		DbValue::Null => Value::Null,
		DbValue::Text(value) => Value::Text(value.clone()),
		DbValue::Integer(value) => Value::Integer(*value),
		DbValue::Unsigned(value) => Value::Unsigned(*value),
		DbValue::Float(value) => Value::Float(*value),
		DbValue::Boolean(value) => Value::Boolean(*value),
		DbValue::Bytes(value) => Value::Bytes(value.clone()),
		DbValue::Vector(value) => Value::Vector(value.clone()),
	}
}

/// Preserves JavaScript-style scalar and JSON string conversion without JSON quoting.
pub(crate) fn input_string(value: &Value) -> String {
	match value {
		Value::Null => "null".into(),
		Value::Text(value) | Value::Decimal(value) | Value::Timestamp(value) => value.clone(),
		Value::Integer(value) => value.to_string(),
		Value::Unsigned(value) => value.to_string(),
		Value::Float(value) => value.to_string(),
		Value::Boolean(value) => value.to_string(),
		Value::Json(value) => json_string(value),
		Value::Bytes(value) => value
			.iter()
			.map(u8::to_string)
			.collect::<Vec<_>>()
			.join(","),
		Value::Vector(value) => value
			.iter()
			.map(f32::to_string)
			.collect::<Vec<_>>()
			.join(","),
	}
}

/// Implements ordinary JavaScript JSON-value string coercion used by text fields.
fn json_string(value: &JsonValue) -> String {
	match value {
		JsonValue::Null => "null".into(),
		JsonValue::String(value) => value.clone(),
		JsonValue::Bool(value) => value.to_string(),
		JsonValue::Number(value) => value.to_string(),
		JsonValue::Array(values) => values
			.iter()
			.map(|value| {
				if value.is_null() {
					String::new()
				} else {
					json_string(value)
				}
			})
			.collect::<Vec<_>>()
			.join(","),
		JsonValue::Object(_) => "[object Object]".into(),
	}
}

/// Coerces nullable input, optionally trims it, and converts empty text to null.
pub(super) fn text_input(
	value: Value,
	trim: bool,
	context: &FieldContext,
) -> Result<Value, DbError> {
	let text = match value {
		Value::Null | Value::Json(JsonValue::Null) => return Ok(Value::Null),
		Value::Text(text) | Value::Json(JsonValue::String(text)) => text,
		Value::Integer(number) => ecmascript_number_text(number as f64),
		Value::Unsigned(number) => ecmascript_number_text(number as f64),
		Value::Float(number) => ecmascript_number_text(number),
		Value::Json(json) => serde_json::value::to_raw_value(&json)
			.ok()
			.and_then(|raw| coerce_json_text(&raw, 0))
			.ok_or_else(|| {
				DbError::Fields(vec![
					context.error("string", "value cannot be converted to text"),
				])
			})?,
		value => input_string(&value),
	};
	let normalized = if trim { trim_ecmascript(&text) } else { &text };
	if normalized.is_empty() {
		Ok(Value::Null)
	} else if normalized.len() == text.len() {
		Ok(Value::Text(text))
	} else {
		Ok(Value::Text(normalized.to_owned()))
	}
}

/// Retains literal defaults before applying any assignment-only rules.
pub(super) fn configured_text(value: Value, context: &FieldContext) -> Result<Value, DbError> {
	match value {
		Value::Text(_) | Value::Null => Ok(value),
		Value::Json(JsonValue::String(text)) => Ok(Value::Text(text)),
		other => text_input(other, false, context),
	}
}

/// Projects the configured application default when the current text is empty.
pub(super) fn display_text(value: &Value, context: &FieldContext) -> JsonValue {
	if value.is_empty() {
		if let Some(default) = &context.options.default {
			return configured_text(default.evaluate(), context)
				.unwrap_or(Value::Null)
				.to_json();
		}
	}
	value.to_json()
}

/// Encodes canonical text and rejects accidental cross-codec representations.
pub(crate) fn text_storage(value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
	match value {
		Value::Null => Ok(DbValue::Null),
		Value::Text(value) => Ok(DbValue::Text(value.clone())),
		_ => Err(DbError::Fields(vec![
			context.error("string", "value must be normalized text"),
		])),
	}
}

/// Returns string length errors measured as UTF-16 code units, matching existing clients.
pub(crate) fn length_errors(
	value: &Value,
	max: Option<usize>,
	context: &FieldContext,
) -> Vec<FieldError> {
	match (value, max) {
		(Value::Text(value), Some(max)) if value.encode_utf16().count() > max => {
			vec![context.error(
				"maxLength",
				&format!("value must be {max} characters or fewer"),
			)]
		}
		_ => vec![],
	}
}

/// Produces shared string form metadata and an optional maximum length.
pub(crate) fn text_ui(component: &str, max: Option<usize>) -> FieldUi {
	let mut ui = FieldUi {
		form: Some(component.into()),
		search: Some("DomTextInput".into()),
		..FieldUi::default()
	};
	if let Some(max) = max {
		ui.props.insert("maxLength".into(), max.into());
	}
	ui
}

/// Adds only literal defaults to SQL metadata; factories remain application-owned.
pub(crate) fn literal_default(
	mut schema: FieldSchema,
	codec: &dyn ScalarCodec,
	context: &FieldContext,
) -> Result<FieldSchema, DbError> {
	if let Some(FieldDefault::Value(value)) = &context.options.default {
		let value = codec.parse_default(value.clone(), context)?;
		let mut errors = codec.validate_value(&value, context);
		if (context.options.required || context.options.primary) && value.is_empty() {
			errors.push(context.error("default", "a required column cannot use an empty default"));
		}
		if !errors.is_empty() {
			return Err(DbError::Fields(errors));
		}
		if let Some(column) = schema.columns.first_mut() {
			column.default = Some(codec.encode(&value, context)?);
		}
	}
	Ok(schema)
}
