//! Unbounded long-text field sharing ordinary string conversion.

use serde_json::Value as JsonValue;

use super::core::*;
use super::string::{
	configured_text, display_text, length_errors, primitive_input, text_input, text_storage,
	text_ui,
};
use crate::db::DbError;

/// Nullable LONGTEXT with an optional application length limit.
#[derive(Clone)]
pub struct TextField {
	max_length: Option<usize>,
	trim: bool,
	options: FieldOptions,
}

impl Default for TextField {
	/// Creates an optional trimmed text field without an implicit length cap.
	fn default() -> Self {
		Self {
			max_length: None,
			trim: true,
			options: FieldOptions::default(),
		}
	}
}

impl TextField {
	/// Sets an application validation limit without reducing LONGTEXT storage.
	pub fn max_length(mut self, max: usize) -> Self {
		self.max_length = Some(max);
		self
	}
	/// Controls surrounding-whitespace removal.
	pub fn trim(mut self, trim: bool) -> Self {
		self.trim = trim;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
}

impl ScalarCodec for TextField {
	/// Returns reusable long-text options.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Normalizes nullable text without imposing VARCHAR's default limit.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		text_input(value, self.trim, context)
	}
	/// Preserves the configured application text as authored.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		configured_text(value, context)
	}
	/// Preserves text as stored on existing rows.
	fn decode(&self, value: &DbValue, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(primitive_input(value))
	}
	/// Encodes canonical nullable text.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Binds a fresh application default or null.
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
	/// Normalizes predicates without applying the model write limit.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Checks only an explicitly configured length cap.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		length_errors(value, self.max_length, context)
	}
	/// Describes LONGTEXT without database-level default expressions.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		Ok(FieldSchema::column(context, "longtext", StorageType::Text))
	}
	/// Uses a multiline control in the database editor.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::LongText))
	}

	/// Publishes the framework's four-row textarea hint.
	fn ui(&self) -> FieldUi {
		let mut ui = text_ui("DomTextareaInput", self.max_length);
		ui.props.insert("rows".into(), 4.into());
		ui
	}
}
