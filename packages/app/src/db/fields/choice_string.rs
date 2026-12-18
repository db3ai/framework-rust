//! Declared string choices with canonical matching and legacy fallback behavior.

use super::core::*;
use super::string::{literal_default, primitive_input, text_storage, StringField};
use crate::db::DbError;

/// A string constrained to a declared list of internal values.
#[derive(Clone, Default)]
pub struct ChoiceStringField {
	choices: Vec<String>,
	case_insensitive: bool,
	string: StringField,
}

impl ChoiceStringField {
	/// Creates a case-sensitive field from the application's allowed internal values.
	pub fn new(choices: impl IntoIterator<Item = impl Into<String>>) -> Self {
		Self {
			choices: choices.into_iter().map(Into::into).collect(),
			..Self::default()
		}
	}
	/// Controls choice matching while preserving declared spelling in app memory.
	pub fn case_sensitive(mut self, case_sensitive: bool) -> Self {
		self.case_insensitive = !case_sensitive;
		self
	}
	/// Sets a literal fallback used for empty or unknown input if it is an allowed choice.
	pub fn default_choice(mut self, choice: impl Into<String>) -> Self {
		let mut options = ScalarCodec::default_options(&self.string);
		options.default = Some(FieldDefault::Value(Value::Text(choice.into())));
		self.string = self.string.with_options(options);
		self
	}
	/// Sets the string's storage and application length cap.
	pub fn length(mut self, length: usize) -> Self {
		self.string = self.string.with_length(length);
		self
	}
	/// Overrides the application's UTF-16 length cap independently of its storage column.
	pub fn max_length(mut self, length: usize) -> Self {
		self.string = self.string.max_length(length);
		self
	}
	/// Controls removal of surrounding whitespace before applying choice matching.
	pub fn trim(mut self, trim: bool) -> Self {
		self.string = self.string.trim(trim);
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.string = self.string.with_options(options);
		self
	}
	/// Finds a declared choice using the configured case policy.
	fn matching(&self, value: &str) -> Option<&str> {
		let key = self.case_insensitive.then(|| value.to_lowercase());
		self.choices
			.iter()
			.find(|choice| match &key {
				Some(key) => choice.to_lowercase() == *key,
				None => choice.as_str() == value,
			})
			.map(String::as_str)
	}
	/// Resolves only a valid static string default, matching the TS choice contract.
	fn fallback(&self, context: &FieldContext) -> Value {
		match &context.options.default {
			Some(FieldDefault::Value(Value::Text(value))) => self
				.matching(value)
				.map(|value| Value::Text(value.into()))
				.unwrap_or(Value::Null),
			_ => Value::Null,
		}
	}
}

impl ScalarCodec for ChoiceStringField {
	/// Returns reusable choice/string defaults.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(&self.string)
	}
	/// Canonicalizes valid choices and resolves the documented default-or-null fallback.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		Ok(match self.string.parse(value, context)? {
			Value::Text(value) => self
				.matching(&value)
				.map(|value| Value::Text(value.into()))
				.unwrap_or_else(|| self.fallback(context)),
			_ => self.fallback(context),
		})
	}
	/// Retains the configured spelling when a record or SQL default supplies a value directly.
	fn parse_default(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(value)
	}
	/// Supplies the configured value for legacy SQL NULL and empty projections.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Applies choice matching to stored values as well as caller input.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Encodes the declared string value.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Applies the field's conversion to bound predicates without write-only length validation.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Checks choice membership and string length without exposing arbitrary input in errors.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let mut errors = self.string.validate_value(value, context);
		if let Value::Text(value) = value {
			if self.matching(value).is_none() {
				errors.push(context.error("choice", "value must be one of the declared choices"));
			}
		}
		errors
	}
	/// Describes VARCHAR storage, validating that declared choices are not empty.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if self.choices.is_empty() || self.choices.iter().any(String::is_empty) {
			return Err(DbError::Definition(
				"choice fields require nonempty choices".into(),
			));
		}
		literal_default(self.string.column_schema(context)?, self, context)
	}
	/// Exposes the declared choice order to the database editor.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Choice {
			choices: self.choices.clone(),
		}))
	}

	/// Publishes available choices alongside normal text form metadata.
	fn ui(&self) -> FieldUi {
		let mut ui = ScalarCodec::ui(&self.string);
		ui.props
			.insert("choices".into(), serde_json::json!(self.choices));
		ui
	}
}
