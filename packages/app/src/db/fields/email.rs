//! Normalized email values with shared VARCHAR behavior.

use serde_json::Value as JsonValue;

use super::core::*;
use super::string::{StringField, text_storage};
use crate::config::is_ecmascript_space;
use crate::db::DbError;
use crate::validation::Rule;

/// An email address normalized to lowercase unless explicitly disabled.
#[derive(Clone)]
pub struct EmailField {
	string: StringField,
	lowercase: bool,
}

impl Default for EmailField {
	/// Creates an optional VARCHAR(255) email field.
	fn default() -> Self {
		Self {
			string: StringField::new(255).max_length(255),
			lowercase: true,
		}
	}
}

impl EmailField {
	/// Controls canonical lowercase conversion of application and query input.
	pub fn lowercase(mut self, lowercase: bool) -> Self {
		self.lowercase = lowercase;
		self
	}
	/// Overrides the email's application and storage length.
	pub fn length(mut self, length: usize) -> Self {
		self.string = self.string.with_length(length).max_length(length);
		self
	}
	/// Sets the VARCHAR width independently of request and write validation.
	pub fn storage_length(mut self, length: usize) -> Self {
		self.string = self.string.with_length(length);
		self
	}
	/// Sets the validation limit in UTF-16 code units.
	pub fn max_length(mut self, length: usize) -> Self {
		self.string = self.string.max_length(length);
		self
	}
	/// Controls removal of surrounding whitespace on assignments and predicates.
	pub fn trim(mut self, trim: bool) -> Self {
		self.string = self.string.trim(trim);
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.string = self.string.with_options(options);
		self
	}
}

impl ScalarCodec for EmailField {
	/// Returns the underlying VARCHAR defaults.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(&self.string)
	}
	/// Trims and optionally lowercases an email address.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		Ok(match self.string.parse(value, context)? {
			Value::Text(value) if self.lowercase => Value::Text(value.to_lowercase()),
			value => value,
		})
	}
	/// Binds the configured application default or null on fresh records.
	fn initial_value(&self, context: &FieldContext) -> Option<Value> {
		self.string.initial_value(context)
	}
	/// Applies the configured application fallback when SQL returns NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		self.string.default_for_null(context)
	}
	/// Preserves the literal default as authored.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.string.parse_default(value, context)
	}
	/// Reads the stored address without repeating assignment normalization.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.string.decode(value, context)
	}
	/// Encodes the current address or SQL NULL.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Applies the configured fallback when an empty address is displayed.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		self.string.display_value(value, context)
	}
	/// Normalizes a predicate without applying validation for new writes.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Applies the basic model address rule after the configured length check.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let mut errors = self.string.validate_value(value, context);
		if let Value::Text(value) = value {
			if !value.is_empty() && !valid_model_email(value) {
				errors.push(context.error("email", "value must be a valid email address"));
			}
		}
		errors
	}
	/// Describes the VARCHAR column and includes a literal SQL default when configured.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		ScalarCodec::schema(&self.string, context)
	}
	/// Adds the raw request email rule after the inherited string and length rules.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		let mut rules = ScalarCodec::request_rules(&self.string, context)?;
		rules.push(Rule::Email);
		Ok(rules)
	}
	/// Uses the database editor's address control.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Email))
	}

	/// Publishes an email-specific form input.
	fn ui(&self) -> FieldUi {
		let mut ui = ScalarCodec::ui(&self.string);
		ui.form = Some("DomEmailInput".into());
		ui
	}
}

/// Checks for a local part, one separator, and an interior dot in the domain.
fn valid_model_email(value: &str) -> bool {
	let Some((local, domain)) = value.split_once('@') else {
		return false;
	};
	if local.is_empty() || domain.contains('@') || value.chars().any(is_ecmascript_space) {
		return false;
	}
	let mut interior = domain.chars();
	interior.next();
	interior.next_back();
	interior.any(|character| character == '.')
}
