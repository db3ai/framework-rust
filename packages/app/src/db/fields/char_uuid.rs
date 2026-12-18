//! Textual UUIDs with optional per-record generation and case-preserving storage.

use std::sync::Arc;

use super::core::*;
use super::string::{literal_default, primitive_input, text_storage, StringField};
use crate::db::DbError;
use crate::{uuid, validation::Rule};

/// A UUID version 1–5 stored as CHAR(36), retaining caller letter case.
#[derive(Clone)]
pub struct CharUuidField {
	string: StringField,
	length: usize,
}

impl Default for CharUuidField {
	/// Creates an optional UUID text field; UUID generation is deliberately not implied.
	fn default() -> Self {
		Self {
			string: StringField::new(36),
			length: 36,
		}
	}
}

impl CharUuidField {
	/// Sets a physical CHAR length while preserving the UUID format check.
	pub fn length(mut self, length: usize) -> Self {
		self.length = length;
		self
	}
	/// Sets the maximum accepted text length independently of the CHAR width.
	pub fn max_length(mut self, length: usize) -> Self {
		self.string = self.string.max_length(length);
		self
	}
	/// Controls whitespace removal when a caller assigns or queries a UUID.
	pub fn trim(mut self, trim: bool) -> Self {
		self.string = self.string.trim(trim);
		self
	}
	/// Supplies a randomly generated version 4 UUID as the per-record default.
	pub fn generate_v4(mut self) -> Self {
		let mut options = ScalarCodec::default_options(&self.string);
		options.default = Some(FieldDefault::Factory(Arc::new(|| {
			Value::Text(uuid::new_v4())
		})));
		self.string = self.string.with_options(options);
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.string = self.string.with_options(options);
		self
	}
}

impl ScalarCodec for CharUuidField {
	/// Returns common UUID options without enabling automatic generation.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(&self.string)
	}
	/// Trims caller text while preserving UUID letter case.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.string.parse(value, context)
	}
	/// Keeps configured defaults in their original form before applying write validation.
	fn parse_default(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(value)
	}
	/// Uses a configured default when an existing SQL row contains NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Keeps older UUIDs and noncanonical stored text observable on reads.
	fn decode(&self, value: &DbValue, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(primitive_input(value))
	}
	/// Applies the configured default to empty public values.
	fn display_value(&self, value: &Value, context: &FieldContext) -> serde_json::Value {
		if value.is_empty() {
			if let Some(default) = self.default_for_null(context) {
				return default.to_json();
			}
		}
		value.to_json()
	}
	/// Encodes the canonical nullable UUID text.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Normalizes predicates while allowing lookups of existing out-of-format values.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(input, context)?, context)
	}
	/// Includes the UUID format check in the public request rules.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		let mut rules = FieldDefinition::request_rules(&self.string, context)?;
		rules.push(Rule::Uuid);
		Ok(rules)
	}
	/// Checks UUID shape, version and RFC variant together with string length.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let mut errors = self.string.validate_value(value, context);
		if let Value::Text(value) = value {
			if !uuid::valid_text(value) {
				errors.push(context.error("uuid", "value must be a valid UUID"));
			}
		}
		errors
	}
	/// Describes configurable fixed-width textual UUID storage.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if self.length == 0 || self.length > 255 {
			return Err(DbError::Definition(
				"char length must be between 1 and 255".into(),
			));
		}
		literal_default(
			FieldSchema::column(context, format!("char({})", self.length), StorageType::Text),
			self,
			context,
		)
	}
	/// Publishes ordinary text input metadata with the UUID length cap.
	fn ui(&self) -> FieldUi {
		ScalarCodec::ui(&self.string)
	}
}
