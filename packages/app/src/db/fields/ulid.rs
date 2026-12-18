//! ULID identifiers whose values exist immediately on new records.

use super::core::*;
use super::string::{literal_default, StringField};
use crate::db::DbError;
use crate::validation::{valid_ulid, Rule};
use serde_json::Value as JsonValue;

/// A canonical ULID with application generation enabled by default.
#[derive(Clone)]
pub struct UlidField {
	string: StringField,
	uppercase: bool,
	options: FieldOptions,
}

impl Default for UlidField {
	/// Creates a required primary ULID generated independently for each new record.
	fn default() -> Self {
		Self {
			string: StringField::new(26).max_length(26),
			uppercase: true,
			options: FieldOptions {
				required: true,
				primary: true,
				generated: Generation::Application,
				..FieldOptions::default()
			},
		}
	}
}

impl UlidField {
	/// Selects application generation, database generation, or caller-supplied identifiers.
	pub fn generated(mut self, generated: Generation) -> Self {
		self.options.generated = generated;
		self
	}
	/// Controls primary-key metadata for generated IDs used outside the model's primary key.
	pub fn primary(mut self, primary: bool) -> Self {
		self.options.primary = primary;
		self
	}
	/// Controls required validation for nullable identifier/reference columns.
	pub fn required(mut self, required: bool) -> Self {
		self.options.required = required;
		self
	}
	/// Controls uppercase canonicalization of supplied ULID text.
	pub fn uppercase(mut self, uppercase: bool) -> Self {
		self.uppercase = uppercase;
		self
	}
	/// Controls trimming for newly assigned values and query operands.
	pub fn trim(mut self, trim: bool) -> Self {
		self.string = self.string.trim(trim);
		self
	}
	/// Sets the application length limit while retaining fixed CHAR(26) storage.
	pub fn max_length(mut self, maximum: usize) -> Self {
		self.string = self.string.max_length(maximum);
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
}

impl ScalarCodec for UlidField {
	/// Returns ULID-specific primary, required, and generation defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Trims and optionally uppercases supplied ULID text.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		Ok(match self.string.parse(value, context)? {
			Value::Text(value) if self.uppercase => Value::Text(value.to_uppercase()),
			value => value,
		})
	}
	/// Retains authored defaults before any application assignment.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.string.parse_default(value, context)
	}
	/// Preserves stored ULIDs exactly, including the case of imported identifiers.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.string.decode(value, context)
	}
	/// Encodes canonical nullable ULID text.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		self.string.encode(value, context)
	}
	/// Applies only parsing and encoding to a caller's lookup value.
	fn query_value(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(value, context)?, context)
	}
	/// Uses a loaded key verbatim so writes can target older rows on a binary collation.
	fn persisted_key(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		match value {
			Value::Text(text) if valid_ulid(&text) => Ok(DbValue::Text(text)),
			_ => Err(DbError::Fields(vec![
				context.error("ulid", "primary key must be a valid ULID"),
			])),
		}
	}
	/// Validates canonical alphabet, timestamp range, and ULID length.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let mut errors = self.string.validate_value(value, context);
		if let Value::Text(value) = value {
			if !value.is_empty() && !valid_ulid(value) {
				errors.push(context.error("ulid", "value must be a valid ULID"));
			}
		}
		errors
	}
	/// Produces a clean initial ID for creation while respecting explicit nonempty defaults.
	fn initial_value(&self, context: &FieldContext) -> Option<Value> {
		let value = context.options.default.as_ref().map(FieldDefault::evaluate);
		if context.options.generated == Generation::Application
			&& value.as_ref().is_none_or(Value::is_empty)
		{
			Some(Value::Text(::ulid::Ulid::new().to_string()))
		} else {
			value
		}
	}
	/// Supplies configured fallback text when SQL contains NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		self.string.default_for_null(context)
	}
	/// Displays a default for empty values using the shared text policy.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		self.string.display_value(value, context)
	}
	/// Replenishes an empty optional application-generated ULID on insert.
	fn before_write(
		&self,
		value: &mut Option<Value>,
		context: &FieldContext,
		mode: WriteMode,
	) -> Result<(), DbError> {
		if mode == WriteMode::Insert
			&& context.options.generated == Generation::Application
			&& !context.options.required
			&& value.as_ref().is_none_or(Value::is_empty)
		{
			*value = Some(Value::Text(::ulid::Ulid::new().to_string()));
		}
		Ok(())
	}
	/// Describes fixed CHAR(26) storage and any static default.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		literal_default(
			FieldSchema::column(context, "char(26)", StorageType::Text),
			self,
			context,
		)
	}
	/// Publishes the ULID request rule after presence, text and length rules.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		let mut rules = ScalarCodec::request_rules(&self.string, context)?;
		rules.push(Rule::Ulid);
		Ok(rules)
	}
	/// Publishes ordinary identifier text input metadata.
	fn ui(&self) -> FieldUi {
		ScalarCodec::ui(&self.string)
	}
}
