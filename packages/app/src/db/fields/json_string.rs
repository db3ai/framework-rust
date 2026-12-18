//! JSON serialization with configurable native JSON or text-backed storage.

use super::core::*;
use super::json::JsonField;
use crate::db::DbError;

/// Physical storage selected for a JSON serialization field.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JsonStorage {
	#[default]
	Json,
	Text,
	LongText,
}

/// A JSON value whose physical column can be JSON, TEXT, or LONGTEXT.
#[derive(Clone, Default)]
pub struct JsonStringField {
	json: JsonField,
	storage: JsonStorage,
}

impl JsonStringField {
	/// Creates a JSON serializer using the chosen physical storage type.
	pub fn new(storage: JsonStorage) -> Self {
		Self {
			storage,
			..Self::default()
		}
	}
	/// Creates the equivalent of the TypeScript jsonText builder alias.
	pub fn text() -> Self {
		Self::new(JsonStorage::Text)
	}
	/// Creates the equivalent of the TypeScript jsonLongText builder alias.
	pub fn long_text() -> Self {
		Self::new(JsonStorage::LongText)
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.json = self.json.with_options(options);
		self
	}
}

impl ScalarCodec for JsonStringField {
	/// Returns JSON's common options.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(&self.json)
	}
	/// Parses text documents and retains decoded JSON shapes.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.json.parse(value, context)
	}
	/// Interprets defaults as decoded JSON regardless of the storage type.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.json.parse_default(value, context)
	}
	/// Applies the JSON field's application default for a stored SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		self.json.default_for_null(context)
	}
	/// Hydrates JSON text through the shared JSON parser.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.json.decode(value, context)
	}
	/// Applies the same JSON display rules to text-backed columns.
	fn display_value(&self, value: &Value, context: &FieldContext) -> serde_json::Value {
		self.json.display_value(value, context)
	}
	/// Checks decoded JSON values before serializing them into the selected column.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		self.json.validate_value(value, context)
	}
	/// Serializes application JSON exactly once regardless of column type.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		self.json.encode(value, context)
	}
	/// Binds an ordinary JSON predicate with the shared normalization rules.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		ScalarCodec::query_value(&self.json, context, input)
	}
	/// Describes the configured native JSON or textual storage column.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		Ok(FieldSchema::column(
			context,
			match self.storage {
				JsonStorage::Json => "json",
				JsonStorage::Text => "text",
				JsonStorage::LongText => "longtext",
			},
			StorageType::Text,
		))
	}
	/// Describes the logical JSON value even when stored as a string.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Json))
	}

	/// Publishes the JSON editor without a scalar search filter.
	fn ui(&self) -> FieldUi {
		ScalarCodec::ui(&self.json)
	}
}
