//! Database-generated BIGINT primary identifiers.

use super::core::*;
use super::integer::IntegerField;
use crate::db::DbError;

/// A database-generated unsigned BIGINT primary key.
#[derive(Clone)]
pub struct BigIncrementsField {
	integer: IntegerField,
}

impl Default for BigIncrementsField {
	/// Creates an unsigned BIGINT whose empty insert value is omitted for SQL generation.
	fn default() -> Self {
		Self {
			integer: IntegerField::default()
				.big(true)
				.unsigned(true)
				.with_options(FieldOptions {
					primary: true,
					generated: Generation::Database,
					..FieldOptions::default()
				}),
		}
	}
}

impl BigIncrementsField {
	/// Replaces common defaults while retaining database-generated primary-key semantics.
	pub fn with_options(mut self, mut options: FieldOptions) -> Self {
		options.primary = true;
		options.generated = Generation::Database;
		self.integer = self.integer.with_options(options);
		self
	}
}

impl ScalarCodec for BigIncrementsField {
	/// Returns auto-generated primary-key defaults.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(&self.integer)
	}
	/// Parses explicit IDs exactly, allowing imports and assigned existing keys.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.integer.parse(value, context)
	}
	/// Hydrates generated unsigned identifiers without narrowing to signed storage.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.integer.decode(value, context)
	}
	/// Encodes an explicit primary key when one was supplied.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		self.integer.encode(value, context)
	}
	/// Enforces the unsigned BIGINT bounds.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		self.integer.validate_value(value, context)
	}
	/// Describes a generated BIGINT column without copying generation into foreign keys.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let mut schema = FieldSchema::column(context, "bigint unsigned", StorageType::Unsigned);
		schema.columns[0].auto_increment = true;
		schema.columns[0].primary = true;
		schema.columns[0].nullable = false;
		Ok(schema)
	}
	/// Uses the database editor's number control for generated keys.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Number))
	}

	/// Publishes the underlying numeric input metadata.
	fn ui(&self) -> FieldUi {
		ScalarCodec::ui(&self.integer)
	}
}
