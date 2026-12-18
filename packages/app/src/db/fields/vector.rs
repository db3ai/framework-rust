//! Native vector storage with field-owned dialect, float and dimension checks.

use serde_json::Value as JsonValue;

use super::core::*;
use super::string::primitive_input;
use crate::db::{DbError, Dialect};

/// A native VECTOR column selected explicitly unless the caller overrides that default.
#[derive(Clone)]
pub struct VectorField {
	dimensions: Option<usize>,
	indexed: Option<bool>,
	index_name: Option<String>,
	dialect: Dialect,
	options: FieldOptions,
}

impl Default for VectorField {
	/// Creates an optional unindexed vector omitted from ordinary SELECT projections.
	fn default() -> Self {
		Self {
			dimensions: None,
			indexed: None,
			index_name: None,
			dialect: Dialect::MariaDb,
			options: FieldOptions {
				selected_by_default: false,
				..FieldOptions::default()
			},
		}
	}
}

impl VectorField {
	/// Creates a vector with an exact expected number of dimensions.
	pub fn new(dimensions: usize) -> Self {
		Self {
			dimensions: Some(dimensions),
			..Self::default()
		}
	}
	/// Sets native vector-index policy; required vectors are indexed by default.
	pub fn index(mut self, index: bool) -> Self {
		self.indexed = Some(index);
		self
	}
	/// Names the native index on engines that create one for this field.
	pub fn index_name(mut self, name: impl Into<String>) -> Self {
		self.index_name = Some(name.into());
		self
	}
	/// Selects the SQL engine that owns this vector column.
	pub fn with_dialect(mut self, dialect: Dialect) -> Self {
		self.dialect = dialect;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Resolves native-index policy after model-level required options are applied.
	fn indexed(&self, context: &FieldContext) -> bool {
		self.indexed
			.unwrap_or(context.options.index || context.options.required)
	}
	/// Validates schema-level native vector restrictions before migration planning.
	fn check_config(&self, context: &FieldContext) -> Result<(), DbError> {
		if self.dialect == Dialect::Postgres {
			return Err(DbError::Definition(
				"native vector fields require a MySQL or MariaDB connection".into(),
			));
		}
		if context.options.primary || context.options.unique {
			return Err(DbError::Definition(
				"vector columns cannot be primary or unique".into(),
			));
		}
		if self.indexed(context) && !context.options.required {
			return Err(DbError::Definition(
				"native vector indexes require a non-nullable required field".into(),
			));
		}
		Ok(())
	}
	/// Converts a JSON number to finite native f32 storage without silent overflow.
	fn number(value: &JsonValue, context: &FieldContext) -> Result<f32, DbError> {
		let value = value
			.as_f64()
			.filter(|value| value.is_finite())
			.ok_or_else(|| {
				DbError::Fields(vec![
					context.error("numberArray", "vector must contain only finite numbers"),
				])
			})?;
		let result = value as f32;
		if !result.is_finite() {
			return Err(DbError::Fields(vec![context.error(
				"numberArray",
				"vector number exceeds finite float32 storage",
			)]));
		}
		Ok(result)
	}
}

impl ScalarCodec for VectorField {
	/// Identifies this vector field's storage conventions.
	fn vector_dialect(&self) -> Option<Dialect> {
		Some(self.dialect)
	}
	/// Forwards the configured name for native index declarations.
	fn vector_index_name(&self) -> Option<&str> {
		self.index_name.as_deref()
	}

	/// Returns vector-specific selection defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Parses JSON/array input or little-endian IEEE float32 bytes into owned vector memory.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		let values = match value {
			Value::Null | Value::Json(JsonValue::Null) => return Ok(Value::Null),
			Value::Text(value) if value.trim().is_empty() => return Ok(Value::Null),
			Value::Text(value) => {
				return self.parse(
					Value::Json(serde_json::from_str(&value).map_err(|_| {
						DbError::Fields(vec![
							context.error("array", "vector text must contain a valid JSON array"),
						])
					})?),
					context,
				);
			}
			Value::Json(JsonValue::Array(values)) => values
				.iter()
				.map(|value| Self::number(value, context))
				.collect::<Result<Vec<_>, _>>()?,
			Value::Vector(values) => values,
			Value::Bytes(values) => {
				if values.len() % 4 != 0 {
					return Err(DbError::Fields(vec![context.error(
						"vectorBytes",
						"vector binary length must be divisible by four",
					)]));
				}
				values
					.as_chunks::<4>()
					.0
					.iter()
					.map(|bytes| f32::from_le_bytes(*bytes))
					.collect()
			}
			_ => {
				return Err(DbError::Fields(vec![
					context.error("array", "vector must be an array of numbers"),
				]));
			}
		};
		if values.iter().any(|value| !value.is_finite()) {
			return Err(DbError::Fields(vec![
				context.error("numberArray", "vector must contain only finite numbers"),
			]));
		}
		Ok(Value::Vector(values))
	}
	/// Decodes native vector bytes using portable little-endian f32 conversion.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(primitive_input(value), context)
	}
	/// Selects a native binary binding or a MariaDB vector constructor input.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		match value {
			Value::Null => Ok(DbValue::Null),
			Value::Vector(values) if self.dialect == Dialect::MySql => {
				self.dialect.vector_value(values).map_err(|_| {
					DbError::Fields(vec![context.error("numberArray", "invalid native vector")])
				})
			}
			Value::Vector(values) if values.iter().all(|value| value.is_finite()) => {
				Ok(DbValue::Vector(values.clone()))
			}
			_ => Err(DbError::Fields(vec![context.error(
				"numberArray",
				"vector must contain only finite numbers",
			)])),
		}
	}
	/// Enforces configured dimensions and required nonempty vectors before storage.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let Value::Vector(values) = value else {
			return vec![];
		};
		if context.options.required && values.is_empty() {
			return vec![context.error("required", "a nonempty vector is required")];
		}
		if values.len() > self.dialect.max_vector_dimensions()
			|| self
				.dimensions
				.is_some_and(|dimensions| dimensions != values.len())
		{
			return vec![context.error(
				"dimensions",
				"vector length does not match its configured dimensions",
			)];
		}
		vec![]
	}
	/// Validates raw request arrays before the field performs storage conversion.
	fn request_rules(
		&self,
		context: &FieldContext,
	) -> Result<Vec<crate::validation::Rule>, DbError> {
		use crate::validation::Rule;
		let presence = if context.options.required {
			Rule::Required
		} else {
			Rule::Nullable
		};
		Ok(vec![presence, Rule::Array])
	}
	/// Describes native VECTOR storage and only native vector index contributions.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		self.check_config(context)?;
		let mut schema = FieldSchema::column(
			context,
			self.dialect.vector_column_type(self.dimensions)?,
			StorageType::Bytes,
		);
		schema.indexes.clear();
		if self.dialect.supports_vector_indexes() && self.indexed(context) {
			schema.indexes.push(IndexSchema {
				columns: vec![context.column.clone()],
				unique: false,
				vector: true,
			});
		}
		Ok(schema)
	}
	/// Leaves vector columns to the database editor's native SQL handling.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		None
	}

	/// Publishes JSON editing hints and disables a scalar search filter.
	fn ui(&self) -> FieldUi {
		let mut ui = FieldUi {
			form: Some("DomJsonInput".into()),
			search: None,
			..FieldUi::default()
		};
		if let Some(dimensions) = self.dimensions {
			ui.props.insert("dimensions".into(), dimensions.into());
		}
		ui
	}
}
