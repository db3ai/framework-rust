//! Field-owned hydration and serialization for read-only SQL results.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Serialize, Serializer};
use serde_json::Value as JsonValue;
use sqlx::{mysql::MySqlRow, Column, Row};

use super::fields::{
	BindMode, BoundField, DbRow, DbValue, FieldContext, FieldDefault, StorageType,
};
use super::record::decode_cell;
use super::{DbError, Field, Model, Value};

/// A read-only output that reuses an existing field or defines a computed one.
pub struct ProjectionField {
	field: Field,
	table: String,
	name: String,
	aliases: BTreeMap<String, String>,
	default: Option<FieldDefault>,
}

impl ProjectionField {
	/// Uses a field definition for a computed or otherwise independent result column.
	pub fn new(field: Field) -> Self {
		Self {
			name: field.name.clone(),
			field,
			table: "projection".into(),
			aliases: BTreeMap::new(),
			default: None,
		}
	}

	/// Keeps a model field's logical, storage and security context when a query renames its column.
	pub fn from_model(model: &Model, field: &str) -> Result<Self, DbError> {
		Ok(Self {
			table: model.table().into(),
			..Self::new(model.field(field)?.clone())
		})
	}

	/// Gives the result a different logical key.
	pub fn named(mut self, name: impl Into<String>) -> Self {
		self.name = name.into();
		self
	}

	/// Reads the primary field column from an explicit SQL result label.
	pub fn alias(mut self, alias: impl Into<String>) -> Self {
		self.aliases.insert(self.field.column.clone(), alias.into());
		self
	}

	/// Renames one owned storage column of a compound field.
	pub fn column_alias(mut self, column: impl Into<String>, alias: impl Into<String>) -> Self {
		self.aliases.insert(column.into(), alias.into());
		self
	}

	/// Sets an application value to use for a missing or NULL source.
	pub fn default(mut self, value: FieldDefault) -> Self {
		self.default = Some(value);
		self
	}
}

/// Selects and renames model fields as a group without changing the model.
#[derive(Default)]
pub struct ModelProjectionOptions<'a> {
	/// Logical names to include. None selects all fields.
	pub fields: Option<&'a [&'a str]>,
	/// Logical names excluded after the inclusion filter.
	pub except: &'a [&'a str],
	/// Prefix for selected output names.
	pub prefix: &'a str,
	/// SQL column labels keyed by original logical name.
	pub aliases: BTreeMap<&'a str, &'a str>,
	/// Fallback values keyed by original logical name.
	pub defaults: BTreeMap<&'a str, FieldDefault>,
}

impl ModelProjectionOptions<'_> {
	/// Copies fields in declaration order, retaining source behavior and applying projection options.
	pub fn fields(&self, model: &Model) -> Vec<ProjectionField> {
		model
			.fields()
			.iter()
			.filter(|field| {
				self.fields
					.is_none_or(|names| names.contains(&field.name.as_str()))
					&& !self.except.contains(&field.name.as_str())
			})
			.map(|field| {
				let name = field.name.as_str();
				let mut spec = ProjectionField {
					table: model.table().into(),
					..ProjectionField::new(field.clone())
				};
				if !self.prefix.is_empty() {
					spec.name = format!(
						"{}{}{}",
						self.prefix,
						name[..1].to_ascii_uppercase(),
						&name[1..]
					);
				}
				if let Some(&alias) = self.aliases.get(name) {
					spec = spec.alias(alias);
				}
				spec.default = self.defaults.get(name).cloned();
				spec
			})
			.collect()
	}
}

/// Named result columns use the same wire decoding as persisted model fields.
struct ProjectedColumn {
	source: String,
	alias: String,
	storage: StorageType,
}

/// Holds the resolved definition without binding mutable state across results.
struct ResolvedField {
	field: ProjectionField,
	context: FieldContext,
	columns: Vec<ProjectedColumn>,
}

/// An immutable definition of a joined or computed read model.
pub struct Projection {
	fields: Vec<ResolvedField>,
}

impl Projection {
	/// Resolves column aliases and validates that each public output name is unique.
	pub fn new(fields: Vec<ProjectionField>) -> Result<Self, DbError> {
		let mut seen = HashSet::with_capacity(fields.len());
		let fields = fields
			.into_iter()
			.map(|field| {
				if !valid_label(&field.name) || !seen.insert(field.name.clone()) {
					return Err(DbError::Definition(format!(
						"invalid projection field {:?}",
						field.name
					)));
				}
				let context = field.field.context(&field.table);
				let schema = field.field.definition().schema(&context)?;
				if field
					.aliases
					.keys()
					.any(|name| !schema.columns.iter().any(|column| &column.name == name))
				{
					return Err(DbError::Definition(format!(
						"unknown column alias for projection field {:?}",
						field.name
					)));
				}
				let columns = schema
					.columns
					.into_iter()
					.map(|column| {
						let alias = field
							.aliases
							.get(&column.name)
							.cloned()
							.unwrap_or_else(|| column.name.clone());
						if !valid_label(&alias) || alias.len() > 64 {
							return Err(DbError::Definition(format!(
								"invalid projection column {alias:?}"
							)));
						}
						Ok(ProjectedColumn {
							source: column.name,
							alias,
							storage: column.storage,
						})
					})
					.collect::<Result<Vec<_>, DbError>>()?;
				Ok(ResolvedField {
					field,
					context,
					columns,
				})
			})
			.collect::<Result<_, DbError>>()?;
		Ok(Self { fields })
	}

	/// Converts a named map of decoded SQL values through independent bound fields.
	pub async fn from_row(&self, row: &DbRow) -> Result<ProjectedRow, DbError> {
		self.hydrate(|column| Ok(row.get(&column.alias).cloned()))
			.await
	}

	/// Converts named SQL rows in order.
	pub async fn from_rows(&self, rows: &[DbRow]) -> Result<Vec<ProjectedRow>, DbError> {
		let mut output = Vec::with_capacity(rows.len());
		for row in rows {
			output.push(self.from_row(row).await?);
		}
		Ok(output)
	}

	/// Converts one MariaDB result using its named columns and the fields' storage codecs.
	pub async fn from_mysql_row(&self, row: &MySqlRow) -> Result<ProjectedRow, DbError> {
		let mut indices = HashMap::with_capacity(row.columns().len());
		for (index, column) in row.columns().iter().enumerate() {
			if indices.insert(column.name(), index).is_some() {
				return Err(DbError::Definition(format!(
					"duplicate projection result column {:?}",
					column.name()
				)));
			}
		}
		self.hydrate(|column| {
			indices
				.get(column.alias.as_str())
				.map(|&index| decode_cell(row, index, column.storage))
				.transpose()
		})
		.await
	}

	/// Remaps alias values to their original field columns before semantic hydration.
	async fn hydrate(
		&self,
		read: impl Fn(&ProjectedColumn) -> Result<Option<DbValue>, DbError>,
	) -> Result<ProjectedRow, DbError> {
		let mut output = BTreeMap::new();
		for spec in &self.fields {
			let mut data = DbRow::new();
			for column in &spec.columns {
				if let Some(value) = read(column)? {
					data.insert(column.source.clone(), value);
				}
			}
			let mut field = spec
				.field
				.field
				.definition()
				.bind(spec.context.clone(), BindMode::Hydrate);
			let default = spec
				.field
				.default
				.as_ref()
				.or(spec.context.options.default.as_ref());
			let empty = matches!(data.get(&spec.context.column), None | Some(DbValue::Null));
			let fallback = default
				.filter(|_| empty)
				.map(FieldDefault::evaluate)
				.filter(|value| value != &Value::Null);
			if let Some(value) = fallback {
				field.set(value)?;
			} else {
				data.entry(spec.context.column.clone())
					.or_insert(DbValue::Null);
				field.hydrate(&data).await?;
			}
			output.insert(
				spec.field.name.clone(),
				(spec.context.options.hidden, field),
			);
		}
		Ok(ProjectedRow { fields: output })
	}
}

/// Stores one result's typed field values and displays without persistence methods.
pub struct ProjectedRow {
	fields: BTreeMap<String, (bool, Box<dyn BoundField>)>,
}

impl ProjectedRow {
	/// Reads a trusted field value with its original application type.
	pub fn get(&self, name: &str) -> Result<Option<&Value>, DbError> {
		self.fields
			.get(name)
			.map(|(_, value)| value.value())
			.ok_or_else(|| DbError::UnknownField(name.into()))
	}

	/// Returns typed application values for the row's public fields.
	pub fn app_data(&self) -> BTreeMap<String, Value> {
		self.fields
			.iter()
			.filter_map(|(name, (hidden, field))| {
				if *hidden || field.display().is_none() {
					return None;
				}
				field.value().map(|value| (name.clone(), value.clone()))
			})
			.collect()
	}

	/// Serializes field-owned display values and excludes hidden fields.
	pub fn to_json(&self) -> JsonValue {
		JsonValue::Object(
			self.fields
				.iter()
				.filter_map(|(name, (hidden, field))| {
					if *hidden {
						return None;
					}
					field.display().map(|value| (name.clone(), value))
				})
				.collect(),
		)
	}
}

impl Serialize for ProjectedRow {
	/// Uses the same public representation for every serde serialization.
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		self.to_json().serialize(serializer)
	}
}

/// Allows an authored logical or SQL result name without whitespace or quoting.
fn valid_label(label: &str) -> bool {
	let mut bytes = label.bytes();
	bytes
		.next()
		.is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
