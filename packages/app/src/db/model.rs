//! Runtime model and field definitions for ActiveRecord.

use std::collections::HashSet;
use std::sync::Arc;

use super::behavior::BehaviorRegistry;
use super::fields::{
	BindMode, DbValue, DbWriteData, FieldContext, FieldDefault, FieldDefinition, FieldOptions,
	FieldSchema, FieldUi, Generation, Value, WriteMode,
};
use super::RecordBehavior;
use super::{ActiveQuery, ActiveRecord, Database, DbError, TransactionScope};

/// One logical field backed by a reusable implementation and independent record state.
#[derive(Clone)]
pub struct Field {
	/// Name used by application code and query methods.
	pub name: String,
	/// Database column name, which may differ from the logical name.
	pub column: String,
	/// Resolved common metadata; implementation-specific options stay in the definition.
	pub options: FieldOptions,
	definition: Arc<dyn FieldDefinition>,
	label: Option<String>,
}

impl Field {
	/// Registers a concrete or application-defined field implementation.
	pub fn new(name: impl Into<String>, definition: impl FieldDefinition + 'static) -> Self {
		let name = name.into();
		Self {
			column: definition.default_column(&name),
			options: definition.default_options(),
			name,
			definition: Arc::new(definition),
			label: None,
		}
	}

	/// Maps this logical field to another physical column.
	pub fn column(mut self, column: impl Into<String>) -> Self {
		self.column = column.into();
		self
	}

	/// Supplies a readable name for the field in the database editor.
	pub fn label(mut self, label: impl Into<String>) -> Self {
		self.label = Some(label.into());
		self
	}

	/// Exposes the authored label without modifying the field's application name.
	pub(crate) fn display_label(&self) -> Option<&str> {
		self.label.as_deref()
	}

	/// Requires a non-empty value before persistence.
	pub fn required(mut self) -> Self {
		self.options.required = true;
		self
	}

	/// Allows an explicitly empty value.
	pub fn optional(mut self) -> Self {
		self.options.required = false;
		self
	}

	/// Excludes this field from public record JSON.
	pub fn hidden(mut self) -> Self {
		self.options.hidden = true;
		self
	}

	/// Controls ordinary query selection independently of public output visibility.
	pub fn selected_by_default(mut self, selected: bool) -> Self {
		self.options.selected_by_default = selected;
		self
	}

	/// Controls bulk request assignment; explicit trusted set remains available.
	pub fn fillable(mut self, fillable: bool) -> Self {
		self.options.fillable = fillable;
		self
	}

	/// Supplies a cloned default for every newly created record.
	pub fn default(mut self, value: Value) -> Self {
		self.options.default = Some(FieldDefault::Value(value));
		self
	}

	/// Evaluates a default factory separately for every newly created record.
	pub fn default_factory(mut self, factory: impl Fn() -> Value + Send + Sync + 'static) -> Self {
		self.options.default = Some(FieldDefault::Factory(Arc::new(factory)));
		self
	}

	/// Configures value generation without changing the concrete field implementation.
	pub fn generated(mut self, generation: Generation) -> Self {
		self.options.generated = generation;
		self
	}

	/// Adds a unique-column schema constraint.
	pub fn unique(mut self) -> Self {
		self.options.unique = true;
		self
	}

	/// Adds an ordinary index schema contribution.
	pub fn indexed(mut self) -> Self {
		self.options.index = true;
		self
	}

	/// Binds immutable logical and physical identity for a model.
	pub fn context(&self, table: &str) -> FieldContext {
		FieldContext {
			name: self.name.clone(),
			column: self.column.clone(),
			table: table.to_owned(),
			options: self.options.clone(),
		}
	}

	/// Exposes the implementation's schema and lifecycle extension contract.
	pub fn definition(&self) -> &dyn FieldDefinition {
		self.definition.as_ref()
	}

	/// Returns frontend form and filter metadata without binding record state.
	pub fn ui(&self) -> FieldUi {
		self.definition.ui()
	}
}

impl std::fmt::Debug for Field {
	/// Formats only field identity, excluding potentially sensitive defaults.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter
			.debug_struct("Field")
			.field("name", &self.name)
			.field("column", &self.column)
			.finish_non_exhaustive()
	}
}

/// Per-call writable request policy, independent from database conversion and authorization.
#[derive(Clone, Default)]
pub struct RequestPolicy {
	pub include_primary: bool,
	pub include_generated: bool,
	pub include_hidden: bool,
	pub fillable: Option<HashSet<String>>,
	pub guarded: HashSet<String>,
}

/// Complete field registry and table identity for one model type.
pub struct Model {
	table: String,
	primary_key: String,
	fields: Vec<Field>,
	schemas: Vec<FieldSchema>,
	behaviors: BehaviorRegistry,
	soft_delete: Option<String>,
	label_fields: Vec<String>,
	file_design: bool,
}

impl Model {
	/// Defines a model, validating identifiers and duplicate field mappings.
	pub fn new(
		table: impl Into<String>,
		primary_key: impl Into<String>,
		fields: Vec<Field>,
	) -> Result<Arc<Self>, DbError> {
		Self::new_with_label_fields(table, primary_key, fields, &[])
	}

	/// Defines a model and the logical fields used to identify rows in Cloud.
	pub fn new_with_label_fields(
		table: impl Into<String>,
		primary_key: impl Into<String>,
		mut fields: Vec<Field>,
		label_fields: &[&str],
	) -> Result<Arc<Self>, DbError> {
		let table = table.into();
		let primary_key = primary_key.into();
		if !identifier(&table) || !identifier(&primary_key) {
			return Err(DbError::Definition(
				"table and primary key must be SQL identifiers".into(),
			));
		}
		let mut names = HashSet::new();
		let mut columns = HashSet::new();
		let mut schemas = Vec::new();
		for field in &mut fields {
			field.options.hidden |= field.definition.always_hidden();
			field.options.primary = field.name == primary_key;
			if field.options.primary {
				field.options.required = true;
			}
			if !identifier(&field.name) || !identifier(&field.column) {
				return Err(DbError::Definition(
					"field names and columns must be SQL identifiers".into(),
				));
			}
			if !names.insert(field.name.clone()) {
				return Err(DbError::Definition(
					"field names and columns must be unique".into(),
				));
			}
			let schema = field.definition.schema(&field.context(&table))?;
			if schema.columns.is_empty() || (field.options.primary && schema.columns.len() != 1) {
				return Err(DbError::Definition(
					"fields must own columns and primary keys must own one column".into(),
				));
			}
			for column in &schema.columns {
				if !identifier(&column.name) || !columns.insert(column.name.clone()) {
					return Err(DbError::Definition(
						"physical columns must be safe and owned by exactly one field".into(),
					));
				}
			}
			if !schema
				.columns
				.iter()
				.any(|column| column.name == field.column)
			{
				return Err(DbError::Definition(
					"default field column must belong to its schema".into(),
				));
			}
			for foreign in &schema.foreign_keys {
				if !identifier(&foreign.column)
					|| !identifier(&foreign.references_table)
					|| !identifier(&foreign.references_column)
					|| !schema
						.columns
						.iter()
						.any(|column| column.name == foreign.column)
				{
					return Err(DbError::Definition(
						"foreign keys must use validated owned column identifiers".into(),
					));
				}
			}
			schemas.push(schema);
		}
		if !names.contains(&primary_key) {
			return Err(DbError::Definition("primary key field is missing".into()));
		}
		Ok(Arc::new(Self {
			table,
			primary_key,
			fields,
			schemas,
			behaviors: BehaviorRegistry::default(),
			soft_delete: None,
			label_fields: label_fields.iter().map(|name| (*name).to_owned()).collect(),
			file_design: false,
		}))
	}

	/// Defines a model whose physical table name came from a validated source file.
	pub(crate) fn from_table_file(
		table: &str,
		fields: Vec<Field>,
		label_fields: &[&str],
	) -> Result<Arc<Self>, DbError> {
		let mut model = Self::new_with_label_fields(table, "id", fields, label_fields)?;
		Arc::get_mut(&mut model).expect("newly owned model").file_design = true;
		Ok(model)
	}

	/// Distinguishes authored file table names from ordinary code-owned model names.
	pub(crate) fn is_file_design(&self) -> bool {
		self.file_design
	}

	/// Builds a derived model by replacing matching inherited field definitions.
	pub fn extend(
		self: &Arc<Self>,
		table: impl Into<String>,
		overrides: Vec<Field>,
	) -> Result<Arc<Self>, DbError> {
		let mut fields = self.fields.clone();
		for replacement in overrides {
			if let Some(existing) = fields
				.iter_mut()
				.find(|field| field.name == replacement.name)
			{
				*existing = replacement;
			} else {
				fields.push(replacement);
			}
		}
		let mut derived = Self::new(table, self.primary_key.clone(), fields)?;
		let metadata = Arc::get_mut(&mut derived).expect("newly owned model");
		metadata.soft_delete = self.soft_delete.clone();
		metadata.label_fields = self.label_fields.clone();
		for entry in self.behaviors.snapshot() {
			derived.attach_behavior(entry.name, entry.behavior)?;
		}
		if let Some(name) = &self.soft_delete {
			return derived.with_soft_deletes(name);
		}
		Ok(derived)
	}

	/// Returns a derived definition that excludes a nullable delete timestamp by default.
	pub fn with_soft_deletes(self: &Arc<Self>, name: &str) -> Result<Arc<Self>, DbError> {
		let field = self.field(name)?;
		let schema = self.field_schema(name)?;
		if field.options.required
			|| field.options.primary
			|| schema.columns.len() != 1
			|| !schema.columns[0].nullable
			|| !(schema.columns[0].sql_type.starts_with("timestamp")
				|| schema.columns[0].sql_type.starts_with("datetime"))
			|| field.definition().automatic_timestamp(WriteMode::Insert)
			|| field.definition().automatic_timestamp(WriteMode::Update)
		{
			return Err(DbError::Definition(
				"soft-delete markers must be optional, nonautomatic timestamp fields".into(),
			));
		}
		let mut fields = self.fields.clone();
		fields
			.iter_mut()
			.find(|field| field.name == name)
			.expect("validated marker")
			.options
			.fillable = false;
		let derived = Arc::new(Self {
			table: self.table.clone(),
			primary_key: self.primary_key.clone(),
			fields,
			schemas: self.schemas.clone(),
			behaviors: BehaviorRegistry::default(),
			soft_delete: Some(name.into()),
			label_fields: self.label_fields.clone(),
			file_design: self.file_design,
		});
		for entry in self.behaviors.snapshot() {
			derived.attach_behavior(entry.name, entry.behavior)?;
		}
		Ok(derived)
	}

	/// Returns the configured logical marker or None when physical deletion is the model default.
	pub fn soft_delete_field(&self) -> Option<&Field> {
		self.soft_delete
			.as_deref()
			.and_then(|name| self.fields.iter().find(|field| field.name == name))
	}

	/// Returns the configured logical fields in row-label order.
	pub(crate) fn label_fields(&self) -> &[String] {
		&self.label_fields
	}

	/// Prepares only explicitly assigned fields and automatic update timestamps for a bulk patch.
	pub(crate) async fn prepare_patch(
		&self,
		input: &std::collections::BTreeMap<String, Value>,
	) -> Result<DbWriteData, DbError> {
		let mut states = Vec::new();
		let mut errors = Vec::new();
		for (field, schema) in self.fields.iter().zip(&self.schemas) {
			let supplied = input.get(&field.name);
			if supplied.is_none() && !field.definition().automatic_timestamp(WriteMode::Update) {
				continue;
			}
			let mut state = field
				.definition()
				.bind(field.context(&self.table), BindMode::Hydrate);
			if let Some(value) = supplied {
				match state.set(value.clone()) {
					Ok(()) => {}
					Err(DbError::Fields(failures)) => {
						errors.extend(failures);
						continue;
					}
					Err(error) => return Err(error),
				}
			}
			errors.extend(state.validate(WriteMode::Update).await?);
			states.push((schema, state));
		}
		if !errors.is_empty() {
			return Err(DbError::Fields(errors));
		}
		let mut writes = DbWriteData::new();
		for (schema, mut state) in states {
			for (column, value) in state.prepare_write(WriteMode::Update).await? {
				if !schema.columns.iter().any(|owned| owned.name == column)
					|| writes.insert(column, value).is_some()
				{
					return Err(DbError::Definition(
						"field wrote an unowned or overlapping patch column".into(),
					));
				}
			}
		}
		Ok(writes)
	}

	/// Encodes only the marker and configured automatic update timestamps for delete/restore.
	pub(crate) fn soft_delete_writes(
		&self,
		deleted: bool,
	) -> Result<Vec<(String, DbValue, Value)>, DbError> {
		let marker = self
			.soft_delete_field()
			.ok_or_else(|| DbError::Definition("model does not use soft deletion".into()))?;
		let now = Value::Timestamp(
			chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
		);
		let mut writes = Vec::new();
		for field in &self.fields {
			if field.name == marker.name
				|| field.definition().automatic_timestamp(WriteMode::Update)
			{
				let value = if field.name == marker.name && !deleted {
					Value::Null
				} else {
					now.clone()
				};
				let mut state = field
					.definition()
					.bind(field.context(&self.table), BindMode::Hydrate);
				state.set(value)?;
				let value = state.value().cloned().unwrap_or(Value::Null);
				let storage = field
					.definition()
					.query_value(&field.context(&self.table), value.clone())?;
				writes.push((field.name.clone(), storage, value));
			}
		}
		Ok(writes)
	}

	/// Attaches a behavior to every record created or hydrated by this model.
	pub fn attach_behavior(
		&self,
		name: impl Into<String>,
		behavior: Arc<dyn RecordBehavior>,
	) -> Result<(), DbError> {
		self.behaviors.attach(name, behavior)
	}

	/// Detaches a model behavior without changing existing record-local hooks.
	pub fn detach_behavior(&self, name: &str) -> bool {
		self.behaviors.detach(name)
	}

	/// Returns a stable snapshot for one lifecycle event.
	pub(crate) fn behaviors(&self) -> Vec<super::behavior::NamedBehavior> {
		self.behaviors.snapshot()
	}

	/// Returns the model's trusted table identifier.
	pub fn table(&self) -> &str {
		&self.table
	}

	/// Returns the logical primary key field name.
	pub fn primary_key(&self) -> &str {
		&self.primary_key
	}

	/// Returns all field definitions in declaration order.
	pub fn fields(&self) -> &[Field] {
		&self.fields
	}

	/// Returns declarative field schema contributions in model declaration order.
	pub fn schemas(&self) -> &[FieldSchema] {
		&self.schemas
	}

	/// Returns the validated schema owned by a logical field.
	pub fn field_schema(&self, name: &str) -> Result<&FieldSchema, DbError> {
		let index = self
			.fields
			.iter()
			.position(|field| field.name == name)
			.ok_or_else(|| DbError::UnknownField(name.to_owned()))?;
		Ok(&self.schemas[index])
	}

	/// Derives request validation from allowed fields without leaking hidden/generated inputs.
	pub fn validation_rules(
		&self,
		policy: &RequestPolicy,
	) -> Result<crate::validation::Rules, DbError> {
		let mut rules = crate::validation::Rules::new();
		for field in &self.fields {
			if (!policy.include_primary && field.options.primary)
				|| (!policy.include_generated && field.options.generated != Generation::None)
				|| (!policy.include_hidden && field.options.hidden)
				|| !field.options.fillable
				|| policy.guarded.contains(&field.name)
				|| policy
					.fillable
					.as_ref()
					.is_some_and(|names| !names.contains(&field.name))
			{
				continue;
			}
			rules.insert(
				field.name.clone(),
				field
					.definition
					.request_rules(&field.context(&self.table))?,
			);
		}
		Ok(rules)
	}

	/// Resolves one logical field without accepting raw SQL column names.
	pub fn field(&self, name: &str) -> Result<&Field, DbError> {
		self.fields
			.iter()
			.find(|field| field.name == name)
			.ok_or_else(|| DbError::UnknownField(name.to_owned()))
	}

	/// Creates an unsaved record bound to this model and database.
	pub fn create(self: &Arc<Self>, database: &Database) -> ActiveRecord {
		ActiveRecord::new(Arc::clone(self), database.clone())
	}

	/// Creates a record bound to an explicit transaction/savepoint for all later writes.
	pub fn create_in(self: &Arc<Self>, scope: &TransactionScope) -> ActiveRecord {
		let mut record = self.create(scope.database());
		record.set_transaction_scope(scope.clone());
		record
	}

	/// Starts a transaction-bound query; hydrated records retain that exact scope.
	pub fn query_in(self: &Arc<Self>, scope: &TransactionScope) -> ActiveQuery {
		self.query(scope.database()).in_transaction(scope.clone())
	}

	/// Starts a validated query whose results hydrate this model.
	pub fn query(self: &Arc<Self>, database: &Database) -> ActiveQuery {
		ActiveQuery::new(Arc::clone(self), database.clone())
	}
}

/// Accepts simple ASCII SQL identifiers so model metadata cannot inject SQL.
fn identifier(value: &str) -> bool {
	let mut bytes = value.bytes();
	bytes
		.next()
		.is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

#[cfg(test)]
#[path = "tests/model.rs"]
mod tests;
