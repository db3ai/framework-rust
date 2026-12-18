//! Explicit, cached relationships with field-owned foreign-key conversion and state.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value as JsonValue;
use tokio::sync::OnceCell;

use super::*;
use crate::db::{ActiveRecord, Database, DbError, Field, Model, TransactionScope};

/// Referential action accepted by declarative link schema metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReferentialAction {
	Cascade,
	Restrict,
	SetNull,
	NoAction,
}

impl ReferentialAction {
	/// Returns the fixed SQL spelling without accepting arbitrary SQL.
	fn sql(self) -> String {
		match self {
			Self::Cascade => "CASCADE",
			Self::Restrict => "RESTRICT",
			Self::SetNull => "SET NULL",
			Self::NoAction => "NO ACTION",
		}
		.into()
	}
}

/// Reusable relation definition with explicit key blueprints for circular declarations.
#[derive(Clone)]
pub struct LinkField {
	target: Arc<dyn Fn() -> Arc<Model> + Send + Sync>,
	on_delete: Option<ReferentialAction>,
	on_update: Option<ReferentialAction>,
	target_schema: Option<(String, Field)>,
}

impl LinkField {
	/// Defines a relation whose target is resolved when the model binds this field.
	pub fn new(target: impl Fn() -> Arc<Model> + Send + Sync + 'static) -> Self {
		Self {
			target: Arc::new(target),
			on_delete: None,
			on_update: None,
			target_schema: None,
		}
	}

	/// Supplies key metadata without resolving the model, supporting circular declarations.
	///
	/// The target closure must return the same canonical model once construction is
	/// complete; its table and primary-key metadata are verified before relation use.
	pub fn target_schema(mut self, table: impl Into<String>, primary_key: Field) -> Self {
		self.target_schema = Some((table.into(), primary_key));
		self
	}

	/// Resolves the canonical target and checks any explicitly supplied key blueprint.
	fn target_model(&self) -> Result<Arc<Model>, DbError> {
		let model = (self.target)();
		if let Some((table, field)) = &self.target_schema {
			let schema = field.definition().schema(&field.context(table))?;
			let actual = model.field_schema(model.primary_key())?;
			if model.table() != table
				|| model.primary_key() != field.name
				|| actual.columns.len() != 1
				|| schema.columns.len() != 1
				|| actual.columns[0].name != schema.columns[0].name
				|| actual.columns[0].sql_type != schema.columns[0].sql_type
				|| actual.columns[0].storage != schema.columns[0].storage
			{
				return Err(DbError::Definition(
					"relation target does not match its declared key blueprint".into(),
				));
			}
		}
		Ok(model)
	}

	/// Configures the foreign key's deletion action.
	pub fn on_delete(mut self, action: ReferentialAction) -> Self {
		self.on_delete = Some(action);
		self
	}

	/// Configures the foreign key's primary-key update action.
	pub fn on_update(mut self, action: ReferentialAction) -> Self {
		self.on_update = Some(action);
		self
	}

	/// Extracts record-shaped IDs and applies the target key's application parser.
	fn normalize(&self, input: Value) -> Result<Value, DbError> {
		let target = self.target_model()?;
		let input = match input {
			Value::Json(JsonValue::Object(mut object)) => match object.remove(target.primary_key())
			{
				Some(JsonValue::String(text)) => Value::Text(text),
				Some(JsonValue::Number(number)) => {
					if let Some(value) = number.as_i64() {
						Value::Integer(value)
					} else if let Some(value) = number.as_u64() {
						Value::Unsigned(value)
					} else {
						Value::Json(JsonValue::Number(number))
					}
				}
				Some(JsonValue::Bool(value)) => Value::Boolean(value),
				Some(JsonValue::Null) => Value::Null,
				_ => {
					return Err(DbError::Definition(
						"relation input is missing a valid target ID".into(),
					))
				}
			},
			value => value,
		};
		let key = target.field(target.primary_key())?;
		let mut bound = key
			.definition()
			.bind(key.context(target.table()), BindMode::Hydrate);
		bound.set(input)?;
		Ok(bound.value().cloned().unwrap_or(Value::Null))
	}
}

impl FieldDefinition for LinkField {
	/// Indexes foreign keys by default without inheriting primary-key generation.
	fn default_options(&self) -> FieldOptions {
		FieldOptions {
			index: true,
			..FieldOptions::default()
		}
	}

	/// Maps logical relation names to the conventional name_id column.
	fn default_column(&self, name: &str) -> String {
		format!("{name}_id")
	}

	/// Creates independent reference, loaded-record cache, and display state.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		let initial = if mode == BindMode::Create {
			context.options.default.as_ref().map(FieldDefault::evaluate)
		} else {
			None
		};
		let parsed = initial.map(|value| self.normalize(value)).transpose();
		let invalid_default = parsed.is_err();
		let value = parsed.unwrap_or(None);
		Box::new(LinkState {
			definition: self.clone(),
			context,
			original: value.clone(),
			value,
			assigned: false,
			loaded: mode == BindMode::Create,
			cache: Arc::new(OnceCell::new()),
			include: false,
			invalid_default,
		})
	}

	/// Copies target key storage while removing generation and adding an explicit FK.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let (target_table, target_column) = if let Some((table, field)) = &self.target_schema {
			let schema = field.definition().schema(&field.context(table))?;
			if schema.columns.len() != 1 {
				return Err(DbError::Definition(
					"relation target keys must own one column".into(),
				));
			}
			(table.clone(), schema.columns[0].clone())
		} else {
			let target = self.target_model()?;
			(
				target.table().to_owned(),
				target.field_schema(target.primary_key())?.columns[0].clone(),
			)
		};
		let mut schema = FieldSchema::column(
			context,
			target_column
				.sql_type
				.replace(" AUTO_INCREMENT", "")
				.replace(" auto_increment", ""),
			target_column.storage,
		);
		schema.foreign_keys.push(ForeignKeySchema {
			column: context.column.clone(),
			references_table: target_table,
			references_column: target_column.name.clone(),
			on_delete: self.on_delete.map(ReferentialAction::sql),
			on_update: self.on_update.map(ReferentialAction::sql),
		});
		Ok(schema)
	}

	/// Normalizes a reference ID using the target field's query conversion.
	fn query_value(&self, _context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		let target = self.target_model()?;
		let key = target.field(target.primary_key())?;
		key.definition()
			.query_value(&key.context(target.table()), self.normalize(input)?)
	}

	/// Checks presence before the relationship field extracts or converts the target key.
	fn request_rules(
		&self,
		context: &FieldContext,
	) -> Result<Vec<crate::validation::Rule>, DbError> {
		use crate::validation::Rule;
		Ok(vec![if context.options.required {
			Rule::Required
		} else {
			Rule::Nullable
		}])
	}

	/// Uses the foreign key already resolved by the field's schema, including circular declarations.
	fn field_settings(&self, schema: &FieldSchema) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind, FieldSettingLink};
		let target = schema.foreign_keys.first()?;
		Some(FieldSetting::typed(FieldSettingKind::Link {
			link: FieldSettingLink { table: target.references_table.clone() },
		}))
	}

	/// Offers relation selectors to Vue form and search consumers.
	fn ui(&self) -> FieldUi {
		FieldUi {
			form: Some("DomSelect".into()),
			search: Some("DomSelect".into()),
			props: BTreeMap::new(),
		}
	}
}

/// A lightweight reference with explicit cached loading and no hidden database reads.
#[derive(Clone)]
pub struct EntityRef {
	target: Arc<Model>,
	id: Value,
	cache: Arc<OnceCell<Option<Arc<ActiveRecord>>>>,
}

impl EntityRef {
	/// Returns the normalized target primary key without executing SQL.
	pub fn id(&self) -> &Value {
		&self.id
	}

	/// Reports whether this reference has resolved either a row or a missing result.
	pub fn is_loaded(&self) -> bool {
		self.cache.initialized()
	}

	/// Returns the cached row, distinguishing unqueried references with is_loaded.
	pub fn loaded(&self) -> Option<&Arc<ActiveRecord>> {
		self.cache.get().and_then(Option::as_ref)
	}

	/// Loads once across all clones; failed queries remain retryable.
	pub async fn load(&self, database: &Database) -> Result<Option<Arc<ActiveRecord>>, DbError> {
		let result = self
			.cache
			.get_or_try_init(|| async {
				self.target
					.query(database)
					.where_eq(self.target.primary_key(), self.id.clone())?
					.first()
					.await
					.map(|record| record.map(Arc::new))
			})
			.await?;
		Ok(result.clone())
	}

	/// Explicitly loads a relation through the same transaction scope as its owning record.
	pub async fn load_in(
		&self,
		scope: &TransactionScope,
	) -> Result<Option<Arc<ActiveRecord>>, DbError> {
		if !scope.active() {
			return Err(DbError::TransactionClosed);
		}
		let result = self
			.cache
			.get_or_try_init(|| async {
				self.target
					.query_in(scope)
					.where_eq(self.target.primary_key(), self.id.clone())?
					.first()
					.await
					.map(|record| record.map(Arc::new))
			})
			.await?;
		Ok(result.clone())
	}

	/// Loads the related row or reports a missing target explicitly.
	pub async fn load_or_fail(&self, database: &Database) -> Result<Arc<ActiveRecord>, DbError> {
		self.load(database).await?.ok_or(DbError::NotFound)
	}
}

/// Per-record relation state; included JSON and loaded references never dirty the FK.
pub struct LinkState {
	definition: LinkField,
	context: FieldContext,
	value: Option<Value>,
	original: Option<Value>,
	assigned: bool,
	loaded: bool,
	cache: Arc<OnceCell<Option<Arc<ActiveRecord>>>>,
	include: bool,
	invalid_default: bool,
}

impl LinkState {
	/// Resolves the canonical target model without loading any related row.
	pub fn target_model(&self) -> Result<Arc<Model>, DbError> {
		self.definition.target_model()
	}

	/// Attaches batch-loaded nested JSON without modifying or dirtying the foreign key.
	pub fn set_included_record(
		&mut self,
		record: Option<Arc<ActiveRecord>>,
	) -> Result<(), DbError> {
		if !self.loaded {
			return Err(DbError::Definition(
				"relation field was not selected".into(),
			));
		}
		if let Some(record) = &record {
			let target = self.definition.target_model()?;
			if !Arc::ptr_eq(record.model(), &target)
				|| record.get(target.primary_key())? != self.value.as_ref()
			{
				return Err(DbError::Definition(
					"included record does not match relation identity".into(),
				));
			}
		}
		self.cache = Arc::new(OnceCell::new());
		let _ = self.cache.set(record);
		self.include = true;
		Ok(())
	}

	/// Loads and includes through one explicit active transaction rather than the pooled default.
	pub async fn include_in(&mut self, scope: &TransactionScope) -> Result<(), DbError> {
		if !self.loaded {
			return Err(DbError::Definition(
				"relation field was not selected".into(),
			));
		}
		if let Some(reference) = self.reference() {
			reference.load_in(scope).await?;
		}
		self.include = true;
		Ok(())
	}

	/// Returns a reference sharing this field's explicit-load cache.
	pub fn reference(&self) -> Option<EntityRef> {
		let id = self
			.value
			.as_ref()
			.filter(|value| !value.is_empty())?
			.clone();
		Some(EntityRef {
			target: self.definition.target_model().ok()?,
			id,
			cache: Arc::clone(&self.cache),
		})
	}

	/// Loads and opts into nested public JSON without marking the foreign key dirty.
	pub async fn include(&mut self, database: &Database) -> Result<(), DbError> {
		if !self.loaded {
			return Err(DbError::Fields(vec![self.context.error(
				"unloaded",
				"load the relation field before including its record",
			)]));
		}
		if let Some(reference) = self.reference() {
			reference.load(database).await?;
		}
		self.include = true;
		Ok(())
	}

	/// Assigns an existing reference and retains its explicitly loaded cache.
	pub fn set_reference(&mut self, reference: &EntityRef) -> Result<(), DbError> {
		if !Arc::ptr_eq(&self.definition.target_model()?, &reference.target) {
			return Err(DbError::Definition(
				"reference belongs to a different model".into(),
			));
		}
		self.set(reference.id.clone())?;
		self.cache = Arc::clone(&reference.cache);
		Ok(())
	}

	/// Assigns a persisted target record and shares its loaded state without requerying.
	pub fn set_record(&mut self, record: Arc<ActiveRecord>) -> Result<(), DbError> {
		let target = self.definition.target_model()?;
		if !Arc::ptr_eq(record.model(), &target) || !record.persisted() {
			return Err(DbError::Definition(
				"relation requires a persisted target record".into(),
			));
		}
		let id = record
			.get(target.primary_key())?
			.cloned()
			.ok_or(DbError::NotFound)?;
		self.set(id)?;
		let _ = self.cache.set(Some(record));
		Ok(())
	}
}

impl BoundField for LinkState {
	/// Returns the FK identifier; reference() provides the typed relation handle.
	fn value(&self) -> Option<&Value> {
		self.value.as_ref()
	}
	/// Assigns a normalized FK and invalidates previous loaded relation state.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		self.value = Some(self.definition.normalize(value)?);
		self.assigned = true;
		self.loaded = true;
		self.invalid_default = false;
		self.cache = Arc::new(OnceCell::new());
		self.include = false;
		Ok(())
	}
	/// Reports whether the FK column was selected or explicitly assigned.
	fn loaded(&self) -> bool {
		self.loaded
	}
	/// Reports assignment or a difference from the committed FK.
	fn dirty(&self) -> bool {
		self.assigned || self.value != self.original
	}
	/// Hydrates through the target primary-key codec without loading the relation.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		Box::pin(async move {
			if let Some(value) = row.get(&self.context.column) {
				let target = self.definition.target_model()?;
				let key = target.field(target.primary_key())?;
				let mut bound = key
					.definition()
					.bind(key.context(target.table()), BindMode::Hydrate);
				let data = BTreeMap::from([(key.column.clone(), value.clone())]);
				bound.hydrate(&data).await?;
				self.value = bound.value().cloned();
				self.loaded = true;
				self.invalid_default = false;
				self.cache = Arc::new(OnceCell::new());
				self.include = false;
				self.mark_clean();
			}
			Ok(())
		})
	}
	/// Validates FK shape and presence; existence is enforced by database constraints.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		Box::pin(async move {
			if mode == WriteMode::Update && !self.loaded {
				return Ok(vec![]);
			}
			let mut errors = vec![];
			if self.invalid_default {
				errors.push(self.context.error("default", "relation default is invalid"));
			}
			if self.context.options.required && self.value.as_ref().is_none_or(Value::is_empty) {
				errors.push(self.context.error("required", "relation is required"));
			}
			if let Some(value) = &self.value {
				if self
					.definition
					.query_value(&self.context, value.clone())
					.is_err()
				{
					errors.push(self.context.error("reference", "relation ID is invalid"));
				}
			}
			Ok(errors)
		})
	}
	/// Prepares the FK column without serializing or saving a related record implicitly.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			if !self.loaded || (mode == WriteMode::Update && !self.dirty()) {
				return Ok(BTreeMap::new());
			}
			let Some(value) = &self.value else {
				return Ok(BTreeMap::new());
			};
			Ok(BTreeMap::from([(
				self.context.column.clone(),
				self.definition.query_value(&self.context, value.clone())?,
			)]))
		})
	}
	/// Commits the FK after successful SQL while retaining explicit load state.
	fn mark_clean(&mut self) {
		self.original = self.value.clone();
		self.assigned = false;
	}
	/// Displays the ID by default and nested safe JSON only after explicit inclusion.
	fn display(&self) -> Option<JsonValue> {
		if self.context.options.hidden {
			return None;
		}
		if self.include {
			return Some(
				self.cache
					.get()
					.and_then(Option::as_ref)
					.map_or(JsonValue::Null, |record| record.to_json()),
			);
		}
		self.value.as_ref().map(Value::to_json)
	}
	/// Exposes the typed reference and inclusion APIs.
	fn as_any(&self) -> &dyn Any {
		self
	}
	/// Exposes mutable typed relation operations.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}
