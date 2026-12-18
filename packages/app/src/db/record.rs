//! Record coordination delegates field semantics to independent bound implementations.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value as JsonValue;
use sqlx::mysql::{MySql, MySqlConnection, MySqlRow};
use sqlx::{Column, Connection, QueryBuilder, Row};

use super::behavior::{BehaviorRegistry, NamedBehavior};
use super::dialect::vector_text;
use super::fields::{
	BindMode, BoundField, ColumnSchema, DbRow, DbValue, DbWriteData, StorageType, WriteMode,
};
use super::{Database, DbError, Dialect, Model, QueryExecutor, RecordBehavior, TransactionScope, Value};

/// One model instance with independently bound fields and retry-safe persistence.
pub struct ActiveRecord {
	model: Arc<Model>,
	database: Database,
	fields: BTreeMap<String, Box<dyn BoundField>>,
	distances: Option<Box<BTreeMap<String, f64>>>,
	original_key: Option<DbValue>,
	persisted: bool,
	behaviors: BehaviorRegistry,
	scope: Option<TransactionScope>,
	inserted_in_scope: bool,
}

impl ActiveRecord {
	/// Binds new field state, including immediate application-generated identifiers.
	pub(crate) fn new(model: Arc<Model>, database: Database) -> Self {
		Self::bind(model, database, BindMode::Create)
	}

	/// Creates independent field objects for creation or later row hydration.
	fn bind(model: Arc<Model>, database: Database, mode: BindMode) -> Self {
		let fields = model
			.fields()
			.iter()
			.map(|field| {
				(
					field.name.clone(),
					field.definition().bind(field.context(model.table()), mode),
				)
			})
			.collect();
		Self {
			model,
			database,
			fields,
			distances: None,
			original_key: None,
			persisted: false,
			behaviors: BehaviorRegistry::default(),
			scope: None,
			inserted_in_scope: false,
		}
	}

	/// Retains one explicit connection scope across hydration and later persistence.
	pub(crate) fn set_transaction_scope(&mut self, scope: TransactionScope) {
		self.scope = Some(scope);
	}

	/// Returns the explicit transaction capability without granting commit authority.
	pub fn transaction_scope(&self) -> Option<&TransactionScope> {
		self.scope.as_ref()
	}

	/// Returns the owning model definition for typed relation helpers.
	pub fn model(&self) -> &Arc<Model> {
		&self.model
	}

	/// Returns the database used for explicit related-record loading.
	pub fn database(&self) -> &Database {
		&self.database
	}

	/// Attaches a record-only behavior, shadowing a same-named model behavior.
	pub fn attach_behavior(
		&self,
		name: impl Into<String>,
		behavior: Arc<dyn RecordBehavior>,
	) -> Result<(), DbError> {
		self.behaviors.attach(name, behavior)
	}

	/// Detaches a local behavior, revealing a same-named model behavior if present.
	pub fn detach_behavior(&self, name: &str) -> bool {
		self.behaviors.detach(name)
	}

	/// Reads normalized application data without implicitly fetching an unloaded field.
	pub fn get(&self, name: &str) -> Result<Option<&Value>, DbError> {
		Ok(self.bound_field(name)?.value())
	}

	/// Reads a computed cosine distance when the original query returned one.
	pub fn vector_distance(&self, alias: &str) -> Option<f64> {
		self.distances.as_ref()?.get(alias).copied()
	}

	/// Retains computed aliases apart from stored fields and regular record serialization.
	pub(crate) fn set_vector_distances(&mut self, distances: BTreeMap<String, f64>) {
		self.distances = Some(Box::new(distances));
	}

	/// Returns a field's extension interface, including specialized private-state APIs.
	pub fn bound_field(&self, name: &str) -> Result<&dyn BoundField, DbError> {
		match self.fields.get(name) {
			Some(field) => Ok(field.as_ref()),
			None => Err(DbError::UnknownField(name.to_owned())),
		}
	}

	/// Returns mutable field state for explicit inclusion and other typed extensions.
	pub fn bound_field_mut(&mut self, name: &str) -> Result<&mut (dyn BoundField + '_), DbError> {
		match self.fields.get_mut(name) {
			Some(field) => Ok(field.as_mut()),
			None => Err(DbError::UnknownField(name.to_owned())),
		}
	}

	/// Parses trusted assignment and prevents changes to a persisted primary key.
	pub fn set(&mut self, name: &str, value: Value) -> Result<&mut Self, DbError> {
		if self.persisted && name == self.model.primary_key() {
			let field = self.model.field(name)?;
			let normalized = field
				.definition()
				.query_value(&field.context(self.model.table()), value.clone())?;
			if self.original_key.as_ref() != Some(&normalized) {
				return Err(DbError::Validation(vec![
					"primary key cannot change after insert".into(),
				]));
			}
		}
		self.bound_field_mut(name)?.set(value)?;
		Ok(self)
	}

	/// Assigns request values only to known fillable fields; trusted set remains explicit.
	pub fn fill(&mut self, values: BTreeMap<String, Value>) -> Result<&mut Self, DbError> {
		for (name, value) in values {
			let options = &self.model.field(&name)?.options;
			if options.fillable
				&& !options.primary
				&& options.generated == super::fields::Generation::None
			{
				self.set(&name, value)?;
			}
		}
		Ok(self)
	}

	/// Serializes safe field-owned display data, omitting hidden and unloaded values.
	pub fn to_json(&self) -> JsonValue {
		JsonValue::Object(
			self.model
				.fields()
				.iter()
				.filter_map(|definition| {
					if definition.options.hidden {
						return None;
					}
					self.fields
						.get(&definition.name)?
						.display()
						.map(|value| (definition.name.clone(), value))
				})
				.collect(),
		)
	}

	/// Reports whether this instance represents an existing row.
	pub fn persisted(&self) -> bool {
		self.persisted
			&& !(self.inserted_in_scope
				&& self
					.scope
					.as_ref()
					.is_some_and(TransactionScope::rolled_back))
	}

	/// Reports explicit assignment or pending changes in any field implementation.
	pub fn dirty(&self) -> bool {
		self.fields.values().any(|field| field.dirty())
	}

	/// Aggregates structured field errors without making a database write.
	pub async fn validate(&mut self) -> Result<(), DbError> {
		let mode = if self.persisted {
			WriteMode::Update
		} else {
			WriteMode::Insert
		};
		let mut errors = vec![];
		for definition in self.model.fields() {
			let state = self.fields.get_mut(&definition.name).expect("bound model field");
			if mode == WriteMode::Update && !state.loaded() && !state.dirty()
				&& !definition.definition().automatic_timestamp(mode)
			{
				continue;
			}
			errors.extend(state.validate(mode).await?);
		}
		if !errors.is_empty() {
			return Err(DbError::Fields(errors));
		}
		self.validate_identity()?;
		Ok(())
	}

	/// Rechecks identity independently of normal setters and extension-owned state changes.
	fn validate_identity(&self) -> Result<(), DbError> {
		if self.persisted {
			let key = self.model.field(self.model.primary_key())?;
			let current = self.get(&key.name)?.cloned().ok_or(DbError::NotFound)?;
			let encoded = key
				.definition()
				.persisted_key(&key.context(self.model.table()), current)?;
			if self.original_key.as_ref() != Some(&encoded) {
				return Err(DbError::Validation(vec![
					"primary key cannot change after insert".into(),
				]));
			}
		}
		Ok(())
	}

	/// Validates, prepares, and persists field writes; failed SQL preserves pending state.
	pub async fn save(&mut self) -> Result<&mut Self, DbError> {
		self.save_on(None).await
	}

	/// Persists a new service-owned record inside the caller's existing SQL transaction.
	pub(crate) async fn insert_on(&mut self, transaction: &mut sqlx::Transaction<'_, MySql>) -> Result<&mut Self, DbError> {
		if self.persisted || self.scope.is_some() {
			return Err(DbError::Definition("insertion requires a new unbound record".into()));
		}
		self.save_on(Some(&mut **transaction)).await
	}

	/// Saves a service-owned unbound record on the connection holding its transaction locks.
	pub(crate) async fn save_on_service_connection(&mut self, connection: &mut MySqlConnection) -> Result<&mut Self, DbError> {
		if self.scope.is_some() {
			return Err(DbError::Definition("record already owns a transaction scope".into()));
		}
		self.save_on(Some(connection)).await
	}

	/// Applies field behavior and acknowledges a write on the record's owned connection.
	async fn save_on(&mut self, connection: Option<&mut MySqlConnection>) -> Result<&mut Self, DbError> {
		if self.scope.as_ref().is_some_and(|scope| !scope.active()) {
			return Err(DbError::TransactionClosed);
		}
		let inserting = !self.persisted;
		for entry in self.active_behaviors() {
			entry.behavior.before_save(self).await?;
		}
		self.validate().await?;
		let mode = if self.persisted {
			WriteMode::Update
		} else {
			WriteMode::Insert
		};
		let mut writes = DbWriteData::new();
		for (definition, schema) in self.model.fields().iter().zip(self.model.schemas()) {
			let data = self
				.fields
				.get_mut(&definition.name)
				.expect("bound model field")
				.prepare_write(mode)
				.await?;
			for (column, value) in data {
				if !schema.columns.iter().any(|owned| owned.name == column)
					|| writes.insert(column, value).is_some()
				{
					return Err(DbError::Definition(
						"field wrote an unowned or overlapping column".into(),
					));
				}
			}
		}
		self.validate_identity()?;
		if self.persisted {
			let column = &self.model.field(self.model.primary_key())?.column;
			if writes
				.get(column)
				.is_some_and(|value| self.original_key.as_ref() != Some(value))
			{
				return Err(DbError::Validation(vec![
					"primary key cannot change after insert".into(),
				]));
			}
			self.update(writes, connection).await?;
		} else {
			self.insert(writes, connection).await?;
		}
		for field in self.fields.values_mut() {
			field.mark_clean();
		}
		self.persisted = true;
		if inserting && self.scope.is_some() {
			self.inserted_in_scope = true;
		}
		Ok(self)
	}

	/// Reports the explicit soft-delete marker without guessing from other field names.
	pub fn trashed(&self) -> Result<bool, DbError> {
		let field = self
			.model
			.soft_delete_field()
			.ok_or_else(|| DbError::Definition("model does not use soft deletion".into()))?;
		match self.get(&field.name)? {
			Some(value) => Ok(!value.is_empty()),
			None if !self.persisted => Ok(false),
			None => Err(DbError::Definition(
				"soft-delete marker was not selected".into(),
			)),
		}
	}

	/// Soft deletes opted-in models, otherwise physically removes the persisted row.
	pub async fn delete(&mut self) -> Result<(), DbError> {
		if self.model.soft_delete_field().is_none() {
			return self.force_delete().await;
		}
		if self.scope.as_ref().is_some_and(|scope| !scope.active()) {
			return Err(DbError::TransactionClosed);
		}
		if !self.persisted {
			return Err(DbError::NotFound);
		}
		for entry in self.active_behaviors() {
			entry.behavior.before_delete(self).await?;
		}
		self.write_soft_delete_marker(true).await
	}

	/// Restores a soft-deleted row without committing unrelated dirty application values.
	pub async fn restore(&mut self) -> Result<(), DbError> {
		self.write_soft_delete_marker(false).await
	}

	/// Updates only deletion and automatic update timestamps, preserving unrelated dirty fields.
	async fn write_soft_delete_marker(&mut self, deleted: bool) -> Result<(), DbError> {
		if self.scope.as_ref().is_some_and(|scope| !scope.active()) {
			return Err(DbError::TransactionClosed);
		}
		if !self.persisted {
			return Err(DbError::NotFound);
		}
		self.validate_identity()?;
		let writes = self.model.soft_delete_writes(deleted)?;
		let mut sql = QueryBuilder::<MySql>::new(format!("UPDATE `{}` SET ", self.model.table()));
		for (index, (name, value, _)) in writes.iter().enumerate() {
			if index > 0 {
				sql.push(", ");
			}
			sql.push(format!("`{}` = ", self.model.field(name)?.column));
			bind_value(&mut sql, value.clone());
		}
		let key = self.model.field(self.model.primary_key())?;
		sql.push(format!(" WHERE `{}` = ", key.column));
		bind_value(
			&mut sql,
			self.original_key.clone().ok_or(DbError::NotFound)?,
		);
		if !deleted {
			sql.push(format!(
				" AND `{}` IS NOT NULL",
				self.model
					.soft_delete_field()
					.expect("validated soft marker")
					.column
			));
		}
		let affected = if let Some(scope) = &self.scope {
			scope.execute(sql.build()).await?.rows_affected()
		} else {
			sql.build()
				.execute(self.database.executor())
				.await?
				.rows_affected()
		};
		if affected == 0 {
			return if deleted {
				Err(DbError::NotFound)
			} else {
				Ok(())
			};
		}
		for (name, _, value) in writes {
			let state = self.bound_field_mut(&name)?;
			state.set(value)?;
			state.mark_clean();
		}
		Ok(())
	}

	/// Physically removes a persisted row, explicitly bypassing soft-delete behavior.
	pub async fn force_delete(&mut self) -> Result<(), DbError> {
		self.force_delete_on(None).await
	}

	/// Deletes an unbound service record on the connection that owns its transaction locks.
	pub(crate) async fn force_delete_on_service_connection(&mut self, connection: &mut MySqlConnection) -> Result<(), DbError> {
		if self.scope.is_some() {
			return Err(DbError::Definition("record already owns a transaction scope".into()));
		}
		self.force_delete_on(Some(connection)).await
	}

	/// Runs deletion behavior before removing the original persisted identity.
	async fn force_delete_on(&mut self, connection: Option<&mut MySqlConnection>) -> Result<(), DbError> {
		if self.scope.as_ref().is_some_and(|scope| !scope.active()) {
			return Err(DbError::TransactionClosed);
		}
		if !self.persisted {
			return Err(DbError::NotFound);
		}
		for entry in self.active_behaviors() {
			entry.behavior.before_delete(self).await?;
		}
		let key = self.model.field(self.model.primary_key())?;
		let value = self.original_key.clone().ok_or(DbError::NotFound)?;
		let mut sql = QueryBuilder::<MySql>::new(format!(
			"DELETE FROM `{}` WHERE `{}` = ",
			self.model.table(),
			key.column
		));
		bind_value(&mut sql, value);
		let affected = if let Some(connection) = connection {
			sql.build().execute(connection).await?.rows_affected()
		} else if let Some(scope) = &self.scope {
			scope.execute(sql.build()).await?.rows_affected()
		} else {
			sql.build()
				.execute(self.database.executor())
				.await?
				.rows_affected()
		};
		if affected == 0 {
			return Err(DbError::NotFound);
		}
		self.persisted = false;
		self.original_key = None;
		Ok(())
	}

	/// Combines model hooks and record overrides in stable registration order.
	fn active_behaviors(&self) -> Vec<NamedBehavior> {
		let local = self.behaviors.snapshot();
		let mut active = self.model.behaviors();
		active.retain(|entry| {
			!local
				.iter()
				.any(|replacement| replacement.name == entry.name)
		});
		active.extend(local);
		active
	}

	/// Inserts and hydrates generated storage values inside the owning transaction or savepoint.
	async fn insert(&mut self, writes: DbWriteData, connection: Option<&mut MySqlConnection>) -> Result<(), DbError> {
		let hydrated = if let Some(connection) = connection {
			let mut nested = connection.begin().await?;
			let hydrated = self.insert_and_hydrate(&mut nested, writes, None).await?;
			nested.commit().await?;
			hydrated
		} else if let Some(scope) = &self.scope {
			let mut state = scope.lock().await?;
			let transaction = state.transaction.as_mut().ok_or(DbError::TransactionClosed)?;
			let mut nested = (**transaction).begin().await?;
			let hydrated = self.insert_and_hydrate(&mut nested, writes, Some(scope.id())).await?;
			nested.commit().await?;
			hydrated
		} else {
			let mut transaction = self.database.pool().begin().await?;
			let id = self.database.query_monitor().map(|_| ulid::Ulid::new().to_string());
			let hydrated = self.insert_and_hydrate(&mut transaction, writes, id.as_deref()).await?;
			transaction.commit().await?;
			hydrated
		};
		self.fields = hydrated.fields;
		self.original_key = hydrated.original_key;
		Ok(())
	}

	/// Uses MariaDB's returned row or reloads the MySQL row by its bound or generated key.
	async fn insert_and_hydrate(
		&self,
		connection: &mut MySqlConnection,
		writes: DbWriteData,
		transaction: Option<&str>,
	) -> Result<Self, DbError> {
		let returning = self.database.supports_insert_returning(connection).await?;
		let key = self.model.field(self.model.primary_key())?;
		let supplied = writes.get(&key.column).filter(|value| !matches!(value, DbValue::Null)).cloned();
		let auto_increment = self.model.schemas().iter().flat_map(|schema| &schema.columns)
			.any(|column| column.name == key.column && column.auto_increment);
		if !returning && supplied.is_none() && !auto_increment {
			return Err(DbError::Definition("MySQL inserts require a supplied or auto-increment primary key".into()));
		}

		let bindings = self.query_bindings(writes.values());
		let monitor = self.database.query_monitor();
		let mut sql = QueryBuilder::<MySql>::new(format!("INSERT INTO `{}` (", self.model.table()));
		for (index, column) in writes.keys().enumerate() {
			if index > 0 {
				sql.push(", ");
			}
			sql.push(format!("`{column}`"));
		}
		sql.push(") VALUES (");
		for (index, (column, value)) in writes.into_iter().enumerate() {
			if index > 0 {
				sql.push(", ");
			}
			bind_model_value(&mut sql, &self.model, &column, value);
		}
		sql.push(")");
		let executor = QueryExecutor::new(&mut *connection, monitor, transaction).with_captured_bindings(bindings);
		let row = if returning {
			sql.push(" RETURNING ");
			self.push_insert_selection(&mut sql);
			sql.build().fetch_one(executor).await?
		} else {
			let inserted = sql.build().execute(executor).await?;
			let id = inserted.last_insert_id();
			let value = if auto_increment && id != 0 { Some(DbValue::Unsigned(id)) } else { supplied }
				.ok_or(DbError::NotFound)?;
			let bindings = self.query_bindings(std::iter::once(&value));
			let mut select = QueryBuilder::<MySql>::new("SELECT ");
			self.push_insert_selection(&mut select);
			select.push(format!(" FROM `{}` WHERE `{}` = ", self.model.table(), key.column));
			bind_value(&mut select, value);
			select.build().fetch_one(
				QueryExecutor::new(&mut *connection, monitor, transaction).with_captured_bindings(bindings)
			).await?
		};
		Self::from_row(Arc::clone(&self.model), self.database.clone(), row).await
	}

	/// Projects generated defaults, the record identity, and fields assigned before insert.
	fn push_insert_selection(&self, sql: &mut QueryBuilder<'_, MySql>) {
		let mut count = 0;
		for (definition, schema) in self.model.fields().iter().zip(self.model.schemas()) {
			let state = &self.fields[&definition.name];
			if definition.options.selected_by_default
				|| definition.name == self.model.primary_key()
				|| state.value().is_some()
			{
				for column in &schema.columns {
					if count > 0 {
						sql.push(", ");
					}
					push_selection(sql, column);
					count += 1;
				}
			}
		}
	}

	/// Updates only prepared columns and leaves unloaded or clean fields untouched.
	async fn update(&self, writes: DbWriteData, mut connection: Option<&mut MySqlConnection>) -> Result<(), DbError> {
		if writes.is_empty() {
			return Ok(());
		}
		let key = self.model.field(self.model.primary_key())?;
		let original_key = self.original_key.clone().ok_or(DbError::NotFound)?;
		let bindings = self.query_bindings(writes.values().chain(std::iter::once(&original_key)));
		let mut sql = QueryBuilder::<MySql>::new(format!("UPDATE `{}` SET ", self.model.table()));
		for (index, (column, value)) in writes.into_iter().enumerate() {
			if index > 0 {
				sql.push(", ");
			}
			sql.push(format!("`{column}` = "));
			bind_model_value(&mut sql, &self.model, &column, value);
		}
		sql.push(format!(" WHERE `{}` = ", key.column));
		bind_value(&mut sql, original_key.clone());
		let affected = if let Some(connection) = connection.as_deref_mut() {
			sql.build()
				.execute(QueryExecutor::new(connection, self.database.query_monitor(), None).with_captured_bindings(bindings))
				.await?
				.rows_affected()
		} else if let Some(scope) = &self.scope {
			let mut transaction = scope.lock().await?;
			sql.build().execute(scope.executor(&mut transaction)?.with_captured_bindings(bindings)).await?.rows_affected()
		} else {
			sql.build()
				.execute(self.database.executor().with_captured_bindings(bindings))
				.await?
				.rows_affected()
		};
		if affected == 0 {
			// A matching MariaDB row can report zero changes for an identical value.
			let mut lookup = QueryBuilder::<MySql>::new(format!(
				"SELECT 1 FROM `{}` WHERE `{}` = ", self.model.table(), key.column
			));
			bind_value(&mut lookup, original_key);
			let exists = if let Some(connection) = connection {
				lookup.push(" FOR UPDATE");
				lookup.build().fetch_optional(QueryExecutor::new(connection, self.database.query_monitor(), None)).await?.is_some()
			} else if let Some(scope) = &self.scope {
				lookup.push(" FOR UPDATE");
				scope.fetch_optional(lookup.build()).await?.is_some()
			} else {
				lookup.build().fetch_optional(self.database.executor()).await?.is_some()
			};
			if !exists {
				return Err(DbError::NotFound);
			}
		}
		Ok(())
	}

	/// Collects prepared write bindings only for an application that explicitly enabled capture.
	fn query_bindings<'a>(&self, values: impl Iterator<Item = &'a DbValue>) -> Option<Vec<JsonValue>> {
		self.database.query_monitor().filter(|monitor| monitor.includes_bindings())?;
		Some(values.map(query_binding).collect())
	}

	/// Decodes primitive SQL columns, then delegates semantic hydration to each field.
	pub(crate) async fn from_row(
		model: Arc<Model>,
		database: Database,
		row: MySqlRow,
	) -> Result<Self, DbError> {
		// MariaDB RETURNING may expose names in row metadata without SQLx
		// populating its prepared-statement name map; decode by validated ordinal.
		let present: HashMap<_, _> = row
			.columns()
			.iter()
			.enumerate()
			.map(|(index, column)| (column.name(), index))
			.collect();
		let mut data = DbRow::new();
		for column in model.schemas().iter().flat_map(|schema| &schema.columns) {
			let Some(&name) = present.get(column.name.as_str()) else {
				continue;
			};
			data.insert(column.name.clone(), decode_cell(&row, name, column.storage)?);
		}
		let mut record = Self::bind(model, database, BindMode::Hydrate);
		for field in record.fields.values_mut() {
			field.hydrate(&data).await?;
		}
		let definition = record.model.field(record.model.primary_key())?;
		let key = record
			.get(record.model.primary_key())?
			.cloned()
			.ok_or(DbError::NotFound)?;
		record.original_key = Some(
			definition
				.definition()
				.persisted_key(&definition.context(record.model.table()), key)?,
		);
		record.persisted = true;
		Ok(record)
	}
}

/// Decodes a MariaDB value by ordinal, retaining an explicit SQL NULL.
pub(super) fn decode_cell(row: &MySqlRow, index: usize, storage: StorageType) -> Result<DbValue, DbError> {
	let value = match storage {
		StorageType::Text => row.try_get::<Option<String>, _>(index)?.map(DbValue::Text),
		StorageType::Integer => row.try_get::<Option<i64>, _>(index)?.map(DbValue::Integer),
		StorageType::Unsigned => row.try_get::<Option<u64>, _>(index)?.map(DbValue::Unsigned),
		StorageType::Float => row.try_get::<Option<f64>, _>(index)?.map(DbValue::Float),
		StorageType::Boolean => row.try_get::<Option<bool>, _>(index)?.map(DbValue::Boolean),
		StorageType::Bytes => row.try_get::<Option<Vec<u8>>, _>(index)?.map(DbValue::Bytes),
	};
	Ok(value.unwrap_or(DbValue::Null))
}

/// Selects a storage primitive without forcing every semantic field into a central switch.
pub(crate) fn push_selection(sql: &mut QueryBuilder<'_, MySql>, column: &ColumnSchema) {
	if column.storage == StorageType::Text {
		sql.push(format!(
			"CAST(`{}` AS CHAR) AS `{}`",
			column.name, column.name
		));
	} else if column.storage == StorageType::Bytes
		&& (column.sql_type == "vector" || column.sql_type.starts_with("vector("))
	{
		// A binary projection keeps vector reads in the existing SQLx byte transport.
		sql.push(format!("CAST(`{}` AS BINARY) AS `{}`", column.name, column.name));
	} else {
		sql.push(format!("`{}`", column.name));
	}
}

/// Supplies binary parameter metadata for MySQL vectors, including explicit SQL nulls.
pub(super) fn bind_model_value(
	sql: &mut QueryBuilder<'_, MySql>,
	model: &Model,
	column: &str,
	value: DbValue,
) {
	let binary_vector = matches!(value, DbValue::Bytes(_) | DbValue::Null)
		&& model.fields().iter().any(|field| {
			field.column == column && field.definition().vector_dialect() == Some(Dialect::MySql)
		});
	if binary_vector {
		sql.push("CAST(");
	}
	bind_value(sql, value);
	if binary_vector {
		sql.push(" AS BINARY)");
	}
}

/// Binds safe SQL primitives, including parameterized native-vector conversion.
pub(crate) fn bind_value(sql: &mut QueryBuilder<'_, MySql>, value: DbValue) {
	match value {
		DbValue::Null => {
			sql.push_bind(Option::<String>::None);
		}
		DbValue::Text(value) => {
			sql.push_bind(value);
		}
		DbValue::Integer(value) => {
			sql.push_bind(value);
		}
		DbValue::Unsigned(value) => {
			sql.push_bind(value);
		}
		DbValue::Float(value) => {
			sql.push_bind(value);
		}
		DbValue::Boolean(value) => {
			sql.push_bind(value);
		}
		DbValue::Bytes(value) => {
			sql.push_bind(value);
		}
		DbValue::Vector(value) => {
			sql.push("VEC_FromText(")
				.push_bind(vector_text(&value))
				.push(")");
		}
	}
}

/// Converts owned SQL primitives to JSON without changing their driver representation.
fn query_binding(value: &DbValue) -> JsonValue {
	match value {
		DbValue::Null => JsonValue::Null,
		DbValue::Text(text) => JsonValue::String(text.clone()),
		DbValue::Integer(number) => serde_json::json!(number),
		DbValue::Unsigned(number) => serde_json::json!(number),
		DbValue::Float(number) => serde_json::json!(number),
		DbValue::Boolean(boolean) => JsonValue::Bool(*boolean),
		DbValue::Bytes(bytes) => JsonValue::String(STANDARD.encode(bytes)),
		DbValue::Vector(vector) => JsonValue::String(vector_text(vector)),
	}
}
