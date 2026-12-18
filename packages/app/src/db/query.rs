//! Field-aware queries, safe projections, explicit scopes and batch relation loading.

use super::fields::{BindMode, DbValue, DbWriteData, LinkState};
use super::query_executor::QueryExecutor;
use super::record::{bind_model_value, push_selection};
use super::vector_query::VectorProjection;
use super::{ActiveRecord, Database, DbError, Model, TransactionScope, Value};
use super::{VectorOrder, VectorSimilarityOptions};
use sqlx::mysql::{MySql, MySqlConnection};
use sqlx::{QueryBuilder, Row};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum DeletedScope {
	Without,
	With,
	Only,
}
#[derive(Clone, Copy)]
enum Comparison {
	Equal,
	NotEqual,
	Greater,
	GreaterEqual,
	Less,
	LessEqual,
	Like,
	NotLike,
}
#[derive(Clone)]
enum Predicate {
	Compare(String, Comparison, DbValue),
	In(String, Vec<DbValue>),
	Between(String, DbValue, DbValue),
}
type RelationFuture<'a> = Pin<Box<dyn Future<Output = Result<(), DbError>> + Send + 'a>>;

/// A validated logical-field query whose results retain their explicit connection scope.
#[derive(Clone)]
pub struct ActiveQuery {
	model: Arc<Model>,
	database: Database,
	filters: Vec<Predicate>,
	order: Vec<(String, bool)>,
	vectors: Vec<VectorProjection>,
	limit: Option<u32>,
	offset: Option<u64>,
	selected: Option<HashSet<String>>,
	included: HashSet<String>,
	relations: HashSet<String>,
	scope: Option<TransactionScope>,
	lock: bool,
	no_wait: bool,
	skip_locked: bool,
	deleted: DeletedScope,
}
impl ActiveQuery {
	/// Creates an inert query with default selected fields and soft-delete filtering.
	pub(crate) fn new(model: Arc<Model>, database: Database) -> Self {
		Self {
			model,
			database,
			filters: vec![],
			order: vec![],
			vectors: vec![],
			limit: None,
			offset: None,
			selected: None,
			included: HashSet::new(),
			relations: HashSet::new(),
			scope: None,
			lock: false,
			no_wait: false,
			skip_locked: false,
			deleted: DeletedScope::Without,
		}
	}
	/// Binds the query and hydrated records to one explicit transaction/savepoint.
	pub fn in_transaction(mut self, scope: TransactionScope) -> Self {
		self.scope = Some(scope);
		self
	}
	/// Adds row locks only inside an existing explicit transaction.
	pub fn for_update(mut self) -> Result<Self, DbError> {
		if self.scope.as_ref().is_none_or(|scope| !scope.active()) {
			return Err(DbError::Definition(
				"for_update requires an active transaction scope".into(),
			));
		}
		self.lock = true;
		Ok(self)
	}
	/// Reports conflicting locks immediately without timing-dependent polling.
	pub fn no_wait(mut self) -> Result<Self, DbError> {
		if !self.lock || self.skip_locked {
			return Err(DbError::Definition(
				"no_wait requires for_update and excludes skip_locked".into(),
			));
		}
		self.no_wait = true;
		Ok(self)
	}
	/// Skips rows locked by other transactions when claiming independent work.
	pub fn skip_locked(mut self) -> Result<Self, DbError> {
		if !self.lock || self.no_wait {
			return Err(DbError::Definition(
				"skip_locked requires for_update and excludes no_wait".into(),
			));
		}
		self.skip_locked = true;
		Ok(self)
	}
	/// Includes all rows from a model explicitly configured for soft deletion.
	pub fn with_trashed(mut self) -> Result<Self, DbError> {
		self.require_soft_delete()?;
		self.deleted = DeletedScope::With;
		Ok(self)
	}
	/// Restricts results and writes to soft-deleted rows.
	pub fn only_trashed(mut self) -> Result<Self, DbError> {
		self.require_soft_delete()?;
		self.deleted = DeletedScope::Only;
		Ok(self)
	}
	/// Restores the ordinary scope excluding soft-deleted rows.
	pub fn without_trashed(mut self) -> Result<Self, DbError> {
		self.require_soft_delete()?;
		self.deleted = DeletedScope::Without;
		Ok(self)
	}
	/// Validates soft-delete operations without guessing a conventional column name.
	fn require_soft_delete(&self) -> Result<(), DbError> {
		if self.model.soft_delete_field().is_none() {
			Err(DbError::Definition(
				"model does not use soft deletion".into(),
			))
		} else {
			Ok(())
		}
	}
	/// Adds an equality predicate through the concrete field's query conversion.
	pub fn where_eq(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::Equal, value)
	}
	/// Adds an inequality predicate, including SQL IS NOT NULL semantics.
	pub fn where_not_eq(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::NotEqual, value)
	}
	/// Tests a model-owned column for SQL NULL.
	pub fn where_null(self, name: &str) -> Result<Self, DbError> {
		self.null_filter(name, Comparison::Equal)
	}
	/// Tests a model-owned column for a stored non-null value.
	pub fn where_not_null(self, name: &str) -> Result<Self, DbError> {
		self.null_filter(name, Comparison::NotEqual)
	}
	/// Resolves a logical column without converting SQL NULL into an application value.
	fn null_filter(mut self, name: &str, comparison: Comparison) -> Result<Self, DbError> {
		let column = self.model.field(name)?.column.clone();
		self.filters.push(Predicate::Compare(column, comparison, DbValue::Null));
		Ok(self)
	}
	/// Adds a strict greater-than predicate through field-owned conversion.
	pub fn where_gt(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::Greater, value)
	}
	/// Adds a greater-than-or-equal predicate through field-owned conversion.
	pub fn where_gte(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::GreaterEqual, value)
	}
	/// Adds a strict less-than predicate through field-owned conversion.
	pub fn where_lt(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::Less, value)
	}
	/// Adds a less-than-or-equal predicate through field-owned conversion.
	pub fn where_lte(self, name: &str, value: Value) -> Result<Self, DbError> {
		self.compare(name, Comparison::LessEqual, value)
	}
	/// Adds a bound storage-text pattern; patterns are query syntax, not application field values.
	pub fn where_like(self, name: &str, pattern: impl Into<String>) -> Result<Self, DbError> {
		self.match_pattern(name, pattern.into(), Comparison::Like)
	}
	/// Excludes matches to a bound storage-text pattern.
	pub fn where_not_like(self, name: &str, pattern: impl Into<String>) -> Result<Self, DbError> {
		self.match_pattern(name, pattern.into(), Comparison::NotLike)
	}
	/// Adds a supported pattern operation on a queryable field.
	fn match_pattern(mut self, name: &str, pattern: String, comparison: Comparison) -> Result<Self, DbError> {
		let field = self.model.field(name)?;
		field
			.definition()
			.query_value(&field.context(self.model.table()), Value::Null)?;
		if pattern.len() > 65536 {
			return Err(DbError::Definition("query pattern is too large".into()));
		}
		self.filters.push(Predicate::Compare(
			field.column.clone(),
			comparison,
			DbValue::Text(pattern),
		));
		Ok(self)
	}
	/// Adds a comparison using only a fixed framework SQL operator.
	fn compare(
		mut self,
		name: &str,
		comparison: Comparison,
		input: Value,
	) -> Result<Self, DbError> {
		let field = self.model.field(name)?;
		let value = field
			.definition()
			.query_value(&field.context(self.model.table()), input)?;
		self.filters
			.push(Predicate::Compare(field.column.clone(), comparison, value));
		Ok(self)
	}
	/// Adds a bounded IN predicate; an empty list deliberately matches no rows.
	pub fn where_in(mut self, name: &str, values: Vec<Value>) -> Result<Self, DbError> {
		if values.len() > 10000 {
			return Err(DbError::Definition(
				"query IN list exceeds 10000 values".into(),
			));
		}
		let field = self.model.field(name)?;
		let values = values
			.into_iter()
			.map(|value| {
				field
					.definition()
					.query_value(&field.context(self.model.table()), value)
			})
			.collect::<Result<Vec<_>, _>>()?;
		self.filters
			.push(Predicate::In(field.column.clone(), values));
		Ok(self)
	}
	/// Adds inclusive bounds normalized and encoded by the concrete field.
	pub fn where_between(
		mut self,
		name: &str,
		lower: Value,
		upper: Value,
	) -> Result<Self, DbError> {
		let field = self.model.field(name)?;
		let context = field.context(self.model.table());
		self.filters.push(Predicate::Between(
			field.column.clone(),
			field.definition().query_value(&context, lower)?,
			field.definition().query_value(&context, upper)?,
		));
		Ok(self)
	}
	/// Orders by a trusted logical field, descending when requested.
	pub fn order_by(mut self, name: &str, descending: bool) -> Result<Self, DbError> {
		let field = self.model.field(name)?;
		self.order.push((field.column.clone(), descending));
		Ok(self)
	}
	/// Projects the native cosine distance for a logical vector field before pagination.
	pub fn where_vector_similar_to(
		mut self,
		name: &str,
		vector: Vec<f32>,
		options: VectorSimilarityOptions,
	) -> Result<Self, DbError> {
		let order = options.order;
		let projection = VectorProjection::new(&self.model, name, vector, options, &self.vectors)?;
		if let Some(order) = order {
			self.order.push((projection.alias.clone(), matches!(order, VectorOrder::Farthest)));
		}
		self.vectors.push(projection);
		Ok(self)
	}
	/// Selects logical fields while retaining identity and lifecycle marker columns.
	pub fn select(mut self, names: &[&str]) -> Result<Self, DbError> {
		let mut selected = HashSet::new();
		for name in names {
			self.model.field(name)?;
			selected.insert((*name).to_owned());
		}
		selected.insert(self.model.primary_key().to_owned());
		self.selected = Some(selected);
		Ok(self)
	}
	/// Explicitly selects a field omitted from ordinary reads, independently of its hidden output.
	pub fn includes(mut self, name: &str) -> Result<Self, DbError> {
		self.model.field(name)?;
		self.included.insert(name.into());
		Ok(self)
	}
	/// Batch-loads a logical link field, accepting an unambiguous target-table alias as a convenience.
	pub fn with_relation(mut self, name: &str) -> Result<Self, DbError> {
		let field_name = if let Ok(field) = self.model.field(name) {
			let probe = field
				.definition()
				.bind(field.context(self.model.table()), BindMode::Hydrate);
			if !probe.as_any().is::<LinkState>() {
				return Err(DbError::Definition(
					"requested field is not a link relation".into(),
				));
			}
			field.name.clone()
		} else {
			let mut matches = Vec::new();
			for field in self.model.fields() {
				let probe = field
					.definition()
					.bind(field.context(self.model.table()), BindMode::Hydrate);
				if let Some(link) = probe.as_any().downcast_ref::<LinkState>() {
					if link.target_model()?.table() == name {
						matches.push(field.name.clone());
					}
				}
			}
			if matches.len() != 1 {
				return Err(DbError::Definition(
					"relation alias is missing or ambiguous; use its logical field name".into(),
				));
			}
			matches.remove(0)
		};
		self.included.insert(field_name.clone());
		self.relations.insert(field_name);
		Ok(self)
	}
	/// Bounds selected or updated rows. Zero selects an empty range.
	pub fn limit(mut self, count: u32) -> Self {
		self.limit = Some(count);
		self
	}
	/// Skips result rows without changing matching aggregate counts.
	pub fn offset(mut self, count: u64) -> Self {
		self.offset = (count != 0).then_some(count);
		self
	}
	/// Executes a hydrated SELECT and then batch-loads explicitly included relations.
	pub async fn all(self) -> Result<Vec<ActiveRecord>, DbError> {
		self.all_on(None).await
	}

	/// Executes the field-aware read on either the query scope or the caller's locked connection.
	async fn all_on(self, connection: Option<&mut MySqlConnection>) -> Result<Vec<ActiveRecord>, DbError> {
		let mut sql = QueryBuilder::<MySql>::new("SELECT ");
		let mut count = 0;
		for (field, schema) in self.model.fields().iter().zip(self.model.schemas()) {
			let selected = self
				.selected
				.as_ref()
				.map_or(field.options.selected_by_default, |names| {
					names.contains(&field.name)
				});
			let marker = self
				.model
				.soft_delete_field()
				.is_some_and(|marker| marker.name == field.name);
			if selected
				|| marker || self.included.contains(&field.name)
				|| field.name == self.model.primary_key()
			{
				for column in &schema.columns {
					if count > 0 {
						sql.push(", ");
					}
					push_selection(&mut sql, column);
					count += 1;
				}
			}
		}
		for projection in &self.vectors {
			sql.push(", ");
			projection.append(&mut sql);
			sql.push(format!(" AS `{}`", projection.alias));
		}
		sql.push(format!(" FROM `{}`", self.model.table()));
		self.append_conditions(&mut sql);
		self.append_order_limit(&mut sql);
		if let Some(offset) = self.offset {
			if self.limit.is_none() {
				sql.push(" LIMIT 18446744073709551615");
			}
			sql.push(" OFFSET ").push_bind(offset);
		}
		if self.lock {
			sql.push(" FOR UPDATE");
			if self.no_wait {
				sql.push(" NOWAIT");
			} else if self.skip_locked {
				sql.push(" SKIP LOCKED");
			}
		}
		let rows = if let Some(connection) = connection {
			sql.build().fetch_all(QueryExecutor::new(connection, self.database.query_monitor(), None)).await?
		} else if let Some(scope) = &self.scope {
			scope.fetch_all(sql.build()).await?
		} else {
			sql.build().fetch_all(self.database.executor()).await?
		};
		let mut records = Vec::with_capacity(rows.len());
		for row in rows {
			let mut distances = BTreeMap::new();
			for projection in &self.vectors {
				if let Some(distance) = row.try_get::<Option<f64>, _>(projection.alias.as_str())? {
					distances.insert(projection.alias.clone(), distance);
				}
			}
			let mut record =
				ActiveRecord::from_row(Arc::clone(&self.model), self.database.clone(), row).await?;
			if !distances.is_empty() {
				record.set_vector_distances(distances);
			}
			if let Some(scope) = &self.scope {
				record.set_transaction_scope(scope.clone());
			}
			records.push(record);
		}
		self.load_relations(&mut records).await?;
		Ok(records)
	}
	/// Fetches the first matching row without losing field hydration or scope ownership.
	pub async fn first(self) -> Result<Option<ActiveRecord>, DbError> {
		Ok(self.limit(1).all().await?.into_iter().next())
	}

	/// Hydrates the first row on a service transaction without attaching a separate query scope.
	pub(crate) async fn first_on_service_connection(self, connection: &mut MySqlConnection) -> Result<Option<ActiveRecord>, DbError> {
		if self.scope.is_some() || !self.relations.is_empty() {
			return Err(DbError::Definition("service connection requires an unbound query without related rows".into()));
		}
		Ok(self.limit(1).all_on(Some(connection)).await?.into_iter().next())
	}
	/// Fetches a matching row or returns an explicit missing-record error.
	pub async fn first_or_fail(self) -> Result<ActiveRecord, DbError> {
		self.first().await?.ok_or(DbError::NotFound)
	}
	/// Counts matching rows without transferring field or relation data.
	pub async fn count(self) -> Result<i64, DbError> {
		self.count_column(None).await
	}
	/// Counts non-null values in one registered logical field.
	pub async fn count_field(self, name: &str) -> Result<i64, DbError> {
		let column = self.model.field(name)?.column.clone();
		self.count_column(Some(column)).await
	}
	/// Executes one aggregate under the same filters and soft-delete policy.
	async fn count_column(self, column: Option<String>) -> Result<i64, DbError> {
		if self.lock {
			return Err(DbError::Definition(
				"row locks require a hydrated SELECT".into(),
			));
		}
		let target = column
			.map(|column| format!("`{column}`"))
			.unwrap_or_else(|| "*".into());
		let mut sql = QueryBuilder::<MySql>::new(format!(
			"SELECT COUNT({target}) FROM `{}`",
			self.model.table()
		));
		self.append_conditions(&mut sql);
		let row = if let Some(scope) = &self.scope {
			scope.fetch_one(sql.build()).await?
		} else {
			sql.build().fetch_one(self.database.executor()).await?
		};
		Ok(row.try_get(0)?)
	}
	/// Updates matched rows through field validation/conversion without loading each record.
	pub async fn patch(self, input: BTreeMap<String, Value>) -> Result<u64, DbError> {
		let writes = self.model.prepare_patch(&input).await?;
		self.update_values(writes).await
	}
	/// Soft-marks opted-in rows or physically deletes ordinary model rows.
	pub async fn delete(self) -> Result<u64, DbError> {
		if self.model.soft_delete_field().is_some() {
			let writes = self
				.model
				.soft_delete_writes(true)?
				.into_iter()
				.map(|(name, value, _)| Ok((self.model.field(&name)?.column.clone(), value)))
				.collect::<Result<DbWriteData, DbError>>()?;
			self.update_values(writes).await
		} else {
			self.force_delete().await
		}
	}
	/// Physically deletes matched rows while preserving the explicitly selected soft-delete scope.
	pub async fn force_delete(self) -> Result<u64, DbError> {
		self.validate_vector_write()?;
		if self.offset.is_some() {
			return Err(DbError::Definition(
				"bulk deletes do not support an offset".into(),
			));
		}
		let mut sql = QueryBuilder::<MySql>::new(format!("DELETE FROM `{}`", self.model.table()));
		self.append_conditions(&mut sql);
		self.append_order_limit(&mut sql);
		self.execute(sql).await
	}
	/// Restores only matching trashed rows, regardless of a previous ordinary query scope.
	pub async fn restore(mut self) -> Result<u64, DbError> {
		self.require_soft_delete()?;
		self.deleted = DeletedScope::Only;
		let writes = self
			.model
			.soft_delete_writes(false)?
			.into_iter()
			.map(|(name, value, _)| Ok((self.model.field(&name)?.column.clone(), value)))
			.collect::<Result<DbWriteData, DbError>>()?;
		self.update_values(writes).await
	}
	/// Emits only owned bound storage values into a trusted model UPDATE statement.
	async fn update_values(self, writes: DbWriteData) -> Result<u64, DbError> {
		self.validate_vector_write()?;
		if self.offset.is_some() {
			return Err(DbError::Definition(
				"bulk patches do not support an offset".into(),
			));
		}
		if writes.is_empty() {
			if let Some(scope) = &self.scope {
				drop(scope.lock().await?);
			}
			return Ok(0);
		}
		let mut sql = QueryBuilder::<MySql>::new(format!("UPDATE `{}` SET ", self.model.table()));
		for (index, (column, value)) in writes.into_iter().enumerate() {
			if index > 0 {
				sql.push(", ");
			}
			sql.push(format!("`{column}` = "));
			bind_model_value(&mut sql, &self.model, &column, value);
		}
		self.append_conditions(&mut sql);
		self.append_order_limit(&mut sql);
		self.execute(sql).await
	}
	/// Keeps projected distance aliases out of bulk write statements.
	fn validate_vector_write(&self) -> Result<(), DbError> {
		if !self.vectors.is_empty() {
			return Err(DbError::Definition("vector distance projections cannot be used for bulk writes".into()));
		}
		Ok(())
	}
	/// Executes a mutation on the explicit connection or the default pool, never a silent fallback.
	async fn execute(&self, mut sql: QueryBuilder<'_, MySql>) -> Result<u64, DbError> {
		Ok(if let Some(scope) = &self.scope {
			scope.execute(sql.build()).await?.rows_affected()
		} else {
			sql.build()
				.execute(self.database.executor())
				.await?
				.rows_affected()
		})
	}
	/// Appends stable ordering and the declared mutation/result bound.
	fn append_order_limit(&self, sql: &mut QueryBuilder<'_, MySql>) {
		if !self.order.is_empty() {
			sql.push(" ORDER BY ");
			for (index, (column, descending)) in self.order.iter().enumerate() {
				if index > 0 {
					sql.push(", ");
				}
				sql.push(format!(
					"`{column}` {}",
					if *descending { "DESC" } else { "ASC" }
				));
			}
		}
		if let Some(limit) = self.limit {
			sql.push(" LIMIT ").push_bind(limit);
		}
	}
	/// Appends bound predicates and the model-owned lifecycle scope.
	fn append_conditions(&self, sql: &mut QueryBuilder<'_, MySql>) {
		let mut any = false;
		for predicate in &self.filters {
			sql.push(if any { " AND " } else { " WHERE " });
			any = true;
			match predicate {
				Predicate::Compare(column, comparison, value) => {
					if *value == DbValue::Null
						&& matches!(comparison, Comparison::Equal | Comparison::NotEqual)
					{
						sql.push(format!(
							"`{column}` IS {}NULL",
							if matches!(comparison, Comparison::NotEqual) {
								"NOT "
							} else {
								""
							}
						));
					} else {
						sql.push(format!(
							"`{column}` {} ",
							match comparison {
								Comparison::Equal => "=",
								Comparison::NotEqual => "<>",
								Comparison::Greater => ">",
								Comparison::GreaterEqual => ">=",
								Comparison::Less => "<",
								Comparison::LessEqual => "<=",
								Comparison::Like => "LIKE",
								Comparison::NotLike => "NOT LIKE",
							}
						));
						bind_model_value(sql, &self.model, column, value.clone());
					}
				}
				Predicate::In(column, values) => {
					if values.is_empty() {
						sql.push("0=1");
					} else {
						sql.push(format!("`{column}` IN ("));
						for (index, value) in values.iter().enumerate() {
							if index > 0 {
								sql.push(", ");
							}
							bind_model_value(sql, &self.model, column, value.clone());
						}
						sql.push(")");
					}
				}
				Predicate::Between(column, lower, upper) => {
					sql.push(format!("`{column}` BETWEEN "));
					bind_model_value(sql, &self.model, column, lower.clone());
					sql.push(" AND ");
					bind_model_value(sql, &self.model, column, upper.clone());
				}
			}
		}
		for projection in &self.vectors {
			if let Some(cutoff) = projection.max_distance {
				sql.push(if any { " AND " } else { " WHERE " });
				projection.append(sql);
				sql.push(" <= ").push_bind(cutoff);
				any = true;
			}
		}
		if let Some(marker) = self.model.soft_delete_field() {
			if !matches!(self.deleted, DeletedScope::With) {
				sql.push(if any { " AND " } else { " WHERE " });
				sql.push(format!(
					"`{}` IS {}NULL",
					marker.column,
					if matches!(self.deleted, DeletedScope::Only) {
						"NOT "
					} else {
						""
					}
				));
			}
		}
	}
	/// Batch-loads each relation with shared identity while retaining transaction and projection rules.
	fn load_relations<'a>(&'a self, records: &'a mut [ActiveRecord]) -> RelationFuture<'a> {
		Box::pin(async move {
			if records.is_empty() {
				return Ok(());
			}
			for name in &self.relations {
				let field = self.model.field(name)?;
				let probe = field
					.definition()
					.bind(field.context(self.model.table()), BindMode::Hydrate);
				let target = probe
					.as_any()
					.downcast_ref::<LinkState>()
					.ok_or_else(|| DbError::Definition("included field is not a link".into()))?
					.target_model()?;
				let mut keys = Vec::new();
				let mut seen = HashSet::new();
				for record in records.iter() {
					if let Some(value) = record.get(name)?.filter(|value| !value.is_empty()) {
						let identity = serde_json::to_string(&value.to_json()).expect("JSON value");
						if seen.insert(identity) {
							keys.push(value.clone());
						}
					}
				}
				let mut loaded = BTreeMap::new();
				for chunk in keys.chunks(1000) {
					let mut query = target
						.query(&self.database)
						.where_in(target.primary_key(), chunk.to_vec())?;
					if let Some(scope) = &self.scope {
						query = query.in_transaction(scope.clone());
					}
					for record in query.all().await? {
						let key = serde_json::to_string(
							&record
								.get(target.primary_key())?
								.ok_or(DbError::NotFound)?
								.to_json(),
						)
						.expect("JSON identity");
						loaded.insert(key, Arc::new(record));
					}
				}
				for record in records.iter_mut() {
					let key = record.get(name)?.map(|value| {
						serde_json::to_string(&value.to_json()).expect("JSON identity")
					});
					let related = key.as_ref().and_then(|key| loaded.get(key)).cloned();
					record
						.bound_field_mut(name)?
						.as_any_mut()
						.downcast_mut::<LinkState>()
						.ok_or_else(|| DbError::Definition("included field is not a link".into()))?
						.set_included_record(related)?;
				}
			}
			Ok(())
		})
	}
}
