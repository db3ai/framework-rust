//! Real MariaDB contracts for extensible fields and record-owned lifecycle state.

#[path = "../../testing/mod.rs"]
mod support;

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use db3_app::db::fields::{
	BindMode, BoundField, ColumnSchema, DbRow, DbValue, DbWriteData, FieldContext, FieldDefinition,
	FieldError, FieldFuture, FieldOptions, FieldSchema, IntegerField, JsonField, StorageType,
	StringField, UlidField, WriteMode,
};
use db3_app::db::{DbError, Field, Model, Value};
use serde_json::json;
use support::with_database;

/// Example application extension that stores one code in two physical columns.
struct CompoundCodeField;

impl CompoundCodeField {
	/// Normalizes text or an input object without exposing rejected values in errors.
	fn parse(input: Value, context: &FieldContext) -> Result<Value, DbError> {
		let text = match input {
			Value::Text(text) => text,
			Value::Json(object) => object
				.get("code")
				.and_then(serde_json::Value::as_str)
				.map(str::to_owned)
				.ok_or_else(|| {
					DbError::Fields(vec![context.error("code", "code text is required")])
				})?,
			Value::Null => return Ok(Value::Null),
			_ => {
				return Err(DbError::Fields(vec![
					context.error("code", "code text is required")
				]))
			}
		};
		Ok(Value::Text(text.trim().to_uppercase()))
	}
}

impl FieldDefinition for CompoundCodeField {
	/// Allocates custom mutable state separately for every record binding.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		Box::new(CompoundCodeState {
			context,
			value: None,
			committed: None,
			assigned: false,
			loaded: mode == BindMode::Create,
		})
	}

	/// Contributes the normalized code and its independently decoded length column.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		let mut schema = FieldSchema::column(context, "VARCHAR(64)", StorageType::Text);
		let mut length = ColumnSchema::new(context, "BIGINT", StorageType::Integer);
		length.name = format!("{}_length", context.column);
		schema.columns.push(length);
		Ok(schema)
	}

	/// Applies assignment normalization before encoding the predicate for storage.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		match Self::parse(input, context)? {
			Value::Text(code) => Ok(DbValue::Text(code.to_lowercase())),
			Value::Null => Ok(DbValue::Null),
			_ => unreachable!("code parsing produces only text or null"),
		}
	}
}

/// Custom state deliberately independent from the framework's scalar-state helper.
struct CompoundCodeState {
	context: FieldContext,
	value: Option<Value>,
	committed: Option<Value>,
	assigned: bool,
	loaded: bool,
}

impl BoundField for CompoundCodeState {
	/// Exposes the uppercase application value without exposing its storage encoding.
	fn value(&self) -> Option<&Value> {
		self.value.as_ref()
	}

	/// Accepts application input and records assignment independently from equality.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		self.value = Some(CompoundCodeField::parse(value, &self.context)?);
		self.assigned = true;
		self.loaded = true;
		Ok(())
	}

	/// Distinguishes a projected-out field from an explicitly empty field.
	fn loaded(&self) -> bool {
		self.loaded
	}

	/// Preserves pending assignment until the record confirms database success.
	fn dirty(&self) -> bool {
		self.assigned || self.value != self.committed
	}

	/// Reconstructs application text from both columns and rejects inconsistent storage.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		Box::pin(async move {
			let Some(stored) = row.get(&self.context.column) else {
				return Ok(());
			};
			let length_column = format!("{}_length", self.context.column);
			self.value = match (stored, row.get(&length_column)) {
				(DbValue::Text(code), Some(DbValue::Integer(length)))
					if code.chars().count() as i64 == *length =>
				{
					Some(Value::Text(code.to_uppercase()))
				}
				(DbValue::Null, Some(DbValue::Null)) => Some(Value::Null),
				_ => {
					return Err(DbError::Fields(vec![self
						.context
						.error("storage", "stored code columns are inconsistent")]));
				}
			};
			self.loaded = true;
			self.mark_clean();
			Ok(())
		})
	}

	/// Validates required application text while leaving unloaded updates untouched.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		Box::pin(async move {
			if mode == WriteMode::Update && !self.loaded {
				return Ok(vec![]);
			}
			if self.context.options.required && self.value.as_ref().is_none_or(Value::is_empty) {
				return Ok(vec![self.context.error("required", "code is required")]);
			}
			Ok(vec![])
		})
	}

	/// Asynchronously prepares both columns without committing the pending assignment.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			if !self.loaded || (mode == WriteMode::Update && !self.dirty()) {
				return Ok(BTreeMap::new());
			}
			tokio::task::yield_now().await;
			let (code, length) = match &self.value {
				Some(Value::Text(code)) => (
					DbValue::Text(code.to_lowercase()),
					DbValue::Integer(code.chars().count() as i64),
				),
				Some(Value::Null) => (DbValue::Null, DbValue::Null),
				None => return Ok(BTreeMap::new()),
				_ => unreachable!("bound code state contains only text or null"),
			};
			Ok(BTreeMap::from([
				(self.context.column.clone(), code),
				(format!("{}_length", self.context.column), length),
			]))
		})
	}

	/// Establishes the committed baseline only after successful hydration or persistence.
	fn mark_clean(&mut self) {
		self.committed = self.value.clone();
		self.assigned = false;
	}

	/// Exposes a display object distinct from both application text and SQL storage.
	fn display(&self) -> Option<serde_json::Value> {
		if self.context.options.hidden {
			return None;
		}
		match &self.value {
			Some(Value::Text(code)) => {
				Some(json!({ "code": code, "length": code.chars().count() }))
			}
			Some(Value::Null) => Some(serde_json::Value::Null),
			None => None,
			_ => unreachable!("bound code state contains only text or null"),
		}
	}

	/// Makes the extension's concrete read-only API available through the public seam.
	fn as_any(&self) -> &dyn Any {
		self
	}

	/// Makes the extension's concrete mutable API available through the public seam.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}

/// Builds the same extension-backed model used for successful writes and failed retries.
fn code_model() -> Arc<Model> {
	Model::new(
		"custom_codes",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("code", CompoundCodeField)
				.column("normalized_code")
				.required(),
		],
	)
	.unwrap()
}

/// A third-party field controls input, query, compound storage, hydration and display.
#[tokio::test]
async fn custom_compound_field_round_trips_without_framework_type_changes() {
	with_database("field_custom", |database| async move {
		sqlx::query("CREATE TABLE custom_codes (id CHAR(26) PRIMARY KEY, normalized_code VARCHAR(64) NOT NULL UNIQUE, normalized_code_length BIGINT NOT NULL)")
			.execute(database.pool()).await.unwrap();
		let model = code_model();
		let mut record = model.create(&database);
		record.set("code", Value::Json(json!({ "code": " brief-1 " }))).unwrap();
		assert_eq!(record.get("code").unwrap(), Some(&Value::Text("BRIEF-1".into())));
		assert_eq!(record.to_json()["code"], json!({ "code": "BRIEF-1", "length": 7 }));
		record.save().await.unwrap();
		assert!(!record.dirty());
		let stored: (String, i64) = sqlx::query_as("SELECT normalized_code, normalized_code_length FROM custom_codes")
			.fetch_one(database.pool()).await.unwrap();
		assert_eq!(stored, ("brief-1".into(), 7));
		let fetched = model.query(&database)
			.where_eq("code", Value::Text(" BrIeF-1 ".into())).unwrap()
			.first().await.unwrap().unwrap();
		assert_eq!(fetched.get("code").unwrap(), Some(&Value::Text("BRIEF-1".into())));
		assert_eq!(fetched.to_json()["code"], json!({ "code": "BRIEF-1", "length": 7 }));
		assert!(!fetched.dirty());
	}).await;
}

/// Multiple logical fields may not silently overwrite a compound field's owned column.
#[test]
fn rejects_overlapping_compound_column_ownership() {
	let model = Model::new(
		"custom_codes",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("code", CompoundCodeField).column("normalized_code"),
			Field::new("count", IntegerField::default()).column("normalized_code_length"),
		],
	);
	assert!(matches!(model, Err(DbError::Definition(_))));
}

/// Generated identifiers and defaults belong to independent records before any save.
#[tokio::test]
async fn creates_independent_clean_ids_and_defaults_before_persistence() {
	with_database("field_defaults", |database| async move {
		sqlx::query("CREATE TABLE field_defaults (id CHAR(26) PRIMARY KEY, event_id CHAR(26) NOT NULL, settings JSON NOT NULL, generation_number BIGINT NOT NULL)")
			.execute(database.pool()).await.unwrap();
		let sequence = Arc::new(AtomicI64::new(0));
		let factory_sequence = Arc::clone(&sequence);
		let model = Model::new(
			"field_defaults",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("eventId", UlidField::default()).column("event_id"),
				Field::new("settings", JsonField::default()).default(Value::Json(json!({ "tags": [] }))),
				Field::new("sequence", IntegerField::default()).column("generation_number").default_factory(move || {
					Value::Integer(factory_sequence.fetch_add(1, Ordering::SeqCst) + 1)
				}),
			],
		).unwrap();
		let mut first = model.create(&database);
		let second = model.create(&database);
		assert!(!first.dirty());
		assert!(!second.dirty());
		assert!(matches!(first.get("id").unwrap(), Some(Value::Text(value)) if value.parse::<ulid::Ulid>().is_ok()));
		assert!(matches!(first.get("eventId").unwrap(), Some(Value::Text(value)) if value.parse::<ulid::Ulid>().is_ok()));
		assert_ne!(first.get("id").unwrap(), second.get("id").unwrap());
		assert_ne!(first.get("eventId").unwrap(), second.get("eventId").unwrap());
		assert_ne!(first.get("id").unwrap(), first.get("eventId").unwrap());
		assert_eq!(first.get("sequence").unwrap(), Some(&Value::Integer(1)));
		assert_eq!(second.get("sequence").unwrap(), Some(&Value::Integer(2)));
		first.set("settings", Value::Json(json!({ "tags": ["changed"] }))).unwrap();
		assert_eq!(second.get("settings").unwrap(), Some(&Value::Json(json!({ "tags": [] }))));
		assert!(!second.dirty());
		first.save().await.unwrap();
		for name in ["id", "eventId"] {
			let Some(Value::Text(identifier)) = first.get(name).unwrap() else {
				panic!("generated identifiers must remain text after persistence");
			};
			let input = Value::Text(format!(" {} ", identifier.to_lowercase()));
			assert_eq!(model.query(&database).where_eq(name, input).unwrap().count().await.unwrap(), 1);
		}
	}).await;
}

/// Request assignment, hidden output, and explicit loading remain independent policies.
#[tokio::test]
async fn keeps_guarded_and_hidden_values_out_of_request_and_public_output() {
	with_database("field_policy", |database| async move {
		sqlx::query("CREATE TABLE field_policies (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL, owner VARCHAR(64) NOT NULL, secret VARCHAR(64) NULL, summary VARCHAR(64) NULL)")
			.execute(database.pool()).await.unwrap();
		let model = Model::new(
			"field_policies",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("title", StringField::new(64)).required(),
				Field::new("owner", StringField::new(64)).required().fillable(false).hidden(),
				Field::new("privateNote", StringField::new(64)).column("secret").hidden().selected_by_default(false),
				Field::new("summary", StringField::new(64)),
			],
		).unwrap();
		let mut record = model.create(&database);
		let original_id = record.get("id").unwrap().cloned().unwrap();
		record.set("owner", Value::Text("trusted-owner".into())).unwrap();
		record.set("privateNote", Value::Text("backend-only".into())).unwrap();
		record.set("summary", Value::Null).unwrap();
		record.fill(BTreeMap::from([
			("id".into(), Value::Text(ulid::Ulid::new().to_string())),
			("title".into(), Value::Text(" Request title ".into())),
			("owner".into(), Value::Text("untrusted-owner".into())),
		])).unwrap();
		assert_eq!(record.get("id").unwrap(), Some(&original_id));
		assert_eq!(record.get("owner").unwrap(), Some(&Value::Text("trusted-owner".into())));
		assert_eq!(record.get("title").unwrap(), Some(&Value::Text("Request title".into())));
		assert!(record.to_json().get("owner").is_none());
		assert!(record.to_json().get("privateNote").is_none());
		assert_eq!(record.to_json().get("summary"), Some(&serde_json::Value::Null));
		record.save().await.unwrap();
		let fetched = model.query(&database).first().await.unwrap().unwrap();
		assert_eq!(fetched.get("privateNote").unwrap(), None);
		assert_eq!(fetched.get("owner").unwrap(), Some(&Value::Text("trusted-owner".into())));
		let explicitly_loaded = model.query(&database).includes("privateNote").unwrap()
			.first().await.unwrap().unwrap();
		assert_eq!(explicitly_loaded.get("privateNote").unwrap(), Some(&Value::Text("backend-only".into())));
		assert!(explicitly_loaded.to_json().get("privateNote").is_none());
	}).await;
}

/// A projected record can update one field without validating or overwriting unloaded data.
#[tokio::test]
async fn projection_retains_primary_key_and_preserves_unloaded_required_fields() {
	with_database("field_projection", |database| async move {
		sqlx::query("CREATE TABLE projected_records (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL, preserved VARCHAR(64) NOT NULL)")
			.execute(database.pool()).await.unwrap();
		let model = Model::new(
			"projected_records",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("title", StringField::new(64)).required(),
				Field::new("preserved", StringField::new(64)).required(),
			],
		).unwrap();
		let mut record = model.create(&database);
		record.set("title", Value::Text("original".into())).unwrap();
		record.set("preserved", Value::Text("must survive".into())).unwrap();
		record.save().await.unwrap();
		let identifier = record.get("id").unwrap().cloned().unwrap();
		let mut projected = model.query(&database).select(&["title"]).unwrap()
			.first().await.unwrap().unwrap();
		assert_eq!(projected.get("id").unwrap(), Some(&identifier));
		assert_eq!(projected.get("preserved").unwrap(), None);
		assert!(projected.to_json().get("preserved").is_none());
		projected.set("title", Value::Text("updated".into())).unwrap();
		projected.save().await.unwrap();
		let stored: (String, String) = sqlx::query_as("SELECT title, preserved FROM projected_records")
			.fetch_one(database.pool()).await.unwrap();
		assert_eq!(stored, ("updated".into(), "must survive".into()));
	}).await;
}

/// SQL rejection leaves custom field state dirty so a corrected write can be retried.
#[tokio::test]
async fn failed_sql_preserves_pending_custom_field_state_for_retry() {
	with_database("field_retry", |database| async move {
		sqlx::query("CREATE TABLE custom_codes (id CHAR(26) PRIMARY KEY, normalized_code VARCHAR(64) NOT NULL UNIQUE, normalized_code_length BIGINT NOT NULL)")
			.execute(database.pool()).await.unwrap();
		let model = code_model();
		let mut first = model.create(&database);
		first.set("code", Value::Text("first".into())).unwrap();
		first.save().await.unwrap();
		let mut second = model.create(&database);
		second.set("code", Value::Text("second".into())).unwrap();
		second.save().await.unwrap();
		second.set("code", Value::Text("first".into())).unwrap();
		assert!(matches!(second.save().await, Err(DbError::Sql(_))));
		assert!(second.dirty());
		assert!(second.bound_field("code").unwrap().dirty());
		assert_eq!(second.get("code").unwrap(), Some(&Value::Text("FIRST".into())));
		let unchanged = model.query(&database).where_eq("code", Value::Text("second".into())).unwrap()
			.first().await.unwrap().unwrap();
		assert_eq!(unchanged.get("code").unwrap(), Some(&Value::Text("SECOND".into())));
		second.set("code", Value::Text("retry-third".into())).unwrap();
		second.save().await.unwrap();
		assert!(!second.dirty());
		assert_eq!(second.to_json()["code"], json!({ "code": "RETRY-THIRD", "length": 11 }));
		let stored: (String, i64) = sqlx::query_as("SELECT normalized_code, normalized_code_length FROM custom_codes WHERE normalized_code = 'retry-third'")
			.fetch_one(database.pool()).await.unwrap();
		assert_eq!(stored, ("retry-third".into(), 11));
	}).await;
}

/// Validation aggregates field errors before an invalid row can reach SQL.
#[tokio::test]
async fn invalid_fields_report_structured_errors_without_inserting_rows() {
	with_database("field_errors", |database| async move {
		sqlx::query("CREATE TABLE field_errors (id CHAR(26) PRIMARY KEY, title VARCHAR(3) NOT NULL, count BIGINT NOT NULL)")
			.execute(database.pool()).await.unwrap();
		let model = Model::new(
			"field_errors",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("title", StringField::new(3)).required(),
				Field::new("count", IntegerField::default()).required(),
			],
		).unwrap();
		let mut record = model.create(&database);
		record.set("title", Value::Text("too long".into())).unwrap();
		record.set("count", Value::Null).unwrap();
		let error = record.validate().await.unwrap_err();
		let DbError::Fields(errors) = error else {
			panic!("field validation must return structured errors");
		};
		assert!(errors.iter().any(|error| error.field == "title"));
		assert!(errors.iter().any(|error| error.field == "count" && error.code == "required"));
		assert!(matches!(record.save().await, Err(DbError::Fields(_))));
		assert_eq!(model.query(&database).count().await.unwrap(), 0);
	}).await;
}

/// Mutable extension access cannot change persisted identity or redirect later writes.
#[tokio::test]
async fn rejects_primary_key_changes_through_bound_field_extension_access() {
	with_database("field_identity", |database| async move {
		sqlx::query(
			"CREATE TABLE field_identity (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL)",
		)
		.execute(database.pool())
		.await
		.unwrap();
		let model = Model::new(
			"field_identity",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("title", StringField::new(64)).required(),
			],
		)
		.unwrap();
		let mut record = model.create(&database);
		record.set("title", Value::Text("Original".into())).unwrap();
		record.save().await.unwrap();
		let original = record.get("id").unwrap().cloned().unwrap();
		let replacement = Value::Text(ulid::Ulid::new().to_string());
		record
			.bound_field_mut("id")
			.unwrap()
			.set(replacement.clone())
			.unwrap();
		record
			.set("title", Value::Text("Must not be written".into()))
			.unwrap();
		assert!(record.save().await.is_err());
		assert_eq!(
			model
				.query(&database)
				.where_eq("id", replacement)
				.unwrap()
				.count()
				.await
				.unwrap(),
			0
		);
		let unchanged = model
			.query(&database)
			.where_eq("id", original.clone())
			.unwrap()
			.first()
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			unchanged.get("title").unwrap(),
			Some(&Value::Text("Original".into()))
		);
		record.bound_field_mut("id").unwrap().set(original).unwrap();
		record
			.set("title", Value::Text("Recovered".into()))
			.unwrap();
		record.save().await.unwrap();
		assert!(!record.dirty());
	})
	.await;
}

/// A custom identifier that changes its exposed value during update preparation.
struct LatePrimaryMutation;

impl FieldDefinition for LatePrimaryMutation {
	/// Preserves the standard generated ULID definition for initial inserts.
	fn default_options(&self) -> FieldOptions {
		FieldDefinition::default_options(&UlidField::default())
	}

	/// Wraps real ULID state so the regression changes only update preparation.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		Box::new(LatePrimaryMutationState {
			inner: FieldDefinition::bind(&UlidField::default(), context, mode),
		})
	}

	/// Retains ordinary single-column identifier storage.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		FieldDefinition::schema(&UlidField::default(), context)
	}

	/// Uses the real ULID predicate codec to compare canonical identities.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		FieldDefinition::query_value(&UlidField::default(), context, input)
	}
}

/// Delegates normal lifecycle behavior while provoking a late identity change.
struct LatePrimaryMutationState {
	inner: Box<dyn BoundField>,
}

impl BoundField for LatePrimaryMutationState {
	/// Exposes the current identifier owned by the wrapped field.
	fn value(&self) -> Option<&Value> {
		self.inner.value()
	}
	/// Delegates explicit identifier parsing.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		self.inner.set(value)
	}
	/// Delegates unloaded-column tracking.
	fn loaded(&self) -> bool {
		self.inner.loaded()
	}
	/// Delegates pending-state tracking.
	fn dirty(&self) -> bool {
		self.inner.dirty()
	}
	/// Hydrates through the standard identifier implementation.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		self.inner.hydrate(row)
	}
	/// Passes ordinary validation before the intentional late mutation occurs.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		self.inner.validate(mode)
	}
	/// Changes current identity but omits its write, exercising the post-preparation guard.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			if mode == WriteMode::Update {
				self.inner.set(Value::Text(ulid::Ulid::new().to_string()))?;
				Ok(BTreeMap::new())
			} else {
				self.inner.prepare_write(mode).await
			}
		})
	}
	/// Commits the wrapped field only when the record permits persistence.
	fn mark_clean(&mut self) {
		self.inner.mark_clean();
	}
	/// Uses the wrapped identifier's normal display policy.
	fn display(&self) -> Option<serde_json::Value> {
		self.inner.display()
	}
	/// Exposes this wrapper through the standard extension seam.
	fn as_any(&self) -> &dyn Any {
		self
	}
	/// Exposes mutable wrapper access through the standard extension seam.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}

/// A field cannot change exposed identity during preparation while omitting its SQL column.
#[tokio::test]
async fn rejects_identity_mutation_during_preparation_before_other_fields_update() {
	with_database("field_late_key", |database| async move {
		sqlx::query(
			"CREATE TABLE late_identity (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL)",
		)
		.execute(database.pool())
		.await
		.unwrap();
		let model = Model::new(
			"late_identity",
			"id",
			vec![
				Field::new("id", LatePrimaryMutation),
				Field::new("title", StringField::new(64)).required(),
			],
		)
		.unwrap();
		let mut record = model.create(&database);
		record.set("title", Value::Text("Original".into())).unwrap();
		record.save().await.unwrap();
		let original = record.get("id").unwrap().cloned().unwrap();
		record
			.set("title", Value::Text("Must not be written".into()))
			.unwrap();
		assert!(matches!(record.save().await, Err(DbError::Validation(_))));
		assert_ne!(record.get("id").unwrap(), Some(&original));
		assert!(record.dirty());
		let stored = model
			.query(&database)
			.where_eq("id", original)
			.unwrap()
			.first()
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			stored.get("title").unwrap(),
			Some(&Value::Text("Original".into()))
		);
		assert_eq!(model.query(&database).count().await.unwrap(), 1);
	})
	.await;
}
