//! Extensible field definitions, per-record state, and database transport values.

use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value as JsonValue;

use crate::db::{DbError, Dialect, field_settings::FieldSetting};

/// Application value; field implementations own conversion into SQL and public JSON.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
	/// An explicitly empty value.
	Null,
	/// UTF-8 text, including normalized identifiers.
	Text(String),
	/// Signed integer without floating point precision loss.
	Integer(i64),
	/// Unsigned integer without floating point precision loss.
	Unsigned(u64),
	/// Finite floating point input.
	Float(f64),
	/// Boolean application value.
	Boolean(bool),
	/// Exact decimal encoded in canonical base-ten text.
	Decimal(String),
	/// UTC timestamp encoded as ISO 8601 text.
	Timestamp(String),
	/// Structured JSON, including scalar JSON values.
	Json(JsonValue),
	/// Opaque bytes for codecs that accept binary input.
	Bytes(Vec<u8>),
	/// Native floating point vector.
	Vector(Vec<f32>),
}

impl Value {
	/// Converts a non-secret application value into ordinary JSON.
	pub fn to_json(&self) -> JsonValue {
		match self {
			Self::Null => JsonValue::Null,
			Self::Text(value) | Self::Decimal(value) | Self::Timestamp(value) => {
				value.clone().into()
			}
			Self::Integer(value) => (*value).into(),
			Self::Unsigned(value) => (*value).into(),
			Self::Float(value) => serde_json::Number::from_f64(*value)
				.map(JsonValue::Number)
				.unwrap_or(JsonValue::Null),
			Self::Boolean(value) => (*value).into(),
			Self::Json(value) => value.clone(),
			Self::Bytes(value) => serde_json::json!(value),
			Self::Vector(value) => serde_json::json!(value),
		}
	}

	/// Reports null and empty text for common required-field validation.
	pub fn is_empty(&self) -> bool {
		matches!(self, Self::Null) || matches!(self, Self::Text(text) if text.is_empty())
	}
}

/// Primitive bound SQL value; semantic field types never enter the SQL transport.
#[derive(Clone, Debug, PartialEq)]
pub enum DbValue {
	/// SQL NULL.
	Null,
	/// UTF-8 storage text, including JSON and exact decimals.
	Text(String),
	/// Signed SQL integer.
	Integer(i64),
	/// Unsigned SQL integer.
	Unsigned(u64),
	/// Finite SQL floating point value.
	Float(f64),
	/// Boolean SQL value.
	Boolean(bool),
	/// Binary SQL payload.
	Bytes(Vec<u8>),
	/// Parameterized MariaDB VEC_FromText input; never raw SQL.
	Vector(Vec<f32>),
}

/// Decoded row with absent columns distinct from explicit SQL NULL.
pub type DbRow = BTreeMap<String, DbValue>;
/// Column writes contributed by one field, including compound fields.
pub type DbWriteData = BTreeMap<String, DbValue>;
/// Sendable asynchronous field operation with a sanitized database error.
pub type FieldFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DbError>> + Send + 'a>>;

/// Structured validation failure that deliberately excludes input values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FieldError {
	/// Logical field name.
	pub field: String,
	/// Stable machine-readable validation code.
	pub code: String,
	/// Safe explanation without secret input or storage values.
	pub message: String,
}

impl FieldError {
	/// Creates a field-scoped validation failure without retaining its input.
	pub fn new(
		field: impl Into<String>,
		code: impl Into<String>,
		message: impl Into<String>,
	) -> Self {
		Self {
			field: field.into(),
			code: code.into(),
			message: message.into(),
		}
	}
}

/// Which component supplies a field's initial value.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Generation {
	/// The caller supplies the value.
	#[default]
	None,
	/// The field implementation generates a value during record creation.
	Application,
	/// The database supplies an omitted insert value.
	Database,
}

/// Literal or per-record factory default; factories never share mutable record state.
#[derive(Clone)]
pub enum FieldDefault {
	/// Clone this value into each newly created record.
	Value(Value),
	/// Evaluate this factory separately for each newly created record.
	Factory(Arc<dyn Fn() -> Value + Send + Sync>),
}

impl FieldDefault {
	/// Evaluates or clones this default for a single record.
	pub fn evaluate(&self) -> Value {
		match self {
			Self::Value(value) => value.clone(),
			Self::Factory(factory) => factory(),
		}
	}
}

/// Common model metadata, independent from each implementation's private options.
#[derive(Clone)]
pub struct FieldOptions {
	/// Reject empty values when a loaded field is validated.
	pub required: bool,
	/// Omit this field from public record JSON.
	pub hidden: bool,
	/// Include this field in ordinary queries unless explicitly projected out.
	pub selected_by_default: bool,
	/// Accept this field through bulk request assignment.
	pub fillable: bool,
	/// Declare primary-key metadata.
	pub primary: bool,
	/// Declare unique-column metadata.
	pub unique: bool,
	/// Declare an ordinary index.
	pub index: bool,
	/// Value-generation policy.
	pub generated: Generation,
	/// Optional literal or per-record default.
	pub default: Option<FieldDefault>,
}

impl Default for FieldOptions {
	/// Provides public, selected, fillable, optional field defaults.
	fn default() -> Self {
		Self {
			required: false,
			hidden: false,
			selected_by_default: true,
			fillable: true,
			primary: false,
			unique: false,
			index: false,
			generated: Generation::None,
			default: None,
		}
	}
}

/// Immutable model binding supplied to each record's private field state.
#[derive(Clone)]
pub struct FieldContext {
	/// Logical application field name.
	pub name: String,
	/// Physical default column name.
	pub column: String,
	/// Owning model table, also part of encryption authenticated context.
	pub table: String,
	/// Resolved common options for this model field.
	pub options: FieldOptions,
}

impl FieldContext {
	/// Creates a sanitized field-specific validation error.
	pub fn error(&self, code: &str, message: &str) -> FieldError {
		FieldError::new(&self.name, code, message)
	}
}

/// Whether state is newly created or will be hydrated from existing storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BindMode {
	Create,
	Hydrate,
}
/// Persistence phase used by validation, automatic timestamps, and generated values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteMode {
	Insert,
	Update,
}

/// SQL wire decoding strategy, separate from semantic field behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageType {
	Text,
	Integer,
	Unsigned,
	Float,
	Boolean,
	Bytes,
}

/// Declarative column metadata; collecting metadata never executes a migration.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnSchema {
	pub name: String,
	pub sql_type: String,
	pub storage: StorageType,
	pub nullable: bool,
	pub primary: bool,
	pub unique: bool,
	pub auto_increment: bool,
	pub default: Option<DbValue>,
}

impl ColumnSchema {
	/// Describes one column with the model's resolved nullability and key options.
	pub fn new(context: &FieldContext, sql_type: impl Into<String>, storage: StorageType) -> Self {
		Self {
			name: context.column.clone(),
			sql_type: sql_type.into(),
			storage,
			nullable: !context.options.required && !context.options.primary,
			primary: context.options.primary,
			unique: context.options.unique,
			auto_increment: false,
			default: None,
		}
	}
}

/// An ordinary, unique, or native vector index contribution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexSchema {
	pub columns: Vec<String>,
	pub unique: bool,
	pub vector: bool,
}
/// Foreign-key metadata owned by a relation field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForeignKeySchema {
	pub column: String,
	pub references_table: String,
	pub references_column: String,
	pub on_delete: Option<String>,
	pub on_update: Option<String>,
}
/// Columns, indexes, and foreign keys contributed by one logical field.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FieldSchema {
	pub columns: Vec<ColumnSchema>,
	pub indexes: Vec<IndexSchema>,
	pub foreign_keys: Vec<ForeignKeySchema>,
}

impl FieldSchema {
	/// Creates a single-column schema and its configured ordinary index.
	pub fn column(
		context: &FieldContext,
		sql_type: impl Into<String>,
		storage: StorageType,
	) -> Self {
		Self {
			columns: vec![ColumnSchema::new(context, sql_type, storage)],
			indexes: if context.options.index {
				vec![IndexSchema {
					columns: vec![context.column.clone()],
					unique: false,
					vector: false,
				}]
			} else {
				vec![]
			},
			foreign_keys: vec![],
		}
	}
}

/// Frontend rendering hints; Vue consumers may override these component names.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FieldUi {
	pub form: Option<String>,
	pub search: Option<String>,
	pub props: BTreeMap<String, JsonValue>,
}

/// Immutable, reusable field contract. Implementors may provide arbitrary private state.
pub trait FieldDefinition: Send + Sync {
	/// Identifies the SQL dialect of a native vector field.
	fn vector_dialect(&self) -> Option<Dialect> {
		None
	}
	/// Supplies an explicit SQL name when this field contributes a native vector index.
	fn vector_index_name(&self) -> Option<&str> {
		None
	}

	/// Reports whether the field supplies an automatic timestamp at this write phase.
	fn automatic_timestamp(&self, _mode: WriteMode) -> bool {
		false
	}

	/// Supplies common defaults before model-level builder overrides.
	fn default_options(&self) -> FieldOptions {
		FieldOptions::default()
	}
	/// Keeps private fields hidden even when a model overrides common field options.
	fn always_hidden(&self) -> bool {
		false
	}
	/// Supplies a conventional physical column name, such as author_id for a link.
	fn default_column(&self, name: &str) -> String {
		name.to_owned()
	}
	/// Binds independent state without generating values during hydration.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField>;
	/// Contributes declarative columns, indexes, and foreign keys.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError>;
	/// Normalizes and encodes a predicate or rejects unsupported field queries.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError>;
	/// Encodes a hydrated key for writes that target its original stored identity.
	fn persisted_key(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		self.query_value(context, value)
	}
	/// Publishes safe request rules while record fields retain conversion responsibility.
	fn request_rules(
		&self,
		context: &FieldContext,
	) -> Result<Vec<crate::validation::Rule>, DbError> {
		Ok(request_rules(context, &self.schema(context)?, &self.ui()))
	}
	/// Returns optional form and search metadata for the frontend.
	fn ui(&self) -> FieldUi {
		FieldUi::default()
	}

	/// Describes storage to the database editor. Returning None omits a field such as a secret.
	fn field_settings(&self, _schema: &FieldSchema) -> Option<FieldSetting> {
		Some(FieldSetting::default())
	}
}

/// Record-owned mutable field lifecycle; SQL success is the only clean-state commit.
pub trait BoundField: Send + Sync {
	/// Returns the public application value, or None for an unloaded/undefined field.
	fn value(&self) -> Option<&Value>;
	/// Parses explicit application input into this field's private state.
	fn set(&mut self, value: Value) -> Result<(), DbError>;
	/// Reports whether storage or explicit assignment populated this field.
	fn loaded(&self) -> bool;
	/// Reports explicit assignment or a difference from the committed baseline.
	fn dirty(&self) -> bool;
	/// Hydrates present columns and leaves absent projection values unloaded.
	///
	/// Hydration is conversion-only: it must not acquire the owning database pool.
	/// Insert hydration holds a transaction; relational reads are explicit operations
	/// performed after hydration so a single-connection pool cannot deadlock.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()>;
	/// Validates state and collects safe, structured failures before SQL.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>>;
	/// Prepares owned storage data without committing or clearing pending input.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData>;
	/// Commits prepared state only after a successful database operation.
	fn mark_clean(&mut self);
	/// Produces safe JSON; None omits a field and Some(Null) preserves explicit null.
	fn display(&self) -> Option<JsonValue>;
	/// Exposes typed field extensions such as password verification.
	fn as_any(&self) -> &dyn Any;
	/// Exposes mutable typed field extensions such as explicit relation inclusion.
	fn as_any_mut(&mut self) -> &mut dyn Any;
}

/// Scalar codec reused by ordinary fields; special fields implement BoundField directly.
pub trait ScalarCodec: Send + Sync + 'static {
	/// Identifies the SQL dialect of a native vector codec.
	fn vector_dialect(&self) -> Option<Dialect> {
		None
	}
	/// Supplies an explicit name for a native vector index contributed by this codec.
	fn vector_index_name(&self) -> Option<&str> {
		None
	}

	/// Reports automatic timestamp capability without coupling SQL behavior to UI metadata.
	fn automatic_timestamp(&self, _mode: WriteMode) -> bool {
		false
	}

	/// Supplies common field defaults.
	fn default_options(&self) -> FieldOptions {
		FieldOptions::default()
	}
	/// Parses caller input without touching another record's state.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError>;
	/// Interprets a configured default, which a codec can distinguish from caller input.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		self.parse(value, context)
	}
	/// Converts a stored primitive to its application representation.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError>;
	/// Converts an application representation to a bound storage primitive.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError>;
	/// Projects a public scalar without changing its exact typed or stored representation.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		if matches!(value, Value::Null) {
			if let Some(fallback) = self.default_for_null(context) {
				return self.parse_default(fallback, context).unwrap_or(Value::Null).to_json();
			}
		}
		value.to_json()
	}
	/// Validates field-specific constraints; common required validation is separate.
	fn validate_value(&self, _value: &Value, _context: &FieldContext) -> Vec<FieldError> {
		vec![]
	}
	/// Generates or clones the initial value for a newly created record only.
	fn initial_value(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Supplies an optional default for existing SQL NULL and public null display.
	fn default_for_null(&self, _context: &FieldContext) -> Option<Value> {
		None
	}
	/// Applies automatic values before validation and dirty-column selection.
	fn before_write(
		&self,
		_value: &mut Option<Value>,
		_context: &FieldContext,
		_mode: WriteMode,
	) -> Result<(), DbError> {
		Ok(())
	}
	/// Contributes the field's storage schema.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError>;
	/// Normalizes predicates using the same parser and encoder as assignment.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		let value = self.parse(input, context)?;
		let errors = self.validate_value(&value, context);
		if !errors.is_empty() {
			return Err(DbError::Fields(errors));
		}
		self.encode(&value, context)
	}
	/// Encodes an already hydrated primary value for record-owned SQL predicates.
	fn persisted_key(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		self.query_value(context, value)
	}
	/// Derives request rules while letting a concrete codec publish format-specific constraints.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<crate::validation::Rule>, DbError> {
		Ok(request_rules(context, &self.schema(context)?, &self.ui()))
	}
	/// Returns optional frontend form and search metadata.
	fn ui(&self) -> FieldUi {
		FieldUi::default()
	}

	/// Describes the scalar column to the database editor.
	fn field_settings(&self) -> Option<FieldSetting> {
		Some(FieldSetting::default())
	}
}

impl<T: ScalarCodec + Clone> FieldDefinition for T {
	/// Forwards the vector codec's dialect without consulting the process environment.
	fn vector_dialect(&self) -> Option<Dialect> {
		ScalarCodec::vector_dialect(self)
	}
	/// Carries a concrete vector index name into model schema planning.
	fn vector_index_name(&self) -> Option<&str> {
		ScalarCodec::vector_index_name(self)
	}

	/// Exposes the concrete codec's automatic timestamp contract.
	fn automatic_timestamp(&self, mode: WriteMode) -> bool {
		ScalarCodec::automatic_timestamp(self, mode)
	}

	/// Resolves concrete scalar field defaults.
	fn default_options(&self) -> FieldOptions {
		ScalarCodec::default_options(self)
	}
	/// Allocates independent mutable state around a cloned immutable scalar codec.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		Box::new(ScalarState::bind(Arc::new(self.clone()), context, mode))
	}
	/// Delegates schema contribution to the concrete scalar codec.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		ScalarCodec::schema(self, context)
	}
	/// Delegates predicate conversion to the concrete scalar codec.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		ScalarCodec::query_value(self, context, input)
	}
	/// Delegates stored key conversion to the scalar codec.
	fn persisted_key(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		ScalarCodec::persisted_key(self, context, value)
	}
	/// Delegates request validation metadata to the concrete scalar codec.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<crate::validation::Rule>, DbError> {
		ScalarCodec::request_rules(self, context)
	}
	/// Delegates frontend metadata to the concrete scalar codec.
	fn ui(&self) -> FieldUi {
		ScalarCodec::ui(self)
	}

	/// Delegates the database editor's field metadata to the concrete scalar codec.
	fn field_settings(&self, _schema: &FieldSchema) -> Option<FieldSetting> {
		ScalarCodec::field_settings(self)
	}
}

/// Standard per-record scalar state with unloaded-column tracking and retry-safe writes.
pub struct ScalarState {
	codec: Arc<dyn ScalarCodec>,
	context: FieldContext,
	value: Option<Value>,
	original: Option<Value>,
	prepared_timestamp: Option<Value>,
	assigned: bool,
	loaded: bool,
	initial_error: bool,
}

impl ScalarState {
	/// Creates a new scalar binding and normalizes its independent default value.
	pub fn bind(codec: Arc<dyn ScalarCodec>, context: FieldContext, mode: BindMode) -> Self {
		let input = if mode == BindMode::Create {
			codec.initial_value(&context)
		} else {
			None
		};
		let parsed = input.map(|value| codec.parse_default(value, &context)).transpose();
		let initial_error = parsed.is_err();
		let value = parsed.unwrap_or(None);
		Self {
			codec,
			context,
			original: value.clone(),
			value,
			prepared_timestamp: None,
			assigned: false,
			loaded: mode == BindMode::Create,
			initial_error,
		}
	}
}

impl BoundField for ScalarState {
	/// Returns normalized application data without implicitly loading storage.
	fn value(&self) -> Option<&Value> {
		self.value.as_ref()
	}
	/// Parses assignment, preserving old state if parsing itself fails.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		self.value = Some(self.codec.parse(value, &self.context)?);
		self.prepared_timestamp = None;
		self.assigned = true;
		self.loaded = true;
		self.initial_error = false;
		Ok(())
	}
	/// Reports whether this scalar is loaded or belongs to a new record.
	fn loaded(&self) -> bool {
		self.loaded
	}
	/// Includes explicit equal-value assignment in dirty state.
	fn dirty(&self) -> bool {
		self.assigned || self.value != self.original
	}
	/// Hydrates a present column and establishes its committed baseline.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		Box::pin(async move {
			self.prepared_timestamp = None;
			if let Some(value) = row.get(&self.context.column) {
				let fallback = match value {
					DbValue::Null => self.codec.default_for_null(&self.context),
					_ => None,
				};
				self.value = Some(match fallback {
					Some(fallback) => self.codec.parse_default(fallback, &self.context)?,
					None => self.codec.decode(value, &self.context)?,
				});
				self.loaded = true;
				self.initial_error = false;
				self.mark_clean();
			}
			Ok(())
		})
	}
	/// Validates loaded values without publishing the next automatic timestamp.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		Box::pin(async move {
			self.prepared_timestamp = None;
			let automatic = self.codec.automatic_timestamp(mode);
			if !automatic {
				self.codec.before_write(&mut self.value, &self.context, mode)?;
			}
			if !self.loaded && self.value.is_some() {
				self.loaded = true;
			}
			if mode == WriteMode::Update && !self.loaded {
				return Ok(vec![]);
			}
			let mut errors = vec![];
			if self.initial_error {
				errors.push(self.context.error("default", "field default is invalid"));
			}
			let empty = self.value.as_ref().is_none_or(Value::is_empty);
			let generated = automatic
				|| (mode == WriteMode::Insert && self.context.options.generated == Generation::Database);
			if self.context.options.required && empty && !generated {
				errors.push(self.context.error("required", "value is required"));
			}
			if let Some(value) = &self.value {
				errors.extend(self.codec.validate_value(value, &self.context));
			}
			Ok(errors)
		})
	}
	/// Encodes loaded values, omitting clean updates and database-generated inserts.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			let value = if self.codec.automatic_timestamp(mode) {
				self.codec.before_write(&mut self.prepared_timestamp, &self.context, mode)?;
				self.prepared_timestamp.as_ref()
			} else {
				if !self.loaded || (mode == WriteMode::Update && !self.dirty()) {
					return Ok(BTreeMap::new());
				}
				self.value.as_ref()
			};
			let Some(value) = value else {
				return Ok(BTreeMap::new());
			};
			if mode == WriteMode::Insert
				&& self.context.options.generated == Generation::Database
				&& value.is_empty()
			{
				return Ok(BTreeMap::new());
			}
			Ok(BTreeMap::from([(
				self.context.column.clone(),
				self.codec.encode(value, &self.context)?,
			)]))
		})
	}
	/// Commits scalar state after successful persistence without changing loadedness.
	fn mark_clean(&mut self) {
		if let Some(value) = self.prepared_timestamp.take() {
			self.value = Some(value);
			self.loaded = true;
		}
		self.original = self.value.clone();
		self.assigned = false;
	}
	/// Omits hidden or unloaded data and preserves explicitly stored nulls.
	fn display(&self) -> Option<JsonValue> {
		if self.context.options.hidden {
			None
		} else {
			self.value.as_ref().map(|value|self.codec.display_value(value,&self.context))
		}
	}
	/// Supports callers that need to inspect this standard bound-state implementation.
	fn as_any(&self) -> &dyn Any {
		self
	}
	/// Supports callers that need mutable access to this standard state.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}

/// Derives common non-coercing rules from declared storage and concrete frontend metadata.
fn request_rules(
	context: &FieldContext,
	schema: &FieldSchema,
	ui: &FieldUi,
) -> Vec<crate::validation::Rule> {
	use crate::validation::Rule;
	let mut rules = if context.options.required {
		vec![Rule::Required]
	} else {
		vec![Rule::Nullable]
	};
	if schema.columns.len() == 1 {
		match schema.columns[0].storage {
			StorageType::Integer | StorageType::Unsigned => rules.push(Rule::Integer),
			StorageType::Float => rules.push(Rule::Number),
			StorageType::Boolean => rules.push(Rule::Boolean),
			_ => {}
		}
	}
	match ui.form.as_deref() {
		Some(
			"DomTextInput" | "DomTextareaInput" | "DomTextarea" | "DomTextArea" | "DomEmailInput" | "DomUrlInput"
			| "DomPasswordInput" | "DomDatePicker",
		) => rules.push(Rule::String),
		Some("DomNumberInput") => rules.push(Rule::Number),
		_ => {}
	}
	if ui.form.as_deref() == Some("DomEmailInput") {
		rules.push(Rule::Email);
	}
	if ui.form.as_deref() == Some("DomUrlInput") {
		rules.push(Rule::Url);
	}
	if ui.form.as_deref() == Some("DomNumberInput") {
		if let Some(min) = ui.props.get("min").and_then(JsonValue::as_f64) {
			rules.push(Rule::Min(min));
		}
		if let Some(max) = ui.props.get("max").and_then(JsonValue::as_f64) {
			rules.push(Rule::Max(max));
		}
	}
	if let Some(max) = ui.props.get("maxLength").and_then(JsonValue::as_u64) {
		rules.push(Rule::MaxLength(max as usize));
	}
	if let Some(min) = ui.props.get("minLength").and_then(JsonValue::as_u64) {
		rules.push(Rule::MinLength(min as usize));
	}
	if let Some(choices) = ui.props.get("choices").and_then(JsonValue::as_array) {
		rules.push(Rule::In(choices.clone()));
	}
	rules
}
