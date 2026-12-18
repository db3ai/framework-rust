//! Explicit durable constructor state with bounded validation and current model references.

mod restore;
mod wire;

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use crate::config::trim_ecmascript;
use crate::db::{ActiveRecord, Database, Model, Value};
use crate::ecmascript::property_index;
use restore::RecordLookups;
use serde_json::{Number, Value as Json, json};

const MAX_PATH_UNITS: usize = 500;
const MAX_STATE_DEPTH: usize = 64;

/// Safe, path-aware serializer failure with a stable machine-readable code.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SerializationError {
	pub code: &'static str,
	pub path: String,
}
impl SerializationError {
	/// Creates a failure without retaining payload or private constructor data.
	pub fn new(code: &'static str, path: &str) -> Self {
		let truncated = utf16_prefix(path, MAX_PATH_UNITS).len() < path.len();
		let limit = if truncated { MAX_PATH_UNITS - 1 } else { MAX_PATH_UNITS };
		let mut path: String = utf16_prefix(path, limit)
			.chars()
			.map(|value| if value.is_ascii_control() { ' ' } else { value })
			.collect();
		if truncated {
			path.push('…');
		}
		Self { code, path }
	}
}
impl std::fmt::Display for SerializationError {
	/// Formats only a safe code and state location.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "serialization {} at {}", self.code, self.path)
	}
}
impl std::error::Error for SerializationError {}

/// Runtime state supports ordinary JSON containers and explicit registered record identities.
#[derive(Clone)]
pub enum RuntimeValue {
	Json(Json),
	Array(Vec<RuntimeValue>),
	Object(BTreeMap<String, RuntimeValue>),
	Record(Arc<ActiveRecord>),
}
impl RuntimeValue {
	/// Returns a scalar/object value only when it contains no record references.
	pub fn scalar_json(&self) -> Result<Json, SerializationError> {
		match self {
			Self::Json(value) => Ok(value.clone()),
			Self::Array(values) => values
				.iter()
				.map(Self::scalar_json)
				.collect::<Result<Vec<_>, _>>()
				.map(Json::Array),
			Self::Object(values) => values
				.iter()
				.map(|(key, value)| Ok((key.clone(), value.scalar_json()?)))
				.collect::<Result<serde_json::Map<_, _>, _>>()
				.map(Json::Object),
			Self::Record(_) => Err(SerializationError::new(
				"record_requires_explicit_handling",
				"$",
			)),
		}
	}
	/// Reads a named constructor-state field from an explicit object container.
	pub fn get(&self, name: &str) -> Option<&RuntimeValue> {
		match self {
			Self::Object(values) => values.get(name),
			_ => None,
		}
	}
}
impl From<Json> for RuntimeValue {
	/// Wraps an ordinary JSON-safe state value without executing user code.
	fn from(value: Json) -> Self {
		Self::Json(value)
	}
}

/// A root object exports its complete constructor state exactly once per serialization.
pub trait Serializable: Any + Send + Sync {
	/// Returns durable state; private fields are reconstructed by the registered constructor.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError>;
}

type Construct = Arc<
	dyn Fn(RuntimeValue) -> Result<Arc<dyn Any + Send + Sync>, SerializationError> + Send + Sync,
>;
struct Class {
	type_id: TypeId,
	construct: Construct,
}
#[derive(Default)]
struct RegistryState {
	classes: BTreeMap<String, Class>,
	types: HashMap<TypeId, String>,
	models: BTreeMap<String, Arc<Model>>,
}

/// Allowlisted constructors and canonical model identities shared within an application.
#[derive(Default)]
pub struct SerializationRegistry {
	state: RwLock<RegistryState>,
}
impl SerializationRegistry {
	/// Registers a stable type/name pair, rejecting ambiguous names or runtime types.
	pub fn register<T: Serializable>(
		&self,
		name: &str,
		constructor: impl Fn(RuntimeValue) -> Result<T, SerializationError> + Send + Sync + 'static,
	) -> Result<(), SerializationError> {
		let name = registry_name(name, "$.name")?;
		let mut state = self.state.write().expect("serializer registry lock");
		let type_id = TypeId::of::<T>();
		if let Some(existing) = state.classes.get(name) {
			return if existing.type_id == type_id {
				Ok(())
			} else {
				Err(SerializationError::new("registration_conflict", "$.name"))
			};
		}
		if state.types.contains_key(&type_id) {
			return Err(SerializationError::new("registration_conflict", "$.name"));
		}
		state.types.insert(type_id, name.into());
		state.classes.insert(
			name.into(),
			Class {
				type_id,
				construct: Arc::new(move |state| {
					constructor(state).map(|value| Arc::new(value) as Arc<dyn Any + Send + Sync>)
				}),
			},
		);
		Ok(())
	}
	/// Registers one canonical runtime model under an explicit portable identity.
	pub fn register_model(&self, name: &str, model: Arc<Model>) -> Result<(), SerializationError> {
		let name = registry_name(name, "$.model")?;
		let mut state = self.state.write().expect("serializer registry lock");
		if let Some(existing) = state.models.get(name) {
			return if Arc::ptr_eq(existing, &model) {
				Ok(())
			} else {
				Err(SerializationError::new("registration_conflict", "$.model"))
			};
		}
		if state
			.models
			.values()
			.any(|existing| Arc::ptr_eq(existing, &model))
		{
			return Err(SerializationError::new("registration_conflict", "$.model"));
		}
		state.models.insert(name.into(), model);
		Ok(())
	}
}

/// Versioned serializer with full validation before constructor execution or SQL lookups.
#[derive(Clone, Default)]
pub struct Serializer {
	pub registry: Arc<SerializationRegistry>,
}
impl Serializer {
	/// Serializes one registered root through its declared constructor-state contract.
	pub fn serialize<T: Serializable>(&self, value: &T) -> Result<Json, SerializationError> {
		let name = self
			.registry
			.state
			.read()
			.expect("serializer registry lock")
			.types
			.get(&TypeId::of::<T>())
			.cloned()
			.ok_or_else(|| SerializationError::new("unregistered_class", "$"))?;
		let state = value
			.constructor_state()
			.map_err(|_| SerializationError::new("invalid_value", "$.state"))?;
		let mut budget = Budget::new("invalid_value");
		let state = self.encode(&state, "$.state", 0, &mut budget)?;
		let mut envelope = json!({"format":"platform.serialized-object","version":1,"name":name,"state":state});
		envelope.sort_all_objects();
		Ok(envelope)
	}
	/// Validates the complete envelope, then admits up to eight distinct model reads at once.
	pub async fn deserialize<T: Serializable>(
		&self,
		payload: &Json,
		database: &Database,
	) -> Result<Arc<T>, SerializationError> {
		let object = payload
			.as_object()
			.ok_or_else(|| SerializationError::new("invalid_payload", "$"))?;
		if object.len() != 4
			|| !["format", "version", "name", "state"]
				.iter()
				.all(|key| object.contains_key(*key))
		{
			return Err(SerializationError::new("invalid_payload", "$"));
		}
		if object["format"] != "platform.serialized-object" {
			return Err(SerializationError::new("invalid_payload", "$.format"));
		}
		if object["version"].as_f64() != Some(1.0) {
			return Err(SerializationError::new("unsupported_version", "$.version"));
		}
		let name = object["name"]
			.as_str()
			.ok_or_else(|| SerializationError::new("invalid_payload", "$.name"))?;
		let construct = {
			let state = self
				.registry
				.state
				.read()
				.expect("serializer registry lock");
			let class = state
				.classes
				.get(name)
				.ok_or_else(|| SerializationError::new("unregistered_class", "$.name"))?;
			if class.type_id != TypeId::of::<T>() {
				return Err(SerializationError::new("root_type_mismatch", "$.name"));
			}
			Arc::clone(&class.construct)
		};
		let mut lookups = RecordLookups::default();
		self.validate(
			&object["state"],
			"$.state",
			0,
			&mut Budget::new("invalid_payload"),
			Some(&mut lookups),
		)?;
		let state = lookups.restore(&object["state"], database).await?;
		let root = construct(state)
			.map_err(|_| SerializationError::new("class_construction_failed", "$"))?;
		root.downcast::<T>()
			.map_err(|_| SerializationError::new("root_type_mismatch", "$"))
	}
	/// Restores a saved JSON document with field paths for overflow and excessive nesting.
	pub async fn deserialize_json<T: Serializable>(
		&self,
		bytes: &[u8],
		database: &Database,
	) -> Result<Arc<T>, SerializationError> {
		self.deserialize(&wire::read(bytes)?, database).await
	}
	/// Encodes explicit runtime records and recursively checks all plain-state budgets.
	fn encode(
		&self,
		value: &RuntimeValue,
		path: &str,
		depth: usize,
		budget: &mut Budget,
	) -> Result<Json, SerializationError> {
		match value {
			RuntimeValue::Json(value) => {
				self.validate(value, path, depth, budget, None)?;
				Ok(value.clone())
			}
			RuntimeValue::Array(values) => {
				budget.visit(depth, 0, path)?;
				budget.children(values.len(), path)?;
				values
					.iter()
					.enumerate()
					.map(|(i, value)| {
						self.encode(value, &format!("{path}[{i}]"), depth + 1, budget)
					})
					.collect::<Result<Vec<_>, _>>()
					.map(Json::Array)
			}
			RuntimeValue::Object(values) => {
				budget.visit(
					depth,
					values.keys().map(|key| key.encode_utf16().count()).sum(),
					path,
				)?;
				budget.children(values.len(), path)?;
				if values.contains_key("$platform") {
					return Err(budget.failure(&property_path(path, "$platform")));
				}
				let mut properties: Vec<_> = values.iter().collect();
				properties.sort_by_cached_key(|(key, _)| property_index(key));
				properties
					.into_iter()
					.map(|(key, value)| {
						Ok((
							key.clone(),
							self.encode(value, &property_path(path, key), depth + 1, budget)?,
						))
					})
					.collect::<Result<serde_json::Map<_, _>, _>>()
					.map(Json::Object)
			}
			RuntimeValue::Record(record) => {
				budget.visit(depth, 0, path)?;
				budget.reference(path)?;
				let name = self
					.registry
					.state
					.read()
					.expect("serializer registry lock")
					.models
					.iter()
					.find(|(_, model)| Arc::ptr_eq(model, record.model()))
					.map(|(name, _)| name.clone())
					.ok_or_else(|| SerializationError::new("unregistered_model", path))?;
				if !record.persisted() {
					return Err(SerializationError::new("unsaved_active_record", path));
				}
				let id = record
					.get(record.model().primary_key())
					.ok()
					.flatten()
					.map(Value::to_json)
					.filter(valid_id)
					.ok_or_else(|| budget.failure(&property_path(path, "id")))?;
				if record.dirty() {
					return Err(SerializationError::new("dirty_active_record", path));
				}
				if record.model().soft_delete_field().is_some()
					&& record
						.trashed()
						.map_err(|_| SerializationError::new("invalid_value", path))?
				{
					return Err(SerializationError::new("trashed_active_record", path));
				}
				Ok(json!({"$platform":"active-record","model":name,"id":id}))
			}
		}
	}
	/// Validates every reference and state value without performing a model query.
	fn validate<'a>(
		&self,
		value: &'a Json,
		path: &str,
		depth: usize,
		budget: &mut Budget,
		mut lookups: Option<&mut RecordLookups<'a>>,
	) -> Result<(), SerializationError> {
		let characters = match value {
			Json::String(text) => text.encode_utf16().count(),
			Json::Object(values) => values.keys().map(|key| key.encode_utf16().count()).sum(),
			_ => 0,
		};
		budget.visit(depth, characters, path)?;
		match value {
			Json::Array(values) => {
				budget.children(values.len(), path)?;
				for (index, value) in values.iter().enumerate() {
					self.validate(value, &format!("{path}[{index}]"), depth + 1, budget, lookups.as_deref_mut())?;
				}
			}
			Json::Object(values) => {
				budget.children(values.len(), path)?;
				if values.contains_key("$platform") {
					let Some(lookups) = lookups else {
						return Err(budget.failure(&property_path(path, "$platform")));
					};
					budget.reference(path)?;
					if values.len() != 3
						|| !values.contains_key("model")
						|| !values.contains_key("id")
					{
						return Err(budget.failure(path));
					}
					if values.get("$platform").and_then(Json::as_str) != Some("active-record") {
						return Err(budget.failure(&property_path(path, "$platform")));
					}
					let name = values
						.get("model")
						.and_then(Json::as_str)
						.ok_or_else(|| budget.failure(&property_path(path, "model")))?;
					let model = self
						.registry
						.state
						.read()
						.expect("serializer registry lock")
						.models
						.get(name)
						.cloned()
						.ok_or_else(|| SerializationError::new("unregistered_model", &property_path(path, "model")))?;
					let id = values.get("id").filter(|value| valid_id(value))
						.ok_or_else(|| budget.failure(&property_path(path, "id")))?;
					lookups.add(name, id, model, path);
				} else {
					let mut properties: Vec<_> = values.iter().collect();
					properties.sort_by_cached_key(|(key, _)| property_index(key));
					for (key, value) in properties {
						self.validate(value, &property_path(path, key), depth + 1, budget, lookups.as_deref_mut())?;
					}
				}
			}
			Json::Number(number) => {
				let value = valid_number(number).ok_or_else(|| budget.failure(path))?;
				if lookups.is_none() && !fits_binary64(number, value) {
					return Err(budget.failure(path));
				}
			}
			_ => {}
		}
		Ok(())
	}
}

struct Budget {
	nodes: usize,
	characters: usize,
	references: usize,
	code: &'static str,
}
impl Budget {
	/// Starts a serialization or deserialization budget with its public failure code.
	fn new(code: &'static str) -> Self {
		Self {
			nodes: 0,
			characters: 0,
			references: 0,
			code,
		}
	}

	/// Creates a path-aware rejection for this traversal direction.
	fn failure(&self, path: &str) -> SerializationError {
		SerializationError::new(self.code, path)
	}

	/// Checks whether all children could fit before walking a container.
	fn children(&self, count: usize, path: &str) -> Result<(), SerializationError> {
		if count > 20_000 - self.nodes {
			Err(self.failure(path))
		} else {
			Ok(())
		}
	}

	/// Checks bounded depth, visited values and text before further traversal.
	fn visit(
		&mut self,
		depth: usize,
		characters: usize,
		path: &str,
	) -> Result<(), SerializationError> {
		self.nodes = self.nodes.saturating_add(1);
		self.characters = self.characters.saturating_add(characters);
		if depth >= MAX_STATE_DEPTH || self.nodes > 20000 || self.characters > 4000000 {
			Err(self.failure(path))
		} else {
			Ok(())
		}
	}
	/// Bounds model fan-out before any model lookup can start.
	fn reference(&mut self, path: &str) -> Result<(), SerializationError> {
		self.references += 1;
		if self.references > 256 {
			Err(self.failure(path))
		} else {
			Ok(())
		}
	}
}

/// Returns the shared finite number representation and rejects negative zero.
fn valid_number(number: &Number) -> Option<f64> {
	number.as_f64().filter(|value| {
		value.is_finite() && (*value != 0.0 || !value.is_sign_negative())
	})
}

/// Converts an integral float without saturating at the wide integer bounds.
fn binary64_integer(value: f64) -> Option<i128> {
	const MIN: f64 = i128::MIN as f64;
	(MIN..-MIN).contains(&value).then_some(value as i128)
}

/// Checks whether a native integer can cross the wire without losing precision.
fn fits_binary64(number: &Number, value: f64) -> bool {
	number.is_f64()
		|| number.as_i128().is_some_and(|exact| binary64_integer(value) == Some(exact))
}

/// Adopts the rounded value of a saved number while retaining usable integer accessors.
fn restore_number(number: &Number) -> Number {
	let value = number.as_f64().expect("validated constructor number");
	if fits_binary64(number, value) {
		return number.clone();
	}
	binary64_integer(value)
		.and_then(Number::from_i128)
		.unwrap_or_else(|| Number::from_f64(value).expect("validated finite constructor number"))
}

/// Matches the existing wire contract's nonempty string or JavaScript-safe integer IDs.
fn valid_id(value: &Json) -> bool {
	value.as_str().is_some_and(|text| !text.is_empty()) || integer_id(value).is_some()
}

/// Canonicalizes a wire numeric key while retaining its distinction from a string key.
fn integer_id(value: &Json) -> Option<i64> {
	let number = valid_number(value.as_number()?)?;
	(number.abs() <= 9_007_199_254_740_991_f64
		&& number.fract() == 0.0)
	.then_some(number as i64)
}

/// Validates the portable name before it can identify a registered root or model.
fn registry_name<'a>(value: &'a str, path: &str) -> Result<&'a str, SerializationError> {
	let name = trim_ecmascript(value);
	if name.is_empty()
		|| name.len() > 200
		|| !name
			.bytes()
			.all(|value| value.is_ascii_alphanumeric() || b"@._:/-".contains(&value))
	{
		return Err(SerializationError::new("invalid_name", path));
	}
	Ok(name)
}

/// Formats a key using the reference serializer's dot or quoted property notation.
fn property_path(path: &str, key: &str) -> String {
	let mut bytes = key.bytes();
	let simple = bytes
		.next()
		.is_some_and(|value| value.is_ascii_alphabetic() || b"_$".contains(&value))
		&& bytes.all(|value| value.is_ascii_alphanumeric() || b"_$".contains(&value));
	let key = utf16_prefix(key, MAX_PATH_UNITS + 2);
	let mut result = if simple {
		format!("{path}.{key}")
	} else {
		format!("{path}[{}]", json!(key))
	};
	result.truncate(utf16_prefix(&result, MAX_PATH_UNITS + 2).len());
	result
}

/// Keeps whole Unicode characters within a UTF-16 code unit limit.
fn utf16_prefix(path: &str, limit: usize) -> &str {
	if path.len() <= limit {
		return path;
	}
	let mut units = 0;
	for (index, value) in path.char_indices() {
		units += value.len_utf16();
		if units > limit {
			return &path[..index];
		}
	}
	path
}
