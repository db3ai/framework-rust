//! Bounded loading of the record references found during envelope validation.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::Value as Json;

use crate::db::{ActiveRecord, Database, DbError, Model, Value};

use super::{RuntimeValue, SerializationError, integer_id, restore_number};

const MAX_CONCURRENT_LOOKUPS: usize = 8;

/// Preserves the wire distinction between a string key and an integer key.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum RecordId<'a> {
	Text(&'a str),
	Integer(i64),
}

/// Identifies one current record in the validated envelope.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Identity<'a> {
	model: &'a str,
	id: RecordId<'a>,
}

impl<'a> Identity<'a> {
	/// Converts a validated wire model and ID into a deduplication key.
	fn new(model: &'a str, id: &'a Json) -> Self {
		let id = match id.as_str() {
			Some(text) => RecordId::Text(text),
			None => RecordId::Integer(integer_id(id).expect("validated safe integer")),
		};
		Self { model, id }
	}
}

/// Retains the registered model and diagnostic location of its first occurrence.
struct RecordLookup<'a> {
	identity: Identity<'a>,
	model: Arc<Model>,
	path: String,
}

impl<'a> RecordLookup<'a> {
	/// Loads the live row through its registered model and ordinary visibility rules.
	async fn read(
		self,
		database: &Database,
	) -> Result<(Identity<'a>, Arc<ActiveRecord>), SerializationError> {
		let id = match self.identity.id {
			RecordId::Text(id) => Value::Text(id.into()),
			RecordId::Integer(id) => Value::Integer(id),
		};
		let failure = || SerializationError::new("active_record_restore_failed", &self.path);
		let not_found = || SerializationError::new("active_record_not_found", &self.path);
		let record = self
			.model
			.query(database)
			.where_eq(self.model.primary_key(), id)
			.map_err(|_| failure())?
			.first()
			.await
			.map_err(|error| match error {
				DbError::NotFound => not_found(),
				_ => failure(),
			})?
			.ok_or_else(not_found)?;
		Ok((self.identity, Arc::new(record)))
	}
}

/// Collects distinct references before the serializer can start database work.
#[derive(Default)]
pub(super) struct RecordLookups<'a> {
	identities: HashSet<Identity<'a>>,
	requests: Vec<RecordLookup<'a>>,
}

impl<'a> RecordLookups<'a> {
	/// Registers the first occurrence of a validated identity in traversal order.
	pub(super) fn add(&mut self, name: &'a str, id: &'a Json, model: Arc<Model>, path: &str) {
		let identity = Identity::new(name, id);
		if self.identities.insert(identity) {
			self.requests.push(RecordLookup {
				identity,
				model,
				path: path.into(),
			});
		}
	}

	/// Admits bounded concurrent reads, then rebuilds the original state with shared records.
	pub(super) async fn restore(
		self,
		state: &'a Json,
		database: &Database,
	) -> Result<RuntimeValue, SerializationError> {
		let mut records = HashMap::with_capacity(self.requests.len());
		let mut requests = self.requests.into_iter();
		let mut pending = FuturesUnordered::new();
		for request in requests.by_ref().take(MAX_CONCURRENT_LOOKUPS) {
			pending.push(request.read(database));
		}
		while let Some(result) = pending.next().await {
			let (identity, record) = result?;
			records.insert(identity, record);
			if let Some(request) = requests.next() {
				pending.push(request.read(database));
			}
		}
		Ok(restore_state(state, &records))
	}
}

/// Replaces each validated marker with the resolved Arc for that typed identity.
fn restore_state<'a>(
	state: &'a Json,
	records: &HashMap<Identity<'a>, Arc<ActiveRecord>>,
) -> RuntimeValue {
	match state {
		Json::Array(values) => RuntimeValue::Array(
			values
				.iter()
				.map(|value| restore_state(value, records))
				.collect(),
		),
		Json::Object(values) if values.contains_key("$platform") => {
			let key = Identity::new(
				values["model"].as_str().expect("validated model name"),
				&values["id"],
			);
			RuntimeValue::Record(Arc::clone(&records[&key]))
		}
		Json::Object(values) => RuntimeValue::Object(
			values
				.iter()
				.map(|(key, value)| (key.clone(), restore_state(value, records)))
				.collect(),
		),
		Json::Number(number) => RuntimeValue::Json(Json::Number(restore_number(number))),
		value => RuntimeValue::Json(value.clone()),
	}
}
