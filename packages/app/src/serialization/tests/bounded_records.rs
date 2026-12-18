//! Exercises public record restoration against the shared MariaDB query barrier.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use db3_app::db::fields::{IntegerField, StringField};
use db3_app::db::{ActiveRecord, Database, Field, Model, Value};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use serde::Deserialize;
use serde_json::Value as Json;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	concurrency: usize,
	record_count: usize,
	last_id: i64,
	last_reference_depth: usize,
	model: String,
	unavailable_model: String,
	class: String,
	current_title: String,
	string_key: String,
	repeated: Vec<usize>,
}

#[derive(Deserialize)]
struct Cases {
	fixture: Fixture,
	valid: Json,
	invalid: Json,
	missing: Json,
	unavailable: Json,
}

struct Request(RuntimeValue);

impl Serializable for Request {
	/// Passes the fixture's restored constructor state back to the caller.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(self.0.clone())
	}
}

/// Loads current rows across multiple batches and validates stable failure categories.
#[tokio::test]
async fn bounded_record_restoration() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let Some(path) = std::env::var_os("DB3_SERIALIZER_CASES") else {
		eprintln!("use contracts/test-serialization-restoration.mjs for the shared lookup fixture");
		return Ok(());
	};
	let cases: Cases = serde_json::from_slice(&std::fs::read(path)?)?;
	let url = std::env::var("DB3_SERIALIZER_DATABASE_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert_eq!(endpoint.host_str(), Some("127.0.0.1"));
	assert!(endpoint.path().starts_with("/db3_restore_"));
	let database = Database::connect(&url, 24).await?;
	let fixture = cases.fixture;
	let serializer = Serializer::default();
	let constructions = Arc::new(AtomicUsize::new(0));
	let calls = Arc::clone(&constructions);
	serializer
		.registry
		.register::<Request>(&fixture.class, move |state| {
			calls.fetch_add(1, Ordering::Relaxed);
			Ok(Request(state))
		})?;
	serializer
		.registry
		.register_model(&fixture.model, model("serializer_lookup_rows")?)?;
	serializer.registry.register_model(
		&fixture.unavailable_model,
		model("serializer_lookup_unavailable")?,
	)?;

	let error = serializer
		.deserialize::<Request>(&cases.invalid, &database)
		.await
		.err()
		.expect("unregistered model");
	assert_eq!(
		error,
		SerializationError::new(
			"unregistered_model",
			&format!("$.state[{}].model", fixture.concurrency + 1)
		)
	);
	assert_eq!(constructions.load(Ordering::Relaxed), 0);
	println!("DB3 restored record queries ready");

	let restored = serializer
		.deserialize::<Request>(&cases.valid, &database)
		.await?;
	let Some(RuntimeValue::Array(rows)) = restored.0.get("rows") else {
		panic!("expected rows")
	};
	let Some(RuntimeValue::Array(repeated)) = restored.0.get("repeated") else {
		panic!("expected repeated rows")
	};
	assert_eq!(rows.len(), fixture.record_count);
	assert_eq!(repeated.len(), fixture.repeated.len());
	for (index, item) in rows.iter().enumerate() {
		let row = record(item);
		let id = if index + 1 == rows.len() { fixture.last_id } else { index as i64 + 1 };
		assert_eq!(row.get("id")?, Some(&Value::Integer(id)));
		assert!(
			matches!(row.get("title")?, Some(Value::Text(title)) if title.starts_with(&format!("{}#", fixture.current_title)))
		);
	}
	for (item, position) in repeated.iter().zip(fixture.repeated) {
		assert!(Arc::ptr_eq(record(item), record(&rows[position - 1])));
	}
	let mut boundary = restored.0.get("boundary").expect("expected deepest reference");
	for _ in 1..fixture.last_reference_depth {
		let RuntimeValue::Array(children) = boundary else {
			panic!("expected a nested array at the depth boundary");
		};
		assert_eq!(children.len(), 1);
		boundary = &children[0];
	}
	assert!(Arc::ptr_eq(record(boundary), record(rows.last().expect("expected a current row"))));
	let alias = record(restored.0.get("alias").expect("expected alias"));
	let id = fixture.string_key.parse::<usize>()?;
	assert_eq!(alias.get("id")?, Some(&Value::Integer(id as i64)));
	assert!(!Arc::ptr_eq(alias, record(&rows[id - 1])));
	assert_eq!(constructions.load(Ordering::Relaxed), 1);
	for (wire, code) in [
		(cases.missing, "active_record_not_found"),
		(cases.unavailable, "active_record_restore_failed"),
	] {
		let error = serializer
			.deserialize::<Request>(&wire, &database)
			.await
			.err()
			.expect("lookup failure");
		assert_eq!(error, SerializationError::new(code, "$.state[0]"));
	}
	assert_eq!(constructions.load(Ordering::Relaxed), 1);
	database.pool().close().await;
	Ok(())
}

/// Defines the two fields loaded by the ordinary record query.
fn model(table: &str) -> Result<Arc<Model>, db3_app::db::DbError> {
	Model::new(
		table,
		"id",
		vec![
			Field::new("id", IntegerField::default()),
			Field::new("title", StringField::new(120)),
		],
	)
}

/// Extracts a restored model identity from the fixture state.
fn record(value: &RuntimeValue) -> &Arc<ActiveRecord> {
	let RuntimeValue::Record(record) = value else {
		panic!("expected restored record")
	};
	record
}
