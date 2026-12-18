//! Real database restoration of portable ActiveRecord identities.
#[path = "../../testing/mod.rs"]
mod support;
use db3_app::db::fields::{StringField, UlidField};
use db3_app::db::{Field, Model, Value};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use support::{TestResult, with_database};

struct Request {
	state: RuntimeValue,
}
impl Serializable for Request {
	/// Exports reference-containing constructor state explicitly.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(self.state.clone())
	}
}
/// References restore the current row once and preserve repeated-reference Arc identity.
#[tokio::test]
async fn references_restore_current_rows_and_shared_identity() -> TestResult {
	let shared = if let Some(path) = std::env::var_os("DB3_CONTRACTS_DIR") {
		let wire =
			std::fs::read(std::path::PathBuf::from(path).join("fixtures/serialization-v1.json"))?;
		let fixture: Json = serde_json::from_slice(&wire)?;
		assert_eq!(fixture["version"], 1);
		Some((fixture["records"].clone(), fixture["registration"].clone()))
	} else {
		None
	};
	with_database("serializer", |database| async move {
		sqlx::query("CREATE TABLE notes(id CHAR(26) PRIMARY KEY,title VARCHAR(80))")
			.execute(database.pool())
			.await?;
		let model = Model::new(
			"notes",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("title", StringField::new(80)),
			],
		)?;
		let mut record = model.create(&database);
		let (sample, registration) = shared.unwrap_or_else(|| {
			(
				json!({"id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","before":"before","after":"current"}),
				json!({"root":"note.request","model":"app.note"}),
			)
		});
		let id = sample["id"].as_str().unwrap();
		record.set("id", Value::Text(id.into()))?;
		record
			.set(
				"title",
				Value::Text(sample["before"].as_str().unwrap().into()),
			)?
			.save()
			.await?;
		let record = Arc::new(record);
		let serializer = Serializer::default();
		serializer
			.registry
			.register::<Request>(registration["root"].as_str().unwrap(), |state| {
				Ok(Request { state })
			})?;
		serializer
			.registry
			.register_model(registration["model"].as_str().unwrap(), Arc::clone(&model))?;
		let request = Request {
			state: RuntimeValue::Array(vec![
				RuntimeValue::Record(Arc::clone(&record)),
				RuntimeValue::Record(Arc::clone(&record)),
			]),
		};
		let payload = serializer.serialize(&request)?;
		if sample["wire"].get("format").is_some() {
			assert_eq!(payload, sample["wire"]);
		}
		let after = sample["after"].as_str().unwrap();
		sqlx::query("UPDATE notes SET title=? WHERE id=?")
			.bind(after)
			.bind(id)
			.execute(database.pool())
			.await?;
		let restored = serializer
			.deserialize::<Request>(&payload, &database)
			.await?;
		let RuntimeValue::Array(values) = &restored.state else {
			panic!("array state")
		};
		let (RuntimeValue::Record(first), RuntimeValue::Record(second)) = (&values[0], &values[1])
		else {
			panic!("record states")
		};
		assert!(Arc::ptr_eq(first, second));
		assert_eq!(first.get("title")?, Some(&Value::Text(after.into())));
		sqlx::query("DELETE FROM notes")
			.execute(database.pool())
			.await?;
		assert_eq!(
			serializer
				.deserialize::<Request>(&payload, &database)
				.await
				.err()
				.unwrap()
				.code,
			"active_record_not_found"
		);
		Ok(())
	})
	.await
}
