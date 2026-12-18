//! Shared application, imported, and database-generated Notes identifiers.

use std::{env, fs::File, path::PathBuf, sync::Arc};

use db3_app::db::fields::{Generation, StringField, UlidField};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::{Rule, Rules, validate};
use serde::Deserialize;
use serde_json::json;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
struct Fixture {
	version: u32,
	application: ApplicationId,
	legacy: LegacyId,
	database: DatabaseId,
	rejected: Vec<Rejection>,
}

#[derive(Deserialize)]
struct ApplicationId {
	input: String,
	key: String,
	external: String,
}

#[derive(Deserialize)]
struct LegacyId {
	key: String,
	reference: String,
	external: String,
}

#[derive(Deserialize)]
struct DatabaseId {
	key: String,
	token: String,
	explicit: String,
}

#[derive(Deserialize)]
struct Rejection {
	field: String,
	value: String,
	code: String,
}

/// Runs exactly one contract phase against the disposable loopback schema.
#[tokio::test]
#[ignore = "requires the disposable loopback ULID field fixture"]
async fn interoperable_ulid_fields() -> TestResult {
	let url = env::var("DB3_TEST_ULID_FIELDS_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert!(matches!(endpoint.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")));
	assert!(endpoint.path().starts_with("/db3_ulid_"));
	let contracts = PathBuf::from(env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_reader(File::open(contracts.join("fixtures/ulid-fields-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&url, 3).await?;
	let result = match env::var("DB3_TEST_ULID_FIELDS_PHASE")?.as_str() {
		"write" => write_records(&database, &fixture).await,
		"read" => read_records(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.pool().close().await;
	result
}

/// Declares Notes ULID policies and receipt defaults independent of their producing edition.
fn models(edition: &str) -> Result<(Arc<Model>, Arc<Model>), DbError> {
	let note = Model::new(
		format!("db3_ulid_notes_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("marker", StringField::new(64)).required(),
			Field::new("reference", UlidField::default().generated(Generation::None).required(false))
				.column("review_ref"),
			Field::new("external", UlidField::default().generated(Generation::None).required(false)
				.uppercase(false).trim(false)).column("external_ref"),
		],
	)?;
	let receipt = Model::new(
		format!("db3_ulid_receipts_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default().generated(Generation::Database)),
			Field::new("marker", StringField::new(64)).required(),
			Field::new("token", UlidField::default().generated(Generation::Database)).column("review_token"),
		],
	)?;
	Ok((note, receipt))
}

/// Exercises app generation, request validation and insert acknowledgement through real models.
async fn write_records(database: &Database, fixture: &Fixture) -> TestResult {
	let (note, receipt) = models("rust")?;
	let mut created = note.create(database);
	let Some(Value::Text(id)) = created.get("id")?.cloned() else {
		return Err("application ID was absent".into());
	};
	let id_rules = Rules::from([("id".into(), vec![Rule::Ulid])]);
	assert!(validate(&json!({ "id": id }), &id_rules).errors.is_empty());
	assert!(id.bytes().all(|byte| !byte.is_ascii_lowercase()));
	assert_ne!(note.create(database).get("id")?, Some(&Value::Text(id.clone())));
	created.set("marker", Value::Text("application".into()))?;
	created.set("reference", Value::Text(fixture.application.input.clone()))?;
	created.set("external", Value::Text(fixture.application.external.clone()))?;
	assert_value(&created, "reference", &fixture.application.key)?;
	assert_value(&created, "external", &fixture.application.external)?;
	created.save().await?;
	assert_value(&created, "id", &id)?;

	let rules = note.validation_rules(&RequestPolicy::default())?;
	let reference_rules = Rules::from([("reference".into(), rules["reference"].clone())]);
	assert!(validate(&json!({ "reference": fixture.legacy.reference }), &reference_rules).errors.is_empty());
	assert!(validate(&json!({ "reference": fixture.application.input }), &reference_rules)
		.errors.iter().any(|entry| entry.rule == "ulid"));
	for rejected in &fixture.rejected {
		let mut invalid = note.create(database);
		invalid.set("marker", Value::Text("invalid".into()))?;
		invalid.set(&rejected.field, Value::Text(rejected.value.clone()))?;
		let result = invalid.save().await;
		assert!(
			matches!(&result, Err(DbError::Fields(errors)) if errors.iter().any(
				|error| error.field == rejected.field && error.code == rejected.code
			)),
			"invalid {} should have code {}", rejected.field, rejected.code
		);
	}

	let mut delivered = receipt.create(database);
	assert!(delivered.get("id")?.is_none());
	delivered.set("marker", Value::Text("pending".into()))?.save().await?;
	assert_value(&delivered, "id", &fixture.database.key)?;
	assert_value(&delivered, "token", &fixture.database.token)?;
	delivered.set("marker", Value::Text("delivered".into()))?.save().await?;
	assert_value(&delivered, "id", &fixture.database.key)?;

	let mut conflict = receipt.create(database);
	conflict.set("marker", Value::Text("retry".into()))?;
	assert!(conflict.save().await.is_err());
	assert!(!conflict.persisted() && conflict.dirty() && conflict.get("id")?.is_none());
	assert_value(&conflict, "marker", "retry")?;
	conflict.set("id", Value::Text(fixture.database.explicit.clone()))?.save().await?;
	assert_value(&conflict, "id", &fixture.database.explicit)?;
	assert_value(&conflict, "token", &fixture.database.token)?;
	Ok(())
}

/// Reads each writer's rows and targets an older key exactly as it was stored.
async fn read_records(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let (note, receipt) = models(edition)?;
		let created = note.query(database)
			.where_eq("reference", Value::Text(fixture.application.input.clone()))?.first_or_fail().await?;
		assert_value(&created, "marker", "application")?;
		assert_value(&created, "external", &fixture.application.external)?;
		let query = note.query(database).where_eq("external", Value::Text(fixture.legacy.external.clone()))?;
		let mut imported = query.clone().first_or_fail().await?;
		assert_value(&imported, "id", &fixture.legacy.key)?;
		assert_value(&imported, "reference", &fixture.legacy.reference)?;
		if edition == "rust" {
			imported.set("marker", Value::Text("reviewed".into()))?.save().await?;
			let reviewed = query.first_or_fail().await?;
			assert_value(&reviewed, "marker", "reviewed")?;
		}
		let delivered = receipt.query(database)
			.where_eq("marker", Value::Text("delivered".into()))?.first_or_fail().await?;
		assert_value(&delivered, "id", &fixture.database.key)?;
		assert_value(&delivered, "token", &fixture.database.token)?;
	}
	Ok(())
}

/// Compares a loaded application value without transforming its case.
fn assert_value(record: &ActiveRecord, name: &str, expected: &str) -> TestResult {
	assert_eq!(record.get(name)?, Some(&Value::Text(expected.into())), "{name}");
	Ok(())
}
