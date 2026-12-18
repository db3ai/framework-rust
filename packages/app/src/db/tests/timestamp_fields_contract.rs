//! Reciprocal timestamp reads and writes for Notes review records.

use std::{env, fs::File, path::PathBuf};

use db3_app::db::fields::{StringField, TimestampAuto, TimestampField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::Rule;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
struct Fixture {
	version: u32,
	cases: Vec<Review>,
	invalid: Vec<JsonValue>,
	defaults: Defaults,
	legacy: Legacy,
}

#[derive(Deserialize)]
struct Review {
	marker: String,
	input: String,
	utc: String,
	whole: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Defaults {
	literal_input: String,
	literal: String,
	factory: String,
}

#[derive(Deserialize)]
struct Legacy {
	id: String,
	input: String,
	clock: String,
}

/// Runs the requested phase against the disposable MariaDB schema.
#[tokio::test]
#[ignore = "requires the disposable loopback timestamp field fixture"]
async fn interoperable_timestamp_fields() -> TestResult {
	let url = env::var("DB3_TEST_TIMESTAMP_FIELDS_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert!(matches!(endpoint.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")));
	assert!(endpoint.path().starts_with("/db3_timestamp_"));
	let contracts = PathBuf::from(env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_reader(File::open(contracts.join("fixtures/timestamp-fields-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&url, 3).await?;
	let result = match env::var("DB3_TEST_TIMESTAMP_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.pool().close().await;
	result
}

/// Binds identical field definitions to one producer's Notes review schema.
fn review_model(edition: &str, fixture: &Fixture) -> Result<std::sync::Arc<Model>, DbError> {
	let factory = fixture.defaults.factory.clone();
	Model::new(
		format!("db3_timestamp_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("marker", StringField::new(64)).required().unique(),
			Field::new("published", TimestampField::default().precision(3)).column("published_at").required(),
			Field::new("whole", TimestampField::default()).column("whole_at"),
			Field::new("fine", TimestampField::default().precision(6)).column("fine_at"),
			Field::new("legacy", TimestampField::default()).column("legacy_at"),
			Field::new("literal", TimestampField::default().precision(3))
				.column("literal_at").default(Value::Text(fixture.defaults.literal_input.clone())),
			Field::new("factory", TimestampField::default().precision(3))
				.column("factory_at").default_factory(move || Value::Text(factory.clone())),
			Field::new("created", TimestampField::default().precision(3).auto(TimestampAuto::Create))
				.column("created_at").required(),
			Field::new("updated", TimestampField::default().precision(3).auto(TimestampAuto::Update))
				.column("updated_at"),
			Field::new("touched", TimestampField::default().precision(3).auto(TimestampAuto::Both))
				.column("touched_at").required(),
		],
	)
}

/// Verifies conversion, migration defaults and clock publication at database acknowledgement.
async fn write_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let model = review_model("rust", fixture)?;
	let snapshot = SchemaSnapshot::from_models(&[model.clone()])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;

	let initial = model.create(database);
	assert_value(&initial, "literal", &fixture.defaults.literal);
	assert_value(&initial, "factory", &fixture.defaults.factory);
	let rules = model.validation_rules(&RequestPolicy::default())?;
	assert!(matches!(rules["published"].as_slice(), [Rule::Required]));
	for entry in &fixture.cases {
		let mut review = model.create(database);
		review.set("marker", Value::Text(entry.marker.clone()))?;
		review.set("published", Value::Json(json!(entry.input)))?;
		review.set("whole", Value::Text(entry.input.clone()))?;
		review.set("fine", Value::Text(entry.input.clone()))?;
		review.set("updated", Value::Text(fixture.legacy.input.clone()))?;
		assert_value(&review, "published", &entry.utc);
		assert_value(&review, "whole", &entry.utc);
		assert_eq!(review.get("created")?, None);
		if entry.marker == "calendar" {
			review.set("literal", Value::Null)?;
		}
		review.save().await?;
		assert_value(&review, "updated", &fixture.legacy.clock);
		for name in ["created", "touched"] {
			assert!(matches!(review.get(name)?, Some(Value::Timestamp(_))), "{name}");
		}
		let mut loaded = model.query(database)
			.where_eq("marker", Value::Text(entry.marker.clone()))?.first_or_fail().await?;
		assert_value(&loaded, "whole", &entry.whole);
		let created = loaded.get("created")?.cloned();
		loaded.save().await?;
		assert_eq!(loaded.get("created")?, created.as_ref());
		assert!(matches!(loaded.get("updated")?, Some(Value::Timestamp(value)) if value != &fixture.legacy.clock));
	}

	for value in &fixture.invalid {
		let mut review = model.create(database);
		review.set("marker", Value::Text("invalid".into()))?;
		review.set("published", Value::Json(value.clone()))?;
		review.set("whole", Value::Json(value.clone()))?;
		assert_eq!(review.get("whole")?, Some(&Value::Null));
		assert!(matches!(
			review.save().await,
			Err(DbError::Fields(errors)) if errors.iter().any(|error| error.field == "published" && error.code == "required")
		));
	}

	let first = &fixture.cases[0];
	let second = &fixture.cases[1];
	let mut conflict = model.create(database);
	conflict.set("marker", Value::Text(first.marker.clone()))?;
	conflict.set("published", Value::Text(first.input.clone()))?;
	assert_duplicate(conflict.save().await);
	assert_eq!(conflict.get("created")?, None);
	assert_eq!(conflict.get("touched")?, None);
	assert_value(&conflict, "published", &first.utc);

	let mut loaded = model.query(database)
		.where_eq("marker", Value::Text(second.marker.clone()))?.first_or_fail().await?;
	loaded.set("marker", Value::Text(first.marker.clone()))?;
	let before = loaded.to_json();
	assert_duplicate(loaded.save().await);
	assert_eq!(loaded.to_json(), before);
	Ok(())
}

/// Reads each producer's time values using field-aware and SQL NULL lookups.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		for entry in &fixture.cases {
			let review = model.query(database)
				.where_eq("published", Value::Text(entry.input.clone()))?.first_or_fail().await?;
			assert_value(&review, "marker", &entry.marker);
			assert_value(&review, "published", &entry.utc);
			assert_value(&review, "whole", &entry.whole);
			assert_value(&review, "fine", &entry.utc);
			assert_value(&review, "literal", &fixture.defaults.literal);
		}
		let cleared = model.query(database).where_null("literal")?.first_or_fail().await?;
		assert_value(&cleared, "marker", "calendar");
		let legacy = model.query(database)
			.where_eq("legacy", Value::Text(fixture.legacy.input.clone()))?.first_or_fail().await?;
		assert_value(&legacy, "id", &fixture.legacy.id);
		assert_value(&legacy, "legacy", &fixture.legacy.clock);
		assert_value(&legacy, "factory", &fixture.defaults.factory);
		if edition == "rust" {
			let changed = model.query(database).where_eq("legacy", Value::Text(fixture.legacy.input.clone()))?
				.patch([("marker".into(), Value::Text("reviewed".into()))].into()).await?;
			assert_eq!(changed, 1);
			let reviewed = model.query(database)
				.where_eq("marker", Value::Text("reviewed".into()))?.first_or_fail().await?;
			assert_value(&reviewed, "created", &fixture.legacy.clock);
			assert!(matches!(reviewed.get("updated")?, Some(Value::Timestamp(_))));
			assert!(matches!(reviewed.get("touched")?, Some(Value::Timestamp(value)) if value != &fixture.legacy.clock));
		}
	}
	Ok(())
}

/// Compares the public value without a caller-specific timestamp conversion.
fn assert_value(record: &ActiveRecord, name: &str, expected: &str) {
	assert_eq!(record.to_json().get(name), Some(&json!(expected)), "{name}");
}

/// Requires a database duplicate rejection so validation failures cannot satisfy the test.
fn assert_duplicate(result: Result<&mut ActiveRecord, DbError>) {
	assert!(matches!(
		result,
		Err(DbError::Sql(sqlx::Error::Database(error))) if error.is_unique_violation()
	));
}
