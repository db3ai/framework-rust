//! Shared validation scope for Notes record saves and bulk patches.

use std::{env, fs::File, path::PathBuf, sync::Arc};

use db3_app::db::fields::{EmailField, IntegerField, StringField, TimestampAuto, TimestampField, UlidField};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, Value};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	title_limit: usize,
	score_limit: i64,
	legacy: Legacy,
	nullable: Nullable,
	repair: Repair,
	failures: Vec<Failure>,
	missing: Vec<Failure>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Legacy {
	id: String,
	title: String,
	score: i64,
	contact: String,
	reference: String,
	utc_time: String,
}

#[derive(Deserialize)]
struct Nullable {
	id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Repair {
	title: String,
	score: i64,
	contact_input: String,
	contact: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Failure {
	field: String,
	code: String,
}

/// Runs the selected phase against the isolated validation fixture.
#[tokio::test]
#[ignore = "requires the disposable loopback validation fixture"]
async fn interoperable_update_validation() -> TestResult {
	let url = env::var("DB3_TEST_VALIDATION_FIELDS_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert!(matches!(endpoint.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")));
	assert!(endpoint.path().starts_with("/db3_validation_"));
	let contracts = PathBuf::from(env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_reader(File::open(contracts.join("fixtures/validation-fields-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&url, 3).await?;
	let result = match env::var("DB3_TEST_VALIDATION_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.pool().close().await;
	result
}

/// Declares the current Notes field rules for a table written by any edition.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	Model::new(
		format!("db3_validation_reviews_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("marker", StringField::new(64)).required(),
			Field::new("title", StringField::new(64).max_length(fixture.title_limit)).required(),
			Field::new("score", IntegerField::default().max(fixture.score_limit)).column("review_score").required(),
			Field::new("contact", EmailField::default().storage_length(64)),
			Field::new("reference", UlidField::default().primary(false).required(false)).column("note_ref"),
			Field::new("updatedAt", TimestampField::default().precision(3).auto(TimestampAuto::Update))
				.column("updated_at"),
		],
	)
}

/// Exercises full updates, narrow projections, resubmission and patch error scope.
async fn write_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let model = review_model("rust", fixture)?;
	let lookup = model.query(database).where_eq("id", Value::Text(fixture.legacy.id.clone()))?;
	let mut full = lookup.clone().first_or_fail().await?;
	assert_failures(full.validate().await, &fixture.failures);
	assert_failures(full.save().await, &fixture.failures);
	full.set("marker", Value::Text("pending".into()))?;
	assert_failures(full.save().await, &fixture.failures);
	assert_value(&full, "marker", json!("pending"));
	assert_value(&full, "updatedAt", json!(fixture.legacy.utc_time));
	assert_value(&lookup.clone().first_or_fail().await?, "marker", json!("legacy"));

	let mut partial = lookup.clone().select(&["id", "marker"])?.first_or_fail().await?;
	partial.validate().await?;
	partial.set("marker", Value::Text("projected".into()))?.save().await?;
	assert_value(&lookup.clone().first_or_fail().await?, "title", json!(fixture.legacy.title));
	assert_value(&lookup.clone().first_or_fail().await?, "reference", json!(fixture.legacy.reference));
	partial.set("title", Value::Text(fixture.legacy.title.clone()))?;
	assert_failures(partial.save().await, &fixture.failures[..1]);
	partial.set("title", Value::Text(fixture.repair.title.clone()))?.save().await?;

	let count = lookup.clone().patch([("marker".into(), Value::Text("patched".into()))].into()).await?;
	assert_eq!(count, 1);
	assert_failures(lookup.clone().patch([
		("marker".into(), Value::Text("rejected".into())),
		("title".into(), Value::Text(fixture.legacy.title.clone())),
		("score".into(), Value::Integer(fixture.legacy.score)),
		("contact".into(), Value::Text(fixture.legacy.contact.clone())),
	].into()).await, &fixture.failures);
	let mut repaired = lookup.first_or_fail().await?;
	assert_value(&repaired, "marker", json!("patched"));
	assert_value(&repaired, "title", json!(fixture.repair.title));
	assert_value(&repaired, "score", json!(fixture.legacy.score));
	assert_value(&repaired, "contact", json!(fixture.legacy.contact));
	assert_failures(repaired.save().await, &fixture.failures[1..]);
	repaired.set("marker", Value::Text("reviewed".into()))?;
	repaired.set("score", Value::Integer(fixture.repair.score))?;
	repaired.set("contact", Value::Text(fixture.repair.contact_input.clone()))?.save().await?;

	let needs_score = model.query(database).where_eq("id", Value::Text(fixture.nullable.id.clone()))?;
	let mut complete = needs_score.clone().first_or_fail().await?;
	assert_failures(complete.save().await, &fixture.missing);
	let mut projected = needs_score.clone().select(&["id", "marker"])?.first_or_fail().await?;
	projected.set("marker", Value::Text("missing reviewed".into()))?.save().await?;
	assert_failures(needs_score.patch([("score".into(), Value::Null)].into()).await, &fixture.missing);
	Ok(())
}

/// Reads and validates both repaired and older rows from every producer.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		let mut repaired = model.query(database)
			.where_eq("id", Value::Text(fixture.legacy.id.clone()))?.first_or_fail().await?;
		repaired.validate().await?;
		assert_value(&repaired, "marker", json!("reviewed"));
		assert_value(&repaired, "contact", json!(fixture.repair.contact));
		let mut nullable = model.query(database)
			.where_eq("id", Value::Text(fixture.nullable.id.clone()))?.first_or_fail().await?;
		assert_failures(nullable.validate().await, &fixture.missing);
		assert_value(&nullable, "marker", json!("missing reviewed"));
	}
	Ok(())
}

/// Checks typed field values through the public record projection.
fn assert_value(record: &ActiveRecord, name: &str, expected: JsonValue) {
	assert_eq!(record.to_json().get(name), Some(&expected), "{name}");
}

/// Requires exactly the documented field-level failures in model order.
fn assert_failures<T>(result: Result<T, DbError>, expected: &[Failure]) {
	let errors = match result {
		Err(DbError::Fields(errors)) => errors,
		Err(error) => panic!("expected field failures, got {error}"),
		Ok(_) => panic!("expected field failures, update succeeded"),
	};
	let actual: Vec<_> = errors.into_iter().map(|error| Failure { field: error.field, code: error.code }).collect();
	assert_eq!(actual, expected);
}
