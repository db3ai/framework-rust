//! Shared Notes review choice tests over disposable MariaDB transport.

use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{ChoiceStringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::validate;
use serde::Deserialize;
use serde_json::{json, Map, Value as JsonValue};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	stages: Vec<String>,
	modes: Vec<String>,
	channels: Vec<String>,
	formats: Vec<String>,
	default_stage: String,
	default_delivery: String,
	approval: Approval,
	cases: Vec<ReviewCase>,
	rejected: Vec<Rejected>,
	legacy: ReviewCase,
	legacy_null: ReviewCase,
	sql_defaults: ReviewCase,
}

#[derive(Deserialize)]
struct ReviewCase {
	id: String,
	#[serde(default)]
	input: Map<String, JsonValue>,
	output: Map<String, JsonValue>,
}

#[derive(Deserialize)]
struct Rejected {
	field: String,
	input: JsonValue,
	code: String,
}

#[derive(Deserialize)]
struct Approval {
	id: String,
	input: String,
}

/// Uses callable model defaults, mapped fields and reciprocal reads on the shared database.
#[tokio::test]
#[ignore = "requires the disposable loopback choice field database"]
async fn interoperable_choice_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_CHOICE_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_choice_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/choice-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	assert!(fixture.cases.len() >= 4);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_CHOICE_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares the same review workflow over a producer's database table.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let delivery = fixture.default_delivery.clone();
	Model::new(
		format!("db3_choice_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new(
				"stage",
				ChoiceStringField::new(fixture.stages.clone())
					.case_sensitive(false)
					.length(24)
					.default_choice(fixture.default_stage.clone()),
			)
			.column("review_stage")
			.label("Review stage")
			.indexed(),
			Field::new(
				"mode",
				ChoiceStringField::new(fixture.modes.clone()).length(16),
			)
			.column("launch_mode")
			.required(),
			Field::new(
				"channel",
				ChoiceStringField::new(fixture.channels.clone())
					.trim(false)
					.length(16),
			),
			Field::new(
				"format",
				ChoiceStringField::new(fixture.formats.clone())
					.max_length(5)
					.length(24),
			),
			Field::new(
				"delivery",
				ChoiceStringField::new(["Immediate", "Digest"]).length(16),
			)
			.default_factory(move || Value::Text(delivery.clone())),
		],
	)
}

/// Builds the reviewed schema, publishes field settings and tests write-side rejection.
async fn write_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let model = review_model("rust", fixture)?;
	let snapshot = SchemaSnapshot::from_models(&[model.clone()])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	{
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &[&model]).await?;
	}
	assert_eq!(
		model.create(database).get("stage")?,
		Some(&Value::Text(fixture.default_stage.clone()))
	);
	let rules = model.validation_rules(&RequestPolicy::default())?;
	assert!(validate(&json!({"stage": "Approved", "mode": "manual"}), &rules).valid());
	assert!(
		validate(&json!({"stage": "approved", "mode": "manual"}), &rules)
			.errors
			.iter()
			.any(|error| error.field == "stage" && error.rule == "in")
	);
	for entry in &fixture.cases {
		let mut review = model.create(database);
		review.set("id", Value::Text(entry.id.clone()))?;
		for (field, input) in &entry.input {
			review.set(field, Value::Json(input.clone()))?;
		}
		review.save().await?;
	}
	let mut pending = model
		.query(database)
		.where_eq("id", Value::Text(fixture.approval.id.clone()))?
		.first_or_fail()
		.await?;
	assert_eq!(pending.to_json()["stage"], "Pending");
	pending.set("stage", Value::Text(fixture.approval.input.clone()))?;
	pending.save().await?;
	for rejected in &fixture.rejected {
		let mut review = model
			.query(database)
			.where_eq("id", Value::Text(fixture.cases[0].id.clone()))?
			.first_or_fail()
			.await?;
		review.set(&rejected.field, Value::Json(rejected.input.clone()))?;
		match review.save().await {
			Err(DbError::Fields(errors)) => assert!(errors
				.iter()
				.any(|error| error.field == rejected.field && error.code == rejected.code)),
			_ => panic!(
				"expected {} validation for {}",
				rejected.code, rejected.field
			),
		}
	}
	Ok(())
}

/// Reads each producer's choices and checks that old values remain queryable.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		for entry in fixture.cases.iter().chain([
			&fixture.legacy,
			&fixture.legacy_null,
			&fixture.sql_defaults,
		]) {
			let review = model
				.query(database)
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			let mut expected = entry.output.clone();
			expected.insert("id".into(), entry.id.clone().into());
			assert_eq!(
				review.to_json(),
				JsonValue::Object(expected),
				"{edition} {}",
				entry.id
			);
		}
		let approved = model
			.query(database)
			.where_eq("stage", Value::Text(fixture.approval.input.clone()))?
			.first_or_fail()
			.await?;
		assert_eq!(approved.to_json()["id"], fixture.approval.id, "{edition}");
		let fallback = model
			.query(database)
			.where_eq("id", Value::Text(fixture.cases[3].id.clone()))?
			.where_eq("stage", Value::Null)?
			.first_or_fail()
			.await?;
		assert_eq!(fallback.to_json()["stage"], "Pending", "{edition}");
		let legacy = model
			.query(database)
			.where_eq(
				"format",
				Value::Json(fixture.legacy.output["format"].clone()),
			)?
			.first_or_fail()
			.await?;
		assert_eq!(legacy.to_json()["id"], fixture.legacy.id, "{edition}");
	}
	Ok(())
}
