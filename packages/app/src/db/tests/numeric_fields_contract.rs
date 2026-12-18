use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Map, Value as JsonValue};

use db3_app::db::fields::{BooleanField, DecimalField, IntegerField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, Value};

#[path = "generated_ids_contract.rs"]
mod generated_ids_contract;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	defaults: Map<String, JsonValue>,
	default_row: String,
	default_output: Map<String, JsonValue>,
	legacy_row: LegacyRow,
	cases: Vec<Case>,
	rejected: Vec<Rejected>,
	overflow: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
	id: String,
	input: Map<String, JsonValue>,
	pre_write: Map<String, JsonValue>,
	output: Map<String, JsonValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyRow {
	id: String,
	count: u32,
	filter: String,
	confidence: f64,
	measurement_output: f64,
}

#[derive(Deserialize)]
struct Rejected {
	field: String,
	input: JsonValue,
	code: String,
}

/// Checks the public Rust field builders against the database shared by the three producers.
#[tokio::test]
#[ignore = "requires the disposable loopback numeric-field database"]
async fn interoperable_numeric_model_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_NUMERIC_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_numeric_"));
	let root = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(root).join("fixtures/numeric-model-fields-v2.json"),
	)?)?;
	assert_eq!(fixture.version, 2);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_NUMERIC_FIELDS_PHASE")?.as_str() {
		"write" => write_settings(&database, &fixture).await,
		"read" => read_settings(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares the same code-owned fields for any producer's table.
fn review_settings(edition: &str) -> Result<Arc<Model>, DbError> {
	Model::new(
		format!("db3_numeric_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("enabled", BooleanField::default())
				.column("is_enabled")
				.required()
				.default(Value::Boolean(false)),
			Field::new("count", IntegerField::default().min(0).max(20))
				.column("review_count")
				.required()
				.default(Value::Integer(2)),
			Field::new("cursor", IntegerField::default().big(true).unsigned(true))
				.column("delivery_cursor")
				.required()
				.default(Value::Unsigned(0)),
			Field::new("legacyFlag", BooleanField::default())
				.column("legacy_flag")
				.default(Value::Boolean(true)),
			Field::new("legacyCount", IntegerField::default())
				.column("legacy_count")
				.default(Value::Integer(9)),
			Field::new(
				"confidence",
				DecimalField::new(4, 3).numeric().min(0).max(1),
			)
			.required()
			.default(Value::Float(0.6635)),
			Field::new("logPosition", DecimalField::new(15, 0).numeric()).column("log_position"),
			Field::new("delta", DecimalField::default().numeric()).default(Value::Float(-0.00345)),
			Field::new("measurement", DecimalField::new(20, 4).numeric().min(0))
				.required()
				.default(Value::Float(0.0)),
		],
	)
}

/// Applies model-owned DDL, saves accepted values and rejects invalid updates on a retained row.
async fn write_settings(database: &Database, fixture: &Fixture) -> TestResult {
	let model = review_settings("rust")?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&model)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	for entry in &fixture.cases {
		let mut record = model.create(database);
		record.set("id", Value::Text(entry.id.clone()))?;
		record.set("logPosition", Value::Null)?;
		assert_settings(&record, &entry.id, &fixture.defaults);
		for (field, input) in &entry.input {
			record.set(field, Value::Json(input.clone()))?;
		}
		let mut pre_write = entry.output.clone();
		pre_write.extend(entry.pre_write.clone());
		assert_settings(&record, &entry.id, &pre_write);
		record.save().await?;
	}
	for invalid in &fixture.rejected {
		let mut record = model
			.query(database)
			.where_eq("id", Value::Text(fixture.cases[0].id.clone()))?
			.first_or_fail()
			.await?;
		record.set(&invalid.field, Value::Json(invalid.input.clone()))?;
		match record.save().await {
			Err(DbError::Fields(errors)) => assert!(errors
				.iter()
				.any(|error| error.field == invalid.field && error.code == invalid.code)),
			_ => panic!("expected {} validation for {}", invalid.code, invalid.field),
		}
	}
	let mut record = model
		.query(database)
		.where_eq("id", Value::Text(fixture.cases[0].id.clone()))?
		.first_or_fail()
		.await?;
	record.set("logPosition", Value::Text(fixture.overflow.clone()))?;
	record.set("enabled", Value::Boolean(false))?;
	match record.save().await {
		Err(DbError::Sql(error)) => assert_eq!(
			error
				.as_database_error()
				.and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
				.map(sqlx::mysql::MySqlDatabaseError::number),
			Some(1264),
		),
		_ => panic!("expected MariaDB to reject the overflowing decimal update"),
	}
	Ok(())
}

/// Reads each producer's rows and normalizes query values through the same fields as application writes.
async fn read_settings(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_settings(edition)?;
		for entry in &fixture.cases {
			let record = model
				.query(database)
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			assert_settings(&record, &entry.id, &entry.output);
		}
		let record = model
			.query(database)
			.where_eq("id", Value::Text(fixture.default_row.clone()))?
			.first_or_fail()
			.await?;
		assert_settings(&record, &fixture.default_row, &fixture.default_output);
		let filtered = model
			.query(database)
			.where_eq("cursor", Value::Text("0x100".into()))?
			.where_eq("enabled", Value::Text("yes".into()))?
			.first_or_fail()
			.await?;
		assert_settings(&filtered, &fixture.cases[0].id, &fixture.cases[0].output);
		let legacy = model
			.query(database)
			.where_eq("count", Value::Text(fixture.legacy_row.filter.clone()))?
			.first_or_fail()
			.await?;
		let mut expected = fixture.default_output.clone();
		expected.insert("count".into(), fixture.legacy_row.count.into());
		expected.insert("confidence".into(), fixture.legacy_row.confidence.into());
		expected.insert(
			"measurement".into(),
			fixture.legacy_row.measurement_output.into(),
		);
		assert_settings(&legacy, &fixture.legacy_row.id, &expected);
		let legacy_score = model
			.query(database)
			.where_eq("confidence", Value::Float(fixture.legacy_row.confidence))?
			.first_or_fail()
			.await?;
		assert_settings(&legacy_score, &fixture.legacy_row.id, &expected);
		let case = &fixture.cases[0];
		let adjacent = model
			.query(database)
			.where_eq(
				"measurement",
				Value::Json(case.input["measurement"].clone()),
			)?
			.all()
			.await?;
		assert_eq!(
			adjacent.len(),
			1,
			"{edition} decimal predicate matched adjacent rows"
		);
		assert_settings(&adjacent[0], &case.id, &case.output);
	}
	Ok(())
}

/// Checks numeric JSON without converting exact integers into floating point first.
fn assert_settings(record: &ActiveRecord, id: &str, expected: &Map<String, JsonValue>) {
	let mut projection = expected.clone();
	projection.insert("id".into(), JsonValue::String(id.into()));
	let mut actual = record
		.to_json()
		.as_object()
		.expect("record projection")
		.clone();
	for field in ["confidence", "logPosition", "delta", "measurement"] {
		let field_value = actual.remove(field).expect("projected decimal field");
		let expected = projection.remove(field).expect("expected decimal field");
		if let Some(number) = expected.as_f64() {
			assert_eq!(field_value.as_f64(), Some(number), "{field}");
		} else {
			assert_eq!(field_value, expected, "{field}");
		}
	}
	assert_eq!(actual, projection);
}
