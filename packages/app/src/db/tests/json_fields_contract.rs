//! Shared Notes review JSON field tests over disposable MariaDB storage.

use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{JsonField, JsonStringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{Database, DbError, Field, Model, Value};
use serde::Deserialize;
use serde_json::{json, Map, Value as JsonValue};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	defaults: Defaults,
	updated_settings: JsonValue,
	large_report: LargeReport,
	cases: Vec<ReviewCase>,
	legacy: ReviewCase,
	invalid_legacy: InvalidLegacy,
	document_lookup: DocumentLookup,
	rejected: Vec<Rejected>,
}

#[derive(Deserialize)]
struct Defaults {
	settings: JsonValue,
	checkpoint: JsonValue,
	report: String,
}

#[derive(Deserialize)]
struct LargeReport {
	unit: String,
	repeat: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReviewCase {
	id: String,
	#[serde(default)]
	input: Map<String, JsonValue>,
	output: Map<String, JsonValue>,
	#[serde(default)]
	large_report: bool,
}

#[derive(Deserialize)]
struct InvalidLegacy {
	id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DocumentLookup {
	id: String,
	legacy: String,
	legacy_reordered: String,
	legacy_spaced: String,
	input: String,
	equivalent: String,
	reordered: String,
	#[serde(rename = "decodedID")]
	decoded_id: String,
	decoded_input: JsonValue,
}

const REVIEW_FIELDS: [&str; 4] = ["settings", "outcome", "checkpoint", "report"];

#[derive(Deserialize)]
struct Rejected {
	field: String,
	input: JsonValue,
	code: String,
}

/// Runs the public Rust JSON fields as a writer and reader of the shared fixture.
#[tokio::test]
#[ignore = "requires the disposable loopback JSON field database"]
async fn interoperable_json_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_JSON_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_json_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/json-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	assert!(fixture.cases.len() >= 5);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_JSON_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Builds an edition's review model using native JSON, TEXT and LONGTEXT columns.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let initial_checkpoint = fixture.defaults.checkpoint.clone();
	Model::new(
		format!("db3_json_reviews_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("settings", JsonField::default())
				.column("settings_doc")
				.required()
				.default(Value::Json(fixture.defaults.settings.clone())),
			Field::new("outcome", JsonStringField::default()).column("review_result"),
			Field::new("checkpoint", JsonStringField::text())
				.column("checkpoint_doc")
				.default_factory(move || Value::Json(initial_checkpoint.clone())),
			Field::new("report", JsonStringField::long_text())
				.column("report_doc")
				.default(Value::Text(fixture.defaults.report.clone())),
		],
	)
}

/// Maps document-string fixture input to the field's textual assignment path.
fn document_input(input: JsonValue) -> Value {
	match input {
		JsonValue::String(text) => Value::Text(text),
		decoded => Value::Json(decoded),
	}
}

/// Supplies enough structured JSON to distinguish LONGTEXT storage from TEXT.
fn large_report(fixture: &Fixture) -> JsonValue {
	json!({ "evidence": fixture.large_report.unit.repeat(fixture.large_report.repeat) })
}

/// Applies model DDL and checks preserved defaults and validation before SQL updates.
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
	let independent = model.create(database);
	for (index, entry) in fixture.cases.iter().enumerate() {
		let mut review = model.create(database);
		review.set("id", Value::Text(entry.id.clone()))?;
		for (field, input) in &entry.input {
			review.set(field, document_input(input.clone()))?;
		}
		if entry.large_report {
			review.set("report", Value::Json(large_report(fixture)))?;
		}
		review.save().await?;
		if index == 0 {
			review.set("settings", Value::Json(fixture.updated_settings.clone()))?;
			review.save().await?;
		}
	}
	let mut lookup = model.create(database);
	lookup.set("id", Value::Text(fixture.document_lookup.id.clone()))?;
	for field in REVIEW_FIELDS {
		lookup.set(field, Value::Text(fixture.document_lookup.input.clone()))?;
	}
	lookup.save().await?;
	let mut decoded = model.create(database);
	decoded.set(
		"id",
		Value::Text(fixture.document_lookup.decoded_id.clone()),
	)?;
	for field in REVIEW_FIELDS {
		decoded.set(
			field,
			Value::Json(fixture.document_lookup.decoded_input.clone()),
		)?;
	}
	decoded.save().await?;
	assert_eq!(independent.to_json()["settings"], fixture.defaults.settings);
	for rejected in &fixture.rejected {
		let mut review = model
			.query(database)
			.where_eq("id", Value::Text(fixture.cases[0].id.clone()))?
			.first_or_fail()
			.await?;
		let assigned = review
			.set(&rejected.field, document_input(rejected.input.clone()))
			.map(|_| ());
		let stored = match assigned {
			Ok(()) => review.save().await.map(|_| ()),
			Err(error) => Err(error),
		};
		match stored {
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

/// Reads values written by each edition and queries serialized values via the field itself.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		for entry in fixture.cases.iter().chain([&fixture.legacy]) {
			let review = model
				.query(database)
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			let mut expected = entry.output.clone();
			expected.insert("id".into(), entry.id.clone().into());
			if entry.large_report {
				expected.insert("report".into(), large_report(fixture));
			}
			assert_eq!(
				review.to_json(),
				JsonValue::Object(expected),
				"{edition} {}",
				entry.id
			);
		}
		for (index, input) in [
			document_input(fixture.cases[0].input["outcome"].clone()),
			Value::Text("\"accepted\"".into()),
			Value::Boolean(false),
		]
		.into_iter()
		.enumerate()
		{
			let matched = model
				.query(database)
				.where_eq("outcome", input)?
				.first_or_fail()
				.await?;
			assert_eq!(
				matched.to_json()["id"],
				fixture.cases[index].id,
				"{edition}"
			);
		}
		let sql_null = model
			.query(database)
			.where_eq("id", Value::Text(fixture.cases[1].id.clone()))?
			.where_eq("checkpoint", Value::Text("null".into()))?
			.first_or_fail()
			.await?;
		assert_eq!(
			sql_null.to_json()["checkpoint"],
			fixture.defaults.checkpoint,
			"{edition}"
		);
		check_document_lookups(&model, database, &fixture.document_lookup).await?;
		let invalid = model
			.query(database)
			.where_eq("id", Value::Text(fixture.invalid_legacy.id.clone()))?
			.first_or_fail()
			.await;
		assert!(
			matches!(invalid, Err(DbError::Fields(errors)) if errors.iter().any(|error| error.field == "report" && error.code == "json")),
			"{edition} read an invalid legacy report"
		);
	}
	Ok(())
}

/// Checks serialized equality and membership against new and legacy review rows.
async fn check_document_lookups(
	model: &Arc<Model>,
	database: &Database,
	lookup: &DocumentLookup,
) -> TestResult {
	let original = model
		.query(database)
		.where_eq("id", Value::Text(lookup.id.clone()))?
		.first_or_fail()
		.await?;
	let reordered = model
		.query(database)
		.where_eq("id", Value::Text(lookup.legacy_reordered.clone()))?
		.first_or_fail()
		.await?;
	let decoded = model
		.query(database)
		.where_eq("id", Value::Text(lookup.decoded_id.clone()))?
		.first_or_fail()
		.await?;
	for field in REVIEW_FIELDS {
		let candidates = model
			.query(database)
			.select(&["id"])?
			.order_by("id", false)?;
		let equal = candidates
			.clone()
			.where_eq(field, Value::Text(lookup.equivalent.clone()))?
			.all()
			.await?;
		assert_eq!(
			review_ids(&equal),
			json!([lookup.id, lookup.legacy]),
			"{field}"
		);
		let either = candidates
			.clone()
			.where_in(
				field,
				vec![
					Value::Text(lookup.input.clone()),
					Value::Text(lookup.reordered.clone()),
				],
			)?
			.all()
			.await?;
		assert_eq!(
			review_ids(&either),
			json!([lookup.id, lookup.legacy, lookup.legacy_reordered]),
			"{field}"
		);
		let count = model
			.query(database)
			.where_eq("id", Value::Text(lookup.legacy_spaced.clone()))?
			.where_eq(field, Value::Text(lookup.input.clone()))?
			.count()
			.await?;
		assert_eq!(
			count, 0,
			"{field} matched a differently serialized legacy row"
		);
		let original_value = original
			.get(field)?
			.cloned()
			.ok_or("reloaded field is missing")?;
		let reordered_value = reordered
			.get(field)?
			.cloned()
			.ok_or("reloaded field is missing")?;
		let decoded_value = decoded
			.get(field)?
			.cloned()
			.ok_or("reloaded field is missing")?;
		let loaded = candidates
			.clone()
			.where_eq(field, original_value.clone())?
			.all()
			.await?;
		assert_eq!(
			review_ids(&loaded),
			json!([lookup.id, lookup.legacy]),
			"{field} reloaded equality"
		);
		let membership = candidates
			.clone()
			.where_in(field, vec![original_value, reordered_value, decoded_value])?
			.all()
			.await?;
		assert_eq!(
			review_ids(&membership),
			json!([
				lookup.id,
				lookup.legacy,
				lookup.legacy_reordered,
				lookup.decoded_id
			]),
			"{field} reloaded membership"
		);
		let mapped = candidates
			.where_eq(field, Value::Json(lookup.decoded_input.clone()))?
			.first_or_fail()
			.await?;
		assert_eq!(
			mapped.to_json()["id"],
			lookup.decoded_id,
			"{field} decoded map"
		);
	}
	Ok(())
}

/// Projects primary keys in query order for the shared fixture assertions.
fn review_ids(rows: &[db3_app::db::ActiveRecord]) -> JsonValue {
	rows.iter().map(|row| row.to_json()["id"].clone()).collect()
}
