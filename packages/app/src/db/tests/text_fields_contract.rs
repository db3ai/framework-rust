//! Shared Notes text fields through the Rust model, migration and query APIs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{StringField, TextField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::{Rules, validate};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	title_length: usize,
	title_limit: usize,
	body_limit: usize,
	defaults: BTreeMap<String, String>,
	saved_defaults: BTreeMap<String, JsonValue>,
	large_text: LargeText,
	cases: Vec<Review>,
	legacy: Vec<Review>,
	rejected: Vec<Rejection>,
	requests: Vec<Request>,
	lookups: Vec<Lookup>,
}

#[derive(Deserialize)]
struct LargeText {
	id: String,
	unit: String,
	count: usize,
}

#[derive(Deserialize)]
struct Review {
	id: String,
	#[serde(default)]
	input: BTreeMap<String, JsonValue>,
	output: BTreeMap<String, JsonValue>,
}

#[derive(Deserialize)]
struct Rejection {
	field: String,
	input: JsonValue,
	code: String,
}

#[derive(Deserialize)]
struct Request {
	field: String,
	input: JsonValue,
	rules: Vec<String>,
}

#[derive(Deserialize)]
struct Lookup {
	field: String,
	input: JsonValue,
	ids: Vec<String>,
}

/// Executes one producer or consumer phase against a disposable MariaDB.
#[tokio::test]
#[ignore = "requires the disposable loopback text field fixture"]
async fn interoperable_text_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_TEXT_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_text_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/text-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_TEXT_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Binds independent text storage and validation limits to each producer's table.
fn review_model(
	edition: &str,
	fixture: &Fixture,
	seeded_limit: Option<usize>,
) -> Result<Arc<Model>, DbError> {
	let suggested = fixture.defaults["suggested"].clone();
	let mut seeded = StringField::new(36);
	if let Some(limit) = seeded_limit {
		seeded = seeded.max_length(limit);
	}
	Model::new(
		format!("db3_text_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new(
				"title",
				StringField::new(fixture.title_length).max_length(fixture.title_limit),
			)
			.column("review_title")
			.required()
			.label("Review title"),
			Field::new("body", TextField::default().max_length(fixture.body_limit))
				.column("review_body")
				.required(),
			Field::new("verbatim", TextField::default().trim(false)).column("quote_text"),
			Field::new("seeded", seeded)
				.column("seeded_label")
				.default(Value::Text(fixture.defaults["seeded"].clone())),
			Field::new("suggested", StringField::new(40))
				.column("suggested_label")
				.default_factory(move || Value::Text(suggested.clone())),
			Field::new("draft", TextField::default())
				.column("draft_body")
				.default(Value::Text(fixture.defaults["draft"].clone())),
			Field::new("report", TextField::default()).column("report_body"),
			Field::new("emptyOnly", StringField::new(0)).column("empty_label"),
		],
	)
}

/// Persists normal and large review values, and checks rejected updates and raw request rules.
async fn write_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let tightened = fixture.defaults["seeded"].encode_utf16().count() - 1;
	let strict = review_model("rust", fixture, Some(tightened))?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&strict)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	let mut invalid_default = strict.create(database);
	invalid_default
		.set("title", Value::Text("Notes".into()))?
		.set("body", Value::Text("Review".into()))?;
	assert_field_error(
		invalid_default.save().await.map(|_| ()),
		"seeded",
		"maxLength",
	);

	let model = review_model("rust", fixture, None)?;
	{
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &[&model]).await?;
	}
	let initial = model.create(database).to_json();
	for (field, expected) in &fixture.saved_defaults {
		assert_eq!(initial.get(field), Some(expected), "{field} default");
	}
	let rules = model.validation_rules(&RequestPolicy::default())?;
	for entry in &fixture.requests {
		let input = JsonValue::Object(
			[(entry.field.clone(), entry.input.clone())]
				.into_iter()
				.collect(),
		);
		let selected = Rules::from([(entry.field.clone(), rules[&entry.field].clone())]);
		let failures: Vec<_> = validate(&input, &selected)
			.errors
			.into_iter()
			.map(|error| error.rule)
			.collect();
		assert_eq!(failures, entry.rules, "{} {}", entry.field, entry.input);
	}
	for entry in &fixture.cases {
		let mut review = model.create(database);
		review.set("id", Value::Text(entry.id.clone()))?;
		for (name, value) in &entry.input {
			review.set(name, Value::Json(value.clone()))?;
		}
		if entry.id == fixture.large_text.id {
			review.set(
				"report",
				Value::Text(fixture.large_text.unit.repeat(fixture.large_text.count)),
			)?;
		}
		review.save().await?;
	}
	let query = model
		.query(database)
		.where_eq("id", Value::Text(fixture.cases[0].id.clone()))?;
	for rejection in &fixture.rejected {
		let mut review = query.clone().first_or_fail().await?;
		let before = review.to_json();
		let assignment = review
			.set(&rejection.field, Value::Json(rejection.input.clone()))
			.map(|_| ());
		let (result, code) = if rejection.code == "coercion" {
			assert_eq!(review.to_json(), before);
			(assignment, "string")
		} else {
			assignment?;
			(review.save().await.map(|_| ()), rejection.code.as_str())
		};
		assert_field_error(result, &rejection.field, code);
		assert_eq!(query.clone().first_or_fail().await?.to_json(), before);
	}
	Ok(())
}

/// Requires the appropriate field error before a failed write can pass the fixture.
fn assert_field_error(result: Result<(), DbError>, field: &str, code: &str) {
	assert!(
		matches!(result, Err(DbError::Fields(ref errors)) if errors.iter().any(|error| error.field == field && error.code == code)),
		"{field} should return {code}, got {result:?}"
	);
}

/// Checks loaded values and query conversion against the rows saved by every framework.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let [first, second, ..] = &fixture.cases[..] else {
		return Err("unexpected text fixture size".into());
	};
	let report = JsonValue::String(fixture.large_text.unit.repeat(fixture.large_text.count));
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture, None)?;
		let query = model.query(database);
		for entry in fixture.cases.iter().chain(&fixture.legacy) {
			let review = query
				.clone()
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			let public = review.to_json();
			let mut expected = fixture.saved_defaults.clone();
			expected.extend(entry.output.clone());
			if entry.id == fixture.large_text.id {
				expected.insert("report".into(), report.clone());
			}
			for (field, value) in expected {
				assert!(
					public.get(&field) == Some(&value),
					"{edition} {} {field} did not match",
					entry.id
				);
			}
		}
		for lookup in &fixture.lookups {
			let rows = query
				.clone()
				.where_eq(&lookup.field, Value::Json(lookup.input.clone()))?
				.order_by("id", false)?
				.all()
				.await?;
			let ids: Vec<_> = rows.iter().map(|row| row.to_json()["id"].clone()).collect();
			assert_eq!(
				ids,
				lookup.ids.iter().map(|id| json!(id)).collect::<Vec<_>>(),
				"{edition} {}",
				lookup.field
			);
		}
		let loaded = query
			.clone()
			.where_eq("id", Value::Text(first.id.clone()))?
			.first_or_fail()
			.await?;
		let title = loaded
			.get("title")?
			.cloned()
			.ok_or("expected loaded title")?;
		let rows = query
			.clone()
			.where_in(
				"title",
				vec![title, Value::Json(second.input["title"].clone())],
			)?
			.order_by("id", false)?
			.all()
			.await?;
		let ids: Vec<_> = rows.iter().map(|row| row.to_json()["id"].clone()).collect();
		assert_eq!(ids, [json!(first.id), json!(second.id)]);
		let null_row = query
			.where_null("seeded")?
			.order_by("id", false)?
			.first_or_fail()
			.await?;
		assert_eq!(null_row.to_json()["id"], second.id);
	}
	Ok(())
}
