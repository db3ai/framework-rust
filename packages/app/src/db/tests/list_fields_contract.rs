//! Cross-edition Notes review lists over the normal Rust field and record APIs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{StringListField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::{validate, Rules};
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	limit: usize,
	defaults: BTreeMap<String, JsonValue>,
	saved_defaults: BTreeMap<String, JsonValue>,
	cases: Vec<Review>,
	legacy: Vec<Review>,
	rejected: Vec<Rejection>,
	requests: Vec<Request>,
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

/// Runs one producer or consumer phase of the shared fixture on its disposable MariaDB schema.
#[tokio::test]
#[ignore = "requires the disposable loopback string list fixture"]
async fn interoperable_string_lists() -> TestResult {
	let raw = std::env::var("DB3_TEST_LIST_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_list_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/list-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_LIST_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares the same mapped review tag fields and defaults over each edition's table.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let suggested = fixture.defaults["suggested"].clone();
	Model::new(
		format!("db3_list_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("tags", StringListField::default())
				.column("review_tags")
				.label("Review tags"),
			Field::new(
				"shortlist",
				StringListField::default().max_items(fixture.limit),
			)
			.column("shortlisted_tags"),
			Field::new(
				"requiredTags",
				StringListField::default()
					.max_items(fixture.limit)
					.truncate(false),
			)
			.column("required_tags")
			.required(),
			Field::new("disabled", StringListField::default().max_items(0)).column("disabled_tags"),
			Field::new("seeded", StringListField::default())
				.column("seeded_tags")
				.default(Value::Json(fixture.defaults["seeded"].clone())),
			Field::new("suggested", StringListField::default())
				.column("suggested_tags")
				.default_factory(move || Value::Json(suggested.clone())),
		],
	)
}

/// Creates reviewed SQL from model definitions and exercises normal record writes and rejections.
async fn write_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let model = review_model("rust", fixture)?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&model)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	{
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &[&model]).await?;
	}
	let initial = model.create(database);
	assert_eq!(initial.to_json()["tags"], json!([]));
	for field in ["seeded", "suggested"] {
		assert_eq!(initial.to_json()[field], fixture.defaults[field]);
	}
	let rules = model.validation_rules(&RequestPolicy::default())?;
	for entry in &fixture.requests {
		let input = JsonValue::Object(
			[(entry.field.clone(), entry.input.clone())]
				.into_iter()
				.collect(),
		);
		let selected = Rules::from([(entry.field.clone(), rules[&entry.field].clone())]);
		let result: Vec<_> = validate(&input, &selected)
			.errors
			.into_iter()
			.map(|error| error.rule)
			.collect();
		assert_eq!(result, entry.rules, "{}", entry.field);
	}
	for entry in &fixture.cases {
		let mut review = model.create(database);
		review.set("id", Value::Text(entry.id.clone()))?;
		for (name, input) in &entry.input {
			review.set(name, Value::Json(input.clone()))?;
		}
		review.save().await?;
	}
	let first = Value::Text(fixture.cases[0].id.clone());
	for failure in &fixture.rejected {
		let mut review = model
			.query(database)
			.where_eq("id", first.clone())?
			.first_or_fail()
			.await?;
		let before = review.to_json();
		let result = review
			.set(&failure.field, Value::Json(failure.input.clone()))
			.map(|_| ());
		let (result, code) = if failure.code == "maxItems" {
			result?;
			(review.save().await.map(|_| ()), "maxItems")
		} else {
			assert_eq!(review.to_json(), before);
			(result, "json")
		};
		assert!(matches!(
			result,
			Err(DbError::Fields(errors)) if errors.iter().any(|error| error.field == failure.field && error.code == code)
		));
		assert_eq!(
			model
				.query(database)
				.where_eq("id", first.clone())?
				.first_or_fail()
				.await?
				.to_json(),
			before,
		);
	}
	Ok(())
}

/// Exercises reciprocal reads and equality, membership, legacy limits and SQL NULL queries.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let [array, delimited, textual, empty] = &fixture.cases[..] else {
		return Err("unexpected string list fixture size".into());
	};
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		for entry in fixture.cases.iter().chain(&fixture.legacy) {
			let review = model
				.query(database)
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			let public = review.to_json();
			for (field, fallback) in &fixture.saved_defaults {
				assert_eq!(
					&public[field],
					entry.output.get(field).unwrap_or(fallback),
					"{edition} {} {field}",
					entry.id
				);
			}
		}
		let query = model.query(database);
		let loaded = query
			.clone()
			.where_eq("id", Value::Text(textual.id.clone()))?
			.first_or_fail()
			.await?;
		let tags = loaded
			.get("tags")?
			.cloned()
			.ok_or("expected loaded review tags")?;
		let matched = query
			.clone()
			.where_eq("tags", tags)?
			.first_or_fail()
			.await?;
		assert_eq!(matched.to_json()["id"], textual.id);
		let shortlisted = query
			.clone()
			.where_eq(
				"shortlist",
				Value::Json(delimited.input["shortlist"].clone()),
			)?
			.first_or_fail()
			.await?;
		assert_eq!(shortlisted.to_json()["id"], delimited.id);
		let strict = query
			.clone()
			.where_eq("requiredTags", Value::Text("one,two,three".into()))?
			.first_or_fail()
			.await?;
		assert_eq!(strict.to_json()["id"], fixture.legacy[0].id);
		let empty_list = query
			.clone()
			.where_eq("id", Value::Text(empty.id.clone()))?
			.where_eq("tags", Value::Null)?
			.first_or_fail()
			.await?;
		assert_eq!(empty_list.to_json()["id"], empty.id);
		let null_row = query.clone().where_null("tags")?.first_or_fail().await?;
		assert_eq!(null_row.to_json()["id"], fixture.legacy[2].id);
		let matches: Vec<_> = query
			.where_in(
				"tags",
				vec![
					Value::Json(array.input["tags"].clone()),
					Value::Json(textual.input["tags"].clone()),
				],
			)?
			.order_by("id", false)?
			.all()
			.await?
			.iter()
			.map(|record| record.to_json()["id"].clone())
			.collect();
		assert_eq!(matches, [json!(array.id), json!(textual.id)]);
	}
	Ok(())
}
