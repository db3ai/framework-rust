//! Shared Notes URL field behavior through the Rust model, migration and query APIs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{UlidField, UrlField};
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
	narrow_length: usize,
	defaults: BTreeMap<String, String>,
	saved_defaults: BTreeMap<String, JsonValue>,
	cases: Vec<Review>,
	legacy: Vec<Review>,
	rejected: Vec<Rejection>,
	requests: Vec<Request>,
	lookups: Vec<Lookup>,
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

/// Executes one phase of the shared URL fixture within its disposable MariaDB schema.
#[tokio::test]
#[ignore = "requires the disposable loopback URL field fixture"]
async fn interoperable_url_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_URL_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_url_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/url-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_URL_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares Notes review links and app defaults for a producer's persisted rows.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let suggested = fixture.defaults["suggested"].clone();
	Model::new(
		format!("db3_url_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("target", UrlField::default())
				.column("target_url")
				.required()
				.label("Review target"),
			Field::new("source", UrlField::default()).column("source_url"),
			Field::new(
				"localPreview",
				UrlField::default()
					.default_protocol("http://")
					.require_public_hostname(false),
			)
			.column("local_preview_url"),
			Field::new("archive", UrlField::default().allowed_protocols(["ftp:"]))
				.column("archive_url"),
			Field::new(
				"shortLink",
				UrlField::default().max_length(fixture.narrow_length),
			)
			.column("short_url"),
			Field::new("verbatim", UrlField::default().trim(false)).column("verbatim_url"),
			Field::new("seeded", UrlField::default())
				.column("seeded_url")
				.default(Value::Text(fixture.defaults["seeded"].clone())),
			Field::new("suggested", UrlField::default())
				.column("suggested_url")
				.default_factory(move || Value::Text(suggested.clone())),
			Field::new("favicon", UrlField::default())
				.column("favicon_url")
				.default(Value::Text(fixture.defaults["favicon"].clone())),
		],
	)
}

/// Applies the model schema, saves samples and verifies that invalid writes preserve the row.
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
	let initial = model.create(database).to_json();
	for (field, expected) in &fixture.saved_defaults {
		assert_eq!(&initial[field], expected, "{field} default");
		assert!(initial.get(field).is_some());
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
		for (name, input) in &entry.input {
			review.set(name, Value::Json(input.clone()))?;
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
		assert!(
			matches!(
				result,
				Err(DbError::Fields(errors)) if errors.iter().any(|error| error.field == rejection.field && error.code == code)
			),
			"{} should return {code}",
			rejection.field
		);
		assert_eq!(query.clone().first_or_fail().await?.to_json(), before);
	}
	Ok(())
}

/// Checks raw hydration and canonical predicates over rows from each edition.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let [first, second, ..] = &fixture.cases[..] else {
		return Err("unexpected URL fixture size".into());
	};
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		let query = model.query(database);
		for entry in fixture.cases.iter().chain(&fixture.legacy) {
			let review = query
				.clone()
				.where_eq("id", Value::Text(entry.id.clone()))?
				.first_or_fail()
				.await?;
			let public = review.to_json();
			for (field, fallback) in &fixture.saved_defaults {
				let expected = entry.output.get(field).unwrap_or(fallback);
				assert_eq!(
					public.get(field),
					Some(expected),
					"{edition} {} {field}",
					entry.id
				);
			}
			assert_eq!(
				public["target"], entry.output["target"],
				"{edition} {} target",
				entry.id
			);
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
		let target = loaded
			.get("target")?
			.cloned()
			.ok_or("expected loaded target URL")?;
		let rows = query
			.clone()
			.where_in(
				"target",
				vec![target, Value::Json(second.input["target"].clone())],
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
