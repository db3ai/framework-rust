//! Shared Notes review addresses through model, migration and query APIs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{EmailField, UlidField};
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
	limited_width: usize,
	limited_maximum: usize,
	defaults: BTreeMap<String, String>,
	saved_defaults: BTreeMap<String, JsonValue>,
	long_address: LongAddress,
	cases: Vec<Review>,
	legacy: Vec<Review>,
	requests: Vec<Request>,
	rejected: Vec<Rejection>,
	lookups: Vec<Lookup>,
}

#[derive(Deserialize)]
struct LongAddress {
	id: String,
	local: String,
	repeat: usize,
	suffix: String,
}

impl LongAddress {
	/// Constructs an address at the maximum length accepted by the model field.
	fn input(&self) -> String {
		self.local.repeat(self.repeat) + &self.suffix
	}
}

#[derive(Deserialize)]
struct Review {
	id: String,
	#[serde(default)]
	input: BTreeMap<String, JsonValue>,
	output: BTreeMap<String, JsonValue>,
}

#[derive(Deserialize)]
struct Request {
	field: String,
	input: JsonValue,
	rules: Vec<String>,
}

#[derive(Deserialize)]
struct Rejection {
	field: String,
	input: JsonValue,
	code: String,
}

#[derive(Deserialize)]
struct Lookup {
	field: String,
	input: JsonValue,
	ids: Vec<String>,
}

/// Runs one producer or consumer phase inside the disposable MariaDB schema.
#[tokio::test]
#[ignore = "requires the disposable loopback email field fixture"]
async fn interoperable_email_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_EMAIL_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_email_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/email-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_EMAIL_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares optional and required review addresses alongside their case and default policies.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let suggested = fixture.defaults["suggested"].clone();
	Model::new(
		format!("db3_email_review_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("contact", EmailField::default())
				.column("contact_email")
				.required()
				.label("Review contact"),
			Field::new("backup", EmailField::default().max_length(90)).column("backup_email"),
			Field::new(
				"casePreserving",
				EmailField::default().storage_length(40).lowercase(false),
			)
			.column("case_email"),
			Field::new(
				"verbatim",
				EmailField::default().trim(false).lowercase(false),
			)
			.column("verbatim_email"),
			Field::new(
				"limited",
				EmailField::default()
					.storage_length(fixture.limited_width)
					.max_length(fixture.limited_maximum),
			)
			.column("limited_email")
			.required(),
			Field::new("seeded", EmailField::default())
				.column("seeded_email")
				.default(Value::Text(fixture.defaults["seeded"].clone())),
			Field::new("suggested", EmailField::default())
				.column("suggested_email")
				.default_factory(move || Value::Text(suggested.clone())),
		],
	)
}

/// Checks raw request validation and persists normal, optional, and normalized addresses.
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
		assert_eq!(initial.get(field), Some(expected), "{field} default");
	}
	let rules = model.validation_rules(&RequestPolicy::default())?;
	let long = Request {
		field: "contact".into(),
		input: json!(fixture.long_address.input()),
		rules: vec!["email".into()],
	};
	for entry in fixture.requests.iter().chain(std::iter::once(&long)) {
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
		if entry.id == fixture.long_address.id {
			review.set("contact", Value::Text(fixture.long_address.input()))?;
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
			matches!(result, Err(DbError::Fields(ref errors)) if errors.iter().any(|error| error.field == rejection.field && error.code == code)),
			"{} should return {code}, got {result:?}",
			rejection.field
		);
		assert_eq!(query.clone().first_or_fail().await?.to_json(), before);
	}
	Ok(())
}

/// Reads exact stored addresses and compares lookups against every writer's rows.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	let [first, second, ..] = &fixture.cases[..] else {
		return Err("unexpected email fixture size".into());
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
			let mut expected = fixture.saved_defaults.clone();
			expected.extend(entry.output.clone());
			if entry.id == fixture.long_address.id {
				expected.insert(
					"contact".into(),
					json!(fixture.long_address.input().to_lowercase()),
				);
			}
			for (field, value) in expected {
				assert_eq!(
					public.get(&field),
					Some(&value),
					"{edition} {} {field}",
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
		let address = loaded
			.get("contact")?
			.cloned()
			.ok_or("expected loaded contact")?;
		let rows = query
			.clone()
			.where_in(
				"contact",
				vec![address, Value::Json(second.input["contact"].clone())],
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
