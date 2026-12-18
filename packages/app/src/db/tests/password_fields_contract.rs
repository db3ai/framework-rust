//! Shared private credential lifecycle using the model and migration APIs.

use std::{env, fs::File, path::PathBuf, sync::Arc};

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{PasswordField, PasswordState, StringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::{Rule, validate};
use serde::Deserialize;
use serde_json::json;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	min_length: usize,
	hash_width: u32,
	original: String,
	trimmed: String,
	short: String,
	replacement: String,
	cancelled: String,
	backup: String,
}

/// Runs one phase of the credential agreement on an isolated loopback database.
#[tokio::test]
#[ignore = "requires the disposable loopback password fixture"]
async fn interoperable_password_fields() -> TestResult {
	let url = env::var("DB3_TEST_PASSWORD_FIELDS_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_password_"));
	let contracts = PathBuf::from(env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let fixture: Fixture = serde_json::from_reader(File::open(
		contracts.join("fixtures/password-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&url, 3).await?;
	let result = match env::var("DB3_TEST_PASSWORD_FIELDS_PHASE")?.as_str() {
		"write" => write_reviews(&database, &fixture).await,
		"read" => read_reviews(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.pool().close().await;
	result
}

/// Declares private model fields independently of any auth service or session table.
fn review_model(edition: &str, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	let mut password = Field::new(
		"password",
		PasswordField::default()
			.min_length(fixture.min_length)
			.length(fixture.hash_width),
	)
	.column("review_hash")
	.required();
	password.options.hidden = false;
	Model::new(
		format!("db3_password_reviews_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("marker", StringField::new(64))
				.required()
				.unique()
				.fillable(false),
			password,
			Field::new("backup", PasswordField::default()).column("backup_hash"),
		],
	)
}

/// Writes valid credentials, checks cancellation, and retries a database-rejected save.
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
	assert_request_rules(&model, fixture)?;
	let mut missing = model.create(database);
	missing.set("marker", Value::Text("invalid".into()))?;
	assert_password_failure(missing.save().await, "required");
	missing.set("password", Value::Text(fixture.short.clone()))?;
	assert_password_failure(missing.save().await, "minLength");

	let mut main = model.create(database);
	main.set("marker", Value::Text("review".into()))?
		.fill([("password".into(), Value::Text(fixture.original.clone()))].into())?;
	let mut occupied = model.create(database);
	occupied.set("marker", Value::Text("used".into()))?.fill(
		[
			("password".into(), Value::Text(fixture.original.clone())),
			("backup".into(), Value::Text(fixture.backup.clone())),
		]
		.into(),
	)?;
	assert_private(&main)?;
	assert!(!verifies(&main, "password", &fixture.original).await?);
	main.save().await?;
	occupied.save().await?;
	assert!(verifies(&main, "password", &fixture.original).await?);
	assert!(!verifies(&main, "password", &fixture.trimmed).await?);
	assert!(verifies(&occupied, "backup", &fixture.backup).await?);
	occupied
		.set("backup", Value::Text(String::new()))?
		.save()
		.await?;
	assert!(verifies(&occupied, "backup", &fixture.backup).await?);

	let id = main.get("id")?.ok_or("saved review has no ID")?.clone();
	let lookup = model.query(database).where_eq("id", id)?;
	let mut projection = lookup
		.clone()
		.select(&["id", "marker"])?
		.first_or_fail()
		.await?;
	assert!(!verifies(&projection, "password", &fixture.original).await?);
	projection
		.set("marker", Value::Text("projected".into()))?
		.save()
		.await?;

	main.set("password", Value::Text(fixture.cancelled.clone()))?
		.set("marker", Value::Text("used".into()))?;
	assert_duplicate_marker(main.save().await);
	assert!(verifies(&main, "password", &fixture.original).await?);
	assert!(!verifies(&main, "password", &fixture.cancelled).await?);
	main.set("password", Value::Null)?
		.set("marker", Value::Text("cancelled".into()))?
		.save()
		.await?;
	assert!(verifies(&main, "password", &fixture.original).await?);
	assert!(!verifies(&main, "password", &fixture.cancelled).await?);

	let mut stale = lookup.first_or_fail().await?;
	main.set("password", Value::Text(fixture.replacement.clone()))?
		.set("marker", Value::Text("used".into()))?;
	assert_duplicate_marker(main.save().await);
	assert!(verifies(&main, "password", &fixture.original).await?);
	main.set("marker", Value::Text("confirmed".into()))?
		.save()
		.await?;
	assert!(verifies(&main, "password", &fixture.replacement).await?);
	stale
		.set("password", Value::Text(String::new()))?
		.set("marker", Value::Text("rotated".into()))?
		.save()
		.await?;
	Ok(())
}

/// Checks the explicit private request policy against the raw input lengths.
fn assert_request_rules(model: &Model, fixture: &Fixture) -> TestResult {
	assert!(
		model
			.validation_rules(&RequestPolicy::default())?
			.is_empty()
	);
	let rules = model.validation_rules(&RequestPolicy {
		include_hidden: true,
		fillable: Some(["password".into(), "backup".into()].into()),
		..RequestPolicy::default()
	})?;
	assert!(matches!(
		rules["password"].as_slice(),
		[Rule::Required, Rule::String, Rule::MinLength(n)] if *n == fixture.min_length
	));
	assert!(matches!(
		rules["backup"].as_slice(),
		[Rule::Nullable, Rule::String, Rule::MinLength(12)]
	));
	assert!(
		validate(&json!({"password": fixture.original}), &rules)
			.errors
			.is_empty()
	);
	assert!(
		!validate(&json!({"password": fixture.trimmed}), &rules)
			.errors
			.is_empty()
	);
	Ok(())
}

/// Requires a field error without displaying any credential in a failed test.
fn assert_password_failure(result: Result<&mut ActiveRecord, DbError>, expected: &str) {
	assert!(matches!(
		result,
		Err(DbError::Fields(errors))
			if errors.len() == 1 && errors[0].field == "password" && errors[0].code == expected
	));
}

/// Requires the deliberate collision to be acknowledged by the database.
fn assert_duplicate_marker(result: Result<&mut ActiveRecord, DbError>) {
	assert!(matches!(
		result,
		Err(DbError::Sql(sqlx::Error::Database(error))) if error.is_unique_violation()
	));
}

/// Asserts private state stays out of public model data.
fn assert_private(record: &ActiveRecord) -> TestResult {
	let projected = record.to_json();
	for field in ["password", "backup"] {
		assert!(matches!(record.get(field)?, None | Some(Value::Null)));
		assert!(projected.get(field).is_none());
	}
	Ok(())
}

/// Verifies against the bound credential and keeps pending data private.
async fn verifies(record: &ActiveRecord, name: &str, plaintext: &str) -> TestResult<bool> {
	let field = record
		.bound_field(name)?
		.as_any()
		.downcast_ref::<PasswordState>()
		.ok_or("wrong bound field type")?;
	Ok(field.verify_password(plaintext).await?)
}

/// Reads and verifies both credential columns in every edition's rows.
async fn read_reviews(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let model = review_model(edition, fixture)?;
		assert!(
			model
				.query(database)
				.where_eq("password", Value::Text(fixture.original.clone()))
				.is_err()
		);
		let rotated = model
			.query(database)
			.where_eq("marker", Value::Text("rotated".into()))?
			.first_or_fail()
			.await?;
		assert_private(&rotated)?;
		assert!(
			verifies(&rotated, "password", &fixture.replacement).await?,
			"{edition}"
		);
		assert!(
			!verifies(&rotated, "password", &fixture.original).await?,
			"{edition}"
		);
		assert!(
			!verifies(&rotated, "backup", &fixture.backup).await?,
			"{edition}"
		);
		let occupied = model
			.query(database)
			.where_eq("marker", Value::Text("used".into()))?
			.first_or_fail()
			.await?;
		assert_private(&occupied)?;
		assert!(
			verifies(&occupied, "password", &fixture.original).await?,
			"{edition}"
		);
		assert!(
			verifies(&occupied, "backup", &fixture.backup).await?,
			"{edition}"
		);
	}
	Ok(())
}
