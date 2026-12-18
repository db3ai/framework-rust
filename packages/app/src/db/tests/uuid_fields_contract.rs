//! Shared workspace and run identity checks against isolated MariaDB storage.

use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::fields::{CharUuidField, LinkField, StringField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::validate;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	workspace: WorkspaceFixture,
	run: RunFixture,
	defaults: Defaults,
	legacy: Legacy,
	rejected: Vec<Rejected>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceFixture {
	name: String,
	renamed: String,
	imported_name: String,
	imported_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunFixture {
	name: String,
	external_id: String,
	external_input: String,
}

#[derive(Deserialize)]
struct Defaults {
	literal: String,
	factory: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Legacy {
	id: String,
	name: String,
	external_id: String,
	strict_id: String,
}

#[derive(Deserialize)]
struct Rejected {
	field: String,
	input: JsonValue,
	code: String,
}

/// Exercises committed UUID storage, validation and cross-edition reads using normal model APIs.
#[tokio::test]
#[ignore = "requires the disposable loopback UUID field database"]
async fn interoperable_uuid_fields() -> TestResult {
	let raw = std::env::var("DB3_TEST_UUID_FIELDS_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_uuid_"));
	let contracts = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(
		PathBuf::from(contracts).join("fixtures/uuid-fields-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&raw, 3).await?;
	let result = match std::env::var("DB3_TEST_UUID_FIELDS_PHASE")?.as_str() {
		"write" => write_workspaces(&database, &fixture).await,
		"read" => read_workspaces(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Declares the shared workspace and its related run over one producer's schema.
fn workspace_models(edition: &str, fixture: &Fixture) -> Result<(Arc<Model>, Arc<Model>), DbError> {
	let workspace = Model::new(
		format!("db3_uuid_workspaces_{edition}"),
		"id",
		vec![
			Field::new("id", CharUuidField::default().generate_v4()).column("workspace_key"),
			Field::new("name", StringField::new(64)).required().unique(),
		],
	)?;
	let linked = Arc::clone(&workspace);
	let session = fixture.defaults.factory.clone();
	let run = Model::new(
		format!("db3_uuid_runs_{edition}"),
		"id",
		vec![
			Field::new("id", CharUuidField::default().generate_v4()),
			Field::new("name", StringField::new(64)).required().unique(),
			Field::new("workspaceKey", CharUuidField::default())
				.column("source_workspace_key")
				.required()
				.indexed(),
			Field::new("workspace", LinkField::new(move || Arc::clone(&linked)))
				.column("workspace_ref")
				.required(),
			Field::new("externalId", CharUuidField::default().length(40)).column("external_id"),
			Field::new(
				"strictId",
				CharUuidField::default()
					.length(40)
					.max_length(40)
					.trim(false),
			)
			.column("strict_id"),
			Field::new("correlation", CharUuidField::default())
				.column("correlation_id")
				.default(Value::Text(fixture.defaults.literal.clone())),
			Field::new("session", CharUuidField::default())
				.column("session_id")
				.default_factory(move || Value::Text(session.clone())),
		],
	)?;
	Ok((workspace, run))
}

/// Applies the model DDL and exercises stable generated and reassigned UUIDs on ordinary records.
async fn write_workspaces(database: &Database, fixture: &Fixture) -> TestResult {
	let (workspace, runs) = workspace_models("rust", fixture)?;
	let snapshot = SchemaSnapshot::from_models(&[workspace.clone(), runs.clone()])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	let mut first = workspace.create(database);
	let first_id = uuid_text(&first, "id")?.to_owned();
	assert!(is_generated_v4(&first_id));
	assert_ne!(uuid_text(&workspace.create(database), "id")?, first_id);
	first.set("name", Value::Text(fixture.workspace.name.clone()))?;
	first.save().await?;
	first.set("name", Value::Text(fixture.workspace.renamed.clone()))?;
	first.save().await?;
	assert_eq!(uuid_text(&first, "id")?, first_id);
	let mut imported = workspace.create(database);
	imported.set("name", Value::Text(fixture.workspace.imported_name.clone()))?;
	imported.set(
		"id",
		Value::Text(format!(" {} ", fixture.workspace.imported_id)),
	)?;
	imported.save().await?;

	let mut run = runs.create(database);
	assert!(is_generated_v4(uuid_text(&run, "id")?));
	run.set("name", Value::Text(fixture.run.name.clone()))?;
	run.set("workspace", Value::Text(first_id))?;
	run.set(
		"workspaceKey",
		Value::Text(uuid_text(&imported, "id")?.into()),
	)?;
	run.set(
		"externalId",
		Value::Text(fixture.run.external_input.clone()),
	)?;
	run.set("strictId", Value::Text(String::new()))?;
	run.save().await?;

	let mut rules = runs.validation_rules(&RequestPolicy::default())?;
	rules.retain(|field, _| field == "externalId");
	assert!(validate(&json!({"externalId": fixture.run.external_id}), &rules).valid());
	for input in [&fixture.legacy.external_id, &fixture.run.external_input] {
		assert!(validate(&json!({"externalId": input}), &rules)
			.errors
			.iter()
			.any(|error| error.rule == "uuid"));
	}
	for rejected in &fixture.rejected {
		let mut current = runs
			.query(database)
			.where_eq("id", Value::Text(uuid_text(&run, "id")?.into()))?
			.first_or_fail()
			.await?;
		current.set(&rejected.field, Value::Json(rejected.input.clone()))?;
		match current.save().await {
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

/// Reads each producer's linked rows and preserves UUIDs imported before current validation rules.
async fn read_workspaces(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let (workspace, runs) = workspace_models(edition, fixture)?;
		let imported = workspace
			.query(database)
			.where_eq(
				"id",
				Value::Text(fixture.workspace.imported_id.to_ascii_lowercase()),
			)?
			.first_or_fail()
			.await?;
		assert_eq!(uuid_text(&imported, "id")?, fixture.workspace.imported_id);
		let owner = workspace
			.query(database)
			.where_eq("name", Value::Text(fixture.workspace.renamed.clone()))?
			.first_or_fail()
			.await?;
		let run = runs
			.query(database)
			.where_eq(
				"externalId",
				Value::Text(fixture.run.external_input.clone()),
			)?
			.with_relation("workspace")?
			.first_or_fail()
			.await?;
		assert!(is_generated_v4(uuid_text(&owner, "id")?));
		assert!(is_generated_v4(uuid_text(&run, "id")?));
		assert_eq!(
			run.to_json(),
			json!({
				"id": uuid_text(&run, "id")?, "name": fixture.run.name,
				"workspaceKey": fixture.workspace.imported_id, "workspace": owner.to_json(),
				"externalId": fixture.run.external_id, "strictId": null,
				"correlation": fixture.defaults.literal, "session": fixture.defaults.factory,
			}),
			"{edition}"
		);
		let legacy = runs
			.query(database)
			.where_eq("id", Value::Text(fixture.legacy.id.clone()))?
			.where_eq(
				"externalId",
				Value::Text(fixture.legacy.external_id.clone()),
			)?
			.with_relation("workspace")?
			.first_or_fail()
			.await?;
		assert_eq!(uuid_text(&legacy, "correlation")?, "");
		assert_eq!(
			legacy.to_json(),
			json!({
				"id": fixture.legacy.id, "name": fixture.legacy.name,
				"workspaceKey": fixture.workspace.imported_id, "workspace": imported.to_json(),
				"externalId": fixture.legacy.external_id, "strictId": fixture.legacy.strict_id,
				"correlation": fixture.defaults.literal, "session": fixture.defaults.factory,
			}),
			"{edition}"
		);
	}
	Ok(())
}

/// Checks the generated UUID independently of the model and without starter-specific dependencies.
fn is_generated_v4(text: &str) -> bool {
	let bytes = text.as_bytes();
	bytes.len() == 36
		&& bytes[14] == b'4'
		&& matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
		&& bytes.iter().enumerate().all(|(index, byte)| match index {
			8 | 13 | 18 | 23 => *byte == b'-',
			_ => byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'),
		})
}

/// Returns the actual text bound by the record, before applying public display defaults.
fn uuid_text<'a>(record: &'a ActiveRecord, field: &str) -> TestResult<&'a str> {
	match record.get(field)? {
		Some(Value::Text(text)) => Ok(text),
		_ => Err(format!("{field} does not contain a textual UUID").into()),
	}
}
