//! Shared encrypted settings behavior through public database and security APIs.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{EncryptedJsonField, Generation, StringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{
	ActiveQuery, ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value,
};
use db3_app::security::Security;
use db3_app::validation::{Rule, validate};
use serde::Deserialize;
use serde_json::Value as JsonValue;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	application_key: String,
	initial: JsonValue,
	rotated: JsonValue,
	malformed_input: String,
	empty_string_document: String,
	null_inputs: Vec<Option<String>>,
	requests: Vec<RequestCheck>,
	ids: HashMap<String, String>,
	wrong_table_id: String,
}

#[derive(Deserialize)]
struct RequestCheck {
	input: JsonValue,
	valid: bool,
}

/// Reads and writes real field-bound secrets across the producer and consumer editions.
#[tokio::test]
#[ignore = "requires the disposable loopback encrypted JSON database"]
async fn interoperable_encrypted_json() -> TestResult {
	let raw = std::env::var("DB3_TEST_ENCRYPTED_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(
		matches!(
			endpoint.host_str(),
			Some("127.0.0.1" | "localhost" | "[::1]")
		) && endpoint.path().starts_with("/db3_encrypted_")
	);
	let root = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let path = PathBuf::from(root).join("fixtures/encrypted-json-v2.json");
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(path)?)?;
	assert_eq!(fixture.version, 2);
	assert_eq!(fixture.ids.len(), 3);
	let security = Arc::new(Security::from_key(&fixture.application_key)?);
	let phase = std::env::var("DB3_TEST_ENCRYPTED_PHASE")?;
	let database = Database::connect(&raw, 3).await?;
	let result = match phase.as_str() {
		"write" => write_integration(&database, &security, &fixture).await,
		"read" => read_integrations(&database, &security, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Installs the Rust model and exercises ordinary writes and selected backend reads.
async fn write_integration(
	database: &Database,
	security: &Arc<Security>,
	fixture: &Fixture,
) -> TestResult {
	let model = integration_model("rust", security)?;
	assert_request_rules(&model, fixture)?;
	assert_unsupported_schema(security);
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&model)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	{
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &[&model]).await?;
	}
	let id = Value::Text(fixture.ids["rust"].clone());
	let initial = Value::Json(fixture.initial.clone());
	let mut record = model.create(database);
	record
		.set("id", id.clone())?
		.set("label", Value::Text("original".into()))?
		.set("secret", initial.clone())?
		.save()
		.await?;
	assert_secret(&record, &initial)?;
	let original = ciphertext(database, &fixture.ids["rust"]).await?;
	let lookup = model.query(database).where_eq("id", id)?;
	let mut ordinary = lookup.clone().first_or_fail().await?;
	assert_eq!(ordinary.get("secret")?, None);
	ordinary
		.set("label", Value::Text("renamed".into()))?
		.save()
		.await?;
	assert!(
		ciphertext(database, &fixture.ids["rust"]).await? == original,
		"a public-only update changed the protected value"
	);
	for input in fixture
		.null_inputs
		.iter()
		.chain([&Some(fixture.empty_string_document.clone())])
	{
		record.set("secret", input.clone().map_or(Value::Null, Value::Text))?;
		assert!(matches!(
			record.save().await,
			Err(DbError::Fields(fields))
				if fields.len() == 1 && fields[0].field == "secret" && fields[0].code == "required"
		));
		assert!(ciphertext(database, &fixture.ids["rust"]).await? == original);
	}
	record.set("secret", initial)?.save().await?;
	assert!(
		ciphertext(database, &fixture.ids["rust"]).await? != original,
		"a fresh assignment reused ciphertext"
	);
	record.set("secret", Value::Json(fixture.rotated.clone()))?;
	let bad_input = record.set("secret", Value::Text(fixture.malformed_input.clone()));
	assert!(matches!(
		bad_input,
		Err(DbError::Fields(fields)) if fields.len() == 1 && fields[0].code == "json"
			&& !fields[0].message.contains(&fixture.malformed_input)
	));
	record.save().await?;
	check_optional_writes(lookup, fixture).await?;
	Ok(())
}

/// Checks private request rules with the same raw payloads used by the other editions.
fn assert_request_rules(model: &Model, fixture: &Fixture) -> TestResult {
	assert!(
		model
			.validation_rules(&RequestPolicy::default())?
			.is_empty()
	);
	let rules = model.validation_rules(&RequestPolicy {
		include_hidden: true,
		fillable: Some(["secret".into(), "backup".into()].into()),
		..RequestPolicy::default()
	})?;
	assert!(matches!(rules["secret"].as_slice(), [Rule::Required]));
	assert!(matches!(rules["backup"].as_slice(), [Rule::Nullable]));
	for check in &fixture.requests {
		assert_eq!(
			validate(&check.input, &rules).errors.is_empty(),
			check.valid
		);
	}
	Ok(())
}

/// Requires model definitions to reject unsupported secret persistence policies.
fn assert_unsupported_schema(security: &Arc<Security>) {
	let private = Field::new("secret", EncryptedJsonField::new(Arc::clone(security)));
	let id = Field::new("id", UlidField::default());
	for field in [
		private.clone().default(Value::Null),
		private.clone().default_factory(|| Value::Null),
		private.clone().generated(Generation::Database),
		private.clone().indexed(),
		private.clone().unique(),
	] {
		assert!(matches!(
			Model::new("db3_invalid_settings", "id", vec![id.clone(), field]),
			Err(DbError::Definition(_))
		));
	}
	assert!(matches!(
		Model::new("db3_invalid_settings", "secret", vec![private]),
		Err(DbError::Definition(_))
	));
}

/// Stores encrypted empty JSON text and then clears it through each supported null input.
async fn check_optional_writes(lookup: ActiveQuery, fixture: &Fixture) -> TestResult {
	for input in &fixture.null_inputs {
		let count = lookup
			.clone()
			.patch(BTreeMap::from([(
				"backup".into(),
				Value::Text(fixture.empty_string_document.clone()),
			)]))
			.await?;
		assert_eq!(count, 1);
		let empty = lookup.clone().includes("backup")?.first_or_fail().await?;
		assert_eq!(
			empty.get("backup")?,
			Some(&Value::Json(JsonValue::String(String::new())))
		);
		let count = lookup
			.clone()
			.patch(BTreeMap::from([(
				"backup".into(),
				input.clone().map_or(Value::Null, Value::Text),
			)]))
			.await?;
		assert_eq!(count, 1);
		let cleared = lookup.clone().includes("backup")?.first_or_fail().await?;
		assert_eq!(cleared.get("backup")?, Some(&Value::Null));
	}
	Ok(())
}

/// Reads every producer's row and fails closed on copied ciphertext.
async fn read_integrations(
	database: &Database,
	security: &Arc<Security>,
	fixture: &Fixture,
) -> TestResult {
	let rotated = Value::Json(fixture.rotated.clone());
	for edition in ["typescript", "go", "rust"] {
		let model = integration_model(edition, security)?;
		let id = Value::Text(fixture.ids[edition].clone());
		let selected = model
			.query(database)
			.where_eq("id", id.clone())?
			.includes("secret")?
			.first_or_fail()
			.await?;
		assert_eq!(selected.get("label")?, Some(&Value::Text("renamed".into())));
		assert_secret(&selected, &rotated)?;
		assert!(
			model
				.query(database)
				.where_eq("secret", rotated.clone())
				.is_err()
		);
		let result = model
			.query(database)
			.where_eq("id", id)?
			.includes("backup")?
			.first_or_fail()
			.await;
		assert_context_rejected(result);
	}
	let wrong_table = integration_model("go", security)?
		.query(database)
		.where_eq("id", Value::Text(fixture.wrong_table_id.clone()))?
		.includes("secret")?
		.first_or_fail()
		.await;
	assert_context_rejected(wrong_table);
	Ok(())
}

/// Binds the same private fields independently for each edition's table.
fn integration_model(edition: &str, security: &Arc<Security>) -> Result<Arc<Model>, DbError> {
	let mut secret = Field::new("secret", EncryptedJsonField::new(Arc::clone(security)))
		.column("integration_config")
		.required()
		.selected_by_default(false);
	secret.options.hidden = false;
	Model::new(
		format!("db3_encrypted_wire_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("label", StringField::new(255))
				.required()
				.fillable(false),
			secret,
			Field::new("backup", EncryptedJsonField::new(Arc::clone(security)))
				.column("backup_config")
				.selected_by_default(false),
		],
	)
}

/// Returns the opaque stored value for equality checks without printing it.
async fn ciphertext(database: &Database, id: &str) -> TestResult<String> {
	Ok(
		sqlx::query_scalar("SELECT integration_config FROM db3_encrypted_wire_rust WHERE id=?")
			.bind(id)
			.fetch_one(database.pool())
			.await?,
	)
}

/// Checks the privately decoded document and its mandatory public omission.
fn assert_secret(record: &ActiveRecord, expected: &Value) -> TestResult {
	assert!(
		record.get("secret")? == Some(expected),
		"the protected document differs from the fixture"
	);
	assert!(record.to_json().get("secret").is_none());
	Ok(())
}

/// Checks that a moved value produces an authenticated field failure.
fn assert_context_rejected(result: Result<ActiveRecord, DbError>) {
	assert!(
		matches!(result, Err(DbError::Fields(fields)) if fields.iter().any(|field| field.code == "decrypt"))
	);
}
