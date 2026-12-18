//! Shared vector storage, options, and dialect capability checks.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use db3_app::config::Env;
use db3_app::db::fields::{BigIncrementsField, DbValue, UlidField, Value, VectorField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{
	ActiveRecord, Database, DbError, Dialect, Field, Model, MySqlSettings, RequestPolicy,
	VectorSimilarityOptions,
};
use db3_app::validation::{Rule, validate};
use serde::Deserialize;
use serde_json::Value as JsonValue;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	dialects: Vec<DialectCase>,
	initial: Vec<f32>,
	saved: Vec<f32>,
	initial_hex: String,
	index_name: String,
	disabled_index_name: String,
	clear_inputs: Vec<Option<String>>,
	rejected: Vec<Rejected>,
	requests: Vec<RequestCheck>,
	ids: HashMap<String, String>,
}

#[derive(Deserialize)]
struct Rejected {
	input: JsonValue,
	code: String,
}

#[derive(Deserialize)]
struct RequestCheck {
	input: JsonValue,
	valid: bool,
}

#[derive(Deserialize)]
struct DialectCase {
	name: String,
	aliases: Vec<String>,
	maximum: usize,
	indexes: bool,
	similarity: bool,
	wire: String,
}

/// Opens the fixture shared with the TypeScript and Go editions.
fn vector_fixture() -> TestResult<Fixture> {
	let root = std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?;
	let file = std::path::PathBuf::from(root).join("fixtures/vector-dialects-v2.json");
	let fixture: Fixture = serde_json::from_reader(std::fs::File::open(file)?)?;
	assert_eq!(fixture.version, 2);
	assert_eq!(fixture.dialects.len(), 3);
	assert_eq!(fixture.ids.len(), 3);
	Ok(fixture)
}

/// Matches the dialect names, SQL types, and bindings observed in TypeScript.
#[test]
#[ignore = "requires the shared contract directory"]
fn shared_vector_dialect_contract() -> TestResult {
	let fixture = vector_fixture()?;
	assert!(Dialect::resolve("unsupported-vector-database").is_err());
	for expected in &fixture.dialects {
		for alias in std::iter::once(&expected.name).chain(&expected.aliases) {
			let dialect = Dialect::resolve(alias)?;
			assert_eq!(dialect.name(), expected.name);
			assert_eq!(dialect.max_vector_dimensions(), expected.maximum);
			assert_eq!(dialect.supports_vector_indexes(), expected.indexes);
			assert_eq!(
				dialect.supports_vector_similarity_search(),
				expected.similarity
			);
			assert_eq!(dialect.vector_column_type(None)?, "vector");
			assert_eq!(dialect.vector_column_type(Some(3))?, "vector(3)");
			assert!(
				dialect
					.vector_column_type(Some(expected.maximum + 1))
					.is_err()
			);
			assert!(dialect.vector_value(&[f32::NAN]).is_err());
			match dialect.vector_value(&fixture.initial)? {
				DbValue::Bytes(bytes) if expected.wire == "bytes" => {
					let expected_bytes: Vec<u8> = fixture
						.initial_hex
						.as_bytes()
						.chunks_exact(2)
						.map(|pair| {
							u8::from_str_radix(std::str::from_utf8(pair).expect("hex bytes"), 16)
						})
						.collect::<Result<_, _>>()?;
					assert_eq!(bytes, expected_bytes);
				}
				DbValue::Text(text) if expected.wire == "text" => {
					assert_eq!(serde_json::from_str::<Vec<f32>>(&text)?, fixture.initial);
				}
				other => panic!("unexpected binding for {alias}: {other:?}"),
			}
		}
	}
	Ok(())
}

/// Runs native model installation and verifies explicit reads of every edition's stored vector.
#[tokio::test]
#[ignore = "requires the disposable loopback vector database"]
async fn interoperable_vector_storage() -> TestResult {
	let raw = std::env::var("DB3_TEST_VECTOR_URL")?;
	let endpoint = url::Url::parse(&raw)?;
	assert!(
		matches!(
			endpoint.host_str(),
			Some("127.0.0.1" | "localhost" | "[::1]")
		) && endpoint.path().starts_with("/db3_vector_")
	);
	let fixture = vector_fixture()?;
	let settings = MySqlSettings::from_env(&Env::new(HashMap::from([
		("DATABASE_URL".into(), raw),
		("DB_CONNECTION".into(), std::env::var("DB_CONNECTION")?),
	])))?;
	let database = Database::connect_with_settings(&settings).await?;
	let dialect = settings.dialect();
	let result = match std::env::var("DB3_TEST_VECTOR_PHASE")?.as_str() {
		"write" => write_vector(&database, dialect, &fixture).await,
		"read" => read_vectors(&database, dialect, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Creates the Rust-owned table from its model schema, then inserts and updates the vector.
async fn write_vector(database: &Database, dialect: Dialect, fixture: &Fixture) -> TestResult {
	let id = Value::Text(fixture.ids["rust"].clone());
	let model = vector_model("rust", dialect, fixture)?;
	check_request_rules(&model, fixture)?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&model)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	let mut record = model.create(database);
	let expected = Value::Vector(fixture.initial.clone());
	record
		.set("id", id.clone())?
		.set("embedding", expected.clone())?
		.set("backupEmbedding", expected.clone())?
		.set("privateEmbedding", expected.clone())?
		.save()
		.await?;
	let lookup = model.query(database).where_eq("id", id)?;
	let initial = lookup
		.clone()
		.includes("embedding")?
		.first_or_fail()
		.await?;
	assert_eq!(initial.get("embedding")?, Some(&expected));
	assert_eq!(initial.get("backupEmbedding")?, Some(&expected));
	assert_private_vector(&initial, &expected)?;
	for example in &fixture.rejected {
		let result = lookup
			.clone()
			.patch([("backupEmbedding".into(), Value::Json(example.input.clone()))].into())
			.await;
		assert!(matches!(
			result,
			Err(DbError::Fields(fields)) if fields.len() == 1
				&& fields[0].field == "backupEmbedding" && fields[0].code == example.code
		));
		let unchanged = lookup.clone().first_or_fail().await?;
		assert_eq!(unchanged.get("backupEmbedding")?, Some(&expected));
	}
	for input in &fixture.clear_inputs {
		lookup
			.clone()
			.patch([("backupEmbedding".into(), expected.clone())].into())
			.await?;
		let count = lookup
			.clone()
			.patch(
				[(
					"backupEmbedding".into(),
					input.clone().map_or(Value::Null, Value::Text),
				)]
				.into(),
			)
			.await?;
		assert_eq!(count, 1);
		let cleared = lookup.clone().first_or_fail().await?;
		assert_eq!(cleared.get("backupEmbedding")?, Some(&Value::Null));
	}
	record
		.set("embedding", Value::Vector(fixture.saved.clone()))?
		.save()
		.await?;
	verify_generated_key_in_scope(database, dialect, &fixture.saved).await
}

/// Keeps array validation independent of the model codec and explicit selection.
fn check_request_rules(model: &Model, fixture: &Fixture) -> TestResult {
	let rules = model.validation_rules(&RequestPolicy::default())?;
	assert!(matches!(
		rules["embedding"].as_slice(),
		[Rule::Required, Rule::Array]
	));
	assert!(matches!(
		rules["backupEmbedding"].as_slice(),
		[Rule::Nullable, Rule::Array]
	));
	assert!(!rules.contains_key("privateEmbedding"));
	let private = model.validation_rules(&RequestPolicy {
		include_hidden: true,
		..RequestPolicy::default()
	})?;
	assert!(matches!(
		private["privateEmbedding"].as_slice(),
		[Rule::Required, Rule::Array]
	));
	for example in &fixture.requests {
		assert_eq!(
			validate(&example.input, &rules).errors.is_empty(),
			example.valid
		);
	}
	Ok(())
}

/// Checks that a loaded private vector is available to the model and omitted from public output.
fn assert_private_vector(record: &ActiveRecord, expected: &Value) -> TestResult {
	assert_eq!(record.get("privateEmbedding")?, Some(expected));
	assert!(record.to_json().get("privateEmbedding").is_none());
	Ok(())
}

/// Exercises generated-key hydration and nullable vector writes on a rollback-owned connection.
async fn verify_generated_key_in_scope(
	database: &Database,
	dialect: Dialect,
	vector: &[f32],
) -> TestResult {
	let model = Model::new(
		"db3_vector_generated_id",
		"id",
		vec![
			Field::new("id", BigIncrementsField::default()),
			Field::new("embedding", VectorField::new(3).with_dialect(dialect)),
		],
	)?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&model)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;

	let transaction = database.begin().await?;
	let scope = transaction.scope();
	let mut record = scope.create(&model)?;
	record.set("embedding", Value::Null)?.save().await?;
	assert!(matches!(record.get("id")?, Some(Value::Unsigned(id)) if *id > 0));
	assert_eq!(record.get("embedding")?, Some(&Value::Null));
	let id = record
		.get("id")?
		.cloned()
		.ok_or("missing generated primary key")?;
	let embedding = Value::Vector(vector.to_vec());
	let matched = scope.query(&model)?.where_eq("id", id.clone())?;
	assert_eq!(
		matched
			.patch(BTreeMap::from([("embedding".into(), embedding.clone())]))
			.await?,
		1
	);
	let loaded = scope
		.query(&model)?
		.where_eq("id", id)?
		.includes("embedding")?
		.first_or_fail()
		.await?;
	assert_eq!(loaded.get("embedding")?, Some(&embedding));
	transaction.rollback().await?;
	assert_eq!(model.query(database).count().await?, 0);
	Ok(())
}

/// Hydrates saved fields across editions and verifies engine-specific similarity support.
async fn read_vectors(database: &Database, dialect: Dialect, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let id = Value::Text(fixture.ids[edition].clone());
		let model = vector_model(edition, dialect, fixture)?;
		let ordinary = model
			.query(database)
			.where_eq("id", id.clone())?
			.first_or_fail()
			.await?;
		assert_eq!(ordinary.get("embedding")?, None, "{edition}");
		assert_eq!(
			ordinary.get("backupEmbedding")?,
			Some(&Value::Null),
			"{edition}"
		);
		assert_private_vector(&ordinary, &Value::Vector(fixture.initial.clone()))?;
		let selected = model
			.query(database)
			.includes("embedding")?
			.where_eq("id", id.clone())?
			.first_or_fail()
			.await?;
		assert_eq!(
			selected.get("embedding")?,
			Some(&Value::Vector(fixture.saved.clone())),
			"{edition}"
		);
		let query = model.query(database).where_vector_similar_to(
			"embedding",
			fixture.saved.clone(),
			VectorSimilarityOptions {
				max_distance: Some(0.001),
				..Default::default()
			},
		);
		if dialect.supports_vector_similarity_search() {
			let nearest = query?.first_or_fail().await?;
			assert_eq!(nearest.get("id")?, Some(&id));
		} else {
			assert!(
				matches!(query, Err(DbError::Definition(message)) if message.contains("similarity search is unavailable"))
			);
		}
	}
	Ok(())
}

/// Uses the same declared vector field to access a table created by any edition.
fn vector_model(edition: &str, dialect: Dialect, fixture: &Fixture) -> Result<Arc<Model>, DbError> {
	Model::new(
		format!("db3_vector_wire_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new(
				"embedding",
				VectorField::new(3)
					.with_dialect(dialect)
					.index_name(&fixture.index_name),
			)
			.required(),
			Field::new("backupEmbedding", VectorField::new(3).with_dialect(dialect))
				.column("backup_vector")
				.selected_by_default(true),
			Field::new(
				"privateEmbedding",
				VectorField::new(3)
					.with_dialect(dialect)
					.index(false)
					.index_name(&fixture.disabled_index_name),
			)
			.column("private_vector")
			.selected_by_default(true)
			.hidden()
			.required(),
		],
	)
}
