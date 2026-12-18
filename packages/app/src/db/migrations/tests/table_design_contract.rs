//! Portable table source operations and checked MariaDB migrations.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use db3_app::apps::{AppDefinition, AppManager, AppManifest, Apps, ModelDefinition};
use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::UlidField;
use db3_app::db::migrations::{
	Migration, MigrationPolicy, MigrationScope, MigrationSet, SchemaPlan, SchemaSnapshot,
};
use db3_app::db::tables::{
	FileTableDefinitionStore, TableDesignError, TableFieldDefinition, TableFieldType,
	compile_table_models, parse_table_definition, table_schema,
};
use db3_app::db::{Field, Model, Value};
use serde::Deserialize;
use serde_json::Value as Json;

use super::support::{TestResult, with_database};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u8,
	tables: Vec<Json>,
	invalid: Vec<Json>,
	revisions: BTreeMap<String, String>,
	topic: Json,
	review: Json,
	expected_review: Json,
}

/// Reads the fixture deliberately provided by the edition gate.
fn fixture() -> Result<Fixture, Box<dyn std::error::Error + Send + Sync>> {
	let path =
		PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?).join("fixtures/table-design-v1.json");
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	Ok(fixture)
}

/// Owns the temporary source directory used by one test.
struct SourceDirectory(PathBuf);

impl Drop for SourceDirectory {
	/// Removes the owned source files even when an assertion panics.
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

/// Writes the version-one source files and verifies their canonical byte revisions.
fn store_fixture(
	fixture: &Fixture,
) -> Result<(SourceDirectory, FileTableDefinitionStore), Box<dyn std::error::Error + Send + Sync>> {
	let directory = SourceDirectory(
		std::env::temp_dir().join(format!("db3-table-design-{}", ulid::Ulid::new())),
	);
	std::fs::create_dir(&directory.0)?;
	let store = FileTableDefinitionStore::new(directory.0.join("db3/tables"));
	for input in &fixture.tables {
		let table = parse_table_definition(&serde_json::to_vec(input)?)?;
		let stored = store.write(table, None)?;
		assert_eq!(stored.revision, fixture.revisions[&stored.definition.name]);
		assert_eq!(stored.path, format!("{}.json", stored.definition.name));
	}
	Ok((directory, store))
}

/// Checks validation, canonical revisions, and link-safe concurrent source edits.
#[test]
#[ignore = "requires DB3_CONTRACTS_DIR for the shared design files"]
fn shared_table_design_files() -> TestResult {
	let fixture = fixture()?;
	for invalid in &fixture.invalid {
		assert!(parse_table_definition(&serde_json::to_vec(invalid)?).is_err());
	}
	let (_directory, store) = store_fixture(&fixture)?;
	let models = compile_table_models(&store.definitions()?)?;
	assert_table_ownership(&models)?;
	let topic = store.read("review_topics")?.expect("topic design");
	assert!(store.remove("review_topics", &topic.revision).is_err());
	let outcomes = std::thread::scope(|scope| {
		["Editor A", "Editor B"]
			.map(|label| {
				let mut replacement = topic.definition.clone();
				replacement.label = Some(label.into());
				let revision = &topic.revision;
				let store = &store;
				scope.spawn(move || store.write(replacement, Some(revision)))
			})
			.map(|worker| worker.join().expect("editor returned"))
	});
	assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
	assert!(
		outcomes
			.iter()
			.filter_map(|result| result.as_ref().err())
			.all(|error| matches!(error, TableDesignError::Conflict(_)))
	);
	assert!(matches!(
		store.write(topic.definition, Some(&topic.revision)),
		Err(TableDesignError::Conflict(_))
	));
	let review = store.read("note_reviews")?.expect("review design");
	store.remove("note_reviews", &review.revision)?;
	let current = store.read("review_topics")?.expect("current topic");
	store.remove("review_topics", &current.revision)?;
	assert!(store.list()?.is_empty());
	Ok(())
}

/// Keeps ordinary table namespaces and rejects duplicate ownership of source-designed tables.
fn assert_table_ownership(models: &[Arc<Model>]) -> TestResult {
	let mut app = AppDefinition::new(AppManifest::new("first", "First", "1.0.0")?);
	app.models
		.push(ModelDefinition::new("Review", Arc::clone(&models[0])));
	let mut duplicate = AppDefinition::new(AppManifest::new("second", "Second", "1.0.0")?);
	duplicate
		.models
		.push(ModelDefinition::new("Review", Arc::clone(&models[0])));
	assert!(Apps::new(vec![app.clone(), duplicate]).is_err());

	let code = Model::new(
		"review_topics",
		"id",
		vec![Field::new("id", UlidField::default())],
	)?;
	app.models = vec![ModelDefinition::new("Topic", code)];
	assert!(Apps::new(vec![app]).is_err());
	Ok(())
}

/// Verifies reviewed schema generation and real typed records without executing app-specific SQL by hand.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_designed_table_migrations() -> TestResult {
	let fixture = fixture()?;
	let (_directory, store) = store_fixture(&fixture)?;
	let mut definitions = store.definitions()?;
	with_database("table_design", |database| async move {
		let models = compile_table_models(&definitions)?;
		let initial = table_schema(&definitions)?;
		let migration = SchemaPlan::between(&SchemaSnapshot::default(), &initial)?
			.migration("20261213000000_note_review_tables", MigrationPolicy::default())?;
		let manager = AppManager::new(database.clone(), design_release(&models, vec![migration.clone()], "1.0.0")?);
		manager.initialize().await?;
		manager.install("designs", MigrationPolicy::default()).await?;
		{
			let mut connection = database.pool().acquire().await?;
			let refs = models.iter().map(Arc::as_ref).collect::<Vec<_>>();
			write_field_settings(&mut connection, &refs).await?;
		}

		let topic_model = models.iter().find(|model| model.table() == "review_topics").expect("topic model");
		let mut topic = topic_model.create(&database);
		topic.fill(field_values(fixture.topic.clone()))?.save().await?;
		assert_eq!(topic.to_json()["contact"], "hello@example.test");
		let topic_id = topic.get("id")?.cloned().expect("topic id");
		let review_model = models.iter().find(|model| model.table() == "note_reviews").expect("review model");
		let mut review = review_model.create(&database);
		review.fill(field_values(fixture.review))?.set("topic", topic_id.clone())?.save().await?;
		let review_id = review.get("id")?.cloned().expect("review id");
		let saved = review_model.query(&database).where_eq("id", review_id.clone())?.with_relation("topic")?.first_or_fail().await?;
		let mut projection = saved.to_json();
		assert_eq!(projection["topic"]["title"], fixture.topic["title"]);
		let fields = projection.as_object_mut().expect("review object");
		fields.remove("id");
		fields.remove("topic");
		assert_eq!(projection, fixture.expected_review);

		let comment: String = sqlx::query_scalar("SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='review_topics'")
			.fetch_one(database.pool()).await?;
		assert_eq!(comment, "Categories for today's Notes reviews.");
		let label: String = sqlx::query_scalar("SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(definition,'$.fields.body.label')) AS CHAR CHARACTER SET utf8mb4) FROM db3_tables WHERE name='note_reviews'")
			.fetch_one(database.pool()).await?;
		assert_eq!(label, "Review");

		let review = definitions.iter_mut().find(|table| table.name == "note_reviews").expect("review definition");
		review.fields.push(TableFieldDefinition {
			name: "reviewer".into(), kind: TableFieldType::Text, label: None, help: None, required: true, choices: None, link: None,
		});
		let blocked = SchemaPlan::between(&initial, &table_schema(&definitions)?)?;
		assert!(blocked.render_sql(MigrationPolicy::default()).is_err());
		let review = definitions.iter_mut().find(|table| table.name == "note_reviews").expect("review definition");
		review.fields.last_mut().expect("editor field").required = false;
		let expanded = table_schema(&definitions)?;
		let change = SchemaPlan::between(&initial, &expanded)?
			.migration("20261213000001_optional_reviewer", MigrationPolicy::default())?;
		let models = compile_table_models(&definitions)?;
		let migrated = AppManager::new(database.clone(), design_release(&models, vec![migration, change], "1.1.0")?);
		migrated.install("designs", MigrationPolicy::default()).await?;
		let model = models.iter().find(|model| model.table() == "note_reviews").expect("expanded review model");
		let expanded_record = model.query(&database).where_eq("id", review_id)?.first_or_fail().await?;
		assert!(expanded_record.to_json()["reviewer"].is_null());
		assert_eq!(expanded_record.to_json()["body"], fixture.expected_review["body"]);
		Ok(())
	}).await
}

/// Converts fixture inputs at the application boundary so fields still own validation and storage.
fn field_values(input: Json) -> BTreeMap<String, Value> {
	let Json::Object(fields) = input else {
		panic!("fixture input must be an object")
	};
	fields
		.into_iter()
		.map(|(name, input)| {
			let input = match input {
				Json::String(text) => Value::Text(text),
				Json::Bool(value) => Value::Boolean(value),
				Json::Number(number) => Value::Float(number.as_f64().expect("fixture number")),
				Json::Null => Value::Null,
				other => Value::Json(other),
			};
			(name, input)
		})
		.collect()
}

/// Registers compiled models and reviewed migration assets through the normal app catalogue.
fn design_release(
	models: &[Arc<Model>],
	migrations: Vec<Migration>,
	version: &str,
) -> Result<Apps, Box<dyn std::error::Error + Send + Sync>> {
	let mut definition =
		AppDefinition::new(AppManifest::new("designs", "Notes table designs", version)?);
	definition.models.extend(models.iter().map(|model| {
		let name = match model.table() {
			"review_topics" => "ReviewTopic",
			"note_reviews" => "NoteReview",
			other => panic!("unexpected fixture table {other}"),
		};
		ModelDefinition::new(name, Arc::clone(model))
	}));
	definition.migrations = Some(MigrationSet::new(
		MigrationScope::new("designs")?,
		version.parse()?,
		migrations,
	)?);
	Ok(Apps::new(vec![definition])?)
}
