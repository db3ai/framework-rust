//! Portable model-driven schema generation exercised through the Rust installer.

use super::support::{with_database, TestResult};
use db3_app::apps::{AppDefinition, AppManager, AppManifest, Apps, ModelDefinition};
use db3_app::db::fields::{StringField, UlidField};
use db3_app::db::migrations::{
	Migration, MigrationPolicy, MigrationScope, MigrationSet, SchemaPlan, SchemaSnapshot,
};
use db3_app::db::{Database, Field, Model, Value};
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Deserialize)]
struct NoteInput {
	id: String,
	title: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	table: String,
	initial_title_length: usize,
	expanded_title_length: usize,
	editor_note_length: usize,
	status_length: usize,
	status_default: String,
	existing: NoteInput,
	older_writer: NoteInput,
}

enum ModelRelease {
	Old,
	Expanded,
	RequiresBackfill,
}

/// Collects the same required, nullable and defaulted model fields as the other editions.
fn notes_model(
	fixture: &Fixture,
	version: ModelRelease,
) -> Result<Arc<Model>, db3_app::db::DbError> {
	let initial = matches!(version, ModelRelease::Old);
	let length = if initial {
		fixture.initial_title_length
	} else {
		fixture.expanded_title_length
	};
	let mut fields = vec![
		Field::new("id", UlidField::default()),
		Field::new("title", StringField::new(length)).required(),
	];
	if !initial {
		fields.push(
			Field::new("editorNote", StringField::new(fixture.editor_note_length))
				.column("editor_note")
				.indexed(),
		);
		fields.push(
			Field::new("reviewStatus", StringField::new(fixture.status_length))
				.column("review_status")
				.required()
				.default(Value::Text(fixture.status_default.clone())),
		);
	}
	if matches!(version, ModelRelease::RequiresBackfill) {
		fields.push(
			Field::new("requiredLabel", StringField::new(80))
				.column("required_label")
				.required(),
		);
	}
	Model::new(&fixture.table, "id", fields)
}

/// Binds generated SQL and its model to the normal app migration release.
fn release(
	version: &str,
	model: &Arc<Model>,
	migrations: Vec<Migration>,
) -> Result<Apps, Box<dyn std::error::Error + Send + Sync>> {
	let mut app = AppDefinition::new(AppManifest::new(
		"portable",
		"Notes schema fixture",
		version,
	)?);
	app.models
		.push(ModelDefinition::new("Note", Arc::clone(model)));
	app.migrations = Some(MigrationSet::new(
		MigrationScope::new("portable")?,
		version.parse()?,
		migrations,
	)?);
	Ok(Apps::new(vec![app])?)
}

/// Proves that the generated expansion retains old rows and rejects a required field needing data migration.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_schema_generation() -> TestResult {
	let path = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?)
		.join("fixtures/schema-generation-v1.json");
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	assert_eq!(fixture.table, "portable_generated_notes");
	with_database("schema_contract", |database| async move {
		let old = notes_model(&fixture, ModelRelease::Old)?;
		let next = notes_model(&fixture, ModelRelease::Expanded)?;
		let old_schema = SchemaSnapshot::from_models(&[Arc::clone(&old)])?;
		let next_schema = SchemaSnapshot::from_models(&[Arc::clone(&next)])?;
		let initial = SchemaPlan::between(&SchemaSnapshot::default(), &old_schema)?
			.migration("20261211000001_initial", MigrationPolicy::default())?;
		let v1 = AppManager::new(database.clone(), release("1.0.0", &old, vec![initial.clone()])?);
		v1.initialize().await?;
		v1.install("portable", MigrationPolicy::default()).await?;
		save_note(&database, &old, &fixture.existing).await?;

		let unsafe_shape = SchemaSnapshot::from_models(&[notes_model(&fixture, ModelRelease::RequiresBackfill)?])?;
		let blocked = SchemaPlan::between(&old_schema, &unsafe_shape)?;
		assert!(blocked.render_sql(MigrationPolicy::default()).is_err());
		let required: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='required_label'")
			.bind(&fixture.table).fetch_one(database.pool()).await?;
		assert_eq!(required, 0);

		let expansion = SchemaPlan::between(&old_schema, &next_schema)?
			.migration("20261211000002_expand", MigrationPolicy::default())?;
		let v2 = AppManager::new(database.clone(), release("1.1.0", &next, vec![initial, expansion])?);
		v2.install("portable", MigrationPolicy::default()).await?;
		save_note(&database, &old, &fixture.older_writer).await?;
		for input in [&fixture.existing, &fixture.older_writer] {
			let note = next.query(&database).where_eq("id", Value::Text(input.id.clone()))?.first_or_fail().await?;
			assert_eq!(note.to_json()["title"], input.title);
			assert_eq!(note.to_json()["reviewStatus"], fixture.status_default);
			assert!(note.to_json()["editorNote"].is_null());
		}
		let width: u64 = sqlx::query_scalar("SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='title'")
			.bind(&fixture.table).fetch_one(database.pool()).await?;
		assert_eq!(width, u64::try_from(fixture.expanded_title_length)?);
		let runtime = v2.start_runtime().await?;
		runtime.close().await?;
		Ok(())
	}).await
}

/// Writes through the older model to prove compatibility with its original column list.
async fn save_note(database: &Database, model: &Arc<Model>, input: &NoteInput) -> TestResult {
	let mut note = model.create(database);
	note.set("id", Value::Text(input.id.clone()))?
		.set("title", Value::Text(input.title.clone()))?
		.save()
		.await?;
	Ok(())
}
