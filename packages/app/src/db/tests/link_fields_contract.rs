//! Shared logical relationship inputs and generated foreign keys.

use std::{env, fs::File, path::PathBuf, sync::Arc};

use db3_app::db::field_settings::write_field_settings;
use db3_app::db::fields::{LinkField, LinkState, ReferentialAction, StringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaPlan, SchemaSnapshot};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::{Rule, validate};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	primary: Reviewer,
	backup: Reviewer,
	moved_id: String,
	note: Note,
	other: Note,
}

#[derive(Deserialize)]
struct Reviewer {
	id: String,
	name: String,
}

#[derive(Deserialize)]
struct Note {
	id: String,
	title: String,
}

/// Runs the writer or reader against the isolated fixture owned by the contract runner.
#[tokio::test]
#[ignore = "requires the disposable loopback link field fixture"]
async fn interoperable_link_fields() -> TestResult {
	let url = env::var("DB3_TEST_LINK_FIELDS_URL")?;
	let endpoint = url::Url::parse(&url)?;
	assert!(matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	));
	assert!(endpoint.path().starts_with("/db3_link_"));
	let contracts = PathBuf::from(env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let fixture: Fixture =
		serde_json::from_reader(File::open(contracts.join("fixtures/link-fields-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	let database = Database::connect(&url, 3).await?;
	let result = match env::var("DB3_TEST_LINK_FIELDS_PHASE")?.as_str() {
		"write" => write_notes(&database, &fixture).await,
		"read" => read_notes(&database, &fixture).await,
		_ => Err("select the write or read phase".into()),
	};
	database.close().await;
	result
}

/// Builds two links to the same mapped key with independent nullability and SQL actions.
fn models(edition: &str) -> Result<(Arc<Model>, Arc<Model>), DbError> {
	let reviewers = Model::new(
		format!("db3_link_reviewers_{edition}"),
		"reviewerKey",
		vec![
			Field::new("reviewerKey", UlidField::default()).column("member_key"),
			Field::new("name", StringField::new(64)).required(),
			Field::new("privateMemo", StringField::new(64))
				.column("private_memo")
				.hidden(),
		],
	)?;
	let main_target = Arc::clone(&reviewers);
	let backup_target = Arc::clone(&reviewers);
	let notes = Model::new(
		format!("db3_link_notes_{edition}"),
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(64))
				.required()
				.fillable(false),
			Field::new(
				"reviewer",
				LinkField::new(move || Arc::clone(&main_target))
					.on_delete(ReferentialAction::Restrict)
					.on_update(ReferentialAction::Cascade),
			)
			.column("reviewer_ref")
			.label("Reviewer")
			.required(),
			Field::new(
				"backupReviewer",
				LinkField::new(move || Arc::clone(&backup_target))
					.on_delete(ReferentialAction::SetNull)
					.on_update(ReferentialAction::Cascade),
			)
			.column("backup_ref")
			.label("Backup reviewer"),
		],
	)?;
	Ok((reviewers, notes))
}

/// Writes relationships through normal record assignment, explicit lookup and a scoped patch.
async fn write_notes(database: &Database, fixture: &Fixture) -> TestResult {
	let (reviewers, notes) = models("rust")?;
	let snapshot = SchemaSnapshot::from_models(&[Arc::clone(&reviewers), Arc::clone(&notes)])?;
	let sql = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?
		.render_sql(MigrationPolicy::default())?;
	sqlx::raw_sql(&sql).execute(database.pool()).await?;
	{
		let mut connection = database.pool().acquire().await?;
		write_field_settings(&mut connection, &[&reviewers, &notes]).await?;
	}
	for input in [&fixture.primary, &fixture.backup] {
		reviewers
			.create(database)
			.set("reviewerKey", Value::Text(input.id.clone()))?
			.set("name", Value::Text(input.name.clone()))?
			.set("privateMemo", Value::Text("private review memo".into()))?
			.save()
			.await?;
	}
	let backup = reviewers
		.query(database)
		.where_eq("reviewerKey", Value::Text(fixture.backup.id.clone()))?
		.first_or_fail()
		.await?;
	let shape = review_key_input(&fixture.primary.id);
	let rules = notes.validation_rules(&RequestPolicy::default())?;
	assert!(matches!(rules["reviewer"].as_slice(), [Rule::Required]));
	assert!(matches!(
		rules["backupReviewer"].as_slice(),
		[Rule::Nullable]
	));
	assert!(
		validate(
			&json!({ "reviewer": shape, "backupReviewer": null }),
			&rules
		)
		.errors
		.is_empty()
	);
	assert!(
		!validate(&json!({ "reviewer": null }), &rules)
			.errors
			.is_empty()
	);

	let note_id = Value::Text(fixture.note.id.clone());
	let mut note = notes.create(database);
	note.set("id", note_id.clone())?
		.set("title", Value::Text(fixture.note.title.clone()))?
		.fill([("reviewer".into(), Value::Json(shape.clone()))].into())?;
	note.bound_field_mut("backupReviewer")?
		.as_any_mut()
		.downcast_mut::<LinkState>()
		.ok_or("backup field is not a link")?
		.set_record(Arc::new(backup))?;
	let reference = link(&note, "reviewer")?
		.reference()
		.ok_or("reviewer is missing")?;
	assert_eq!(reference.id(), &Value::Text(fixture.primary.id.clone()));
	assert!(!reference.is_loaded());
	let saved = reference.load_or_fail(database).await?;
	assert_eq!(
		saved.get("name")?,
		Some(&Value::Text(fixture.primary.name.clone()))
	);
	assert_eq!(note.to_json()["reviewer"], fixture.primary.id);
	assert!(
		note.set(
			"reviewer",
			Value::Json(json!({"member_key": fixture.primary.id}))
		)
		.is_err()
	);
	assert_eq!(
		note.get("reviewer")?,
		Some(&Value::Text(fixture.primary.id.clone()))
	);
	note.save().await?;
	assert_eq!(
		notes
			.query(database)
			.where_eq("reviewer", Value::Json(shape))?
			.count()
			.await?,
		1
	);
	let lookup = notes.query(database).where_eq("id", note_id)?;
	let count = lookup
		.clone()
		.patch(
			[(
				"backupReviewer".into(),
				Value::Json(json!({"reviewerKey": null})),
			)]
			.into(),
		)
		.await?;
	assert_eq!(count, 1);
	assert_eq!(
		lookup.first_or_fail().await?.get("backupReviewer")?,
		Some(&Value::Null)
	);
	note.set("backupReviewer", Value::Text(fixture.backup.id.clone()))?
		.save()
		.await?;
	notes
		.create(database)
		.set("id", Value::Text(fixture.other.id.clone()))?
		.set("title", Value::Text(fixture.other.title.clone()))?
		.set("reviewer", Value::Text(fixture.primary.id.clone()))?
		.save()
		.await?;
	Ok(())
}

/// Reads every writer's records after SQL has updated and cleared their references.
async fn read_notes(database: &Database, fixture: &Fixture) -> TestResult {
	for edition in ["typescript", "go", "rust"] {
		let (_, notes) = models(edition)?;
		let ordinary = notes
			.query(database)
			.where_eq("id", Value::Text(fixture.note.id.clone()))?
			.first_or_fail()
			.await?;
		let reference = link(&ordinary, "reviewer")?
			.reference()
			.ok_or("reviewer is missing")?;
		assert!(!reference.is_loaded(), "{edition}");
		assert_eq!(
			reference.id(),
			&Value::Text(fixture.moved_id.clone()),
			"{edition}"
		);
		assert_eq!(
			ordinary.get("backupReviewer")?,
			Some(&Value::Null),
			"{edition}"
		);
		let rows = notes
			.query(database)
			.where_eq("reviewer", Value::Json(review_key_input(&fixture.moved_id)))?
			.with_relation("reviewer")?
			.with_relation("backupReviewer")?
			.order_by("id", false)?
			.all()
			.await?;
		assert_eq!(rows.len(), 2, "{edition}");
		assert_eq!(
			rows[0].get("id")?,
			Some(&Value::Text(fixture.note.id.clone())),
			"{edition}"
		);
		assert_eq!(
			rows[1].get("id")?,
			Some(&Value::Text(fixture.other.id.clone())),
			"{edition}"
		);
		let shared = link(&rows[0], "reviewer")?
			.reference()
			.ok_or("reviewer is missing")?;
		for row in &rows {
			let projection = row.to_json();
			assert_eq!(
				projection["reviewer"],
				json!({"reviewerKey": fixture.moved_id, "name": fixture.primary.name}),
				"{edition}"
			);
			assert!(
				projection
					.get("backupReviewer")
					.is_some_and(JsonValue::is_null),
				"{edition}"
			);
			let reference = link(row, "reviewer")?
				.reference()
				.ok_or("reviewer is missing")?;
			assert!(Arc::ptr_eq(
				reference.loaded().ok_or("reviewer was not loaded")?,
				shared.loaded().ok_or("reviewer was not loaded")?
			));
		}
	}
	Ok(())
}

/// Resolves a concrete link through the public field extension interface.
fn link<'a>(record: &'a ActiveRecord, field: &str) -> TestResult<&'a LinkState> {
	Ok(record
		.bound_field(field)?
		.as_any()
		.downcast_ref::<LinkState>()
		.ok_or("field is not a link")?)
}

/// Uses the same logical shape and key conversion boundary as a decoded request.
fn review_key_input(id: &str) -> JsonValue {
	json!({"reviewerKey": format!(" {} ", id.to_lowercase())})
}
