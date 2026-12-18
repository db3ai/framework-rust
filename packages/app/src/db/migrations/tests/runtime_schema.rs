//! Actual MariaDB execution of reviewed SQL generated from real framework field schemas.
#[path = "../../../testing/mod.rs"]
mod support;
#[path = "generation_contract.rs"]
mod shared;
#[path = "table_design_contract.rs"]
mod table_design;
use db3_app::db::fields::{JsonField, LinkField, StringField, UlidField};
use db3_app::db::migrations::{MigrationPolicy, SchemaColumn, SchemaPlan, SchemaSnapshot};
use db3_app::db::{Field, Model};
use serde_json::json;
use sqlx::Row;
use std::sync::Arc;
use support::{with_database, TestResult};

/// Preserves model migration identity when only the input order of a JSON default changes.
#[test]
fn schema_fingerprint_ignores_json_default_order() -> TestResult {
	let model = Model::new("reports", "id", vec![
		Field::new("id", UlidField::default()),
		Field::new("details", JsonField::default()),
	])?;
	let mut left = SchemaSnapshot::from_models(&[model])?;
	left.tables.get_mut("reports").unwrap().columns.get_mut("details").unwrap().default =
		Some(json!({"z": 2, "a": {"b": 1, "a": 3}}));
	let mut right = left.clone();
	right.tables.get_mut("reports").unwrap().columns.get_mut("details").unwrap().default =
		Some(json!({"a": {"a": 3, "b": 1}, "z": 2}));
	assert_eq!(left.hash()?, right.hash()?);
	let empty = SchemaSnapshot::default();
	let left_sql = SchemaPlan::between(&empty, &left)?.render_sql(MigrationPolicy::default())?;
	let right_sql = SchemaPlan::between(&empty, &right)?.render_sql(MigrationPolicy::default())?;
	assert_eq!(left_sql, right_sql);
	Ok(())
}

/// Generated forward DDL creates real foreign keys/JSON checks and preserves static defaults safely.
#[tokio::test]
async fn reviewed_generated_sql_executes_on_mariadb() -> TestResult {
	with_database("schema_plan", |database| async move {
		let authors = Model::new("authors", "id", vec![Field::new("id", UlidField::default()), Field::new("name", StringField::new(80))])?;
		let target = Arc::clone(&authors);
		let posts = Model::new("posts", "id", vec![Field::new("id", UlidField::default()), Field::new("title", StringField::new(80)), Field::new("payload", JsonField::default()), Field::new("author", LinkField::new(move || Arc::clone(&target)))])?;
		let mut snapshot = SchemaSnapshot::from_models(&[authors, posts])?;
		snapshot.tables.get_mut("posts").unwrap().comment = Some("A person's posts".into());
		let create = SchemaPlan::between(&SchemaSnapshot::default(), &snapshot)?.render_sql(MigrationPolicy::default())?;
		sqlx::raw_sql(&create).execute(database.pool()).await?;
		let id = ulid::Ulid::new().to_string();
		sqlx::query("INSERT INTO posts(id,title,payload) VALUES(?, 'first', '{\"valid\":true}')").bind(&id).execute(database.pool()).await?;
		assert!(sqlx::query("INSERT INTO posts(id,payload) VALUES(?, 'invalid json')").bind(ulid::Ulid::new().to_string()).execute(database.pool()).await.is_err());
		assert!(sqlx::query("INSERT INTO posts(id,author_id) VALUES(?, ?)").bind(ulid::Ulid::new().to_string()).bind(ulid::Ulid::new().to_string()).execute(database.pool()).await.is_err());
		let mut desired = snapshot.clone();
		let default = "literal'); DROP TABLE posts; --\\path";
		desired.tables.get_mut("posts").unwrap().columns.insert("extra".into(), SchemaColumn { name: "extra".into(), sql_type: "varchar(120)".into(), nullable: false, primary: false, unique: false, auto_increment: false, default: Some(json!(default)), comment: Some("A person's extra value".into()) });
		desired.tables.get_mut("posts").unwrap().columns.get_mut("title").unwrap().sql_type = "varchar(160)".into();
		let alter = SchemaPlan::between(&snapshot, &desired)?.render_sql(MigrationPolicy::default())?;
		sqlx::raw_sql(&alter).execute(database.pool()).await?;
		let row = sqlx::query("SELECT extra FROM posts WHERE id=?").bind(&id).fetch_one(database.pool()).await?;
		assert_eq!(row.try_get::<String, _>("extra")?, default);
		let field = sqlx::query("SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='posts' AND COLUMN_NAME='title'").fetch_one(database.pool()).await?;
		assert_eq!(field.try_get::<u64, _>(0)?, 160);
		Ok(())
	}).await
}
