//! Disposable MariaDB behavior test for the field-defined ActiveRecord path.

#[path = "../../testing/mod.rs"]
mod support;

use std::sync::Arc;

use db3_app::db::fields::{Generation, IntegerField, JsonField, StringField, UlidField};
use db3_app::db::{
	ActiveRecord, BehaviorFuture, Database, DbError, Field, Model, RecordBehavior, Value,
};
use support::{with_database, TestResult};

/// Normalizes a keyword at save time without changing its model definition.
struct NormalizeKeyword;

impl RecordBehavior for NormalizeKeyword {
	/// Trims and lowercases a keyword before validation and SQL.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			if let Some(Value::Text(keyword)) = record.get("keyword")? {
				let normalized = keyword.trim().to_lowercase();
				record.set("keyword", Value::Text(normalized))?;
			}
			Ok(())
		})
	}
}

/// Refuses deletion while attached to one record instance.
struct ProtectDelete;

impl RecordBehavior for ProtectDelete {
	/// Stops deletion with a domain validation error.
	fn before_delete<'a>(&'a self, _record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async { Err(DbError::Validation(vec!["keyword is protected".into()])) })
	}
}

/// Temporarily replaces keyword normalization for one record.
struct PreserveKeyword;

impl RecordBehavior for PreserveKeyword {}

/// Exercises insert, hydration, logical-column filtering, dirty update and delete.
#[tokio::test]
async fn keyword_model_round_trips_through_mariadb() {
	with_database("active_record", |database| async move {
		run_keyword_case(database)
			.await
			.expect("ActiveRecord MariaDB behavior");
	})
	.await;
}

/// Performs the Scout-like keyword workload against its disposable schema.
async fn run_keyword_case(database: Database) -> TestResult {
	sqlx::query("CREATE TABLE keyword_opportunities (id CHAR(26) PRIMARY KEY, website_id CHAR(26) NOT NULL, keyword VARCHAR(255) NOT NULL, search_volume BIGINT NOT NULL, difficulty BIGINT NULL, metadata JSON NULL, INDEX idx_website_volume (website_id, search_volume))")
		.execute(database.pool()).await?;
	let model = Model::new(
		"keyword_opportunities",
		"id",
		vec![
			Field::new("id", UlidField::default()).required(),
			Field::new("website", UlidField::default().generated(Generation::None))
				.column("website_id")
				.required(),
			Field::new("keyword", StringField::new(255)).required(),
			Field::new("searchVolume", IntegerField::default())
				.column("search_volume")
				.required(),
			Field::new("difficulty", IntegerField::default()),
			Field::new("metadata", JsonField::default()),
		],
	)?;
	let website = ulid::Ulid::new().to_string();
	let mut keyword = model.create(&database);
	keyword
		.set("website", Value::Text(website.clone()))?
		.set("keyword", Value::Text("  RUST Active Record  ".into()))?
		.set("searchVolume", Value::Integer(120))?
		.set(
			"metadata",
			Value::Json(serde_json::json!({"source": "scout"})),
		)?;
	model.attach_behavior("normalize", Arc::new(NormalizeKeyword))?;
	assert!(!keyword.persisted());
	keyword.save().await?;
	assert!(keyword.persisted());
	assert!(!keyword.dirty());
	assert_eq!(
		keyword.get("keyword")?,
		Some(&Value::Text("rust active record".into()))
	);
	assert!(matches!(keyword.get("id")?, Some(Value::Text(_))));
	let mut fetched = model
		.query(&database)
		.where_eq("website", Value::Text(website.clone()))?
		.order_by("searchVolume", true)?
		.first()
		.await?
		.expect("saved keyword should be found");
	assert_eq!(
		fetched.get("keyword")?,
		Some(&Value::Text("rust active record".into()))
	);
	assert_eq!(
		fetched.get("metadata")?,
		Some(&Value::Json(serde_json::json!({"source": "scout"})))
	);
	fetched.set("searchVolume", Value::Integer(250))?;
	assert!(fetched.dirty());
	fetched.save().await?;
	fetched.attach_behavior("normalize", Arc::new(PreserveKeyword))?;
	fetched.set("keyword", Value::Text("Mixed Case".into()))?;
	fetched.save().await?;
	assert_eq!(
		fetched.get("keyword")?,
		Some(&Value::Text("Mixed Case".into()))
	);
	assert!(fetched.detach_behavior("normalize"));
	fetched.save().await?;
	assert_eq!(
		fetched.get("keyword")?,
		Some(&Value::Text("mixed case".into()))
	);
	assert_eq!(
		model
			.query(&database)
			.where_eq("website", Value::Text(website))?
			.count()
			.await?,
		1
	);
	assert_eq!(
		model
			.query(&database)
			.where_eq("searchVolume", Value::Integer(250))?
			.count()
			.await?,
		1
	);
	assert!(matches!(
		fetched.set("unknown", Value::Integer(1)),
		Err(DbError::UnknownField(_))
	));
	fetched.set("keyword", Value::Text("x".repeat(256)))?;
	assert!(matches!(fetched.save().await, Err(DbError::Fields(_))));
	fetched.set("keyword", Value::Text("mixed case".into()))?;
	fetched.attach_behavior("protect", Arc::new(ProtectDelete))?;
	assert!(matches!(
		fetched.delete().await,
		Err(DbError::Validation(_))
	));
	assert_eq!(model.query(&database).count().await?, 1);
	assert!(fetched.detach_behavior("protect"));
	fetched.delete().await?;
	assert_eq!(model.query(&database).count().await?, 0);
	Ok(())
}
