//! Concrete field storage round trips against disposable MariaDB schemas.

#[path = "../../testing/mod.rs"]
mod support;

use db3_app::db::fields::*;
use db3_app::db::{Field, Model, Value, VectorOrder, VectorSimilarityOptions};
use serde_json::json;
use support::{with_database, TestResult};

/// Exercises concrete scalar codecs through SQL, generated keys, queries, and public JSON.
#[tokio::test]
async fn concrete_scalar_fields_round_trip_exactly() -> TestResult {
	with_database("field_storage", |database| async move {
		sqlx::query("CREATE TABLE samples (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, title VARCHAR(80), body LONGTEXT, email VARCHAR(255), url LONGTEXT, uuid CHAR(36), choice VARCHAR(255), quantity INT, enabled BOOLEAN, amount DECIMAL(30,8), happened TIMESTAMP(3) NULL, metadata JSON, json_text TEXT, json_long LONGTEXT, tags JSON, updated TIMESTAMP(3) NULL)").execute(database.pool()).await?;
		let model = Model::new("samples", "id", vec![
			Field::new("id", BigIncrementsField::default()),
			Field::new("title", StringField::new(80)),
			Field::new("body", TextField::default()),
			Field::new("email", EmailField::default()),
			Field::new("url", UrlField::default()),
			Field::new("uuid", CharUuidField::default()),
			Field::new("choice", ChoiceStringField::new(["Draft", "Published"]).case_sensitive(false)),
			Field::new("quantity", IntegerField::default()),
			Field::new("enabled", BooleanField::default()),
			Field::new("amount", DecimalField::new(30, 8)),
			Field::new("happened", TimestampField::default().precision(3)),
			Field::new("metadata", JsonField::default()),
			Field::new("json_text", JsonStringField::text()),
			Field::new("json_long", JsonStringField::long_text()),
			Field::new("tags", StringListField::default()),
			Field::new("updated", TimestampField::default().precision(3).auto(TimestampAuto::Both)),
		])?;
		let mut record = model.create(&database);
		assert_eq!(record.get("id")?, None);
		for (name, value) in [
			("title", Value::Text("  field-owned  ".into())),
			("body", Value::Text("Content ".repeat(300))),
			("email", Value::Text("  STEVE@EXAMPLE.COM ".into())),
			("url", Value::Text("example.com/path".into())),
			("uuid", Value::Text("123e4567-e89b-12d3-a456-426614174000".into())),
			("choice", Value::Text("published".into())),
			("quantity", Value::Text("42.9".into())),
			("enabled", Value::Text("yes".into())),
			("amount", Value::Text("9007199254740993.12345678".into())),
			("happened", Value::Text("2026-11-09T12:30:45.123+02:00".into())),
			("metadata", Value::Text("{\"nested\":[1,true]}".into())),
			("json_text", Value::Json(json!({"shape":"text"}))),
			("json_long", Value::Json(json!("quoted JSON string"))),
			("tags", Value::Text("  Rust, rust\nMariaDB  ".into())),
		] { record.set(name, value)?; }
		record.save().await?;
		assert!(matches!(record.get("id")?, Some(Value::Unsigned(1))));
		assert!(!record.dirty());
		let loaded = model.query(&database).where_eq("email", Value::Text(" STEVE@EXAMPLE.COM ".into()))?.first().await?.expect("normalized email query");
		assert_eq!(loaded.get("title")?, Some(&Value::Text("field-owned".into())));
		assert_eq!(loaded.get("body")?, record.get("body")?);
		assert_eq!(loaded.get("url")?, Some(&Value::Text("https://example.com/path".into())));
		assert_eq!(loaded.get("choice")?, Some(&Value::Text("Published".into())));
		assert_eq!(loaded.get("quantity")?, Some(&Value::Integer(42)));
		assert_eq!(loaded.get("enabled")?, Some(&Value::Boolean(true)));
		assert_eq!(loaded.get("amount")?, Some(&Value::Decimal("9007199254740993.12345678".into())));
		assert_eq!(loaded.get("happened")?, Some(&Value::Timestamp("2026-11-09T10:30:45.123Z".into())));
		assert_eq!(loaded.get("metadata")?, Some(&Value::Json(json!({"nested":[1,true]}))));
		assert_eq!(loaded.get("json_text")?, Some(&Value::Json(json!({"shape":"text"}))));
		assert_eq!(loaded.get("json_long")?, Some(&Value::Json(json!("quoted JSON string"))));
		assert_eq!(loaded.get("tags")?, Some(&Value::Json(json!(["Rust", "MariaDB"]))));
		// A projected update still applies automatic timestamp behavior.
		sqlx::query("UPDATE samples SET updated='2020-01-01 00:00:00.000'").execute(database.pool()).await?;
		let mut projected = model.query(&database).select(&["title"])?.first().await?.expect("projected record");
		assert_eq!(projected.get("updated")?, None);
		projected.set("title", Value::Text("projection".into()))?.save().await?;
		assert!(matches!(projected.get("updated")?, Some(Value::Timestamp(_))));
		let (updated,): (String,) = sqlx::query_as("SELECT CAST(updated AS CHAR) FROM samples").fetch_one(database.pool()).await?;
		assert!(!updated.starts_with("2020-01-01"));
		let (stored_amount,): (String,) = sqlx::query_as("SELECT CAST(amount AS CHAR) FROM samples").fetch_one(database.pool()).await?;
		assert_eq!(stored_amount, "9007199254740993.12345678");
		assert_eq!(loaded.to_json()["amount"], "9007199254740993.12345678");
		record.set("amount", Value::Text("1.123456789".into()))?;
		assert!(record.save().await.is_err());
		assert!(record.dirty());
		Ok(())
	}).await
}

/// Retrieves database-generated ULIDs without manufacturing a replacement in memory.
#[tokio::test]
async fn database_generated_ulid_is_returned_and_hydrated() -> TestResult {
	with_database("db_ulid", |database| async move {
		sqlx::query("CREATE TABLE generated_ids (id CHAR(26) PRIMARY KEY DEFAULT '01ARZ3NDEKTSV4RRFFQ69G5FAV', title VARCHAR(80))").execute(database.pool()).await?;
		let model = Model::new("generated_ids", "id", vec![Field::new("id", UlidField::default().generated(Generation::Database)), Field::new("title", StringField::new(80))])?;
		let mut record = model.create(&database);
		assert_eq!(record.get("id")?, None);
		record.set("title", Value::Text("generated".into()))?.save().await?;
		assert_eq!(record.get("id")?, Some(&Value::Text("01ARZ3NDEKTSV4RRFFQ69G5FAV".into())));
		record.set("title", Value::Text("updated".into()))?.save().await?;
		assert_eq!(model.query(&database).count().await?, 1);
		Ok(())
	}).await
}

/// Uses the native vector column and SQL conversion while preserving explicit selection.
#[tokio::test]
async fn native_vectors_round_trip_and_reject_wrong_dimensions() -> TestResult {
	with_database("field_vector", |database| async move {
		sqlx::query("CREATE TABLE embeddings (id CHAR(26) PRIMARY KEY, title VARCHAR(80), embedding VECTOR(3))").execute(database.pool()).await?;
		let model = Model::new("embeddings", "id", vec![Field::new("id", UlidField::default()), Field::new("title", StringField::new(80)), Field::new("embedding", VectorField::new(3))])?;
		let mut record = model.create(&database);
		record.set("title", Value::Text("vector".into()))?.set("embedding", Value::Json(json!([0.25,-1.5,4.0])))?.save().await?;
		let ordinary = model.query(&database).first().await?.expect("saved vector record");
		assert_eq!(ordinary.get("embedding")?, None);
		let mut loaded = model.query(&database).includes("embedding")?.first().await?.expect("explicit vector record");
		assert_eq!(loaded.get("embedding")?, Some(&Value::Vector(vec![0.25,-1.5,4.0])));
		loaded.set("embedding", Value::Vector(vec![1.0,2.0]))?;
		assert!(loaded.save().await.is_err());
		let (dimensions,): (i64,) = sqlx::query_as("SELECT OCTET_LENGTH(embedding) DIV 4 FROM embeddings").fetch_one(database.pool()).await?;
		assert_eq!(dimensions, 3);
		let mut other = model.create(&database);
		other.set("title", Value::Text("orthogonal".into()))?.set("embedding", Value::Vector(vec![0.0, 1.0, 0.0]))?.save().await?;
		let mut nearest = model.create(&database);
		nearest.set("title", Value::Text("nearest".into()))?.set("embedding", Value::Vector(vec![0.8, 0.6, 0.0]))?.save().await?;
		let cutoff = || VectorSimilarityOptions { alias: "near_distance".into(), max_distance: Some(0.25), ..Default::default() };
		let rows = model.query(&database).where_vector_similar_to("embedding", vec![1.0, 0.0, 0.0], cutoff())?.all().await?;
		assert_eq!(rows.len(), 1);
		assert_eq!(rows[0].get("title")?, Some(&Value::Text("nearest".into())));
		assert_eq!(rows[0].get("embedding")?, None);
		assert!((rows[0].vector_distance("near_distance").expect("computed distance") - 0.2).abs() < 0.00001);
		assert_eq!(model.query(&database).where_vector_similar_to("embedding", vec![1.0, 0.0, 0.0], cutoff())?.count().await?, 1);
		let farthest = model.query(&database).where_vector_similar_to("embedding", vec![1.0, 0.0, 0.0],
			VectorSimilarityOptions { order: Some(VectorOrder::Farthest), ..Default::default() })?.first_or_fail().await?;
		assert_eq!(farthest.get("title")?, Some(&Value::Text("orthogonal".into())));
		assert!(model.query(&database).where_vector_similar_to("embedding", vec![1.0, 0.0], cutoff()).is_err());
		assert!(model.query(&database).where_vector_similar_to("embedding", vec![1.0, 0.0, 0.0],
			VectorSimilarityOptions { alias: "title".into(), ..Default::default() }).is_err());
		Ok(())
	}).await
}
