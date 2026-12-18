//! Soft-deletion lifecycle, field-aware bulk predicates, and batch scoped relations.
#[path = "../../testing/mod.rs"]
mod support;
#[path = "record_lifecycle_contract.rs"]
mod shared;
use db3_app::db::fields::{
	IntegerField, LinkField, LinkState, StringField, TimestampAuto, TimestampField, UlidField,
};
use db3_app::db::{Field, Model, RequestPolicy, Value};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use std::collections::BTreeMap;
use std::sync::Arc;
use support::{with_database, TestResult};

struct Envelope {
	record: Arc<db3_app::db::ActiveRecord>,
}
impl Serializable for Envelope {
	/// Exports a durable identity rather than the record's attribute snapshot.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(RuntimeValue::Record(Arc::clone(&self.record)))
	}
}

/// Record deletion touches only lifecycle fields, preserves pending changes, and filters references.
#[tokio::test]
async fn soft_delete_restore_and_serialization_preserve_dirty_field_semantics() -> TestResult {
	with_database("soft_delete",|database|async move{
		sqlx::query("CREATE TABLE notes(id CHAR(26) PRIMARY KEY,title VARCHAR(80) NOT NULL,deleted_at TIMESTAMP(3) NULL,updated_at TIMESTAMP(3) NULL)").execute(database.pool()).await?;
		let model=Model::new("notes","id",vec![Field::new("id",UlidField::default()),Field::new("title",StringField::new(80)).required(),Field::new("deletedAt",TimestampField::default().precision(3)).column("deleted_at"),Field::new("updatedAt",TimestampField::default().precision(3).auto(TimestampAuto::Both)).column("updated_at")])?.with_soft_deletes("deletedAt")?;
		assert!(!model.validation_rules(&RequestPolicy::default())?.contains_key("deletedAt"));
		let mut record=model.create(&database);record.set("title",Value::Text("committed".into()))?.save().await?;let id=record.get("id")?.unwrap().clone();record.set("title",Value::Text("pending".into()))?;record.delete().await?;assert!(record.trashed()?);assert!(record.dirty());assert!(record.persisted());assert_eq!(model.query(&database).count().await?,0);assert_eq!(model.query(&database).only_trashed()?.count().await?,1);
		let selected=model.query(&database).with_trashed()?.select(&["title"])?.first_or_fail().await?;assert!(selected.trashed()?);assert_eq!(selected.get("title")?,Some(&Value::Text("committed".into())));
		let serializer=Serializer::default();serializer.registry.register::<Envelope>("notes.envelope",|state|{let RuntimeValue::Record(record)=state else{return Err(SerializationError::new("record","$"))};Ok(Envelope{record})})?;serializer.registry.register_model("app.note",Arc::clone(&model))?;assert_eq!(serializer.serialize(&Envelope{record:Arc::new(selected)}).err().unwrap().code,"trashed_active_record");
		record.restore().await?;assert!(!record.trashed()?);assert!(record.dirty());assert_eq!(model.query(&database).where_eq("id",id)?.first_or_fail().await?.get("title")?,Some(&Value::Text("committed".into())));record.save().await?;record.delete().await?;assert_eq!(model.query(&database).only_trashed()?.force_delete().await?,1);assert_eq!(model.query(&database).with_trashed()?.count().await?,0);Ok(())
	}).await
}

/// Predicates and bulk writes use field conversions and honor explicit lifecycle scopes.
#[tokio::test]
async fn typed_predicates_patch_and_bulk_soft_delete() -> TestResult {
	with_database("query_patch",|database|async move{
		sqlx::query("CREATE TABLE scores(id CHAR(26) PRIMARY KEY,title VARCHAR(80) NOT NULL,score INT,deleted_at TIMESTAMP(3) NULL)").execute(database.pool()).await?;
		let model=Model::new("scores","id",vec![Field::new("id",UlidField::default()),Field::new("title",StringField::new(80)).required(),Field::new("score",IntegerField::default()),Field::new("deletedAt",TimestampField::default().precision(3)).column("deleted_at")])?.with_soft_deletes("deletedAt")?;
		for score in 1..=3{let mut record=model.create(&database);record.set("title",Value::Text(format!("score-{score}")))?.set("score",Value::Integer(score))?.save().await?;}
		assert_eq!(model.query(&database).where_in("score",vec![])?.count().await?,0);assert_eq!(model.query(&database).where_between("score",Value::Text("1".into()),Value::Integer(2))?.count().await?,2);assert_eq!(model.query(&database).where_like("title","score-%")?.count_field("score").await?,3);
		let selected=model.query(&database).where_gte("score",Value::Integer(1))?.order_by("score",false)?.offset(1).limit(1).first_or_fail().await?;assert_eq!(selected.get("score")?,Some(&Value::Integer(2)));
		assert_eq!(model.query(&database).where_in("score",vec![Value::Integer(2),Value::Integer(3)])?.patch(BTreeMap::from([("title".into(),Value::Text(" patched ".into()))])).await?,2);assert!(model.query(&database).patch(BTreeMap::from([("title".into(),Value::Null)])).await.is_err());assert_eq!(model.query(&database).where_eq("title",Value::Text("patched".into()))?.count().await?,2);
		assert_eq!(model.query(&database).where_gt("score",Value::Integer(1))?.delete().await?,2);assert_eq!(model.query(&database).count().await?,1);assert_eq!(model.query(&database).only_trashed()?.patch(BTreeMap::from([("title".into(),Value::Text("restored".into()))])).await?,2);assert_eq!(model.query(&database).restore().await?,2);assert_eq!(model.query(&database).count().await?,3);Ok(())
	}).await
}

/// Batch loading preserves shared identity, explicit projection and read-your-own-transaction writes.
#[tokio::test]
async fn eager_links_share_records_and_retain_transaction_scope() -> TestResult {
	with_database("eager_links",|database|async move{
		sqlx::query("CREATE TABLE authors(id CHAR(26) PRIMARY KEY,name VARCHAR(80))").execute(database.pool()).await?;sqlx::query("CREATE TABLE posts(id CHAR(26) PRIMARY KEY,title VARCHAR(80),author_id CHAR(26),FOREIGN KEY(author_id) REFERENCES authors(id))").execute(database.pool()).await?;
		let authors=Model::new("authors","id",vec![Field::new("id",UlidField::default()),Field::new("name",StringField::new(80))])?;let target=Arc::clone(&authors);let posts=Model::new("posts","id",vec![Field::new("id",UlidField::default()),Field::new("title",StringField::new(80)),Field::new("author",LinkField::new(move||Arc::clone(&target)))])?;
		let owner=database.begin().await?;let scope=owner.scope();let mut author=authors.create_in(&scope);author.set("name",Value::Text("uncommitted author".into()))?.save().await?;let id=author.get("id")?.unwrap().clone();for title in ["first","second"]{let mut post=posts.create_in(&scope);post.set("title",Value::Text(title.into()))?.set("author",id.clone())?.save().await?;}
		let loaded=posts.query_in(&scope).select(&["title"])?.with_relation("authors")?.all().await?;assert_eq!(loaded.len(),2);assert_eq!(loaded[0].to_json()["author"]["name"],"uncommitted author");assert!(!loaded[0].dirty());let first=loaded[0].bound_field("author")?.as_any().downcast_ref::<LinkState>().unwrap().reference().unwrap();let second=loaded[1].bound_field("author")?.as_any().downcast_ref::<LinkState>().unwrap().reference().unwrap();assert!(Arc::ptr_eq(first.loaded().unwrap(),second.loaded().unwrap()));assert!(first.loaded().unwrap().transaction_scope().is_some());owner.rollback().await?;assert_eq!(posts.query(&database).count().await?,0);Ok(())
	}).await
}
