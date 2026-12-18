//! Real MariaDB contracts for explicit, cached, field-owned relationships.

#[path = "../../testing/mod.rs"]
mod support;

use std::sync::{Arc, OnceLock, Weak};

use db3_app::db::fields::{
	BigIncrementsField, Generation, LinkField, LinkState, ReferentialAction, StorageType,
	StringField, UlidField,
};
use db3_app::db::{ActiveRecord, Database, DbError, Field, Model, RequestPolicy, Value};
use db3_app::validation::Rule;
use serde_json::json;
use support::with_database;

/// Defines canonical target and owner models with a renamed target primary key.
fn relation_models() -> (Arc<Model>, Arc<Model>) {
	let users = Model::new(
		"relation_users",
		"userId",
		vec![
			Field::new("userId", UlidField::default()).column("user_key"),
			Field::new("name", StringField::new(64)).required(),
			Field::new("privateToken", StringField::new(64))
				.column("private_token")
				.hidden(),
		],
	)
	.unwrap();
	let target = Arc::clone(&users);
	let posts = Model::new(
		"relation_posts",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(64)).required(),
			Field::new(
				"author",
				LinkField::new(move || Arc::clone(&target)).on_delete(ReferentialAction::Restrict),
			)
			.required(),
		],
	)
	.unwrap();
	(users, posts)
}

/// Creates actual foreign-key constraints independently from schema metadata.
async fn create_tables(database: &Database) {
	sqlx::query("CREATE TABLE relation_users (user_key CHAR(26) PRIMARY KEY, name VARCHAR(64) NOT NULL, private_token VARCHAR(64) NULL)")
		.execute(database.pool()).await.unwrap();
	sqlx::query("CREATE TABLE relation_posts (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL, author_id CHAR(26) NOT NULL, FOREIGN KEY (author_id) REFERENCES relation_users (user_key) ON DELETE RESTRICT)")
		.execute(database.pool()).await.unwrap();
}

/// Persists a target whose hidden value must remain absent from included JSON.
async fn create_user(model: &Arc<Model>, database: &Database, name: &str) -> ActiveRecord {
	let mut user = model.create(database);
	user.set("name", Value::Text(name.into())).unwrap();
	user.set("privateToken", Value::Text("private-value".into()))
		.unwrap();
	user.save().await.unwrap();
	user
}

/// Resolves the concrete relationship API through the public extension seam.
fn link<'a>(record: &'a ActiveRecord, name: &str) -> &'a LinkState {
	record
		.bound_field(name)
		.unwrap()
		.as_any()
		.downcast_ref::<LinkState>()
		.unwrap()
}

/// Resolves mutable relation operations without inspecting private state.
fn link_mut<'a>(record: &'a mut ActiveRecord, name: &str) -> &'a mut LinkState {
	record
		.bound_field_mut(name)
		.unwrap()
		.as_any_mut()
		.downcast_mut::<LinkState>()
		.unwrap()
}

/// Assignment and predicates normalize IDs; cached loading alone does not expand JSON.
#[tokio::test]
async fn round_trips_normalized_references_and_includes_only_explicitly() {
	with_database("link_roundtrip", |database| async move {
		create_tables(&database).await;
		let (users, posts) = relation_models();
		let user = create_user(&users, &database, "Alice").await;
		let id = user.get("userId").unwrap().cloned().unwrap();
		let Value::Text(text) = &id else {
			panic!("ULID targets expose text identifiers");
		};
		let input = Value::Json(json!({ "userId": format!(" {} ", text.to_lowercase()) }));
		let mut post = posts.create(&database);
		post.set("title", Value::Text("First post".into())).unwrap();
		post.set("author", input.clone()).unwrap();
		assert_eq!(post.get("author").unwrap(), Some(&id));
		post.save().await.unwrap();
		let mut fetched = posts
			.query(&database)
			.where_eq("author", input)
			.unwrap()
			.first()
			.await
			.unwrap()
			.unwrap();
		assert_eq!(fetched.to_json()["author"], id.to_json());
		let reference = link(&fetched, "author").reference().unwrap();
		assert_eq!(reference.id(), &id);
		assert!(!reference.is_loaded());
		assert!(reference.loaded().is_none());
		let clone = reference.clone();
		let (first, second) = tokio::join!(reference.load(&database), clone.load(&database));
		let first = first.unwrap().unwrap();
		let second = second.unwrap().unwrap();
		assert!(Arc::ptr_eq(&first, &second));
		assert!(reference.is_loaded());
		assert!(clone.is_loaded());
		assert_eq!(fetched.to_json()["author"], id.to_json());
		sqlx::query("UPDATE relation_users SET name = 'Changed in storage'")
			.execute(database.pool())
			.await
			.unwrap();
		let cached = reference.load_or_fail(&database).await.unwrap();
		assert_eq!(
			cached.get("name").unwrap(),
			Some(&Value::Text("Alice".into()))
		);
		link_mut(&mut fetched, "author")
			.include(&database)
			.await
			.unwrap();
		let public = fetched.to_json();
		assert_eq!(public["author"]["name"], "Alice");
		assert!(public["author"].get("privateToken").is_none());
		assert!(!fetched.dirty());
	})
	.await;
}

/// Typed record assignment shares caches, rejects other models and resets on reassignment.
#[tokio::test]
async fn assigns_persisted_targets_and_invalidates_old_relation_state() {
	with_database("link_assignment", |database| async move {
		create_tables(&database).await;
		let (users, posts) = relation_models();
		let alice = Arc::new(create_user(&users, &database, "Alice").await);
		let bob = Arc::new(create_user(&users, &database, "Bob").await);
		let alice_id = alice.get("userId").unwrap().cloned().unwrap();
		let bob_id = bob.get("userId").unwrap().cloned().unwrap();
		let mut post = posts.create(&database);
		post.set("title", Value::Text("Assigned record".into()))
			.unwrap();
		link_mut(&mut post, "author")
			.set_record(Arc::clone(&alice))
			.unwrap();
		let old_reference = link(&post, "author").reference().unwrap();
		assert!(old_reference.is_loaded());
		assert!(Arc::ptr_eq(old_reference.loaded().unwrap(), &alice));
		assert_eq!(post.to_json()["author"], alice_id.to_json());
		link_mut(&mut post, "author")
			.include(&database)
			.await
			.unwrap();
		assert_eq!(post.to_json()["author"]["name"], "Alice");
		post.set("author", bob_id.clone()).unwrap();
		assert_eq!(post.to_json()["author"], bob_id.to_json());
		assert!(!link(&post, "author").reference().unwrap().is_loaded());
		assert_eq!(old_reference.id(), &alice_id);
		assert_eq!(
			old_reference.loaded().unwrap().get("name").unwrap(),
			Some(&Value::Text("Alice".into()))
		);
		assert!(link_mut(&mut post, "author")
			.set_record(Arc::new(users.create(&database)))
			.is_err());
		let (different_model, _) = relation_models();
		let different_record = Arc::new(
			different_model
				.query(&database)
				.where_eq("userId", bob_id.clone())
				.unwrap()
				.first()
				.await
				.unwrap()
				.unwrap(),
		);
		assert!(link_mut(&mut post, "author")
			.set_record(different_record)
			.is_err());
		assert_eq!(post.get("author").unwrap(), Some(&bob_id));
		link_mut(&mut post, "author")
			.set_record(Arc::clone(&bob))
			.unwrap();
		post.save().await.unwrap();
		let stored: (String,) = sqlx::query_as("SELECT author_id FROM relation_posts")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!(Some(&Value::Text(stored.0)), post.get("author").unwrap());
	})
	.await;
}

/// Failed loads remain retryable; confirmed missing rows stay cached until reassignment.
#[tokio::test]
async fn distinguishes_load_failure_missing_target_and_new_reference() {
	with_database("link_missing", |database| async move {
		let (users, posts) = relation_models();
		let missing_id = Value::Text(ulid::Ulid::new().to_string());
		let mut post = posts.create(&database);
		post.set("author", missing_id.clone()).unwrap();
		let reference = link(&post, "author").reference().unwrap();
		assert!(matches!(
			reference.load(&database).await,
			Err(DbError::Sql(_))
		));
		assert!(!reference.is_loaded());
		create_tables(&database).await;
		assert!(reference.load(&database).await.unwrap().is_none());
		assert!(reference.is_loaded());
		assert!(reference.loaded().is_none());
		assert!(matches!(
			reference.load_or_fail(&database).await,
			Err(DbError::NotFound)
		));
		let mut appeared = users.create(&database);
		appeared.set("userId", missing_id.clone()).unwrap();
		appeared
			.set("name", Value::Text("New target".into()))
			.unwrap();
		appeared.save().await.unwrap();
		assert!(reference.load(&database).await.unwrap().is_none());
		post.set("author", missing_id).unwrap();
		let refreshed = link(&post, "author").reference().unwrap();
		assert!(!refreshed.is_loaded());
		assert_eq!(
			refreshed
				.load_or_fail(&database)
				.await
				.unwrap()
				.get("name")
				.unwrap(),
			Some(&Value::Text("New target".into()))
		);
	})
	.await;
}

/// Projected relations remain unloaded and cannot become false null through inclusion.
#[tokio::test]
async fn projected_relation_preserves_required_foreign_key() {
	with_database("link_projection", |database| async move {
		create_tables(&database).await;
		let (users, posts) = relation_models();
		let user = create_user(&users, &database, "Alice").await;
		let id = user.get("userId").unwrap().cloned().unwrap();
		let mut post = posts.create(&database);
		post.set("title", Value::Text("Original".into())).unwrap();
		post.set("author", id.clone()).unwrap();
		post.save().await.unwrap();
		let mut projected = posts
			.query(&database)
			.select(&["title"])
			.unwrap()
			.first()
			.await
			.unwrap()
			.unwrap();
		assert_eq!(projected.get("author").unwrap(), None);
		assert!(link(&projected, "author").reference().is_none());
		assert!(projected.to_json().get("author").is_none());
		assert!(link_mut(&mut projected, "author")
			.include(&database)
			.await
			.is_err());
		assert!(projected.to_json().get("author").is_none());
		projected
			.set("title", Value::Text("Updated".into()))
			.unwrap();
		projected.save().await.unwrap();
		let stored = posts.query(&database).first().await.unwrap().unwrap();
		assert_eq!(stored.get("author").unwrap(), Some(&id));
		assert_eq!(
			stored.get("title").unwrap(),
			Some(&Value::Text("Updated".into()))
		);
	})
	.await;
}

/// Foreign-key schema inherits storage without auto-increment or primary generation.
#[test]
fn foreign_key_schema_does_not_inherit_primary_generation() {
	let users = Model::new(
		"numeric_users",
		"id",
		vec![Field::new("id", BigIncrementsField::default())],
	)
	.unwrap();
	let target = Arc::clone(&users);
	let posts = Model::new(
		"numeric_posts",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new(
				"author",
				LinkField::new(move || Arc::clone(&target)).on_delete(ReferentialAction::SetNull),
			),
		],
	)
	.unwrap();
	let source = &users.field_schema("id").unwrap().columns[0];
	let schema = posts.field_schema("author").unwrap();
	let foreign = &schema.columns[0];
	assert!(source.auto_increment);
	assert_eq!(foreign.sql_type, source.sql_type);
	assert_eq!(foreign.storage, StorageType::Unsigned);
	assert!(!foreign.auto_increment);
	assert!(!foreign.primary);
	assert!(foreign.nullable);
	assert_eq!(
		posts.field("author").unwrap().options.generated,
		Generation::None
	);
	assert_eq!(schema.foreign_keys[0].references_table, "numeric_users");
	assert_eq!(schema.foreign_keys[0].references_column, "id");
	assert_eq!(
		schema.foreign_keys[0].on_delete.as_deref(),
		Some("SET NULL")
	);
	let rules = posts.validation_rules(&RequestPolicy::default()).unwrap();
	assert!(matches!(rules["author"].as_slice(), [Rule::Nullable]));
}

/// Explicit key metadata permits self-reference without recursive model construction.
#[tokio::test]
async fn self_reference_uses_key_blueprint_without_construction_cycle() {
	with_database("link_self", |database| async move {
		let slot = Arc::new(OnceLock::<Weak<Model>>::new());
		let target_slot = Arc::clone(&slot);
		let parent = LinkField::new(move || {
			target_slot.get().and_then(Weak::upgrade).expect("self target is bound before record use")
		}).target_schema("relation_nodes", Field::new("id", UlidField::default())).on_delete(ReferentialAction::SetNull);
		let model = Model::new("relation_nodes", "id", vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(64)).required(),
			Field::new("parent", parent),
		]).unwrap();
		assert!(slot.set(Arc::downgrade(&model)).is_ok());
		sqlx::query("CREATE TABLE relation_nodes (id CHAR(26) PRIMARY KEY, title VARCHAR(64) NOT NULL, parent_id CHAR(26) NULL, FOREIGN KEY (parent_id) REFERENCES relation_nodes (id) ON DELETE SET NULL)")
			.execute(database.pool()).await.unwrap();
		let mut root = model.create(&database);
		root.set("title", Value::Text("Root".into())).unwrap();
		root.save().await.unwrap();
		let mut child = model.create(&database);
		child.set("title", Value::Text("Child".into())).unwrap();
		child.set("parent", root.get("id").unwrap().cloned().unwrap()).unwrap();
		child.save().await.unwrap();
		link_mut(&mut child, "parent").include(&database).await.unwrap();
		assert_eq!(child.to_json()["parent"]["title"], "Root");
		assert_eq!(child.to_json()["parent"]["parent"], serde_json::Value::Null);
		assert!(!child.dirty());
	}).await;
}
