//! Portable MariaDB fixtures for explicit link projection and record trash scopes.

use super::support::{TestResult, with_database};
use db3_app::db::fields::{
	Generation, LinkField, LinkState, ReferentialAction, StringField, TimestampAuto,
	TimestampField, UlidField,
};
use db3_app::db::{ActiveRecord, Database, Field, Model, Value};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Deserialize)]
struct AuthorInput {
	id: String,
	owner: String,
	name: String,
}

#[derive(Deserialize)]
struct PostInput {
	id: String,
	title: String,
	author: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Counts {
	live: i64,
	trashed: i64,
	total: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lifecycle {
	version: usize,
	author: AuthorInput,
	other: AuthorInput,
	posts: Vec<PostInput>,
	private_value: String,
	pending_name: String,
	patch_name: String,
	counts: HashMap<String, Counts>,
}

/// Exercises the same rows and observations as the TypeScript and Go runners.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and a disposable MariaDB instance"]
async fn shared_record_lifecycle() -> TestResult {
	let path = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?)
		.join("fixtures/record-lifecycle-v1.json");
	let fixture: Lifecycle = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	with_database("record_lifecycle", |database| async move {
		let (authors, posts) = models(&database).await?;
		let mut author =
			save_author(&database, &authors, &fixture.author, &fixture.private_value).await?;
		save_author(&database, &authors, &fixture.other, &fixture.private_value).await?;
		for input in &fixture.posts {
			let mut post = posts.create(&database);
			post.set("id", text(&input.id))?
				.set("title", text(&input.title))?
				.set("author", input.author.as_deref().map_or(Value::Null, text))?
				.save()
				.await?;
		}
		check_links(&database, &posts, &fixture).await?;
		check_query_window(&database, &posts, &fixture).await?;
		check_counts(&database, &authors, &fixture.counts["initial"]).await?;

		author.set("name", text(&fixture.pending_name))?;
		author.delete().await?;
		assert!(author.trashed()?);
		assert_eq!(author.get("deletedAt")?, author.get("updatedAt")?);
		assert!(
			by_author(&database, &authors, &fixture.author.id)
				.await?
				.is_none()
		);
		let deleted = authors
			.query(&database)
			.only_trashed()?
			.where_eq("authorId", text(&fixture.author.id))?
			.first_or_fail()
			.await?;
		assert_eq!(deleted.to_json()["name"], fixture.author.name);
		let plain = posts
			.query(&database)
			.where_eq("id", text(&fixture.posts[0].id))?
			.first_or_fail()
			.await?;
		assert_eq!(plain.to_json()["author"], fixture.author.id);
		let expanded = posts
			.query(&database)
			.with_relation("author")?
			.where_eq("id", text(&fixture.posts[0].id))?
			.first_or_fail()
			.await?;
		assert!(expanded.to_json()["author"].is_null());
		check_counts(&database, &authors, &fixture.counts["deleted"]).await?;
		check_transactional_patch(&database, &authors, &fixture).await?;

		author.restore().await?;
		assert!(!author.trashed()?);
		let restored = by_author(&database, &authors, &fixture.author.id)
			.await?
			.unwrap();
		assert_eq!(restored.to_json()["name"], fixture.author.name);
		author.save().await?;
		let saved = by_author(&database, &authors, &fixture.author.id)
			.await?
			.unwrap();
		assert_eq!(saved.to_json()["name"], fixture.pending_name);
		check_counts(&database, &authors, &fixture.counts["restored"]).await?;

		// Fresh builders share the same owner predicate across each bulk lifecycle action.
		let owned = || {
			authors
				.query(&database)
				.where_eq("owner", text(&fixture.author.owner))
		};
		assert_eq!(owned()?.delete().await?, 1);
		assert_eq!(
			authors
				.query(&database)
				.where_eq("owner", text(&fixture.other.owner))?
				.restore()
				.await?,
			0
		);
		assert_eq!(owned()?.restore().await?, 1);
		assert_eq!(owned()?.only_trashed()?.force_delete().await?, 0);
		assert_eq!(owned()?.delete().await?, 1);
		assert_eq!(owned()?.only_trashed()?.force_delete().await?, 1);
		check_counts(&database, &authors, &fixture.counts["purged"]).await?;
		let purged = posts
			.query(&database)
			.where_eq("id", text(&fixture.posts[0].id))?
			.first_or_fail()
			.await?;
		assert!(purged.to_json()["author"].is_null());
		Ok(())
	})
	.await
}

/// Verifies typed filters and counts independently of the page's window.
async fn check_query_window(
	database: &Database,
	posts: &Arc<Model>,
	fixture: &Lifecycle,
) -> TestResult {
	let query = || posts.query(database);
	let first = &fixture.posts[0];
	let second = &fixture.posts[1];
	let last = &fixture.posts[2];
	assert_eq!(query().where_null("author")?.count().await?, 1);
	assert_eq!(query().where_not_null("author")?.count().await?, 2);
	assert_eq!(
		query()
			.where_between("id", text(&first.id), text(&second.id))?
			.count()
			.await?,
		2
	);
	assert_eq!(query().where_like("title", "Second%")?.count().await?, 1);
	assert_eq!(
		query().where_not_like("title", "Second%")?.count().await?,
		2
	);
	let tail = query()
		.where_gt("id", text(&first.id))?
		.order_by("id", false)?
		.offset(1)
		.select(&["title"])?
		.all()
		.await?;
	assert_eq!(tail.len(), 1);
	assert_eq!(tail[0].to_json()["title"], last.title);
	let page = query()
		.order_by("id", false)?
		.offset(2)
		.limit(1)
		.select(&["title"])?;
	assert_eq!(page.clone().count().await?, 3);
	assert_eq!(page.clone().count_field("author").await?, 2);
	assert_eq!(page.first_or_fail().await?.to_json()["title"], last.title);
	Ok(())
}

/// Checks the trash scope and preserves the original row after the caller rolls back.
async fn check_transactional_patch(
	database: &Database,
	authors: &Arc<Model>,
	fixture: &Lifecycle,
) -> TestResult {
	let owned = || {
		authors
			.query(database)
			.where_eq("owner", text(&fixture.author.owner))
	};
	let edits = BTreeMap::from([("name".into(), text(&fixture.patch_name))]);
	assert_eq!(owned()?.patch(edits.clone()).await?, 0);
	// The caller rolls back this edit while preserving the earlier committed trash marker.
	let owner = database.begin().await?;
	let scope = owner.scope();
	let trashed = || {
		authors
			.query_in(&scope)
			.where_eq("owner", text(&fixture.author.owner))?
			.only_trashed()
	};
	assert_eq!(trashed()?.patch(edits).await?, 1);
	assert_eq!(
		trashed()?.first_or_fail().await?.to_json()["name"],
		fixture.patch_name
	);
	owner.rollback().await?;
	assert_eq!(
		owned()?.only_trashed()?.first_or_fail().await?.to_json()["name"],
		fixture.author.name
	);
	Ok(())
}

/// Defines both field-composed models over MariaDB tables with an actual FK action.
async fn models(
	database: &Database,
) -> Result<(Arc<Model>, Arc<Model>), Box<dyn std::error::Error + Send + Sync>> {
	sqlx::query("CREATE TABLE fixture_authors (author_key CHAR(26) PRIMARY KEY, owner VARCHAR(32) NOT NULL, name VARCHAR(80) NOT NULL, private_value VARCHAR(80), deleted_at DATETIME(3), updated_at DATETIME(3))")
		.execute(database.pool()).await?;
	sqlx::query("CREATE TABLE fixture_posts (id CHAR(26) PRIMARY KEY, title VARCHAR(80) NOT NULL, author_id CHAR(26), FOREIGN KEY (author_id) REFERENCES fixture_authors(author_key) ON DELETE SET NULL)")
		.execute(database.pool()).await?;
	let authors = Model::new(
		"fixture_authors",
		"authorId",
		vec![
			Field::new("authorId", UlidField::default().generated(Generation::None))
				.column("author_key"),
			Field::new("owner", StringField::new(32)).required(),
			Field::new("name", StringField::new(80)).required(),
			Field::new("privateValue", StringField::new(80))
				.column("private_value")
				.hidden(),
			Field::new("deletedAt", TimestampField::default().precision(3)).column("deleted_at"),
			Field::new(
				"updatedAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Both),
			)
			.column("updated_at"),
		],
	)?
	.with_soft_deletes("deletedAt")?;
	let target = Arc::clone(&authors);
	let posts = Model::new(
		"fixture_posts",
		"id",
		vec![
			Field::new("id", UlidField::default().generated(Generation::None)),
			Field::new("title", StringField::new(80)).required(),
			Field::new(
				"author",
				LinkField::new(move || Arc::clone(&target)).on_delete(ReferentialAction::SetNull),
			),
		],
	)?;
	Ok((authors, posts))
}

/// Creates an author through ordinary field assignment.
async fn save_author(
	database: &Database,
	authors: &Arc<Model>,
	input: &AuthorInput,
	private: &str,
) -> Result<ActiveRecord, db3_app::db::DbError> {
	let mut author = authors.create(database);
	author
		.set("authorId", text(&input.id))?
		.set("owner", text(&input.owner))?
		.set("name", text(&input.name))?
		.set("privateValue", text(private))?
		.save()
		.await?;
	Ok(author)
}

/// Retrieves a live author by the logical primary field.
async fn by_author(
	database: &Database,
	authors: &Arc<Model>,
	id: &str,
) -> Result<Option<ActiveRecord>, db3_app::db::DbError> {
	authors
		.query(database)
		.where_eq("authorId", text(id))?
		.first()
		.await
}

/// Checks explicit cached relations and the expanded JSON returned for two shared IDs.
async fn check_links(database: &Database, posts: &Arc<Model>, fixture: &Lifecycle) -> TestResult {
	let plain = posts
		.query(database)
		.where_eq("id", text(&fixture.posts[0].id))?
		.first_or_fail()
		.await?;
	assert_eq!(plain.to_json()["author"], fixture.author.id);
	let related = link(&plain)
		.reference()
		.unwrap()
		.load_or_fail(database)
		.await?;
	assert_eq!(related.to_json()["authorId"], fixture.author.id);
	assert_eq!(plain.to_json()["author"], fixture.author.id);

	let included = posts
		.query(database)
		.select(&["title"])?
		.with_relation("author")?
		.order_by("id", false)?
		.all()
		.await?;
	assert_eq!(included.len(), fixture.posts.len());
	for (post, input) in included.iter().zip(&fixture.posts) {
		assert_eq!(post.to_json()["title"], input.title);
	}
	let first = included[0].to_json();
	assert_eq!(first["author"]["name"], fixture.author.name);
	assert_eq!(first["author"]["authorId"], fixture.author.id);
	assert!(first["author"].get("privateValue").is_none());
	let left = link(&included[0]).reference().unwrap();
	let right = link(&included[1]).reference().unwrap();
	assert!(Arc::ptr_eq(left.loaded().unwrap(), right.loaded().unwrap()));
	assert!(included[2].to_json()["author"].is_null());
	Ok(())
}

/// Reads the link's typed bound state without inspecting storage internals.
fn link(record: &ActiveRecord) -> &LinkState {
	record
		.bound_field("author")
		.unwrap()
		.as_any()
		.downcast_ref::<LinkState>()
		.unwrap()
}

/// Compares query counts for active, trashed and unrestricted rows.
async fn check_counts(database: &Database, authors: &Arc<Model>, expected: &Counts) -> TestResult {
	let actual = Counts {
		live: authors.query(database).count().await?,
		trashed: authors.query(database).only_trashed()?.count().await?,
		total: authors.query(database).with_trashed()?.count().await?,
	};
	assert_eq!(&actual, expected);
	Ok(())
}

/// Converts a portable fixture string to a typed DB3 value.
fn text(value: &str) -> Value {
	Value::Text(value.to_owned())
}
