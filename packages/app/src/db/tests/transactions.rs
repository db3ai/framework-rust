//! Actual connection-scoped atomicity, savepoints, and row-lock release.
#[path = "../../testing/mod.rs"]
mod support;
use db3_app::db::fields::{StringField, UlidField};
use db3_app::db::{Database, DbError, Field, Model, Value};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use support::{with_database, TestResult};

/// Creates one real transactional table and its concrete field definition.
async fn model(database: &Database) -> Result<Arc<Model>, DbError> {
	sqlx::query("CREATE TABLE notes(id CHAR(26) PRIMARY KEY,title VARCHAR(80))")
		.execute(database.pool())
		.await?;
	Model::new(
		"notes",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(80)).required(),
		],
	)
}

/// Optional raw reads observe uncommitted writes and honor child ownership and closed scopes.
#[tokio::test]
async fn optional_rows_respect_transaction_ownership() -> TestResult {
	with_database("optional_scope", |database| async move {
		let _ = model(&database).await?;
		let owner = database.begin().await?;
		let scope = owner.scope();
		assert!(scope.fetch_optional(sqlx::query("SELECT * FROM notes WHERE id='missing'")).await?.is_none());
		scope.execute(sqlx::query("INSERT INTO notes(id,title) VALUES('01JTEST0000000000000000000','inside')")).await?;
		assert!(scope.fetch_optional(sqlx::query("SELECT * FROM notes WHERE title='inside'")).await?.is_some());
		assert!(sqlx::query("SELECT * FROM notes WHERE title='inside'").fetch_optional(database.pool()).await?.is_none());
		let child = scope.begin().await?;
		assert!(matches!(scope.fetch_optional(sqlx::query("SELECT * FROM notes")).await, Err(DbError::Definition(_))));
		child.rollback().await?;
		assert!(scope.fetch_optional(sqlx::query("SELECT * FROM notes")).await?.is_some());
		owner.rollback().await?;
		assert!(matches!(scope.fetch_optional(sqlx::query("SELECT * FROM notes")).await, Err(DbError::TransactionClosed)));
		assert!(sqlx::query("SELECT * FROM notes").fetch_optional(database.pool()).await?.is_none());
		Ok(())
	}).await
}

/// Callback errors and panics roll back before a caller can observe committed partial writes.
#[tokio::test]
async fn callback_atomicity_and_panic_cleanup() -> TestResult {
	with_database("transaction", |database| async move {
		let model = model(&database).await?;
		let current = Arc::clone(&model);
		let result = database
			.transaction(|scope| async move {
				let mut record = current.create_in(&scope);
				record
					.set("title", Value::Text("discarded".into()))?
					.save()
					.await?;
				Err::<(), DbError>(DbError::Validation(vec!["controlled failure".into()]))
			})
			.await;
		assert!(result.is_err());
		assert_eq!(model.query(&database).count().await?, 0);
		let current = Arc::clone(&model);
		let outcome = AssertUnwindSafe(database.transaction(|scope| async move {
			let mut record = current.create_in(&scope);
			record
				.set("title", Value::Text("panic".into()))?
				.save()
				.await?;
			panic!("controlled callback panic");
			#[allow(unreachable_code)]
			Ok::<(), DbError>(())
		}))
		.catch_unwind()
		.await;
		assert!(outcome.is_err());
		assert_eq!(model.query(&database).count().await?, 0);
		let current = Arc::clone(&model);
		database
			.transaction(|scope| async move {
				let mut first = current.create_in(&scope);
				first
					.set("title", Value::Text("first".into()))?
					.save()
					.await?;
				let mut second = current.create_in(&scope);
				second
					.set("title", Value::Text("second".into()))?
					.save()
					.await?;
				assert_eq!(current.query_in(&scope).count().await?, 2);
				Ok(())
			})
			.await?;
		assert_eq!(model.query(&database).count().await?, 2);
		Ok(())
	})
	.await
}

/// Existing hydrated records keep their transaction and competing locks release on both outcomes.
#[tokio::test]
async fn real_row_locks_release_on_commit_and_rollback() -> TestResult {
	with_database("row_locks", |database| async move {
		let model = model(&database).await?;
		let mut record = model.create(&database);
		record
			.set("title", Value::Text("before".into()))?
			.save()
			.await?;
		let id = record.get("id")?.unwrap().clone();
		for commit in [true, false] {
			let owner = database.begin().await?;
			let competitor = database.begin().await?;
			let mut locked = model
				.query_in(&owner.scope())
				.where_eq("id", id.clone())?
				.for_update()?
				.first_or_fail()
				.await?;
			locked
				.set(
					"title",
					Value::Text(if commit { "committed" } else { "discarded" }.into()),
				)?
				.save()
				.await?;
			let conflict = model
				.query_in(&competitor.scope())
				.where_eq("id", id.clone())?
				.for_update()?
				.no_wait()?
				.first()
				.await;
			assert!(matches!(conflict, Err(DbError::Sql(_))));
			if commit {
				owner.commit().await?;
			} else {
				owner.rollback().await?;
			}
			let available = model
				.query_in(&competitor.scope())
				.where_eq("id", id.clone())?
				.for_update()?
				.first_or_fail()
				.await?;
			assert_eq!(
				available.get("title")?,
				Some(&Value::Text("committed".into()))
			);
			competitor.rollback().await?;
			assert!(matches!(
				locked.save().await,
				Err(DbError::TransactionClosed)
			));
		}
		assert!(model.query(&database).for_update().is_err());
		Ok(())
	})
	.await
}

/// Nested rollback preserves the outer operation and dropped children are repaired before admission.
#[tokio::test]
async fn nested_savepoints_and_closed_handles_never_fall_back_to_pool() -> TestResult {
	with_database("savepoints", |database| async move {
		let model = model(&database).await?;
		let owner = database.begin().await?;
		let outer = owner.scope();
		let mut first = model.create_in(&outer);
		first
			.set("title", Value::Text("outer".into()))?
			.save()
			.await?;
		let nested = outer.begin().await?;
		let inner = nested.scope();
		let mut second = model.create_in(&inner);
		second
			.set("title", Value::Text("inner".into()))?
			.save()
			.await?;
		assert!(model.query_in(&outer).count().await.is_err());
		nested.rollback().await?;
		assert_eq!(model.query_in(&outer).count().await?, 1);
		assert!(!second.persisted());
		assert!(matches!(
			second.save().await,
			Err(DbError::TransactionClosed)
		));
		let nested = outer.begin().await?;
		let mut discarded = model.create_in(&nested.scope());
		discarded
			.set("title", Value::Text("cancelled nested".into()))?
			.save()
			.await?;
		drop(nested);
		assert_eq!(model.query_in(&outer).count().await?, 1);
		assert!(!discarded.persisted());
		owner.commit().await?;
		assert!(first.persisted());
		assert!(matches!(
			first.save().await,
			Err(DbError::TransactionClosed)
		));
		assert_eq!(model.query(&database).count().await?, 1);
		Ok(())
	})
	.await
}

/// Dropping an in-flight callback revokes handles and eventually releases its real database locks.
#[tokio::test]
async fn cancellation_rolls_back_owned_connection() -> TestResult {
	with_database("tx_cancel", |database| async move {
		let model = model(&database).await?;
		let mut existing = model.create(&database);
		existing
			.set("title", Value::Text("before".into()))?
			.save()
			.await?;
		let id = existing.get("id")?.unwrap().clone();
		let entered = Arc::new(tokio::sync::Notify::new());
		let notification = Arc::clone(&entered);
		let child_database = database.clone();
		let current = Arc::clone(&model);
		let key = id.clone();
		let task = tokio::spawn(async move {
			child_database
				.transaction(|scope| async move {
					let mut record = current
						.query_in(&scope)
						.where_eq("id", key)?
						.for_update()?
						.first_or_fail()
						.await?;
					record
						.set("title", Value::Text("uncommitted".into()))?
						.save()
						.await?;
					notification.notify_one();
					std::future::pending::<()>().await;
					Ok::<(), DbError>(())
				})
				.await
		});
		let started =
			tokio::time::timeout(std::time::Duration::from_secs(3), entered.notified()).await;
		task.abort();
		let _ = task.await;
		started?;
		let competitor = database.begin().await?;
		let observed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
			loop {
				match model
					.query_in(&competitor.scope())
					.where_eq("id", id.clone())?
					.for_update()?
					.no_wait()?
					.first()
					.await
				{
					Ok(record) => return Ok::<_, DbError>(record),
					Err(DbError::Sql(_)) => tokio::task::yield_now().await,
					Err(error) => return Err(error),
				}
			}
		})
		.await??
		.expect("existing row");
		assert_eq!(observed.get("title")?, Some(&Value::Text("before".into())));
		competitor.rollback().await?;
		Ok(())
	})
	.await
}
