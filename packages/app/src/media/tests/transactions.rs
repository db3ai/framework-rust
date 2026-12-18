//! Atomic publication/placement composes with caller-owned domain state on one actual SQL connection.
use super::*;

/// Rollback keeps reconstructed bytes private; commit exposes one placement and receipt without a second pool checkout.
#[tokio::test]
async fn media_publication_is_atomic_idempotent_and_uses_one_connection()->TestResult {
	with_database("media_publish_tx",|observer|async move{
		let pool=sqlx::mysql::MySqlPoolOptions::new().max_connections(1).connect_with(observer.pool().connect_options().as_ref().clone()).await?;let database=db3_app::db::Database::from_pool(pool);
		Media::install(&database).await?;let storage=Arc::new(Storage::new("media",vec![Arc::new(MemoryDisk::new("media")) as Arc<dyn StorageDisk>])?);let media=Media::new(database.clone(),storage);
		let library=media.library_for("scout.website","one","default","One").await?;let other=media.library_for("scout.website","other","default","Other").await?;
		let file=media.store_file(&library,"immutable.txt","text/plain",Box::pin(std::io::Cursor::new(b"actual managed bytes".to_vec())),100).await?;
		sqlx::query("CREATE TABLE domain_receipts(id VARCHAR(26) PRIMARY KEY,file_id CHAR(26) NOT NULL)").execute(database.pool()).await?;
		let transaction=database.begin().await?;let scope=transaction.scope();
		tokio::time::timeout(std::time::Duration::from_secs(3),media.publish_file_in_scope(&scope,&library,&file.id,"/images","source.txt",serde_json::json!({"uploadId":"one"}))).await??;
		scope.execute(sqlx::query("INSERT INTO domain_receipts(id,file_id) VALUES('one',?)").bind(&file.id)).await?;transaction.rollback().await?;
		assert!(!media.file(&library,&file.id).await?.public);assert!(media.items(&library).await?.is_empty());let receipts:i64=sqlx::query_scalar("SELECT COUNT(*) FROM domain_receipts").fetch_one(observer.pool()).await?;assert_eq!(receipts,0);
		let transaction=database.begin().await?;let scope=transaction.scope();
		assert!(media.publish_file_in_scope(&scope,&other,&file.id,"/","foreign.txt",serde_json::json!({})).await.is_err());
		let first=media.publish_file_in_scope(&scope,&library,&file.id,"/images","source.txt",serde_json::json!({"uploadId":"one"})).await?;
		let replay=media.publish_file_in_scope(&scope,&library,&file.id,"/images","source.txt",serde_json::json!({"uploadId":"one"})).await?;assert_eq!(first.id,replay.id);
		scope.execute(sqlx::query("INSERT INTO domain_receipts(id,file_id) VALUES('one',?)").bind(&file.id)).await?;transaction.commit().await?;
		assert!(media.file(&library,&file.id).await?.public);assert_eq!(media.items(&library).await?.iter().filter(|item|item.file_id.is_some()).count(),1);let receipts:i64=sqlx::query_scalar("SELECT COUNT(*) FROM domain_receipts").fetch_one(observer.pool()).await?;assert_eq!(receipts,1);
		assert!(media.publish_file_in_scope(&scope,&library,&file.id,"/","closed.txt",serde_json::json!({})).await.is_err());database.close().await;Ok(())
	}).await
}
