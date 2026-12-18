//! Retirement commits visibility independently from fallible storage deletion and can resume on replacement hosts.
use super::*;

/// Savepoints/rollback never grant deletion, committed rows hide placements, and driver failure retains retryable immutable metadata.
#[tokio::test]
async fn media_retirement_requires_outer_commit_and_recovers_storage_failure()->TestResult{
	with_database("media_retirement",|observer|async move{
		let pool=sqlx::mysql::MySqlPoolOptions::new().max_connections(1).connect_with(observer.pool().connect_options().as_ref().clone()).await?;let database=db3_app::db::Database::from_pool(pool);Media::install(&database).await?;
		let disk=Arc::new(MemoryDisk::new("media"));let storage=Arc::new(Storage::new("media",vec![Arc::clone(&disk)as Arc<dyn StorageDisk>])?);let media=Media::new(database.clone(),storage);
		let library=media.library_for("scout.website","retire","default","Retirement").await?;let file=media.store_file(&library,"old.txt","text/plain",Box::pin(std::io::Cursor::new(b"actual retained evidence".to_vec())),100).await?;media.attach_file(&library,&file.id,"/evidence",None).await?;
		let variant=format!("image-cache/v1/{}/w-80.webp",file.id);disk.put(&variant,b"actual cached bytes".to_vec(),Default::default()).await?;
		let outer=database.begin().await?;let nested=outer.scope().begin().await?;let claim=media.retire_file_in_scope(&nested.scope(),&library,&file.id).await?.unwrap();nested.commit().await?;
		assert!(matches!(tokio::time::timeout(std::time::Duration::from_secs(1),media.delete_retired_file(&claim)).await?,Err(db3_app::media::MediaError::Scope)));outer.rollback().await?;assert!(media.delete_retired_file(&claim).await.is_err());assert!(disk.exists(&file.path).await?);assert!(media.file(&library,&file.id).await.is_ok());
		let transaction=database.begin().await?;let scope=transaction.scope();let claim=tokio::time::timeout(std::time::Duration::from_secs(1),media.retire_file_in_scope(&scope,&library,&file.id)).await??.unwrap();assert_eq!(claim.id(),file.id);transaction.commit().await?;
		assert!(media.file(&library,&file.id).await.is_err());assert!(!media.items(&library).await?.iter().any(|item|item.file_id.as_deref()==Some(&file.id)));assert!(disk.exists(&file.path).await?);
		let missing=Media::new(database.clone(),Arc::new(Storage::new("unconfigured",vec![Arc::new(MemoryDisk::new("unconfigured"))as Arc<dyn StorageDisk>])?));let transaction=database.begin().await?;let replacement=missing.retire_file_in_scope(&transaction.scope(),&library,&file.id).await?.unwrap();transaction.commit().await?;assert!(missing.delete_retired_file(&replacement).await.is_err());
		let deleting:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_media_files WHERE id=? AND status='deleting'").bind(&file.id).fetch_one(observer.pool()).await?;assert_eq!(deleting,1);assert!(disk.exists(&file.path).await?);
		let(a,b)=tokio::join!(media.delete_retired_file(&claim),media.delete_retired_file(&claim));a?;b?;assert!(!disk.exists(&file.path).await?);assert!(!disk.exists(&variant).await?);media.delete_retired_file(&claim).await?;let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_media_files WHERE id=?").bind(&file.id).fetch_one(observer.pool()).await?;assert_eq!(count,0);database.close().await;Ok(())
	}).await
}
