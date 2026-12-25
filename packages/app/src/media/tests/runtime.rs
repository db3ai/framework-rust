//! Managed media round trips through real database uniqueness and storage drivers.
#[path = "../../testing/mod.rs"]
mod support;
use db3_app::media::Media;
use db3_app::storage::{MemoryDisk, Storage, StorageDisk};
use std::sync::Arc;
use support::{TestResult, with_database};
#[cfg(feature="document-images")]
mod document_images;
mod retirement;
mod revisions;
mod transactions;

/// Concurrent scope creation shares identity, placements stay scoped and delete removes all bytes.
#[tokio::test]
async fn media_ownership_duplicate_names_and_cleanup() -> TestResult {
	with_database("media", |database| async move {
		Media::install(&database).await?;
		let disk = Arc::new(MemoryDisk::new("media"));
		let storage = Arc::new(Storage::new(
			"media",
			vec![Arc::clone(&disk) as Arc<dyn StorageDisk>],
		)?);
		let media = Arc::new(Media::new(database.clone(), storage));
		let (first, second) = tokio::join!(
			media.library_for("app.project", "one", "default", "Project"),
			media.library_for("app.project", "one", "default", "Project")
		);
		let library = first?;
		assert_eq!(library.id, second?.id);
		#[cfg(not(feature = "image-processing"))]
		{
			let result = media
				.store_reconstructed_image(
					&library,
					"withheld.png",
					"image/png",
					Box::pin(tokio::io::empty()),
				)
				.await;
			assert!(matches!(result, Err(db3_app::media::MediaError::Image)));
			assert!(media.pending_uploads(&library).await?.is_empty());
		}
		let other = media
			.library_for("app.project", "two", "default", "Other")
			.await?;
		let file = media
			.store_file(
				&library,
				"report.txt",
				"text/plain",
				Box::pin(std::io::Cursor::new(b"private".to_vec())),
				100,
			)
			.await?;
		assert!(!file.public);
		assert!(media.file(&other, &file.id).await.is_err());
		assert!(
			media
				.attach_file(&other, &file.id, "/", None)
				.await
				.is_err()
		);
		let (first, second) = tokio::join!(
			media.attach_file(&library, &file.id, "/reports", None),
			media.attach_file(&library, &file.id, "/reports", None)
		);
		let first = first?;
		let second = second?;
		assert_ne!(first.path, second.path);
		assert!(first.name == "report-2.txt" || second.name == "report-2.txt");
		assert_eq!(disk.get(&file.path, 100).await?, b"private");
		media.delete_file(&library, &file.id).await?;
		assert!(!disk.exists(&file.path).await?);
		assert!(
			!media
				.items(&library)
				.await?
				.iter()
				.any(|item| item.file_id.is_some())
		);
		Ok(())
	})
	.await
}

/// Upgrades a pre-lineage Rust tree and retains old IDs, paths and file content.
#[tokio::test]
async fn media_tree_upgrades_legacy_placements() -> TestResult {
	with_database("media_tree", |database| async move {
		use serde_json::json;
		use sha2::{Digest, Sha256};
		use db3_app::media::{MediaError, UploadKind, UploadOptions, VersionOrigin};

		Media::install(&database).await?;
		let disk = Arc::new(MemoryDisk::new("media"));
		let storage = Arc::new(Storage::new(
			"media",
			vec![Arc::clone(&disk) as Arc<dyn StorageDisk>],
		)?);
		let media = Media::new(database.clone(), storage);
		let library = media.library_for("app.project", "legacy", "review", "Review").await?;
		let file = media.store_file(&library, "report.txt", "text/plain",
			Box::pin(std::io::Cursor::new(b"legacy attachment".to_vec())), 100).await?;
		// This disposable schema stands in for an installation made before tree lineage was stored.
		sqlx::query("DROP TABLE db3_media_items").execute(database.executor()).await?;
		sqlx::query("CREATE TABLE db3_media_items (
			id CHAR(26) PRIMARY KEY,library_id CHAR(26) NOT NULL,file_id CHAR(26) NULL,
			path VARCHAR(512) NOT NULL,name VARCHAR(255) NOT NULL,kind VARCHAR(16) NOT NULL,
			UNIQUE KEY library_path(library_id,path),FOREIGN KEY(library_id) REFERENCES db3_media_libraries(id),
			FOREIGN KEY(file_id) REFERENCES db3_media_files(id) ON DELETE CASCADE
		) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4").execute(database.executor()).await?;
		let root_id = ulid::Ulid::new().to_string();
		let folder_id = ulid::Ulid::new().to_string();
		let item_id = ulid::Ulid::new().to_string();
		let legacy_path = "/Reports/report (2).txt";
		for (id, file_id, path, name, kind) in [
			(&root_id, None, "/", "", "root"),
			(&folder_id, None, "/Reports", "Reports", "directory"),
			(&item_id, Some(&file.id), legacy_path, "report (2).txt", "file"),
		] {
			sqlx::query("INSERT INTO db3_media_items(id,library_id,file_id,path,name,kind) VALUES(?,?,?,?,?,?)")
				.bind(id).bind(&library.id).bind(file_id).bind(path).bind(name).bind(kind)
				.execute(database.executor()).await?;
		}
		sqlx::query("ALTER TABLE db3_media_versioned_items MODIFY path VARBINARY(1200) NULL")
			.execute(database.executor()).await?;
		sqlx::query("ALTER TABLE db3_media_item_versions DROP COLUMN writer_path, DROP COLUMN source_label")
			.execute(database.executor()).await?;
		let earlier = media.store_file(&library, "earlier.txt", "text/plain",
			Box::pin(std::io::Cursor::new(b"Legacy revision".to_vec())), 100).await?;
		// The old publication flag controlled the browser only. An upgrade preserves it and defaults storage access.
		sqlx::query("UPDATE db3_media_files SET public=TRUE WHERE id=?")
			.bind(&file.id).execute(database.executor()).await?;
		sqlx::query("ALTER TABLE db3_media_files DROP COLUMN visibility")
			.execute(database.executor()).await?;
		let earlier_id = ulid::Ulid::new().to_string();
		let earlier_path = "/Archived/earlier.txt";
		let origin = VersionOrigin {
			conversation: earlier_id.clone(), run: earlier_id.clone(), call_id: Some("old-write".into()),
		};
		let key = Sha256::digest(format!("{}\0{}\0{}\0old-write", library.id, origin.conversation, origin.run));
		sqlx::query("INSERT INTO db3_media_versioned_items(id,library_id,path,head,changed_at) VALUES(?,?,?,?,?)")
			.bind(&earlier_id).bind(&library.id).bind(earlier_path.as_bytes()).bind(&earlier.id)
			.bind(1700012345678_i64).execute(database.executor()).await?;
		sqlx::query("INSERT INTO db3_media_item_versions(item_id,file_id,writer_call,writer_created) VALUES(?,?,?,TRUE)")
			.bind(&earlier_id).bind(&earlier.id).bind(&key[..]).execute(database.executor()).await?;
		Media::install(&database).await?;
		Media::install(&database).await?;
		let root = media.root_for(&library).await?;
		assert_eq!(root.id, root_id);
		assert_eq!(root.name, "Root");
		let existing = media.items(&library).await?.into_iter().find(|item| item.id == item_id).unwrap();
		assert_eq!(existing.path, legacy_path);
		assert_eq!(existing.root_id, Some(root_id));
		assert_eq!(existing.parent_id, Some(folder_id));
		assert_eq!(existing.file_id.as_deref(), Some(file.id.as_str()));
		assert_eq!(disk.get(&file.path, 100).await?, b"legacy attachment");
		let upgraded = media.file(&library, &file.id).await?;
		assert!(upgraded.public);
		assert_eq!(upgraded.visibility, db3_app::storage::Visibility::Private);
		let from_ledger = media.find_item_version(&library, earlier_path, Some(&earlier.id)).await?;
		assert_eq!(from_ledger.id, earlier_id);
		assert_eq!(from_ledger.file.id, earlier.id);
		assert_eq!(from_ledger.changed_at, 1700012345678);
		let (receipt, created) = media.recover_item_version(&library, &origin, earlier_path).await?.unwrap();
		assert!(created && receipt.recovered);
		assert_eq!(receipt.file.id, earlier.id);
		let folder = media.ensure_folder_with_meta(&library, "/Reports/Source files", json!({"purpose":"review"})).await?;
		let same = media.ensure_folder_with_meta(&library, "/Reports/Source files", json!({"purpose":"replacement"})).await?;
		assert_eq!(folder.id, same.id);
		assert_eq!(same.meta, json!({"purpose":"review"}));
		let alias = media.attach_file(&library, &file.id, "/Reports", None).await?;
		assert_eq!(alias.path, "/Reports/report.txt");
		let copy = media.attach_file(&library, &file.id, "/Reports", None).await?;
		assert_eq!(copy.path, "/Reports/report-2.txt");
		let (promoted, created) = media.store_item_version(&library, &alias.path, "text/plain",
			Box::pin(std::io::Cursor::new(b"Reviewed version".to_vec())), 100, None).await?;
		assert!(!created);
		assert_eq!(promoted.id, alias.id);
		let selected = media.resolve_download(&library, &promoted.id).await?;
		assert_eq!(selected.file.id, promoted.file.id);
		let history = media.download_versions(&library, &selected).await?;
		assert_eq!(history.into_iter().map(|version| version.id).collect::<Vec<_>>(), [promoted.file.id, file.id.clone()]);
		media.delete_versioned_item(&library, &item_id).await?;
		assert_eq!(media.find_item_version(&library, &promoted.id, Some(&file.id)).await?.file.id, file.id);
		media.ensure_folder(&library, "/Reports/report-3.txt").await?;
		let uploaded = media.store_upload(&library, Box::pin(std::io::Cursor::new(b"upload".to_vec())),
			UploadOptions { name: "report.txt", kinds: &[UploadKind::Text], folder_path: "/Reports", max_bytes: 100, disk: None }).await?;
		assert_eq!(uploaded.path, "/Reports/report-4.txt");

		sqlx::query("UPDATE db3_media_versioned_items SET path=? WHERE id=?")
			.bind(copy.path.as_bytes()).bind(&earlier_id).execute(database.executor()).await?;
		assert!(matches!(media.items(&library).await, Err(MediaError::LegacyPathConflict)));
		sqlx::query("UPDATE db3_media_versioned_items SET path=? WHERE id=?")
			.bind(earlier_path.as_bytes()).bind(&earlier_id).execute(database.executor()).await?;
		assert_eq!(media.find_item_version(&library, &alias.id, Some(&file.id)).await?.file.id, file.id);
		Ok(())
	}).await
}

/// Cached image transforms are generated from durable originals and regenerate after cache deletion.
#[cfg(feature = "image-processing")]
#[tokio::test]
async fn media_variants_use_real_processor_and_disposable_cache() -> TestResult {
	with_database("media_images", |database| async move {
		Media::install(&database).await?;
		let disk = Arc::new(MemoryDisk::new("media"));
		let storage = Arc::new(Storage::new(
			"media",
			vec![Arc::clone(&disk) as Arc<dyn StorageDisk>],
		)?);
		let media = Media::new(database, storage);
		let library = media
			.library_for("app.project", "one", "default", "Project")
			.await?;
		let mut bytes = std::io::Cursor::new(Vec::new());
		image::DynamicImage::new_rgb8(16, 8).write_to(&mut bytes, image::ImageFormat::Png)?;
		let file = media
			.store_file(
				&library,
				"image.png",
				"image/png",
				Box::pin(std::io::Cursor::new(bytes.into_inner())),
				65536,
			)
			.await?;
		let (variant, mime) = media.render_image(&library, &file.id, Some(8)).await?;
		assert_eq!(mime, "image/webp");
		assert_eq!(image::load_from_memory(&variant)?.width(), 8);
		let key = format!("image-cache/v1/{}/w-8.webp", file.id);
		assert!(disk.exists(&key).await?);
		disk.delete(&key).await?;
		assert_eq!(
			media.render_image(&library, &file.id, Some(8)).await?.0,
			variant
		);
		media.delete_file(&library, &file.id).await?;
		assert!(!disk.exists(&key).await?);
		assert!(!disk.exists(&file.path).await?);
		Ok(())
	})
	.await
}

/// Cancelled uploads retain an inspectable pending ledger and never expose incomplete files.
#[tokio::test]
async fn cancellation_keeps_recoverable_pending_upload_metadata() -> TestResult {
	with_database("media_pending", |database| async move {
		Media::install(&database).await?;
		let disk = Arc::new(MemoryDisk::new("media"));
		let storage = Arc::new(Storage::new("media", vec![disk as Arc<dyn StorageDisk>])?);
		let media = Arc::new(Media::new(database, storage));
		let library = media
			.library_for("app.project", "one", "default", "Project")
			.await?;
		let (writer, reader) = tokio::io::duplex(64);
		let worker = Arc::clone(&media);
		let scope = library.clone();
		let task = tokio::spawn(async move {
			worker
				.store_file(&scope, "pending.txt", "text/plain", Box::pin(reader), 1024)
				.await
		});
		let observed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
			loop {
				let pending = media.pending_uploads(&library).await?;
				if !pending.is_empty() {
					return Ok::<_, db3_app::media::MediaError>(pending);
				}
				tokio::task::yield_now().await;
			}
		})
		.await;
		task.abort();
		let _ = task.await;
		drop(writer);
		let pending = observed??;
		assert_eq!(pending.len(), 1);
		assert!(media.file(&library, &pending[0].id).await.is_err());
		media.discard_pending(&library, &pending[0].id).await?;
		assert!(media.pending_uploads(&library).await?.is_empty());
		Ok(())
	})
	.await
}
