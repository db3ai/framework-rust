//! Item edits inherit revision metadata and preserve identity across storage delays.

use super::{TestResult, with_database};
use db3_app::media::{Media, MediaError, RevisionOptions, StoreFileOptions, VersionWriteOptions};
use db3_app::storage::{MemoryDisk, Storage, StorageDisk, Visibility};
use serde_json::json;
use std::{
	io,
	pin::Pin,
	sync::Arc,
	task::{Context, Poll},
	time::Duration,
};
use tokio::io::{AsyncRead, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::oneshot;

/// Confirms item metadata survives a write and a stale editor loses to retirement.
#[tokio::test]
async fn revisions_keep_the_original_item_identity() -> TestResult {
	with_database("item_revision", |database| async move {
		Media::install(&database).await?;
		let disk = Arc::new(MemoryDisk::new("library"));
		let disks = Arc::new(Storage::new("library", vec![disk as Arc<dyn StorageDisk>])?);
		let media = Arc::new(Media::new(database, disks));
		let library = media
			.library_for("test.edits", "owner", "files", "Files")
			.await?;
		let original = media
			.store_file_with(
				&library,
				"report.txt",
				"text/plain",
				Box::pin(io::Cursor::new("Original")),
				100,
				StoreFileOptions { visibility: Visibility::Public, ..Default::default() },
			)
			.await?;
		let placement = media
			.attach_file(&library, &original.id, "/", Some("review.txt"))
			.await?;
		let edited = media
			.store_version(
				&library,
				&placement.id,
				Box::pin(io::Cursor::new("Reviewed")),
				100,
				RevisionOptions {
					name: Some("approved.md"),
					mime_type: Some("text/markdown"),
					source: Some("review-export"),
					meta: json!({"stage":"approved"}),
					..RevisionOptions::default()
				},
			)
			.await?;
		let inherited = media
			.store_version(
				&library,
				&placement.id,
				Box::pin(io::Cursor::new("Follow-up")),
				100,
				RevisionOptions::default(),
			)
			.await?;
		assert_eq!(inherited.id, placement.id);
		assert_eq!(inherited.path, placement.path);
		assert_eq!(inherited.file.name, "approved.md");
		assert_eq!(inherited.file.mime_type, "text/markdown");
		assert_eq!(inherited.source.as_deref(), Some("review-export"));
		assert!(inherited.file.meta.is_null());
		let pinned = media
			.find_item_version(&library, &placement.id, Some(&edited.file.id))
			.await?;
		assert_eq!(pinned.file.meta, json!({"stage":"approved"}));
		let initial = media
			.find_item_version(&library, &placement.id, Some(&original.id))
			.await?;
		assert_eq!(initial.file.id, original.id);
		assert_eq!(initial.file.visibility, Visibility::Public);
		assert_eq!(pinned.file.visibility, Visibility::Private);

		let (mut writer, reader) = tokio::io::duplex(64);
		let (started, entered) = oneshot::channel();
		let editor = Arc::clone(&media);
		let scope = library.clone();
		let stale_id = placement.id.clone();
		let update = tokio::spawn(async move {
			editor
				.store_version(
					&scope,
					&stale_id,
					Box::pin(RevisionStream {
						started: Some(started),
						reader,
					}),
					100,
					RevisionOptions::default(),
				)
				.await
		});
		tokio::time::timeout(Duration::from_secs(5), entered).await??;
		media.delete_versioned_item(&library, &placement.id).await?;
		let (replacement, created) = media
			.store_item_version_with_options(
				&library,
				&placement.path,
				"text/plain",
				Box::pin(io::Cursor::new("Replacement")),
				100,
				VersionWriteOptions {
					file: StoreFileOptions { visibility: Visibility::Public, ..Default::default() },
					..Default::default()
				},
			)
			.await?;
		assert!(created);
		assert_ne!(replacement.id, placement.id);
		writer.write_all(b"Stale editor").await?;
		drop(writer);
		assert!(matches!(
			tokio::time::timeout(Duration::from_secs(5), update).await??,
			Err(MediaError::Missing)
		));
		let current = media
			.find_item_version(&library, &replacement.id, None)
			.await?;
		assert_eq!(current.file.id, replacement.file.id);
		assert_eq!(current.file.visibility, Visibility::Public);
		assert!(!current.file.public);
		assert!(media.pending_uploads(&library).await?.is_empty());
		Ok(())
	})
	.await
}

/// Announces when the real storage writer first asks for the edit's bytes.
struct RevisionStream {
	started: Option<oneshot::Sender<()>>,
	reader: DuplexStream,
}

impl AsyncRead for RevisionStream {
	/// Signals admission once and delegates reads to the test-controlled duplex stream.
	fn poll_read(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		buffer: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		if let Some(started) = self.started.take() {
			let _ = started.send(());
		}
		Pin::new(&mut self.reader).poll_read(context, buffer)
	}
}
