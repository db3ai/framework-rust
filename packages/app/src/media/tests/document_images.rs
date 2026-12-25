//! Shared TypeScript Word fixture and real storage/transaction tests for picture ownership.
use super::*;
use db3_app::{
	media::{MediaError, WORD_DOCUMENT},
	storage::Visibility,
};
use std::io::{Cursor, Write};

/// Checks document context, stable first-read identities, scoped access and retirement of children.
#[tokio::test]
async fn document_pictures_are_ordered_private_and_retired_together() -> TestResult {
	with_database("media_docx", |database| async move {
		Media::install(&database).await?;
		let storage = Arc::new(Storage::new(
			"media",
			vec![Arc::new(MemoryDisk::new("media")) as Arc<dyn StorageDisk>],
		)?);
		let media = Media::new(database.clone(), storage);
		let library = media.library_for("notes", "a", "default", "One").await?;
		let other = media.library_for("notes", "b", "default", "Two").await?;
		let file = media
			.store_file(
				&library,
				"Quote.docx",
				WORD_DOCUMENT,
				Box::pin(Cursor::new(
					include_bytes!("fixtures/pictures.docx").to_vec(),
				)),
				64 << 10,
			)
			.await?;
		let (a, b) = tokio::try_join!(
			media.document_images(&library, &file.id),
			media.document_images(&library, &file.id)
		)?;
		assert_eq!(a.images.len(), 2);
		assert_eq!(a.skipped, ["image3.emf (a type the AI cannot read)"]);
		let first = &a.images[0];
		assert_eq!(first.file.name, "Quote 1.png");
		assert_eq!(first.alt, "Old kitchen");
		assert_eq!(
			first.before,
			"Kitchen refit quote The current kitchen & dining room:"
		);
		assert_eq!(first.after, "Proposed layout below. A chart: Thanks, Ada");
		assert_eq!(a.images[1].file.name, "Quote 2.jpeg");
		assert_eq!(
			a.images[1].before,
			"Kitchen refit quote The current kitchen & dining room: Proposed layout below."
		);
		assert_eq!(a.images[1].after, "A chart: Thanks, Ada");
		assert!(matches!(
			media.document_images(&other, &file.id).await,
			Err(MediaError::Missing)
		));
		for (index, image) in a.images.iter().enumerate() {
			assert_eq!(b.images[index].file.id, image.file.id);
			assert_eq!(image.file.visibility, Visibility::Private);
			assert_eq!(image.file.meta["document"], file.id);
			assert!(media.read_file(&other, &image.file.id).await.is_err());
			assert!(media.read_file(&library, &image.file.id).await.is_ok());
		}
		let tx = database.begin().await?;
		media
			.retire_file_in_scope(&tx.scope(), &library, &file.id)
			.await?;
		tx.rollback().await?;
		assert_eq!(
			media
				.document_images(&library, &file.id)
				.await?
				.images
				.len(),
			2
		);
		media.delete_file(&library, &file.id).await?;
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_media_files")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(count, 0);
		Ok(())
	})
	.await
}

/// Creates a small compressed document with missing, external, repeated and oversized references.
fn bounded_fixture() -> std::io::Result<Vec<u8>> {
	let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
	let opts = zip::write::SimpleFileOptions::default()
		.compression_method(zip::CompressionMethod::Deflated);
	let mut rels = String::from("<Relationships>");
	let mut body = String::from("<document><body>");
	for n in 0..25 {
		let target = if n == 0 {
			"../outside.png".into()
		} else {
			format!("media/{n}.png")
		};
		let mode = if n == 1 {
			" TargetMode=\"External\""
		} else {
			""
		};
		rels.push_str(&format!(
			r#"<Relationship Id="r{n}" Type="image" Target="{target}"{mode}/>"#
		));
		body.push_str(&format!(r#"<blip embed="r{n}"/><blip embed="r{n}"/>"#));
		if n == 2 {
			continue;
		}
		archive.start_file(
			if n == 0 {
				"outside.png".into()
			} else {
				format!("word/media/{n}.png")
			},
			opts,
		)?;
		archive.write_all(b"\x89PNG\r\n\x1a\n")?;
		if n == 3 {
			for _ in 0..320 {
				archive.write_all(&[0u8; 65536])?;
			}
		}
	}
	archive.start_file("word/document.xml", opts)?;
	write!(archive, "{body}</body></document>")?;
	archive.start_file("word/_rels/document.xml.rels", opts)?;
	write!(archive, "{rels}</Relationships>")?;
	Ok(archive.finish()?.into_inner())
}

/// The model receives at most twenty unique pictures. Unsafe and missing relationships never become files.
#[tokio::test]
async fn document_limits_do_not_admit_links_or_missing_pictures() -> TestResult {
	with_database("docx_limits", |database| async move {
		Media::install(&database).await?;
		let storage = Arc::new(Storage::new(
			"media",
			vec![Arc::new(MemoryDisk::new("media")) as Arc<dyn StorageDisk>],
		)?);
		let media = Media::new(database, storage);
		let library = media.library_for("notes", "a", "default", "One").await?;
		let file = media
			.store_file(
				&library,
				"Report.docx",
				WORD_DOCUMENT,
				Box::pin(Cursor::new(bounded_fixture()?)),
				1 << 20,
			)
			.await?;
		let result = media.document_images(&library, &file.id).await?;
		assert_eq!(result.images.len(), 20);
		assert_eq!(result.skipped, ["3.png (over 20 MB)", "24.png"]);
		Ok(())
	})
	.await
}
