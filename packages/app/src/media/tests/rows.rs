//! Conformance for the public media row reader in full and codec-free builds.

#[cfg(feature = "spreadsheet-xlsx")]
#[path = "../../testing/mod.rs"]
mod support;
#[cfg(feature = "spreadsheet-xlsx")]
use db3_app::media::{Media, MediaError};
use db3_app::media::{MediaRows, RowsError, RowsInput, read_spreadsheet_rows};
#[cfg(feature = "spreadsheet-xlsx")]
use db3_app::storage::{MemoryDisk, Storage};
use serde::Deserialize;
use std::collections::HashMap;
use std::io::Cursor;
use std::path::{Path, PathBuf};
#[cfg(feature = "spreadsheet-xlsx")]
use std::sync::Arc;
#[cfg(feature = "spreadsheet-xlsx")]
use support::{TestResult, with_database};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct File {
	mime_type: String,
	path: Option<PathBuf>,
	#[serde(default)]
	text: String,
}

#[derive(Deserialize)]
struct Page {
	file: String,
	#[serde(flatten)]
	input: RowsInput,
	want: Option<MediaRows>,
	error: Option<String>,
}

#[derive(Deserialize)]
struct Fixture {
	files: HashMap<String, File>,
	cases: Vec<Page>,
}

impl File {
	/// Loads a checked-in workbook or returns the fixture's delimited bytes.
	async fn contents(&self, root: &Path) -> std::io::Result<Vec<u8>> {
		match &self.path {
			Some(path) => tokio::fs::read(root.join(path)).await,
			None => Ok(self.text.as_bytes().to_vec()),
		}
	}
}

impl Page {
	/// Compares the public row projection or documented error with the shared expectation.
	fn verify(&self, actual: Result<MediaRows, RowsError>) {
		if let Some(error) = &self.error {
			let actual = actual.expect_err("a refused page must return an error");
			assert!(
				actual.to_string().contains(error),
				"expected {error}, got {actual}"
			);
		} else {
			assert_eq!(
				actual.as_ref().expect("read the spreadsheet page"),
				self.want.as_ref().unwrap(),
				"{}",
				self.file
			);
		}
	}
}

/// Checks worksheet names, logical row positions and only the selected cells against the shared reference.
#[tokio::test]
async fn shared_spreadsheet_rows_contract() -> Result<(), Box<dyn std::error::Error>> {
	let Some(path) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let root = PathBuf::from(path);
	let fixture: Fixture = serde_json::from_slice(
		&tokio::fs::read(root.join("fixtures/spreadsheet-rows-v1.json")).await?,
	)?;
	for page in fixture.cases {
		let file = &fixture.files[&page.file];
		let bytes = file.contents(&root).await?;
		let actual = read_spreadsheet_rows(
			Box::pin(Cursor::new(bytes)),
			&file.mime_type,
			page.input.clone(),
		)
		.await;
		if file.mime_type == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
			&& !cfg!(feature = "spreadsheet-xlsx")
		{
			assert!(matches!(actual, Err(RowsError::WorkbookDisabled)));
		} else {
			page.verify(actual);
		}
	}
	Ok(())
}

/// Uses normal managed media and MariaDB scope checks before reading private stored bytes.
#[cfg(feature = "spreadsheet-xlsx")]
#[tokio::test]
#[ignore = "requires a disposable loopback MariaDB database"]
async fn shared_managed_spreadsheet_rows_contract() -> TestResult {
	let root = PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("use the shared spreadsheet fixture"),
	);
	let fixture: Fixture = serde_json::from_slice(
		&tokio::fs::read(root.join("fixtures/spreadsheet-rows-v1.json")).await?,
	)?;
	with_database("spreadsheet", |database| async move {
		Media::install(&database).await?;
		let storage = Storage::new("files", vec![Arc::new(MemoryDisk::new("files"))])?;
		let media = Media::new(database, Arc::new(storage));
		let library = media
			.library_for("notes.spreadsheet", "owner", "files", "Files")
			.await?;
		let other = media
			.library_for("notes.spreadsheet", "other", "files", "Files")
			.await?;
		let mut files = HashMap::new();
		for (name, file) in fixture.files {
			let bytes = file.contents(&root).await?;
			let stored = media
				.store_file(
					&library,
					&name,
					&file.mime_type,
					Box::pin(Cursor::new(bytes)),
					1 << 20,
				)
				.await?;
			files.insert(name, stored);
		}
		for page in fixture.cases {
			page.verify(
				media
					.read_rows(&library, &files[&page.file].id, page.input.clone())
					.await,
			);
		}
		let id = &files["csv"].id;
		let input = RowsInput {
			sheet: None,
			from: 1,
			count: 1,
		};
		assert!(matches!(
			media.read_rows(&other, id, input.clone()).await,
			Err(RowsError::Media(MediaError::Missing))
		));
		media.delete_file(&library, id).await?;
		assert!(matches!(
			media.read_rows(&library, id, input).await,
			Err(RowsError::Media(MediaError::Missing))
		));
		Ok(())
	})
	.await
}
