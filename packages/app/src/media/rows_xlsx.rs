//! Streams XLSX worksheet pages and their referenced strings through a bounded ZIP reader.

use super::{MediaRows, Page, RowsError, RowsInput, MAX_PAGE_BYTES};
use crate::storage::Reader;
use quick_xml::events::Event;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::sync::{
	atomic::{AtomicBool, Ordering},
	Arc,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Semaphore;
use zip::{read::ZipFile, ZipArchive};

#[path = "rows_xlsx_xml.rs"]
pub(in crate::media) mod xml;
use xml::{attribute, Cell, Xml};

const MAX_ARCHIVE: u64 = 64 << 20;
const MAX_XML: u64 = 64 << 20;
const MAX_METADATA: u64 = 1 << 20;
static WORKBOOK_SLOTS: Semaphore = Semaphore::const_new(2);

pub(in crate::media) struct SpoolPath(PathBuf);

impl Drop for SpoolPath {
	/// Removes only the private file created for this workbook.
	fn drop(&mut self) {
		let _ = std::fs::remove_file(&self.0);
	}
}

struct Cancellation(Arc<AtomicBool>);

impl Drop for Cancellation {
	/// Stops blocking XML work when the awaiting caller drops the read.
	fn drop(&mut self) {
		self.0.store(true, Ordering::Relaxed);
	}
}

/// Spools privately, then runs ZIP and XML processing away from async request executors.
pub(super) async fn read(source: Reader, input: RowsInput) -> Result<MediaRows, RowsError> {
	let slot = WORKBOOK_SLOTS
		.acquire()
		.await
		.map_err(|_| RowsError::Limit)?;
	let (spool, opened) = tokio::task::spawn_blocking(create_spool)
		.await
		.map_err(|_| RowsError::InvalidWorkbook)??;
	let mut file = tokio::fs::File::from_std(opened);
	let size = tokio::io::copy(&mut source.take(MAX_ARCHIVE + 1), &mut file).await?;
	if size > MAX_ARCHIVE {
		return Err(RowsError::Limit);
	}
	file.flush().await?;
	let file = file.into_std().await;
	let cancelled = Cancellation(Arc::new(AtomicBool::new(false)));
	let signal = Arc::clone(&cancelled.0);
	tokio::task::spawn_blocking(move || {
		let _spool = spool;
		let _slot = slot;
		parse(file, input, &signal)
	})
	.await
	.map_err(|_| RowsError::InvalidWorkbook)?
}

/// Creates an exclusive staging file; the guard follows the file through cancellation and errors.
pub(in crate::media) fn create_spool() -> Result<(SpoolPath, File), RowsError> {
	let path = std::env::temp_dir().join(format!("db3-rows-{}.xlsx", ulid::Ulid::new()));
	let mut options = OpenOptions::new();
	options.create_new(true).read(true).write(true);
	#[cfg(unix)]
	{
		use std::os::unix::fs::OpenOptionsExt;
		options.mode(0o600);
	}
	let file = options.open(&path)?;
	Ok((SpoolPath(path), file))
}

struct Workbook<'a> {
	archive: ZipArchive<File>,
	cancelled: &'a AtomicBool,
}

struct WorksheetRow {
	number: usize,
	cells: Vec<Cell>,
}

/// Projects resolved data without retaining any XML or unrelated strings in the returned page.
fn parse(file: File, input: RowsInput, signal: &AtomicBool) -> Result<MediaRows, RowsError> {
	let archive = ZipArchive::new(file).map_err(|_| RowsError::InvalidWorkbook)?;
	let mut workbook = Workbook {
		archive,
		cancelled: signal,
	};
	let (sheets, sheet, part) = workbook.select(input.sheet.as_deref())?;
	let (rows, more) = workbook.read_sheet(&part, input.from, input.count)?;
	let shared = workbook.shared(&rows)?;
	let mut page = Page::default();
	for row in rows {
		let bytes = 16
			+ row
				.cells
				.iter()
				.map(|cell| {
					16 + match cell {
						Cell::Text(value) => value.len(),
						Cell::Shared(index) => shared.get(index).map_or(0, String::len),
					}
				})
				.sum::<usize>();
		if page.bytes + bytes > MAX_PAGE_BYTES {
			return Err(RowsError::Limit);
		}
		let cells = row
			.cells
			.into_iter()
			.map(|cell| match cell {
				Cell::Text(value) => value,
				Cell::Shared(index) => shared.get(&index).cloned().unwrap_or_default(),
			})
			.collect();
		page.push(row.number, cells)?;
	}
	Ok(MediaRows {
		sheets,
		sheet: Some(sheet),
		rows: page.rows,
		more,
	})
}

impl Workbook<'_> {
	/// Opens one entry by its package-relative name and caps its inflated byte stream.
	fn open(&mut self, name: &str, limit: u64) -> Result<Xml<'_, ZipFile<'_, File>>, RowsError> {
		let file = self
			.archive
			.by_name(name)
			.map_err(|_| RowsError::InvalidWorkbook)?;
		Ok(Xml::new(file, limit, self.cancelled))
	}

	/// Selects the first or exactly named published sheet through the relationship map.
	fn select(&mut self, name: Option<&str>) -> Result<(Vec<String>, String, String), RowsError> {
		let mut sheets = Vec::new();
		let mut ids = Vec::new();
		{
			let mut xml = self.open("xl/workbook.xml", MAX_METADATA)?;
			loop {
				let decoder = xml.decoder();
				match xml.next()? {
					Event::Start(tag) if tag.local_name().as_ref() == b"sheet" => {
						sheets.push(attribute(&tag, b"name", decoder)?.unwrap_or_default());
						ids.push(attribute(&tag, b"id", decoder)?.unwrap_or_default());
					}
					Event::Eof => break,
					_ => {}
				}
			}
		}
		if sheets.is_empty() {
			return Err(RowsError::NoSheets);
		}
		let index = match name {
			None => 0,
			Some(name) => match sheets.iter().position(|sheet| sheet == name) {
				Some(index) => index,
				None => {
					return Err(RowsError::UnknownSheet {
						name: name.to_owned(),
						sheets,
					})
				}
			},
		};
		let selected = sheets[index].clone();
		let id = &ids[index];
		let mut links = self.open("xl/_rels/workbook.xml.rels", MAX_METADATA)?;
		loop {
			let decoder = links.decoder();
			match links.next()? {
				Event::Start(tag)
					if tag.local_name().as_ref() == b"Relationship"
						&& attribute(&tag, b"Id", decoder)?.as_ref() == Some(id) =>
				{
					if attribute(&tag, b"TargetMode", decoder)?.as_deref() == Some("External") {
						return Err(RowsError::InvalidWorkbook);
					}
					let target =
						attribute(&tag, b"Target", decoder)?.ok_or(RowsError::InvalidWorkbook)?;
					return Ok((sheets, selected, worksheet_path(&target)?));
				}
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
	}

	/// Preserves a sheet's row indices and stops as soon as the page has a successor.
	fn read_sheet(
		&mut self,
		part: &str,
		from: usize,
		count: usize,
	) -> Result<(Vec<WorksheetRow>, bool), RowsError> {
		let mut xml = self.open(part, MAX_XML)?;
		let mut next = 1;
		let mut bytes = 0;
		let mut rows = Vec::new();
		loop {
			let decoder = xml.decoder();
			match xml.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"row" => {
					let number = attribute(&tag, b"r", decoder)?
						.and_then(|value| value.parse::<usize>().ok())
						.filter(|value| (1..=1_048_576).contains(value))
						.unwrap_or(next);
					next = number + 1;
					if number < from {
						xml.skip(b"row")?;
					} else if rows.len() == count {
						return Ok((rows, true));
					} else {
						bytes += 16;
						if bytes > MAX_PAGE_BYTES {
							return Err(RowsError::Limit);
						}
						rows.push(WorksheetRow {
							number,
							cells: xml.row(&mut bytes)?,
						});
					}
				}
				Event::Eof => return Ok((rows, false)),
				_ => {}
			}
		}
	}

	/// Loads only the shared strings referenced by the selected rows.
	fn shared(&mut self, rows: &[WorksheetRow]) -> Result<HashMap<usize, String>, RowsError> {
		let wanted: HashSet<_> = rows
			.iter()
			.flat_map(|row| &row.cells)
			.filter_map(|cell| match cell {
				Cell::Shared(index) => Some(*index),
				_ => None,
			})
			.collect();
		let mut values = HashMap::new();
		if wanted.is_empty() {
			return Ok(values);
		}
		let mut xml = self.open("xl/sharedStrings.xml", MAX_XML)?;
		let mut index = 0;
		let mut size = 0;
		while values.len() < wanted.len() {
			match xml.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"si" => {
					if wanted.contains(&index) {
						let text = xml.string_item()?;
						size += text.len();
						if size > MAX_PAGE_BYTES {
							return Err(RowsError::Limit);
						}
						values.insert(index, text);
					} else {
						xml.skip(b"si")?;
					}
					index += 1;
				}
				Event::Eof => break,
				_ => {}
			}
		}
		Ok(values)
	}
}

/// Resolves a relationship inside the archive and refuses to escape its package root.
fn worksheet_path(target: &str) -> Result<String, RowsError> {
	if target.is_empty() || target.contains('\\') {
		return Err(RowsError::InvalidWorkbook);
	}
	let mut components = if target.starts_with('/') {
		vec![]
	} else {
		vec!["xl"]
	};
	for part in target.split('/') {
		match part {
			"" | "." => {}
			".." => {
				components.pop().ok_or(RowsError::InvalidWorkbook)?;
			}
			other => components.push(other),
		}
	}
	if components.is_empty() {
		return Err(RowsError::InvalidWorkbook);
	}
	Ok(components.join("/"))
}
