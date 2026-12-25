//! Paged text projections of CSV, TSV and XLSX media.

use super::{Media, MediaError, MediaFile, MediaLibrary};
use crate::storage::Reader;
use serde::{Deserialize, Serialize};
use std::{fmt, io};

#[path = "rows_delimited.rs"]
mod delimited;
#[cfg(feature = "spreadsheet-xlsx")]
#[path = "rows_xlsx.rs"]
pub(super) mod xlsx;

const XLSX: &str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
const MAX_COLUMNS: usize = 16_384;
const MAX_ROW_BYTES: usize = 1 << 20;
const MAX_PAGE_BYTES: usize = 4 << 20;

/// A one-based row window with an optional Excel worksheet name.
#[derive(Clone, Debug, Deserialize)]
pub struct RowsInput {
	pub sheet: Option<String>,
	#[serde(default = "first_row")]
	pub from: usize,
	pub count: usize,
}

/// Supplies the first row when the caller omits a starting position.
fn first_row() -> usize {
	1
}

/// One original spreadsheet row, with blank cells kept in their positions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpreadsheetRow {
	pub row: usize,
	pub cells: Vec<String>,
}

/// A page of text cells and its workbook sheet context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaRows {
	pub sheets: Vec<String>,
	pub sheet: Option<String>,
	pub rows: Vec<SpreadsheetRow>,
	pub more: bool,
}

/// Safe errors from opening or decoding a managed spreadsheet.
#[derive(Debug)]
pub enum RowsError {
	Unsupported,
	WorkbookDisabled,
	InvalidWorkbook,
	NoSheets,
	UnknownSheet { name: String, sheets: Vec<String> },
	Limit,
	Media(MediaError),
	Io(io::Error),
}

impl fmt::Display for RowsError {
	/// Describes the failure without exposing object keys, filesystem locations or SQL.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Unsupported => {
				formatter.write_str("The managed file is not a CSV, TSV or Excel workbook.")
			}
			Self::WorkbookDisabled => {
				formatter.write_str("Excel workbook support is disabled in this build.")
			}
			Self::InvalidWorkbook => formatter.write_str("The file is not an Excel workbook."),
			Self::NoSheets => formatter.write_str("The workbook has no sheets."),
			Self::UnknownSheet { name, sheets } => write!(
				formatter,
				"There is no sheet named {name}. Sheets: {}.",
				sheets.join(", ")
			),
			Self::Limit => {
				formatter.write_str("Spreadsheet read exceeds its byte or column limit.")
			}
			Self::Media(_) | Self::Io(_) => {
				formatter.write_str("The spreadsheet could not be read.")
			}
		}
	}
}

impl std::error::Error for RowsError {
	/// Preserves the cause for trusted application diagnostics.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Media(error) => Some(error),
			Self::Io(error) => Some(error),
			_ => None,
		}
	}
}

impl From<io::Error> for RowsError {
	/// Preserves the storage or stream cause behind a safe public error.
	fn from(error: io::Error) -> Self {
		Self::Io(error)
	}
}

/// Reports whether the managed MIME type names a spreadsheet supported by the row contract.
pub fn is_spreadsheet(mime_type: &str) -> bool {
	matches!(mime_type, "text/csv" | "text/tab-separated-values" | XLSX)
}

impl Media {
	/// Reads one page from a ready file in the authorized library.
	pub async fn read_rows(
		&self,
		library: &MediaLibrary,
		id: &str,
		input: RowsInput,
	) -> Result<MediaRows, RowsError> {
		self.read_named_rows(library, id, input)
			.await
			.map(|(_, rows)| rows)
	}

	/// Returns the immutable metadata and row page for the same authorized object.
	pub async fn read_named_rows(
		&self,
		library: &MediaLibrary,
		id: &str,
		input: RowsInput,
	) -> Result<(MediaFile, MediaRows), RowsError> {
		let file = self.file(library, id).await.map_err(RowsError::Media)?;
		if !is_spreadsheet(&file.mime_type) {
			return Err(RowsError::Unsupported);
		}
		let disk = self
			.storage
			.open_disk(&file.disk)
			.await
			.map_err(|error| RowsError::Media(error.into()))?;
		let reader = disk
			.read_stored(&file.path)
			.await
			.map_err(|error| RowsError::Media(error.into()))?;
		let rows = read_spreadsheet_rows(reader, &file.mime_type, input).await?;
		Ok((file, rows))
	}
}

/// Consumes a spreadsheet stream, preserving the same page shape as managed media.
pub async fn read_spreadsheet_rows(
	reader: Reader,
	mime_type: &str,
	mut input: RowsInput,
) -> Result<MediaRows, RowsError> {
	input.from = input.from.max(1);
	match mime_type {
		"text/csv" => delimited::read(reader, b',', input).await,
		"text/tab-separated-values" => delimited::read(reader, b'\t', input).await,
		#[cfg(feature = "spreadsheet-xlsx")]
		XLSX => xlsx::read(reader, input).await,
		#[cfg(not(feature = "spreadsheet-xlsx"))]
		XLSX => Err(RowsError::WorkbookDisabled),
		_ => Err(RowsError::Unsupported),
	}
}

#[derive(Default)]
struct Page {
	rows: Vec<SpreadsheetRow>,
	bytes: usize,
}

impl Page {
	/// Retains a row only within the shared output memory budget.
	fn push(&mut self, row: usize, cells: Vec<String>) -> Result<(), RowsError> {
		self.bytes += 16 + cells.iter().map(|cell| 16 + cell.len()).sum::<usize>();
		if self.bytes > MAX_PAGE_BYTES {
			return Err(RowsError::Limit);
		}
		self.rows.push(SpreadsheetRow { row, cells });
		Ok(())
	}
}
