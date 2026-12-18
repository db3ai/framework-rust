//! Streaming CSV and TSV decoding with the portable logical row numbering.

use super::{MediaRows, Page, RowsError, RowsInput, MAX_COLUMNS, MAX_ROW_BYTES};
use crate::storage::Reader;
use std::io::Cursor;
use tokio::io::AsyncReadExt;

#[derive(Default)]
struct Record {
	cells: Vec<String>,
	cell: Vec<u8>,
	quoted: bool,
	closing_quote: bool,
	started: bool,
	skip_line_feed: bool,
	bytes: usize,
}

impl Record {
	/// Parses a single byte and returns a complete record when an unquoted line ends.
	fn read_byte(&mut self, byte: u8, delimiter: u8) -> Result<Option<Vec<String>>, RowsError> {
		if self.skip_line_feed {
			self.skip_line_feed = false;
			if byte == b'\n' {
				return Ok(None);
			}
		}
		self.bytes += 1;
		if self.bytes > MAX_ROW_BYTES {
			return Err(RowsError::Limit);
		}
		if self.quoted {
			if self.closing_quote {
				self.closing_quote = false;
				if byte == b'"' {
					self.cell.push(byte);
					return Ok(None);
				}
				self.quoted = false;
			} else {
				if byte == b'"' {
					self.closing_quote = true;
				} else {
					self.cell.push(byte);
				}
				return Ok(None);
			}
		}
		match byte {
			b'\n' | b'\r' => {
				self.skip_line_feed = byte == b'\r';
				return Ok(Some(self.finish()));
			}
			b'"' if self.cell.is_empty() => self.quoted = true,
			byte if byte == delimiter => {
				if self.cells.len() + 1 >= MAX_COLUMNS {
					return Err(RowsError::Limit);
				}
				self.end_cell();
			}
			other => self.cell.push(other),
		}
		self.started = true;
		Ok(None)
	}

	/// Keeps the final cell, even when the row is blank or ends with a separator.
	fn end_cell(&mut self) {
		self.cells
			.push(String::from_utf8_lossy(&self.cell).into_owned());
		self.cell.clear();
	}

	/// Finishes the logical record without resetting its CRLF boundary.
	fn finish(&mut self) -> Vec<String> {
		self.end_cell();
		self.started = false;
		self.bytes = 0;
		std::mem::take(&mut self.cells)
	}
}

/// Reads until a page and its next-record marker are established.
pub(super) async fn read(
	mut source: Reader,
	delimiter: u8,
	input: RowsInput,
) -> Result<MediaRows, RowsError> {
	let mut prefix = Vec::with_capacity(3);
	(&mut source).take(3).read_to_end(&mut prefix).await?;
	if prefix == b"\xef\xbb\xbf" {
		prefix.clear();
	}
	let mut stream = Cursor::new(prefix).chain(source);
	let mut page = Page::default();
	let mut record = Record::default();
	let mut number = 1;
	let mut more = false;
	let mut buffer = [0; 8192];
	'reading: loop {
		let count = stream.read(&mut buffer).await?;
		if count == 0 {
			if record.started && number >= input.from {
				more = page.rows.len() == input.count;
				if !more {
					page.push(number, record.finish())?;
				}
			}
			break;
		}
		for byte in &buffer[..count] {
			if let Some(cells) = record.read_byte(*byte, delimiter)? {
				if number >= input.from {
					if page.rows.len() == input.count {
						more = true;
						break 'reading;
					}
					page.push(number, cells)?;
				}
				number += 1;
			}
		}
	}
	Ok(MediaRows {
		sheets: vec![],
		sheet: None,
		rows: page.rows,
		more,
	})
}
