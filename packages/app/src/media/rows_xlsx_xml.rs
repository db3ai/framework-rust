//! Bounded XML events and text cells for XLSX worksheet parts.

use super::super::{RowsError, MAX_COLUMNS, MAX_PAGE_BYTES, MAX_ROW_BYTES};
use quick_xml::{
	encoding::Decoder,
	events::{BytesStart, Event},
	Reader,
};
use std::io::{self, BufRead, BufReader, Read};
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) enum Cell {
	Text(String),
	Shared(usize),
}

pub(in crate::media) struct Xml<'a, R: Read> {
	parser: Reader<Window<'a, R>>,
	scratch: Vec<u8>,
}

impl<'a, R: Read> Xml<'a, R> {
	/// Limits both a whole part and each decoded XML token.
	pub(in crate::media) fn new(source: R, limit: u64, cancel: &'a AtomicBool) -> Self {
		let mut parser = Reader::from_reader(Window {
			source: BufReader::new(source),
			remaining: limit,
			token: MAX_ROW_BYTES,
			cancel,
		});
		parser.config_mut().expand_empty_elements = true;
		Self {
			parser,
			scratch: Vec::new(),
		}
	}

	/// Returns the decoder used for attribute values in this part.
	pub(in crate::media) fn decoder(&self) -> Decoder {
		self.parser.decoder()
	}

	/// Advances by one XML token without retaining previous token buffers.
	pub(in crate::media) fn next(&mut self) -> Result<Event<'_>, RowsError> {
		self.parser.get_mut().token = MAX_ROW_BYTES;
		self.scratch.clear();
		self.parser
			.read_event_into(&mut self.scratch)
			.map_err(|failure| match failure {
				quick_xml::Error::Io(error) if error.kind() == io::ErrorKind::InvalidData => {
					RowsError::Limit
				}
				_ => RowsError::InvalidWorkbook,
			})
	}

	/// Consumes an unused element without building a tree or accumulating its text.
	pub(super) fn skip(&mut self, name: &[u8]) -> Result<(), RowsError> {
		let mut nested = 0;
		loop {
			match self.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == name => nested += 1,
				Event::End(tag) if tag.local_name().as_ref() == name => {
					if nested == 0 {
						return Ok(());
					}
					nested -= 1;
				}
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
	}

	/// Reads one retained row and accounts for sparse cells before growing the page.
	pub(super) fn row(&mut self, page_bytes: &mut usize) -> Result<Vec<Cell>, RowsError> {
		let start = self.parser.buffer_position();
		let mut cells = Vec::new();
		loop {
			if self.parser.buffer_position() - start > MAX_ROW_BYTES as u64 {
				return Err(RowsError::Limit);
			}
			let decoder = self.decoder();
			match self.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"c" => {
					let reference = attribute(&tag, b"r", decoder)?.unwrap_or_default();
					let kind = attribute(&tag, b"t", decoder)?.unwrap_or_default();
					let column = column_index(&reference, cells.len())?;
					let cell = self.read_cell(&kind)?;
					let new_columns = (column + 1).saturating_sub(cells.len()).max(1);
					*page_bytes += 32 * new_columns
						+ match &cell {
							Cell::Text(value) => value.len(),
							Cell::Shared(_) => 0,
						};
					if *page_bytes > MAX_PAGE_BYTES {
						return Err(RowsError::Limit);
					}
					if column >= cells.len() {
						cells.resize_with(column + 1, || Cell::Text(String::new()));
					}
					cells[column] = cell;
				}
				Event::End(tag) if tag.local_name().as_ref() == b"row" => return Ok(cells),
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
	}

	/// Reads cached formula results, booleans and inline or shared text without evaluating formulas.
	fn read_cell(&mut self, kind: &str) -> Result<Cell, RowsError> {
		let mut value = String::new();
		let mut inline = String::new();
		loop {
			match self.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"v" => {
					value = self.text(b"v")?
				}
				Event::Start(tag) if tag.local_name().as_ref() == b"rPh" => self.skip(b"rPh")?,
				Event::Start(tag) if tag.local_name().as_ref() == b"t" && kind == "inlineStr" => {
					append_text(&mut inline, &self.text(b"t")?)?;
				}
				Event::End(tag) if tag.local_name().as_ref() == b"c" => break,
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
		Ok(match kind {
			"s" => value
				.trim()
				.parse()
				.map(Cell::Shared)
				.unwrap_or_else(|_| Cell::Text(String::new())),
			"inlineStr" => Cell::Text(inline),
			"b" => Cell::Text(if value == "1" { "TRUE" } else { "FALSE" }.into()),
			_ => Cell::Text(value),
		})
	}

	/// Joins rich shared-string runs and skips phonetic hints.
	pub(super) fn string_item(&mut self) -> Result<String, RowsError> {
		let mut text = String::new();
		loop {
			match self.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"t" => {
					append_text(&mut text, &self.text(b"t")?)?
				}
				Event::Start(tag) if tag.local_name().as_ref() == b"rPh" => self.skip(b"rPh")?,
				Event::End(tag) if tag.local_name().as_ref() == b"si" => return Ok(text),
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
	}

	/// Decodes only XML's built-in and character references in a selected text value.
	pub(in crate::media) fn text(&mut self, end: &[u8]) -> Result<String, RowsError> {
		let mut text = String::new();
		loop {
			match self.next()? {
				Event::Text(value) => append_text(
					&mut text,
					&value.decode().map_err(|_| RowsError::InvalidWorkbook)?,
				)?,
				Event::CData(value) => append_text(
					&mut text,
					&value.decode().map_err(|_| RowsError::InvalidWorkbook)?,
				)?,
				Event::GeneralRef(reference) => {
					if let Some(value) = reference
						.resolve_char_ref()
						.map_err(|_| RowsError::InvalidWorkbook)?
					{
						let mut encoded = [0; 4];
						append_text(&mut text, value.encode_utf8(&mut encoded))?;
					} else {
						let name = reference.decode().map_err(|_| RowsError::InvalidWorkbook)?;
						let value = quick_xml::escape::resolve_predefined_entity(&name)
							.ok_or(RowsError::InvalidWorkbook)?;
						append_text(&mut text, value)?;
					}
				}
				Event::End(tag) if tag.local_name().as_ref() == end => return Ok(text),
				Event::Eof => return Err(RowsError::InvalidWorkbook),
				_ => {}
			}
		}
	}
}

/// Resolves a qualified attribute by local name and decodes references while preserving literal whitespace.
pub(in crate::media) fn attribute(
	tag: &BytesStart<'_>,
	key: &[u8],
	decoder: Decoder,
) -> Result<Option<String>, RowsError> {
	for item in tag.attributes() {
		let item = item.map_err(|_| RowsError::InvalidWorkbook)?;
		if item.key.local_name().as_ref() == key {
			let decoded = decoder.decode(&item.value).map_err(|_| RowsError::InvalidWorkbook)?;
			return quick_xml::escape::unescape(&decoded)
				.map(|value| Some(value.into_owned()))
				.map_err(|_| RowsError::InvalidWorkbook);
		}
	}
	Ok(None)
}

/// Translates an Excel column reference with a finite upper bound before allocating sparse cells.
fn column_index(reference: &str, fallback: usize) -> Result<usize, RowsError> {
	let mut column = 0;
	for letter in reference.bytes().take_while(u8::is_ascii_uppercase) {
		column = column * 26 + usize::from(letter - b'A' + 1);
		if column > MAX_COLUMNS {
			return Err(RowsError::Limit);
		}
	}
	let index = column.checked_sub(1).unwrap_or(fallback);
	if index >= MAX_COLUMNS {
		return Err(RowsError::Limit);
	}
	Ok(index)
}

/// Bounds selected cell and rich text independently of the XML read buffer.
fn append_text(target: &mut String, text: &str) -> Result<(), RowsError> {
	if target.len() + text.len() > MAX_ROW_BYTES {
		return Err(RowsError::Limit);
	}
	target.push_str(text);
	Ok(())
}

struct Window<'a, R> {
	source: BufReader<R>,
	remaining: u64,
	token: usize,
	cancel: &'a AtomicBool,
}

impl<R: Read> Read for Window<'_, R> {
	/// Copies bytes from the same bounded window that backs XML lookahead.
	fn read(&mut self, destination: &mut [u8]) -> io::Result<usize> {
		let data = self.fill_buf()?;
		let count = data.len().min(destination.len());
		destination[..count].copy_from_slice(&data[..count]);
		self.consume(count);
		Ok(count)
	}
}

impl<R: Read> BufRead for Window<'_, R> {
	/// Exposes only bytes within the decompression budget while the caller still owns the read.
	fn fill_buf(&mut self) -> io::Result<&[u8]> {
		if self.cancel.load(Ordering::Relaxed) {
			return Err(io::Error::other("spreadsheet read cancelled"));
		}
		if self.remaining == 0 || self.token == 0 {
			return Err(io::Error::new(
				io::ErrorKind::InvalidData,
				"spreadsheet XML exceeds its budget",
			));
		}
		let data = self.source.fill_buf()?;
		Ok(&data[..data.len().min(self.token).min(self.remaining as usize)])
	}

	/// Charges only bytes consumed by the XML parser.
	fn consume(&mut self, count: usize) {
		self.remaining -= count as u64;
		self.token -= count;
		self.source.consume(count);
	}
}
