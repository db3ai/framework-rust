//! Bounded Office archive reader for body pictures and their first-use context.

use super::{
	rows::xlsx::{
		create_spool,
		xml::{attribute, Xml},
	},
	MediaError, Reader, RowsError,
};
use quick_xml::events::Event;
use std::{
	collections::{HashMap, HashSet},
	fs::File,
	io::Read,
	sync::atomic::AtomicBool,
};
use tokio::{
	io::{AsyncReadExt, AsyncWriteExt},
	sync::{mpsc, Semaphore},
};
use zip::ZipArchive;

const MAX_ARCHIVE: u64 = 64 << 20;
const MAX_PICTURE: u64 = 20 << 20;
const MAX_ENTRIES: usize = 4096;
static SLOTS: Semaphore = Semaphore::const_new(2);

/// One supported body picture. The archive path is never used as a disk key.
#[derive(Default)]
pub(super) struct Picture {
	pub path: String,
	pub alt: String,
	pub before: String,
	pub after: String,
	pub mime: &'static str,
	pub bytes: Vec<u8>,
}

/// Spool privately and inflate one part at a time away from async worker threads.
pub(super) async fn extract(
	reader: Reader,
	sender: mpsc::Sender<Picture>,
) -> Result<Vec<String>, MediaError> {
	let slot = SLOTS.acquire().await.map_err(|_| MediaError::Busy)?;
	let (guard, file) = create_spool().map_err(|_| MediaError::Invalid)?;
	let mut file = tokio::fs::File::from_std(file);
	let size = tokio::io::copy(&mut reader.take(MAX_ARCHIVE + 1), &mut file)
		.await
		.map_err(|_| MediaError::Invalid)?;
	if size > MAX_ARCHIVE {
		return Err(MediaError::Invalid);
	}
	file.flush().await.map_err(|_| MediaError::Invalid)?;
	let file = file.into_std().await;
	tokio::task::spawn_blocking(move || {
		let (_guard, _slot) = (guard, slot);
		let mut archive = ZipArchive::new(file).map_err(|_| MediaError::Invalid)?;
		if archive.len() > MAX_ENTRIES {
			return Err(MediaError::Invalid);
		}
		let pictures = placements(&mut archive).map_err(|_| MediaError::Invalid)?;
		let mut taken = 0;
		let mut skipped = Vec::new();
		for mut picture in pictures {
			if sender.is_closed() {
				return Err(MediaError::Busy);
			}
			let Ok(entry) = archive.by_name(&picture.path) else {
				continue;
			};
			let name = picture.path.rsplit('/').next().unwrap_or_default();
			let extension = name
				.rsplit('.')
				.next()
				.unwrap_or_default()
				.to_ascii_lowercase();
			picture.mime = match extension.as_str() {
				"jpg" | "jpeg" => "image/jpeg",
				"png" => "image/png",
				"gif" => "image/gif",
				"webp" => "image/webp",
				_ => {
					skipped.push(format!("{name} (a type the AI cannot read)"));
					continue;
				}
			};
			if entry.size() > MAX_PICTURE {
				skipped.push(format!("{name} (over 20 MB)"));
				continue;
			}
			if taken == 20 {
				skipped.push(name.into());
				continue;
			}
			let expected = entry.size();
			entry
				.take(MAX_PICTURE + 1)
				.read_to_end(&mut picture.bytes)
				.map_err(|_| MediaError::Invalid)?;
			if picture.bytes.len() as u64 != expected {
				return Err(MediaError::Invalid);
			}
			sender
				.blocking_send(picture)
				.map_err(|_| MediaError::Busy)?;
			taken += 1;
		}
		Ok(skipped)
	})
	.await
	.map_err(|_| MediaError::Invalid)?
}

/// Restrict package references to local media entries, rejecting links and traversal.
fn local_path(target: &str) -> Option<String> {
	let name = target
		.strip_prefix("media/")
		.or_else(|| target.strip_prefix("/word/media/"))?;
	if name.is_empty()
		|| name.len() > 240
		|| name.contains(['/', '\\', ':'])
		|| name.chars().any(char::is_control)
		|| matches!(name, "." | "..")
	{
		return None;
	}
	Some(format!("word/media/{name}"))
}

/// Reads only document relationships and body content. XML entities use the existing bounded Office reader.
fn placements(archive: &mut ZipArchive<File>) -> Result<Vec<Picture>, RowsError> {
	let signal = AtomicBool::new(false);
	let mut relations = HashMap::new();
	{
		let Ok(file) = archive.by_name("word/_rels/document.xml.rels") else {
			return Ok(vec![]);
		};
		let mut xml = Xml::new(file, 1 << 20, &signal);
		loop {
			let decoder = xml.decoder();
			match xml.next()? {
				Event::Start(tag) if tag.local_name().as_ref() == b"Relationship" => {
					let get = |key| attribute(&tag, key, decoder);
					if get(b"TargetMode")?.is_some_and(|mode| mode != "Internal") {
						continue;
					}
					if let (Some(id), Some(path)) =
						(get(b"Id")?, get(b"Target")?.as_deref().and_then(local_path))
					{
						if relations.len() >= MAX_ENTRIES {
							return Err(RowsError::Limit);
						}
						relations.insert(id, path);
					}
				}
				Event::DocType(_) => return Err(RowsError::InvalidWorkbook),
				Event::Eof => break,
				_ => {}
			}
		}
	}
	let file = archive
		.by_name("word/document.xml")
		.map_err(|_| RowsError::InvalidWorkbook)?;
	let mut xml = Xml::new(file, 32 << 20, &signal);
	let mut used = HashSet::new();
	let mut alt = String::new();
	let mut recent = String::new();
	let mut pictures: Vec<Picture> = Vec::new();
	loop {
		let decoder = xml.decoder();
		let text = match xml.next()? {
			Event::Start(tag) => match tag.local_name().as_ref() {
				b"t" => xml.text(b"t")?,
				b"tab" | b"br" => " ".into(),
				b"docPr" => {
					alt = attribute(&tag, b"descr", decoder)?
						.filter(|s| !s.is_empty())
						.or(attribute(&tag, b"title", decoder)?)
						.unwrap_or_default()
						.chars()
						.take(512)
						.collect();
					continue;
				}
				b"blip" | b"imagedata" => {
					let key = if tag.local_name().as_ref() == b"blip" {
						b"embed".as_slice()
					} else {
						b"id"
					};
					let description = std::mem::take(&mut alt);
					let Some(id) = attribute(&tag, key, decoder)? else {
						continue;
					};
					let Some(path) = relations.get(&id) else {
						continue;
					};
					if used.insert(path.clone()) {
						if pictures.len() >= 256 {
							return Err(RowsError::Limit);
						}
						pictures.push(Picture {
							path: path.clone(),
							alt: description,
							before: recent.clone(),
							..Default::default()
						});
					}
					continue;
				}
				_ => continue,
			},
			Event::End(tag) if tag.local_name().as_ref() == b"p" => "\n".into(),
			Event::DocType(_) => return Err(RowsError::InvalidWorkbook),
			Event::Eof => break,
			_ => continue,
		};
		recent.push_str(&text);
		if let Some((index, _)) = recent.char_indices().rev().nth(319) {
			recent.drain(..index);
		}
		for placement in pictures.iter_mut().rev() {
			let remaining = 320 - placement.after.chars().count();
			if remaining == 0 {
				break;
			}
			placement.after.extend(text.chars().take(remaining));
		}
	}
	for placement in &mut pictures {
		let before = placement
			.before
			.split_whitespace()
			.collect::<Vec<_>>()
			.join(" ");
		let start = before.char_indices().rev().nth(159).map_or(0, |(i, _)| i);
		placement.before = before[start..].trim_start().into();
		let after = placement
			.after
			.split_whitespace()
			.collect::<Vec<_>>()
			.join(" ");
		placement.after = after
			.chars()
			.take(160)
			.collect::<String>()
			.trim_end()
			.into();
	}
	Ok(pictures)
}
