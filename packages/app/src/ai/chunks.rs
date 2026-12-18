//! Deterministic contextual passages for cl100k_base embedding models, with exact UTF-16 source ranges.

use super::{AiError, ErrorKind};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;

#[path = "cl100k.rs"]
mod cl100k;

/// One exact source slice and its bounded complete provider input. Offsets are UTF-16 code units.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingTextChunk {
	pub index: usize,
	pub text: String,
	pub heading: Option<String>,
	pub input: String,
	pub start: usize,
	pub end: usize,
	pub tokens: usize,
}

/// Source context and optional complete-input budgets, including repeated metadata and overlap.
#[derive(Clone, Debug, Default)]
pub struct EmbeddingTextChunkOptions {
	pub context: Option<String>,
	pub max_tokens: Option<usize>,
	pub overlap_tokens: Option<usize>,
}

/// Keeps fitting documents whole or splits at Markdown, paragraph, sentence and whitespace boundaries.
/// Every source character is retained. Run large documents on the application's bounded CPU lane.
pub fn chunk_embedding_text(
	text: &str,
	options: EmbeddingTextChunkOptions,
) -> Result<Vec<EmbeddingTextChunk>, AiError> {
	let maximum = options.max_tokens.unwrap_or(8000);
	if !(64..=8191).contains(&maximum) {
		return Err(invalid(
			"Embedding chunks require maxTokens between 64 and 8191.",
		));
	}
	let overlap = options.overlap_tokens.unwrap_or(128.min(maximum / 8));
	if overlap > (maximum - 1) / 2 {
		return Err(invalid(
			"Embedding overlap must be non-negative and smaller than half the input budget.",
		));
	}
	if text.trim_matches(cl100k::is_space).is_empty() {
		return Ok(vec![]);
	}
	let source: Vec<u16> = text.encode_utf16().collect();
	let context_budget = 512.min(maximum / 8);
	let context = bounded_prefix(
		options
			.context
			.as_deref()
			.unwrap_or("")
			.trim_matches(cl100k::is_space),
		context_budget,
	);
	let empty_prefix = embedding_input(&context, None, "");
	if source.len() + empty_prefix.encode_utf16().count() <= maximum * 8 {
		let full = embedding_input(&context, None, text);
		let tokens = cl100k::count(&full);
		if tokens <= maximum {
			return Ok(vec![EmbeddingTextChunk {
				index: 0,
				text: text.into(),
				heading: None,
				input: full,
				start: 0,
				end: source.len(),
				tokens,
			}]);
		}
	}
	let headings = markdown_headings(&source);
	let mut chunks = vec![];
	let (mut start, mut content_start) = (0, 0);
	while start < source.len() {
		let active = headings.partition_point(|(position, _)| *position <= content_start);
		let heading = active
			.checked_sub(1)
			.map(|index| &headings[index].1)
			.filter(|title| !title.is_empty())
			.map(|title| bounded_prefix(title, context_budget));
		let prefix = embedding_input(&context, heading.as_deref(), "");
		let available = maximum.saturating_sub(cl100k::count(&prefix) + 8);
		let mut end =
			start + fitting_prefix(character_window(&source[start..], maximum * 8), available);
		if end < source.len() {
			end = natural_boundary(&source, start, end, &headings);
		}
		let mut passage = String::from_utf16_lossy(&source[start..end]);
		let mut input = embedding_input(&context, heading.as_deref(), &passage);
		let mut tokens = cl100k::count(&input);
		while tokens > maximum && end > start {
			end -= 1;
			if is_low(source[end]) && end > 0 {
				end -= 1;
			}
			passage = String::from_utf16_lossy(&source[start..end]);
			input = embedding_input(&context, heading.as_deref(), &passage);
			tokens = cl100k::count(&input);
		}
		if end <= start {
			return Err(invalid("Embedding context leaves no room for source text."));
		}
		chunks.push(EmbeddingTextChunk {
			index: chunks.len(),
			text: passage,
			heading,
			input,
			start,
			end,
			tokens,
		});
		if end == source.len() {
			break;
		}
		content_start = end;
		start = next_start(&source, start, end, overlap);
	}
	Ok(chunks)
}

/// Formats repeated metadata without changing the passage text.
fn embedding_input(context: &str, heading: Option<&str>, passage: &str) -> String {
	let mut input = String::new();
	if !context.is_empty() {
		input.push_str(context);
		input.push('\n');
	}
	if let Some(heading) = heading.filter(|heading| !heading.is_empty()) {
		input.push_str("section: ");
		input.push_str(heading);
		input.push('\n');
	}
	input.push_str("content:\n");
	input.push_str(passage);
	input
}

/// Recognizes the first code unit of a supplementary scalar.
fn is_high(unit: u16) -> bool {
	matches!(unit, 0xd800..=0xdbff)
}

/// Recognizes the final code unit of a supplementary scalar.
fn is_low(unit: u16) -> bool {
	matches!(unit, 0xdc00..=0xdfff)
}

/// Caps the raw source window without leaving half of a supplementary character.
fn character_window(text: &[u16], maximum: usize) -> &[u16] {
	let mut end = text.len().min(maximum);
	if end > 0 && end < text.len() && is_high(text[end - 1]) && is_low(text[end]) {
		end -= 1;
	}
	&text[..end]
}

/// Uses the reference UTF-16 search positions and a scalar-safe final prefix.
fn fitting_prefix(text: &[u16], maximum: usize) -> usize {
	if cl100k::count(&String::from_utf16_lossy(text)) <= maximum {
		return text.len();
	}
	let (mut low, mut high) = (0, text.len());
	while low < high {
		let middle = (low + high).div_ceil(2);
		if cl100k::count(&String::from_utf16_lossy(&text[..middle])) <= maximum {
			low = middle;
		} else {
			high = middle - 1;
		}
	}
	if low > 0 && is_high(text[low - 1]) {
		low - 1
	} else {
		low
	}
}

/// Bounds both raw metadata conversion and repeated context tokens.
fn bounded_prefix(text: &str, maximum: usize) -> String {
	let limit = maximum * 8;
	let units: Vec<u16> = text.encode_utf16().take(limit + 1).collect();
	let candidate = character_window(&units, limit);
	String::from_utf16_lossy(&candidate[..fitting_prefix(candidate, maximum)])
		.trim_matches(cl100k::is_space)
		.into()
}

/// Chooses the last natural source boundary from the latter half of the fitting window.
fn natural_boundary(text: &[u16], start: usize, end: usize, headings: &[(usize, String)]) -> usize {
	let minimum = start + (end - start) / 2;
	let index = headings.partition_point(|(position, _)| *position <= end);
	if index > 0 && headings[index - 1].0 >= minimum {
		return headings[index - 1].0;
	}
	static PATTERNS: OnceLock<[Regex; 3]> = OnceLock::new();
	let patterns = PATTERNS.get_or_init(|| {
		let space = cl100k::SPACE_CLASS;
		[
			format!(r"\n[{space}]*\n"),
			format!(r"[.!?。！？][{space}]+"),
			format!(r"[{space}]+"),
		]
		.map(|expression| Regex::new(&expression).expect("code-owned chunk boundary expression"))
	});
	let candidate = String::from_utf16_lossy(&text[minimum..end]);
	for pattern in patterns {
		if let Some(boundary) = pattern.find_iter(&candidate).last() {
			return minimum + candidate[..boundary.end()].encode_utf16().count();
		}
	}
	end
}

/// Keeps the bounded preceding suffix, starting with a complete paragraph when possible.
fn next_start(text: &[u16], start: usize, end: usize, overlap: usize) -> usize {
	if overlap == 0 {
		return end;
	}
	let (mut low, mut high) = (start, end);
	while low < high {
		let middle = (low + high) / 2;
		if cl100k::count(&String::from_utf16_lossy(&text[middle..end])) <= overlap {
			high = middle;
		} else {
			low = middle + 1;
		}
	}
	if text.get(low).copied().is_some_and(is_low) {
		low += 1;
	}
	let first = low.saturating_sub(2).max(start.saturating_sub(1));
	let last = end.saturating_sub(3).min(text.len().saturating_sub(2));
	if let Some(position) = (first..=last)
		.rev()
		.find(|&index| text[index..].starts_with(&[10, 10]) && index + 2 < end)
	{
		return position + 2;
	}
	if low > start {
		low
	} else {
		end
	}
}

/// Reads heading ancestry at ECMAScript line boundaries and ignores fenced code.
fn markdown_headings(text: &[u16]) -> Vec<(usize, String)> {
	static HEADING: OnceLock<Regex> = OnceLock::new();
	let pattern = HEADING.get_or_init(|| {
		let space = cl100k::SPACE_CLASS;
		Regex::new(&format!(
			r"^(#{{1,6}})[{space}]+(.+?)(?:[{space}]+#+)?[{space}]*$"
		))
		.expect("code-owned Markdown heading expression")
	});
	let mut headings = vec![];
	let mut hierarchy = Vec::<String>::new();
	let mut fence = None;
	let mut start = 0;
	while start < text.len() {
		let mut end = start;
		while end < text.len() && !matches!(text[end], 10 | 13 | 0x2028 | 0x2029) {
			end += 1;
		}
		let ending = text.get(end).copied();
		let line_end = end + usize::from(ending == Some(10));
		let line = String::from_utf16_lossy(&text[start..line_end]);
		let trimmed = line.trim_start_matches(cl100k::is_space);
		if trimmed.as_bytes().starts_with(&[96; 3]) || trimmed.starts_with("~~~") {
			let delimiter = trimmed.as_bytes()[0];
			match fence {
				Some(active) if active == delimiter => fence = None,
				None => fence = Some(delimiter),
				_ => {}
			}
		} else if fence.is_none() {
			if let Some(heading) = pattern.captures(&line) {
				let level = heading[1].len();
				hierarchy.resize(level, String::new());
				hierarchy[level - 1] = heading[2].into();
				let title = hierarchy
					.iter()
					.filter(|title| !title.is_empty())
					.map(String::as_str)
					.collect::<Vec<_>>()
					.join(" > ");
				headings.push((start, title));
			}
		}
		start = end + usize::from(ending.is_some());
	}
	headings
}

/// Reports a validation failure without including private source text.
fn invalid(message: &str) -> AiError {
	AiError::new(ErrorKind::Request, message)
}

#[cfg(test)]
#[path = "tests/chunks.rs"]
mod tests;
