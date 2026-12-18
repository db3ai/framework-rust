//! Response negotiation for serialized JSON opened directly in a browser.

use super::{Method, Request, Response};
use serde::de::IgnoredAny;
use std::str;

const MAX_BODY_UNITS: usize = 1_000_000;
const MAX_DEPTH: usize = 64;
const MAX_FORMATTED_UNITS: usize = 4_000_000;
const INDENT: [u8; MAX_DEPTH * 2] = [b' '; MAX_DEPTH * 2];
const PRESERVING_HEADERS: [&str; 6] = [
	"content-encoding",
	"content-disposition",
	"etag",
	"content-digest",
	"digest",
	"content-md5",
];

/// Selects whether a GET response can be negotiated and if readable spacing was requested.
pub(super) fn navigation(request: &Request) -> Option<bool> {
	(request.method == Method::Get).then(|| {
		request
			.headers
			.get("sec-fetch-mode")
			.is_some_and(|mode| mode == "navigate")
	})
}

/// Applies navigation formatting to a buffered response after its error boundary.
pub(super) fn format_response(response: &mut Response, navigate: bool) {
	let headers = &mut response.headers;
	let Some(content_type) = headers
		.iter()
		.find_map(|(name, value)| name.eq_ignore_ascii_case("content-type").then_some(value))
	else {
		return;
	};
	let media_type = content_type
		.split_once(';')
		.map_or(content_type.as_str(), |(media, _)| {
			media.trim_end_matches([' ', '\t'])
		});
	if !media_type.eq_ignore_ascii_case("application/json")
		|| headers.keys().any(|name| {
			PRESERVING_HEADERS
				.iter()
				.any(|entry| name.eq_ignore_ascii_case(entry))
		}) || response.body.len() > 3 * MAX_BODY_UNITS
	{
		return;
	}
	let Ok(source) = str::from_utf8(&response.body) else {
		return;
	};
	if source.len() > MAX_BODY_UNITS && source.encode_utf16().count() > MAX_BODY_UNITS {
		return;
	}
	vary_by_fetch_mode(headers);
	if !navigate {
		return;
	}
	if let Some(formatted) = format_tokens(source).filter(|formatted| formatted != &response.body) {
		headers.retain(|name, _| !name.eq_ignore_ascii_case("content-length"));
		headers.insert("content-length".into(), formatted.len().to_string());
		response.body = formatted;
	}
}

/// Preserves existing Vary fields so compact API responses cache separately from page visits.
fn vary_by_fetch_mode(headers: &mut std::collections::BTreeMap<String, String>) {
	let mut values = headers
		.iter()
		.filter(|(name, _)| name.eq_ignore_ascii_case("vary"));
	if values
		.clone()
		.flat_map(|(_, value)| value.split(','))
		.any(|token| {
			let token = token.trim();
			token == "*" || token.eq_ignore_ascii_case("sec-fetch-mode")
		}) {
		return;
	}
	if let Some((name, _)) = values.next() {
		let key = name.clone();
		if let Some(value) = headers.get_mut(&key) {
			if !value.is_empty() {
				value.push_str(", ");
			}
			value.push_str("Sec-Fetch-Mode");
		}
	} else {
		headers.insert("vary".into(), "Sec-Fetch-Mode".into());
	}
}

/// Indents validated raw tokens without deserializing any JSON values or numbers.
fn format_tokens(source: &str) -> Option<Vec<u8>> {
	serde_json::from_str::<IgnoredAny>(source).ok()?;
	let bytes = source.as_bytes();
	let mut output = Vec::with_capacity(bytes.len());
	let (mut index, mut depth, mut units) = (0, 0, 0);
	while let Some(&token) = bytes.get(index) {
		let start = output.len();
		index += 1;
		match token {
			b' ' | b'\n' | b'\r' | b'\t' => continue,
			b'"' => {
				let end = string_token_end(bytes, index)?;
				output.extend_from_slice(&bytes[index - 1..end]);
				index = end;
			}
			b'{' | b'[' => {
				output.push(token);
				index += bytes[index..]
					.iter()
					.take_while(|&&byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'))
					.count();
				match bytes.get(index)? {
					b'}' | b']' => {
						output.push(bytes[index]);
						index += 1;
					}
					_ => {
						if depth == MAX_DEPTH {
							return None;
						}
						depth += 1;
						append_indent(&mut output, depth);
					}
				}
			}
			b'}' | b']' => {
				depth -= 1;
				append_indent(&mut output, depth);
				output.push(token);
			}
			b',' => {
				output.push(token);
				append_indent(&mut output, depth);
			}
			b':' => output.extend_from_slice(b": "),
			_ => output.push(token),
		}
		units += str::from_utf8(&output[start..])
			.ok()?
			.encode_utf16()
			.count();
		if units > MAX_FORMATTED_UNITS {
			return None;
		}
	}
	Some(output)
}

/// Finds the first byte after a validated JSON string, including its escaped quotes literally.
fn string_token_end(source: &[u8], mut index: usize) -> Option<usize> {
	while let Some(&byte) = source.get(index) {
		match byte {
			b'"' => return Some(index + 1),
			b'\\' => index += 2,
			_ => index += 1,
		}
	}
	None
}

/// Writes a newline and one pair of spaces per nonempty container.
fn append_indent(output: &mut Vec<u8>, depth: usize) {
	output.push(b'\n');
	output.extend_from_slice(&INDENT[..2 * depth]);
}
