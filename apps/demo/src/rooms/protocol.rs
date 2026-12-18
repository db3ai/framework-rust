//! The versioned Notes room wire and durable data shapes.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One normalized drawing or cursor point independent of the viewport.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Point {
	x: f64,
	y: f64,
}

impl Point {
	/// Accepts only finite coordinates inside the board.
	fn valid(&self) -> bool {
		(0.0..=1.0).contains(&self.x) && (0.0..=1.0).contains(&self.y)
	}
}

/// Distinguishes an explicit cleared cursor from an omitted command field.
#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Cursor {
	At(Point),
	Clear(()),
}

impl Cursor {
	/// Projects the wire's explicit null into the participant's optional position.
	pub(super) fn position(self) -> Option<Point> {
		match self {
			Self::At(point) => Some(point),
			Self::Clear(()) => None,
		}
	}
}

/// One immutable, server-attributed drawing gesture.
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Stroke {
	pub id: String,
	pub author: String,
	pub color: String,
	pub points: Vec<Point>,
}

/// One committed and server-attributed chat message.
#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Chat {
	pub id: String,
	pub author: String,
	pub text: String,
	pub at: String,
}

/// A bounded durable record shared with the TypeScript room model.
#[derive(Deserialize, Serialize)]
pub(super) struct Contents {
	pub strokes: Vec<Stroke>,
	pub messages: Vec<Chat>,
}

/// One live tab's public profile, private account ID where authorized and ephemeral cursor.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Participant {
	pub id: String,
	pub user_id: Option<String>,
	pub name: String,
	pub color: String,
	pub cursor: Option<Point>,
}

/// Strict discriminated JSON actions. Membership and authorship come from the server.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub(super) enum Command {
	Profile { name: String, color: String },
	Cursor { point: Cursor },
	Chat { text: String },
	Stroke { color: String, points: Vec<Point> },
}

impl Command {
	/// Checks the complete wire shape and bounds before the framework dispatches the action.
	pub(super) fn valid(value: &Value) -> bool {
		let Ok(command) = Self::deserialize(value) else {
			return false;
		};
		match command {
			Self::Profile { name, color } => valid_text(&name, 32) && valid_color(&color),
			Self::Cursor { point } => point.position().is_none_or(|point| point.valid()),
			Self::Chat { text } => valid_text(&text, 500),
			Self::Stroke { color, points } => {
				valid_color(&color)
					&& (2..=200).contains(&points.len())
					&& points.iter().all(Point::valid)
			}
		}
	}
}

/// Trims whitespace according to JavaScript's String.trim.
pub(super) fn trim_text(text: &str) -> &str {
	text.trim_matches(|c| {
		matches!(c,
		'\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}'
			| '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
	})
}

/// Counts normalized UTF-16 units using the contract's maximum.
fn valid_text(text: &str, maximum: usize) -> bool {
	let text = trim_text(text);
	!text.is_empty() && text.encode_utf16().count() <= maximum
}

/// Admits the six-digit RGB wire format without a separate parser dependency.
fn valid_color(color: &str) -> bool {
	color
		.strip_prefix('#')
		.is_some_and(|hex| hex.len() == 6 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Generates a UUID v4 public event identifier with the framework's existing random source.
pub(super) fn event_id() -> String {
	let mut bytes = rand::random::<[u8; 16]>();
	bytes[6] = bytes[6] & 0x0f | 0x40;
	bytes[8] = bytes[8] & 0x3f | 0x80;
	format!(
		"{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
		u32::from_be_bytes(bytes[0..4].try_into().expect("four identifier bytes")),
		u16::from_be_bytes([bytes[4], bytes[5]]),
		u16::from_be_bytes([bytes[6], bytes[7]]),
		u16::from_be_bytes([bytes[8], bytes[9]]),
		u64::from_be_bytes([
			0, 0, bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
		]),
	)
}
