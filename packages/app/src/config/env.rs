//! Explicit environment readers with raw presence semantics and strict typed parsing.

use super::ConfigError;
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::sync::Arc;

/// Reads the supplied source on every call; building typed application settings creates the snapshot.
#[derive(Clone)]
pub struct Env {
	source: EnvironmentSource,
}
/// Shared live environment lookup without access to process mutation or discovery.
type EnvironmentSource = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;
impl Env {
	/// Creates a deterministic reader from supplied environment-like values without mutating process state.
	pub fn new(source: HashMap<String, String>) -> Self {
		Self::from_source(move |name| source.get(name).cloned())
	}
	/// Adapts a live application-owned source, preserving changes between successive reads.
	pub fn from_source(source: impl Fn(&str) -> Option<String> + Send + Sync + 'static) -> Self {
		Self {
			source: Arc::new(source),
		}
	}
	/// Reads the process environment explicitly; this function does not discover or load .env files.
	pub fn process() -> Self {
		Self::from_source(|name| std::env::var(name).ok())
	}
	/// Returns raw strings including an exactly empty string; only absence produces None.
	pub fn string(&self, name: &str) -> Option<String> {
		(self.source)(name)
	}
	/// Requires presence and a nonempty raw string, preserving whitespace as application data.
	pub fn required(&self, name: &str) -> Result<String, ConfigError> {
		self.string(name)
			.filter(|value| !value.is_empty())
			.ok_or_else(|| ConfigError(format!("environment variable {name} is required")))
	}
	/// Trims typed-reader input and treats empty whitespace as absent.
	fn optional(&self, name: &str) -> Option<String> {
		self.string(name)
			.map(|value| trim(&value).to_owned())
			.filter(|value| !value.is_empty())
	}
	/// Parses common case-insensitive form booleans and rejects malformed nonempty values.
	pub fn boolean(&self, name: &str) -> Result<Option<bool>, ConfigError> {
		self.optional(name)
			.map(|value| match value.to_lowercase().as_str() {
				"1" | "true" | "yes" | "on" => Ok(true),
				"0" | "false" | "no" | "off" => Ok(false),
				_ => Err(ConfigError(format!(
					"environment variable {name} must be a boolean"
				))),
			})
			.transpose()
	}
	/// Parses finite decimal/scientific and unsigned hexadecimal/binary/octal numeric strings.
	pub fn number(&self, name: &str) -> Result<Option<f64>, ConfigError> {
		self.optional(name)
			.map(|value| {
				parse_number(&value).ok_or_else(|| {
					ConfigError(format!(
						"environment variable {name} must be a finite number"
					))
				})
			})
			.transpose()
	}
	/// Parses a finite integral value with the same double precision as the TypeScript reader.
	pub fn integer_number(&self, name: &str) -> Result<Option<f64>, ConfigError> {
		match self.number(name)? {
			Some(value) if value.fract() != 0.0 => Err(ConfigError(format!(
				"environment variable {name} must be an integer"
			))),
			value => Ok(value),
		}
	}
	/// Preserves exact ordinary integer strings and otherwise accepts integral finite numeric notation.
	pub fn integer(&self, name: &str) -> Result<Option<i64>, ConfigError> {
		self.optional(name)
			.map(|value| {
				value
					.parse::<i64>()
					.ok()
					.or_else(|| {
						parse_number(&value)
							.filter(|number| {
								number.fract() == 0.0
									&& *number >= i64::MIN as f64
									&& *number < i64::MAX as f64
							})
							.map(|number| number as i64)
					})
					.ok_or_else(|| {
						ConfigError(format!(
							"environment variable {name} must be an integer in signed64-bit range"
						))
					})
			})
			.transpose()
	}
	/// Splits comma-separated items, trimming each item and removing empty entries.
	pub fn array(&self, name: &str) -> Option<Vec<String>> {
		self.optional(name).map(|value| {
			value
				.split(',')
				.map(trim)
				.filter(|item| !item.is_empty())
				.map(str::to_owned)
				.collect()
		})
	}
	/// Parses JSON and deserializes the requested Rust shape, reporting no protected source values.
	pub fn json<T: DeserializeOwned>(&self, name: &str) -> Result<Option<T>, ConfigError> {
		self.optional(name)
			.map(|value| {
				serde_json::from_str(&value).map_err(|_| {
					ConfigError(format!(
						"environment variable {name} must contain valid JSON of the requested type"
					))
				})
			})
			.transpose()
	}
}
/// Preserves Rust application settings identity without adding validation, cloning or discovery.
pub fn define_config<T>(settings: T) -> T {
	settings
}

/// Trims the whitespace recognized by the pinned TypeScript environment reader.
pub(crate) fn trim(value: &str) -> &str {
	value.trim_matches(is_ecmascript_space)
}

/// Classifies the spaces and line terminators recognized by ECMAScript.
pub(crate) fn is_ecmascript_space(character: char) -> bool {
	matches!(
		character,
		'\t'..='\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}'
		| '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'
	)
}

/// Implements JavaScript-compatible finite numeric notation used by environment and validation readers.
pub(crate) fn parse_number(value: &str) -> Option<f64> {
	let result = match value.as_bytes().get(..2) {
		Some(b"0x" | b"0X") => parse_radix(&value[2..], 4)?,
		Some(b"0b" | b"0B") => parse_radix(&value[2..], 1)?,
		Some(b"0o" | b"0O") => parse_radix(&value[2..], 3)?,
		_ => value.parse::<f64>().ok()?,
	};
	result.is_finite().then_some(result)
}

/// Converts radix digits with round-to-nearest-even precision and a bounded significand.
fn parse_radix(digits: &str, bits_per_digit: u32) -> Option<f64> {
	if digits.is_empty() {
		return None;
	}
	let mut significant_bits = 0;
	let mut head = 0_u64;
	let mut tail_nonzero = false;
	for character in digits.chars() {
		let digit = character.to_digit(1 << bits_per_digit)?;
		for shift in (0..bits_per_digit).rev() {
			let bit = (digit >> shift) & 1;
			if bit == 0 && significant_bits == 0 {
				continue;
			}
			significant_bits += 1;
			if significant_bits > f64::MAX_EXP {
				return None;
			}
			if significant_bits <= f64::MANTISSA_DIGITS as i32 + 1 {
				head = (head << 1) | u64::from(bit);
			} else {
				tail_nonzero |= bit != 0;
			}
		}
	}
	let precision = f64::MANTISSA_DIGITS as i32;
	if significant_bits <= precision {
		return Some(head as f64);
	}
	let include_guard = head & 1 != 0 && (tail_nonzero || head & 2 != 0);
	let rounded = (head >> 1) + u64::from(include_guard);
	Some(rounded as f64 * 2.0_f64.powi(significant_bits - precision))
}
