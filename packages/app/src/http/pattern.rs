//! Validated segment route patterns without transport-specific request types.
use std::collections::{BTreeMap, BTreeSet};

/// One request's decoded named path segments; no values are kept globally.
pub type PathParameters = BTreeMap<String, String>;
/// Invalid registration or malformed encoded input, without echoing untrusted path data.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PathError(pub &'static str);
impl std::fmt::Display for PathError {
	/// Emits only the static safe failure category.
	fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		output.write_str(self.0)
	}
}
impl std::error::Error for PathError {}
/// A literal, a single parameter, or a final named path remainder.
#[derive(Clone, Debug)]
enum Segment {
	Literal(String),
	Parameter(String),
	Remainder(String),
}
/// Compiled route with `:name` segment captures and optional terminal `*name` capture.
#[derive(Clone, Debug)]
pub struct PathPattern {
	source: String,
	segments: Vec<Segment>,
}
impl PathPattern {
	/// Validates one absolute pattern and rejects repeated or malformed capture names.
	pub fn new(source: impl Into<String>) -> Result<Self, PathError> {
		let source = source.into();
		if !source.starts_with('/') || source.contains(['?', '#', '\\', '\0']) {
			return Err(PathError("invalid route pattern"));
		}
		let mut names = BTreeSet::new();
		let mut segments = Vec::new();
		let values = parts(&source);
		for (index, value) in values.iter().enumerate() {
			if let Some(name) = value.strip_prefix([':', '*']) {
				if name.is_empty()
					|| !name.bytes().enumerate().all(|(index, byte)| {
						byte.is_ascii_alphabetic()
							|| byte == b'_' || (index > 0 && byte.is_ascii_digit())
					}) || !names.insert(name.to_owned())
				{
					return Err(PathError("invalid or repeated path parameter"));
				}
				if value.starts_with('*') {
					if index + 1 != values.len() {
						return Err(PathError("path remainder must be the final segment"));
					}
					segments.push(Segment::Remainder(name.into()));
				} else {
					segments.push(Segment::Parameter(name.into()));
				}
			} else {
				if *value == "." || *value == ".." || value.contains(['*', ':', '%']) {
					return Err(PathError("invalid literal route segment"));
				}
				segments.push(Segment::Literal((*value).into()));
			}
		}
		Ok(Self { source, segments })
	}
	/// Returns the reviewed path string for route help and compatibility inventories.
	pub fn source(&self) -> &str {
		&self.source
	}
	/// Returns a capture-name-independent shape so duplicate routes cannot hide under renamed parameters.
	pub fn shape(&self) -> String {
		format!(
			"/{}",
			self.segments
				.iter()
				.map(|segment| match segment {
					Segment::Literal(value) => value.as_str(),
					Segment::Parameter(_) => ":",
					Segment::Remainder(_) => "*",
				})
				.collect::<Vec<_>>()
				.join("/")
		)
	}
	/// Orders overlapping routes by literal, single parameter, then remainder at each segment.
	pub fn specificity(&self) -> Vec<u8> {
		self.segments
			.iter()
			.map(|segment| match segment {
				Segment::Literal(_) => 2,
				Segment::Parameter(_) => 1,
				Segment::Remainder(_) => 0,
			})
			.collect()
	}
	/// Matches one path and decodes each segment once, rejecting malformed escapes and separators.
	pub fn captures(&self, path: &str) -> Result<Option<PathParameters>, PathError> {
		if !path.starts_with('/') || path.contains(['?', '#', '\\', '\0']) {
			return Err(PathError("invalid request path"));
		}
		let mut values = parts(path).into_iter();
		let trailing = matches!(self.segments.last(), Some(Segment::Remainder(_)));
		let root_remainder = path == "/" && self.segments.len() == 1 && trailing;
		if !root_remainder
			&& (values.len() < self.segments.len()
				|| !trailing && values.len() != self.segments.len())
		{
			return Ok(None);
		}
		let mut captures = BTreeMap::new();
		for segment in &self.segments {
			if let Segment::Remainder(name) = segment {
				let parts = values.map(decode).collect::<Result<Vec<_>, _>>()?;
				captures.insert(name.clone(), parts.join("/"));
				break;
			}
			let value = decode(values.next().expect("route length has been checked"))?;
			match segment {
				Segment::Literal(expected) if expected != &value => return Ok(None),
				Segment::Literal(_) => {}
				Segment::Parameter(name) => {
					if value.is_empty() {
						return Ok(None);
					}
					captures.insert(name.clone(), value);
				}
				Segment::Remainder(_) => {
					unreachable!("the terminal capture consumes the remainder")
				}
			}
		}
		Ok(Some(captures))
	}
}
/// Splits absolute paths while preserving an explicitly registered trailing slash.
fn parts(path: &str) -> Vec<&str> {
	if path == "/" {
		vec![]
	} else {
		path.strip_prefix('/').unwrap_or(path).split('/').collect()
	}
}
/// Decodes UTF-8 URI segments without applying form-urlencoded plus-to-space rules.
fn decode(raw: &str) -> Result<String, PathError> {
	let bytes = raw.as_bytes();
	for (index, byte) in bytes.iter().enumerate() {
		if *byte == b'%'
			&& (index + 2 >= bytes.len()
				|| !bytes[index + 1].is_ascii_hexdigit()
				|| !bytes[index + 2].is_ascii_hexdigit())
		{
			return Err(PathError("malformed path encoding"));
		}
	}
	let value = percent_encoding::percent_decode_str(raw)
		.decode_utf8()
		.map_err(|_| PathError("invalid path UTF-8"))?
		.into_owned();
	if value.contains(['/', '\\', '\0']) || value == "." || value == ".." {
		return Err(PathError("invalid decoded path segment"));
	}
	Ok(value)
}
#[cfg(test)]
#[path = "tests/pattern.rs"]
mod tests;
