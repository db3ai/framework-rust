//! Version-one table design validation and canonical source serialization.

use std::collections::HashSet;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Serializer, Value, ser::PrettyFormatter};

/// A rejected table design, filesystem operation, or stale revision.
#[derive(Debug)]
pub enum TableDesignError {
	Invalid(String),
	Json(serde_json::Error),
	Io(std::io::Error),
	Conflict(String),
}

impl fmt::Display for TableDesignError {
	/// Describes validation and source errors without printing row data.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Invalid(message) => formatter.write_str(message),
			Self::Json(error) => write!(formatter, "invalid table definition: {error}"),
			Self::Io(error) => write!(formatter, "cannot access table design: {error}"),
			Self::Conflict(name) => write!(formatter, "table {name} changed after it was loaded"),
		}
	}
}

impl std::error::Error for TableDesignError {}

impl From<serde_json::Error> for TableDesignError {
	/// Retains the JSON parser's source position.
	fn from(error: serde_json::Error) -> Self {
		Self::Json(error)
	}
}

impl From<std::io::Error> for TableDesignError {
	/// Retains the original file system failure.
	fn from(error: std::io::Error) -> Self {
		Self::Io(error)
	}
}

/// Field types supported by version-one table files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TableFieldType {
	Text,
	LongText,
	Integer,
	Number,
	Boolean,
	Datetime,
	Choice,
	Email,
	Url,
	Link,
	Json,
}

/// Physical target table for a field that stores a relation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableLink {
	pub table: String,
}

/// One field declaration in a version-one table file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableFieldDefinition {
	pub name: String,
	#[serde(rename = "type")]
	pub kind: TableFieldType,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub label: Option<String>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub help: Option<String>,
	#[serde(default, skip_serializing_if = "is_false")]
	pub required: bool,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub choices: Option<Vec<String>>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub link: Option<TableLink>,
}

/// One table design. The ULID primary key is supplied by the model compiler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDefinition {
	pub version: u8,
	pub name: String,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub label: Option<String>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub help: Option<String>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub display: Vec<String>,
	pub fields: Vec<TableFieldDefinition>,
}

/// Preserves the distinction between omitted options and disallowed explicit null values.
fn present<'de, D, T>(decoder: D) -> Result<Option<T>, D::Error>
where
	D: Deserializer<'de>,
	T: Deserialize<'de>,
{
	T::deserialize(decoder).map(Some)
}

/// Omits optional false values in the canonical source document.
fn is_false(value: &bool) -> bool {
	!*value
}

/// Parses JSON as a version-one table design, enforcing its exact keys and constraints.
pub fn parse_table_definition(data: &[u8]) -> Result<TableDefinition, TableDesignError> {
	let mut input: Value = serde_json::from_slice(data)?;
	if input.get("version").and_then(Value::as_f64) == Some(1.0) {
		input["version"] = Value::from(1);
	}
	normalize(serde_json::from_value(input)?)
}

/// Encodes the validated source using stable keys, tabs, and one trailing newline.
pub fn serialize_table_definition(
	definition: &TableDefinition,
) -> Result<Vec<u8>, TableDesignError> {
	let normalized = normalize(definition.clone())?;
	let mut bytes = Vec::new();
	let layout = PrettyFormatter::with_indent(b"\t");
	normalized.serialize(&mut Serializer::with_formatter(&mut bytes, layout))?;
	bytes.push(b'\n');
	Ok(bytes)
}

/// Normalizes text and validates field limits whether the definition came from JSON or Rust.
pub(super) fn normalize(
	mut definition: TableDefinition,
) -> Result<TableDefinition, TableDesignError> {
	if definition.version != 1 || !valid_table_design_name(&definition.name) {
		return Err(TableDesignError::Invalid(format!(
			"invalid version or name for table {}",
			definition.name
		)));
	}
	if definition.fields.len() > 100 || definition.display.len() > 5 {
		return Err(TableDesignError::Invalid(format!(
			"table {} can have up to 100 fields and 5 row labels",
			definition.name
		)));
	}
	normalize_words(&mut definition.label, 120, "label")?;
	normalize_words(&mut definition.help, 300, "help")?;
	let mut names = HashSet::from(["id"]);
	for field in &mut definition.fields {
		if !valid_table_design_name(&field.name) || !names.insert(&field.name) {
			return Err(TableDesignError::Invalid(format!(
				"invalid or repeated field {} in table {}",
				field.name, definition.name
			)));
		}
		normalize_words(&mut field.label, 120, "field label")?;
		normalize_words(&mut field.help, 300, "field help")?;
		if let Some(choices) = &mut field.choices {
			if choices.is_empty() || choices.len() > 100 {
				return Err(TableDesignError::Invalid(
					"a field can list between 1 and 100 choices".into(),
				));
			}
			for choice in choices {
				*choice = trim_table_text(choice).to_owned();
				if choice.is_empty() || choice.encode_utf16().count() > 120 {
					return Err(TableDesignError::Invalid(
						"each choice needs between 1 and 120 characters".into(),
					));
				}
			}
		} else if field.kind == TableFieldType::Choice {
			return Err(TableDesignError::Invalid(
				"a choice field lists its choices".into(),
			));
		}
		if let Some(link) = &field.link {
			if !valid_table_design_name(&link.table) {
				return Err(TableDesignError::Invalid(format!(
					"invalid link table {}",
					link.table
				)));
			}
		} else if field.kind == TableFieldType::Link {
			return Err(TableDesignError::Invalid(
				"a linked field names its table".into(),
			));
		}
	}
	for name in &definition.display {
		if !names.contains(name.as_str()) {
			return Err(TableDesignError::Invalid(format!(
				"table {} has no row label field {}",
				definition.name, name
			)));
		}
	}
	Ok(definition)
}

/// Normalizes a supplied label or help value and applies its UTF-16 length bound.
fn normalize_words(
	value: &mut Option<String>,
	limit: usize,
	name: &str,
) -> Result<(), TableDesignError> {
	if let Some(text) = value {
		*text = trim_table_text(text).to_owned();
		if text.is_empty() || text.encode_utf16().count() > limit {
			return Err(TableDesignError::Invalid(format!(
				"{name} needs between 1 and {limit} characters"
			)));
		}
	}
	Ok(())
}

/// Trims the whitespace accepted by the TypeScript design parser.
fn trim_table_text(value: &str) -> &str {
	value.trim_matches(|character: char| {
		character == '\u{feff}' || character.is_whitespace() && character != '\u{0085}'
	})
}

/// Checks the portable lower-case name grammar and reserves the db3_ prefix.
pub(super) fn valid_table_design_name(name: &str) -> bool {
	!name.starts_with("db3_")
		&& name.len() <= 64
		&& name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
		&& name
			.bytes()
			.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}
