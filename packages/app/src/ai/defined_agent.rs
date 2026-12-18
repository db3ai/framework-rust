//! Portable version 1 definitions and trusted prompt rendering.

use super::{AgentContextField, AiError, ErrorKind, ReasoningEffort};
use regex::{Captures, Regex};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::sync::LazyLock;

const AGENT_WHITESPACE: &str = r"[\x09-\x0d\x20\u{A0}\u{1680}\u{2000}-\u{200A}\u{2028}\u{2029}\u{202F}\u{205F}\u{3000}\u{FEFF}]";
static TEMPLATE: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(
		&[
			r"\{\{",
			AGENT_WHITESPACE,
			r"*context\.([A-Za-z_][A-Za-z0-9_]*)",
			AGENT_WHITESPACE,
			r"*\}\}",
		]
		.concat(),
	)
	.expect("valid agent template expression")
});
static TRAILING_WHITESPACE: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(&[AGENT_WHITESPACE, "+$"].concat()).expect("valid agent whitespace expression")
});

/// An agent described by a version 1 agent.json file.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentDefinition {
	#[serde(deserialize_with = "version_one")]
	pub version: u8,
	pub name: String,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub title: Option<String>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub description: Option<String>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub model: Option<String>,
	#[serde(
		default,
		deserialize_with = "turn_limit",
		skip_serializing_if = "Option::is_none"
	)]
	pub max_turns: Option<usize>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub reasoning_effort: Option<ReasoningEffort>,
	#[serde(default)]
	pub context: Vec<AgentContextField>,
	#[serde(default)]
	pub tools: Vec<AgentToolReference>,
}

/// A function selected by its application-registered name.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgentToolReference {
	pub kind: String,
	pub name: String,
}

/// Checks exact fields, text bounds and context uniqueness for a version 1 definition.
pub fn parse_agent_definition(bytes: &[u8]) -> Result<AgentDefinition, AiError> {
	let value: Value = serde_json::from_slice(bytes).map_err(|_| {
		AiError::new(
			ErrorKind::Configuration,
			"agent definition is not valid JSON",
		)
	})?;
	let definition: AgentDefinition = serde_json::from_value(value).map_err(|error| {
		AiError::new(
			ErrorKind::Configuration,
			format!("invalid agent definition: {error}"),
		)
	})?;
	if !valid_agent_name(&definition.name)
		|| !text_bound(&definition.title, 120)
		|| !text_bound(&definition.description, 1000)
		|| !text_bound(&definition.model, 120)
	{
		return Err(AiError::new(
			ErrorKind::Configuration,
			"invalid agent name or metadata length",
		));
	}
	let mut names = HashSet::new();
	for field in &definition.context {
		let mut bytes = field.name.bytes();
		if !bytes
			.next()
			.is_some_and(|ch| ch.is_ascii_alphabetic() || ch == b'_')
			|| !bytes.all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
			|| !text_bound(&field.description, 500)
			|| !names.insert(&field.name)
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"agent context fields require unique names and bounded descriptions",
			));
		}
	}
	for tool in &definition.tools {
		if tool.kind != "function" || tool.name.is_empty() || tool.name.encode_utf16().count() > 64
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"agent tool references require a function name",
			));
		}
	}
	Ok(definition)
}

/// Limits agent names to a safe portable single folder component.
pub(super) fn valid_agent_name(name: &str) -> bool {
	let mut bytes = name.bytes();
	name.len() <= 63
		&& bytes.next().is_some_and(|ch| ch.is_ascii_lowercase())
		&& bytes.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-')
}

/// Counts text in the UTF-16 units of the version 1 validation contract.
fn text_bound(value: &Option<String>, limit: usize) -> bool {
	value
		.as_ref()
		.is_none_or(|text| text.encode_utf16().count() <= limit)
}

/// Decodes an optional field whose present value must have its declared type.
pub(super) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
	decoder: D,
) -> Result<Option<T>, D::Error> {
	T::deserialize(decoder).map(Some)
}

/// Accepts the JSON number one, including equivalent decimal spellings.
fn version_one<'de, D: Deserializer<'de>>(decoder: D) -> Result<u8, D::Error> {
	if f64::deserialize(decoder)? == 1.0 {
		Ok(1)
	} else {
		Err(serde::de::Error::custom("agent version must be 1"))
	}
}

/// Preserves the portable bound for numeric model-turn settings.
fn turn_limit<'de, D: Deserializer<'de>>(decoder: D) -> Result<Option<usize>, D::Error> {
	let turns = f64::deserialize(decoder)?;
	if (1.0..=100.0).contains(&turns) && turns.fract() == 0.0 {
		Ok(Some(turns as usize))
	} else {
		Err(serde::de::Error::custom(
			"maxTurns must be an integer from 1 to 100",
		))
	}
}

/// Gives saved prompts LF endings and one final newline when text remains.
pub(super) fn format_agent_instructions(instructions: &str) -> String {
	let normalized = instructions.replace("\r\n", "\n").replace('\r', "\n");
	let mut prompt = TRAILING_WHITESPACE.replace(&normalized, "").into_owned();
	if !prompt.is_empty() {
		prompt.push('\n');
	}
	prompt
}

/// Renders context placeholders with trusted application-supplied JSON values.
pub fn render_agent_instructions(instructions: &str, context: &Map<String, Value>) -> String {
	TEMPLATE
		.replace_all(instructions, |capture: &Captures<'_>| {
			match context.get(&capture[1]) {
				None | Some(Value::Null) => String::new(),
				Some(Value::String(text)) => text.clone(),
				Some(Value::Object(value)) if value.contains_key("id") => {
					reference_text(&value["id"])
				}
				Some(value) => value.to_string(),
			}
		})
		.into_owned()
}

/// Applies the platform's string conversion to a JSON reference ID.
fn reference_text(value: &Value) -> String {
	match value {
		Value::Object(_) => "[object Object]".into(),
		Value::String(text) => text.clone(),
		Value::Array(values) => values
			.iter()
			.map(|value| {
				if value.is_null() {
					String::new()
				} else {
					reference_text(value)
				}
			})
			.collect::<Vec<_>>()
			.join(","),
		_ => value.to_string(),
	}
}
