//! Declarative long options and validation before application startup.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

use super::{CommandError, CommandInfo};

/// Typed values passed to handlers after complete option validation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CommandOptionValue {
	String(String),
	Number(f64),
	Boolean(bool),
	Strings(Vec<String>),
}
impl CommandOptionValue {
	/// Reads a validated scalar string without coercing another option type.
	pub fn as_str(&self) -> Option<&str> {
		if let Self::String(value) = self {
			Some(value)
		} else {
			None
		}
	}
	/// Reads a validated finite numeric option.
	pub fn as_number(&self) -> Option<f64> {
		if let Self::Number(value) = self {
			Some(*value)
		} else {
			None
		}
	}
	/// Reads a validated boolean switch.
	pub fn as_bool(&self) -> Option<bool> {
		if let Self::Boolean(value) = self {
			Some(*value)
		} else {
			None
		}
	}
}
/// Type-specific option constraints shared by parsing and discovery.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum CommandOptionKind {
	Boolean,
	String {
		multiple: bool,
	},
	Number {
		integer: bool,
		min: Option<f64>,
		max: Option<f64>,
	},
}
/// Detached long-option metadata; builder registration validates all defaults and bounds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommandOption {
	pub name: String,
	pub description: String,
	pub required: bool,
	#[serde(flatten)]
	pub kind: CommandOptionKind,
	pub default: Option<CommandOptionValue>,
}
impl CommandOption {
	/// Declares an optional boolean switch without an implicit false value.
	pub fn boolean(name: impl Into<String>, description: impl Into<String>) -> Self {
		Self {
			name: name.into(),
			description: description.into(),
			required: false,
			kind: CommandOptionKind::Boolean,
			default: None,
		}
	}
	/// Declares one scalar string value.
	pub fn string(name: impl Into<String>, description: impl Into<String>) -> Self {
		Self {
			kind: CommandOptionKind::String { multiple: false },
			..Self::boolean(name, description)
		}
	}
	/// Declares repeatable strings whose explicit occurrences replace any default array.
	pub fn strings(name: impl Into<String>, description: impl Into<String>) -> Self {
		Self {
			kind: CommandOptionKind::String { multiple: true },
			..Self::boolean(name, description)
		}
	}
	/// Declares a finite numeric value with optional integer and range constraints.
	pub fn number(
		name: impl Into<String>,
		description: impl Into<String>,
		integer: bool,
		min: Option<f64>,
		max: Option<f64>,
	) -> Self {
		Self {
			kind: CommandOptionKind::Number { integer, min, max },
			..Self::boolean(name, description)
		}
	}
	/// Requires a value unless a valid default supplies it.
	pub fn required(mut self) -> Self {
		self.required = true;
		self
	}
	/// Supplies a typed default that is checked when the command registers this option.
	pub fn default(mut self, value: CommandOptionValue) -> Self {
		self.default = Some(value);
		self
	}
	/// Rejects reserved names, incompatible defaults and nonfinite/inverted numeric bounds.
	pub(crate) fn validate(&self) -> Result<(), CommandError> {
		let mut bytes = self.name.bytes();
		if self.name == "help"
			|| !bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
			|| !bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
		{
			return Err(CommandError::Definition(
				"invalid or reserved option name".into(),
			));
		}
		if let CommandOptionKind::Number { min, max, .. } = &self.kind {
			if min.is_some_and(|value| !value.is_finite())
				|| max.is_some_and(|value| !value.is_finite())
				|| min.zip(*max).is_some_and(|(min, max)| min > max)
			{
				return Err(CommandError::Definition(
					"invalid numeric option bounds".into(),
				));
			}
		}
		if let Some(default) = &self.default {
			let valid = match (&self.kind, default) {
				(CommandOptionKind::Boolean, CommandOptionValue::Boolean(_)) => true,
				(
					CommandOptionKind::String { multiple: false },
					CommandOptionValue::String(value),
				) => !value.trim().is_empty(),
				(
					CommandOptionKind::String { multiple: true },
					CommandOptionValue::Strings(values),
				) => values.iter().all(|value| !value.trim().is_empty()),
				(CommandOptionKind::Number { .. }, CommandOptionValue::Number(value)) => {
					self.parse(Some(&value.to_string())).is_ok()
				}
				_ => false,
			};
			if !valid {
				return Err(CommandError::Definition(
					"option default does not satisfy its type and bounds".into(),
				));
			}
		}
		Ok(())
	}
	/// Converts exactly one argv option occurrence into its declared scalar value.
	fn parse(&self, raw: Option<&str>) -> Result<CommandOptionValue, CommandError> {
		match self.kind {
			CommandOptionKind::Boolean => match raw {
				None | Some("true" | "1") => Ok(CommandOptionValue::Boolean(true)),
				Some("false" | "0") => Ok(CommandOptionValue::Boolean(false)),
				_ => Err(CommandError::Arguments(format!(
					"--{} requires true or false",
					self.name
				))),
			},
			CommandOptionKind::String { .. } => raw
				.filter(|value| !value.trim().is_empty())
				.map(|value| CommandOptionValue::String(value.into()))
				.ok_or_else(|| {
					CommandError::Arguments(format!("--{} requires a nonempty value", self.name))
				}),
			CommandOptionKind::Number { integer, min, max } => {
				let value = raw
					.filter(|value| !value.trim().is_empty())
					.and_then(|value| value.trim().parse::<f64>().ok())
					.filter(|value| {
						value.is_finite()
							&& (!integer || value.fract() == 0.0)
							&& min.is_none_or(|min| *value >= min)
							&& max.is_none_or(|max| *value <= max)
					})
					.ok_or_else(|| {
						CommandError::Arguments(format!(
							"--{} requires a number within its declared bounds",
							self.name
						))
					})?;
				Ok(CommandOptionValue::Number(value))
			}
		}
	}
}
/// Completely validated invocation input, independent from a running application.
#[derive(Clone, Debug, PartialEq)]
pub struct ParsedCommand {
	pub arguments: BTreeMap<String, String>,
	pub options: BTreeMap<String, CommandOptionValue>,
}

/// Parses declared long options and preserves literal positional tokens after the end marker.
pub fn parse_command_arguments(
	info: &CommandInfo,
	values: &[String],
) -> Result<ParsedCommand, CommandError> {
	let definitions: BTreeMap<_, _> = info
		.options
		.iter()
		.map(|option| (option.name.as_str(), option))
		.collect();
	let mut options = BTreeMap::new();
	let mut supplied = HashSet::new();
	let mut positional = vec![];
	let mut literal = false;
	let mut index = 0;
	while index < values.len() {
		let value = &values[index];
		index += 1;
		if literal || !value.starts_with('-') || value == "-" {
			positional.push(value.clone());
			continue;
		}
		if value == "--" {
			literal = true;
			continue;
		}
		let Some(option) = value.strip_prefix("--") else {
			return Err(CommandError::Arguments("unknown short option".into()));
		};
		let (name, mut raw) = option
			.split_once('=')
			.map_or((option, None), |(name, value)| (name, Some(value)));
		let definition = definitions
			.get(name)
			.ok_or_else(|| CommandError::Arguments(format!("unknown option --{name}")))?;
		let repeated = matches!(
			definition.kind,
			CommandOptionKind::String { multiple: true }
		);
		if supplied.contains(name) && !repeated {
			return Err(CommandError::Arguments(format!(
				"--{name} may only be supplied once"
			)));
		}
		if raw.is_none() && !matches!(definition.kind, CommandOptionKind::Boolean) {
			let next = values
				.get(index)
				.filter(|value| !value.starts_with("--"))
				.ok_or_else(|| CommandError::Arguments(format!("--{name} requires a value")))?;
			raw = Some(next);
			index += 1;
		}
		let parsed = definition.parse(raw)?;
		if repeated {
			let CommandOptionValue::String(value) = parsed else {
				unreachable!("repeatable string parser")
			};
			let entry = options
				.entry(name.to_owned())
				.or_insert_with(|| CommandOptionValue::Strings(vec![]));
			let CommandOptionValue::Strings(values) = entry else {
				unreachable!("repeatable option state")
			};
			values.push(value);
		} else {
			options.insert(name.to_owned(), parsed);
		}
		supplied.insert(name.to_owned());
	}
	for definition in &info.options {
		if supplied.contains(&definition.name) {
			continue;
		}
		if let Some(default) = &definition.default {
			options.insert(definition.name.clone(), default.clone());
		} else if definition.required {
			return Err(CommandError::Arguments(format!(
				"--{} is required",
				definition.name
			)));
		}
	}
	let minimum = info
		.arguments
		.iter()
		.filter(|argument| argument.required)
		.count();
	if positional.len() < minimum || positional.len() > info.arguments.len() {
		return Err(CommandError::Arguments(format!(
			"{} expects {minimum}..={} positional values",
			info.name,
			info.arguments.len()
		)));
	}
	Ok(ParsedCommand {
		arguments: info
			.arguments
			.iter()
			.zip(positional)
			.map(|(argument, value)| (argument.name.clone(), value))
			.collect(),
		options,
	})
}
