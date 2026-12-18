use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::{Captures, Regex};
use serde_json::Value;

use super::compiler::ERROR_EXIT;
use super::run::{GraphRunError, GraphStepResult};
use super::{CompiledGraphStep, GraphDefinitionError};
use crate::flows::{ValueDefinitions, ValueKind, Values};

static REFERENCE: LazyLock<Regex> =
	LazyLock::new(|| Regex::new(r"\{\{\s*([^{}]+?)\s*\}\}").expect("flow reference pattern"));

/// Lookup scope for one step containing only the caller's supplied settings.
pub(super) struct ReferenceScope<'a> {
	pub input: &'a Values,
	pub steps: &'a BTreeMap<String, GraphStepResult>,
	pub environment: &'a BTreeMap<String, String>,
}

impl ReferenceScope<'_> {
	/// Resolves a whole reference as its original JSON type and interpolates
	/// embedded references as text. Public outputs receive redacted markers.
	pub(super) fn resolve(&self, value: &Value, redact: bool) -> Result<Value, GraphRunError> {
		if let Some(text) = value.as_str() {
			if let Some(capture) = REFERENCE.captures(text) {
				if capture
					.get(0)
					.is_some_and(|whole| whole.start() == 0 && whole.end() == text.len())
				{
					return Ok(self.lookup(&capture[1]));
				}
			}
			return Ok(Value::String(
				REFERENCE
					.replace_all(text, |capture: &Captures<'_>| {
						match self.lookup(&capture[1]) {
							Value::Null => String::new(),
							Value::Object(fields) => Value::Object(fields).to_string(),
							Value::Array(items) => Value::Array(items).to_string(),
							value => javascript_text(&value),
						}
					})
					.into_owned(),
			));
		}
		if let Some(name) = secret_name(value, true) {
			if redact {
				return Ok(Value::String(format!("[secret {name}]")));
			}
			return self
				.environment
				.get(name)
				.filter(|secret| !secret.is_empty())
				.cloned()
				.map(Value::String)
				.ok_or_else(|| GraphRunError::MissingSecret(name.into()));
		}
		match value {
			Value::Object(fields) => fields
				.iter()
				.map(|(name, value)| Ok((name.clone(), self.resolve(value, redact)?)))
				.collect::<Result<_, _>>()
				.map(Value::Object),
			Value::Array(items) => items
				.iter()
				.map(|item| self.resolve(item, redact))
				.collect::<Result<_, _>>()
				.map(Value::Array),
			_ => Ok(value.clone()),
		}
	}

	/// Reads a run input, a step output or the complete environment-key suffix.
	fn lookup(&self, path: &str) -> Value {
		let (root, tail) = path
			.split_once('.')
			.map_or((path, None), |(root, tail)| (root, Some(tail)));
		if root == "env" {
			return tail
				.and_then(|key| self.environment.get(key))
				.cloned()
				.map_or(Value::Null, Value::String);
		}
		let fields = if root == "input" {
			Some(self.input)
		} else {
			self.steps.get(root).and_then(|step| step.output.as_ref())
		};
		let Some(fields) = fields else {
			return Value::Null;
		};
		let Some(tail) = tail else {
			return Value::Object(
				fields
					.iter()
					.map(|(key, value)| (key.clone(), value.clone()))
					.collect(),
			);
		};
		let mut parts = tail.split('.');
		let mut value = fields.get(parts.next().unwrap_or_default());
		for part in parts {
			value = value.and_then(|item| {
				if let Some(items) = item.as_array() {
					part.parse::<usize>()
						.ok()
						.and_then(|index| items.get(index))
				} else {
					item.get(part)
				}
			});
		}
		value.cloned().unwrap_or(Value::Null)
	}
}

/// Matches a detached JSON value against its declared field type.
pub(super) fn matches_kind(value: &Value, kind: ValueKind) -> bool {
	match kind {
		ValueKind::String => value.is_string(),
		ValueKind::Number => value.is_number(),
		ValueKind::Boolean => value.is_boolean(),
		ValueKind::Object => value.is_object(),
		ValueKind::Array => value.is_array(),
		ValueKind::Json => true,
	}
}

/// Validates a field name and the declared default before execution.
pub(super) fn check_schema(
	name: &str,
	path: &str,
	kind: ValueKind,
	default: Option<&Value>,
	failure: &mut GraphDefinitionError,
) {
	if name.trim().is_empty() {
		failure.add(path, "value names cannot be empty");
	}
	if default.is_some_and(|value| !matches_kind(value, kind)) {
		failure.add(
			format!("{path}.{name}.default"),
			"default does not match the declared type",
		);
	}
}

/// Returns the referenced secret name. Step templates require the object to
/// contain exactly one key, so ordinary domain objects remain literal values.
pub(super) fn secret_name(value: &Value, exact: bool) -> Option<&str> {
	let fields = value.as_object()?;
	if exact && fields.len() != 1 {
		return None;
	}
	fields.get("secret")?.as_str()
}

/// Visits references in nested authored values and detects any template.
fn scan_templates(value: &Value, reference: &mut impl FnMut(&str)) -> bool {
	match value {
		Value::String(text) => {
			let mut found = false;
			for capture in REFERENCE.captures_iter(text) {
				found = true;
				reference(&capture[1]);
			}
			found
		}
		Value::Object(_) if secret_name(value, true).is_some() => true,
		Value::Object(values) => values.values().fold(false, |found, item| {
			scan_templates(item, reference) || found
		}),
		Value::Array(values) => values.iter().fold(false, |found, item| {
			scan_templates(item, reference) || found
		}),
		_ => false,
	}
}

/// Determines whether the field must be type-checked after resolving references.
pub(super) fn has_template(value: &Value) -> bool {
	scan_templates(value, &mut |_| {})
}

/// Checks that references only read declared inputs and earlier step outputs.
pub(super) fn check_references(
	path: &str,
	values: &Values,
	inputs: &ValueDefinitions,
	steps: &IndexMap<String, CompiledGraphStep>,
	readable: &BTreeSet<String>,
	failure: &mut GraphDefinitionError,
) {
	for (name, value) in values {
		let at = format!("{path}.{name}");
		scan_templates(value, &mut |reference| {
			let mut parts = reference.split('.');
			let root = parts.next().unwrap_or_default();
			let field = parts.next().unwrap_or_default();
			match root {
				"env" if field.is_empty() => failure.add(&at, "name the environment setting"),
				"env" => {}
				"input" if !field.is_empty() && !inputs.contains_key(field) => {
					failure.add(&at, format!("flow has no input {field}"));
				}
				"input" => {}
				root => match steps.get(root) {
					None => failure.add(&at, format!("no step named {root}")),
					Some(_) if !readable.contains(root) => {
						failure.add(
							&at,
							format!("step does not run before this expression: {root}"),
						);
					}
					Some(step)
						if !field.is_empty()
							&& !step.outputs.contains_key(field)
							&& field != ERROR_EXIT
							&& step.step.r#type != "flow.run" =>
					{
						failure.add(&at, format!("step has no output {field}"));
					}
					_ => {}
				},
			}
		});
	}
}

/// Converts a portable value to the string form used for switch case names.
pub(super) fn javascript_text(value: &Value) -> String {
	match value {
		Value::String(text) => text.clone(),
		Value::Object(_) => "[object Object]".into(),
		Value::Array(items) => items
			.iter()
			.map(|item| {
				if item.is_null() {
					String::new()
				} else {
					javascript_text(item)
				}
			})
			.collect::<Vec<_>>()
			.join(","),
		Value::Number(number) if number.as_f64() == Some(0.0) => "0".into(),
		Value::Number(number) => {
			let text = number.to_string();
			text.strip_suffix(".0").unwrap_or(&text).into()
		}
		_ => value.to_string(),
	}
}
