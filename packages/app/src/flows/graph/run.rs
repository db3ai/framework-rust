use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{json, Value};

use super::compiler::ERROR_EXIT;
use super::values::{javascript_text, ReferenceScope};
use super::{CompiledGraph, CompiledGraphStep, GraphEdge, GraphStepContext};
use crate::flows::{validate_values, ValueDefinition, ValueDefinitions, Values};

const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;

/// A registered callback result with validated downstream output and exit.
#[derive(Debug)]
pub struct GraphBlockResult {
	pub exit: Option<String>,
	pub output: Values,
}

/// Failures from the source runtime or an app-owned callback.
#[derive(Debug)]
pub enum GraphRunError {
	Invalid(String),
	Unsupported(String),
	MissingSecret(String),
	/// An explicitly public error approved by the app for an error branch.
	Step(String),
	/// A provider or infrastructure failure whose details stay private.
	Failed,
}

impl std::fmt::Display for GraphRunError {
	/// Writes an error without including resolved settings or provider data.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid(path) => write!(formatter, "invalid flow value at {path}"),
			Self::Unsupported(step) => {
				write!(formatter, "step {step:?} requires an execution adapter")
			}
			Self::MissingSecret(name) => write!(formatter, "flow secret {name:?} is not set"),
			Self::Step(message) => formatter.write_str(message),
			Self::Failed => formatter.write_str("Step failed."),
		}
	}
}

impl std::error::Error for GraphRunError {}

/// Step lifecycle states used by the branch planner.
#[derive(Clone, Copy, Debug, Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StepStatus {
	Pending,
	Queued,
	Running,
	Waiting,
	Completed,
	Skipped,
	Failed,
}

/// Terminal output. Failed steps carry an error value when they took that exit.
#[derive(Clone, Debug, Serialize)]
pub struct GraphStepResult {
	pub status: StepStatus,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub exit: Option<String>,
	pub output: Option<Values>,
}

/// The result of an inline run whose public output passed validation.
#[derive(Debug, Serialize)]
pub struct GraphRunResult {
	pub output: Values,
	pub steps: BTreeMap<String, GraphStepResult>,
}

impl CompiledGraph {
	/// Executes the checked graph in dependency order for previews and local
	/// work. Settings are scoped by the caller. Drop the future to cancel the
	/// current await. A durable worker must own retries and external effects.
	pub async fn run_inline(
		&self,
		input: Values,
		environment: &BTreeMap<String, String>,
	) -> Result<GraphRunResult, GraphRunError> {
		let input = normalize(input, &self.definition.inputs, "input")?;
		for step in self.steps.values() {
			if step.block.runner.is_none() {
				return Err(GraphRunError::Unsupported(step.name.clone()));
			}
		}
		let mut steps = BTreeMap::new();
		for step in self.steps.values() {
			let scope = ReferenceScope {
				input: &input,
				steps: &steps,
				environment,
			};
			let result = if step.incoming.iter().any(|edge| edge_taken(edge, &steps)) {
				match step
					.execute(&scope, GraphStepContext::preview(&step.name))
					.await
				{
					Ok(result) => result,
					Err(error) if step.has_error_edge() => routed_failure(error),
					Err(error) => return Err(error),
				}
			} else {
				GraphStepResult {
					status: StepStatus::Skipped,
					exit: None,
					output: None,
				}
			};
			steps.insert(step.name.clone(), result);
		}
		let scope = ReferenceScope {
			input: &input,
			steps: &steps,
			environment,
		};
		Ok(GraphRunResult {
			output: self.resolve_output(&scope)?,
			steps,
		})
	}

	/// Evaluates the same public output for previews and durable runs.
	pub(super) fn resolve_output(
		&self,
		scope: &ReferenceScope<'_>,
	) -> Result<Values, GraphRunError> {
		let mut fields = ValueDefinitions::new();
		let mut values = Values::new();
		for (name, output) in &self.definition.outputs {
			values.insert(
				name.clone(),
				scope.resolve(output.value.as_ref().unwrap_or(&Value::Null), true)?,
			);
			fields.insert(
				name.clone(),
				ValueDefinition {
					r#type: output.r#type,
					required: output.required,
					default: output.default.clone(),
					description: None,
					editor: None,
				},
			);
		}
		normalize(values, &fields, "outputs")
	}
}

impl CompiledGraphStep {
	/// Identifies recovery paths that can receive the final failed outcome.
	pub(super) fn has_error_edge(&self) -> bool {
		self.outgoing
			.iter()
			.any(|edge| edge.exit.as_deref() == Some(ERROR_EXIT))
	}

	/// Resolves and validates inputs independently of the callback result.
	pub(super) async fn execute(
		&self,
		scope: &ReferenceScope<'_>,
		context: GraphStepContext,
	) -> Result<GraphStepResult, GraphRunError> {
		let input = resolve_fields(
			scope,
			&self.step.config,
			&self.block.inputs,
			&format!("steps.{}.input", self.name),
		)?;
		let config = resolve_fields(
			scope,
			&self.step.config,
			&self.block.config,
			&format!("steps.{}.config", self.name),
		)?;
		let runner = self
			.block
			.runner
			.as_ref()
			.ok_or_else(|| GraphRunError::Unsupported(self.name.clone()))?;
		let result = runner(input, config, context).await?;
		let valid = match result.exit.as_ref() {
			Some(exit) => self.exits.contains(exit),
			None => self.exits.is_empty(),
		};
		if !valid {
			return Err(GraphRunError::Invalid(format!("steps.{}.exit", self.name)));
		}
		let output = normalize(
			result.output,
			&self.outputs,
			&format!("steps.{}.output", self.name),
		)?;
		Ok(GraphStepResult {
			status: StepStatus::Completed,
			exit: result.exit,
			output: Some(output),
		})
	}
}

/// A join can run after every incoming edge is decided and at least one was taken.
pub(super) fn edge_taken(edge: &GraphEdge, steps: &BTreeMap<String, GraphStepResult>) -> bool {
	edge.from == "input"
		|| steps.get(&edge.from).is_some_and(|result| {
			(result.status == StepStatus::Completed && result.exit == edge.exit)
				|| (result.status == StepStatus::Failed
					&& result.exit.as_deref() == Some(ERROR_EXIT)
					&& edge.exit.as_deref() == Some(ERROR_EXIT))
		})
}

/// Reports a dependency that can still take an edge.
pub(super) fn edge_open(edge: &GraphEdge, steps: &BTreeMap<String, GraphStepResult>) -> bool {
	edge.from != "input"
		&& steps.get(&edge.from).is_none_or(|result| {
			matches!(
				result.status,
				StepStatus::Pending
					| StepStatus::Queued
					| StepStatus::Running
					| StepStatus::Waiting
			)
		})
}

/// Exposes only an explicitly approved, bounded message on a failure exit.
pub(super) fn routed_failure(error: GraphRunError) -> GraphStepResult {
	let message = public_step_failure(&error);
	GraphStepResult {
		status: StepStatus::Failed,
		exit: Some(ERROR_EXIT.into()),
		output: Some(Values::from([(
			"error".into(),
			json!({"name":"Error","message":message}),
		)])),
	}
}

/// Shares the app-approved error message between execution and inspection.
pub(super) fn public_step_failure(error: &GraphRunError) -> &str {
	match error {
		GraphRunError::Step(message) if message.len() <= 1024 => message,
		_ => "Step failed.",
	}
}

/// Resolves declared fields while leaving the caller's source untouched.
fn resolve_fields(
	scope: &ReferenceScope<'_>,
	settings: &Values,
	fields: &ValueDefinitions,
	path: &str,
) -> Result<Values, GraphRunError> {
	let values = fields
		.keys()
		.map(|name| {
			Ok((
				name.clone(),
				scope.resolve(settings.get(name).unwrap_or(&Value::Null), false)?,
			))
		})
		.collect::<Result<Values, GraphRunError>>()?;
	normalize(values, fields, path)
}

/// Applies the v2 nullish default and the existing JSON validator.
pub(super) fn normalize(
	mut values: Values,
	fields: &ValueDefinitions,
	path: &str,
) -> Result<Values, GraphRunError> {
	if let Some(name) = values.keys().find(|name| !fields.contains_key(*name)) {
		return Err(GraphRunError::Invalid(format!("{path}.{name}")));
	}
	values.retain(|_, value| !value.is_null());
	let normalized = validate_values(&values, fields, path).map_err(|error| match error {
		crate::flows::FlowError::Validation(path) => GraphRunError::Invalid(path),
		_ => GraphRunError::Invalid(path.into()),
	})?;
	if serde_json::to_vec(&normalized).map_or(true, |data| data.len() > MAX_PAYLOAD_BYTES) {
		return Err(GraphRunError::Invalid(format!("{path} payload limit")));
	}
	Ok(normalized)
}

/// Sends validated input down the selected switch case.
pub(super) async fn run_switch(
	mut input: Values,
	config: Values,
) -> Result<GraphBlockResult, GraphRunError> {
	let value = input.remove("value").unwrap_or(Value::Null);
	let selected = if value.is_null() {
		None
	} else {
		let text = javascript_text(&value);
		let cases = config["cases"]
			.as_array()
			.ok_or_else(|| GraphRunError::Invalid("cases".into()))?;
		cases
			.iter()
			.any(|label| javascript_text(label) == text)
			.then_some(text)
	};
	Ok(GraphBlockResult {
		exit: Some(selected.unwrap_or_else(|| "other".into())),
		output: Values::from([("value".into(), value)]),
	})
}

/// Evaluates one of the built-in conditional predicates on validated values.
pub(super) async fn run_if(
	mut input: Values,
	config: Values,
) -> Result<GraphBlockResult, GraphRunError> {
	let value = input.remove("value").unwrap_or(Value::Null);
	let compare = input.remove("compare").unwrap_or(Value::Null);
	let matched = match config
		.get("test")
		.and_then(Value::as_str)
		.unwrap_or("is-true")
	{
		"equals" => value == compare,
		"not-equals" => value != compare,
		"contains" => match value.as_array() {
			Some(items) => items.contains(&compare),
			None => non_null_text(&value).contains(&non_null_text(&compare)),
		},
		"greater-than" => number(&value) > number(&compare),
		"less-than" => number(&value) < number(&compare),
		"is-empty" => {
			value.is_null()
				|| value.as_str() == Some("")
				|| value.as_array().is_some_and(Vec::is_empty)
				|| value.as_object().is_some_and(serde_json::Map::is_empty)
		}
		"is-true" => {
			value.as_bool() == Some(true)
				|| value.as_str() == Some("true")
				|| value.as_f64() == Some(1.0)
		}
		_ => return Err(GraphRunError::Step("Unknown control.if test.".into())),
	};
	Ok(GraphBlockResult {
		exit: Some(if matched { "yes" } else { "no" }.into()),
		output: Values::from([("value".into(), value)]),
	})
}

/// Treats null as empty text in the contains predicate.
fn non_null_text(value: &Value) -> String {
	if value.is_null() {
		String::new()
	} else {
		javascript_text(value)
	}
}

/// Interprets JSON input or a hosted form field as a number.
pub(super) fn number(value: &Value) -> f64 {
	match value {
		Value::Null | Value::Bool(false) => 0.0,
		Value::Bool(true) => 1.0,
		Value::Number(number) => number.as_f64().unwrap_or(f64::NAN),
		_ => {
			let text = javascript_text(value);
			let text = text.trim();
			for (prefix, upper, radix) in [("0x", "0X", 16), ("0o", "0O", 8), ("0b", "0B", 2)] {
				if let Some(digits) = text
					.strip_prefix(prefix)
					.or_else(|| text.strip_prefix(upper))
				{
					if digits.is_empty() {
						return f64::NAN;
					}
					return digits
						.chars()
						.try_fold(0.0, |number, character| {
							character
								.to_digit(radix)
								.map(|digit| number * f64::from(radix) + f64::from(digit))
						})
						.unwrap_or(f64::NAN);
				}
			}
			if text.is_empty() {
				0.0
			} else {
				text.parse().unwrap_or(f64::NAN)
			}
		}
	}
}
