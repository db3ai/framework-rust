use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::Regex;
use serde_json::Value;

use super::run::{run_if, run_switch};
use super::values::{
	check_references, check_schema, has_template, javascript_text, matches_kind, secret_name,
};
use super::{
	CompiledGraph, CompiledGraphStep, GraphBlock, GraphBlockKind, GraphBlockMetadata, GraphDefinition,
	GraphDefinitionError, GraphEdge, GraphStep, GraphTrigger,
};
use crate::flows::{ValueDefinition, ValueKind, Values};

static NAME: LazyLock<Regex> =
	LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9-]{0,63}$").expect("flow name pattern"));
static SCHEDULE: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"^([01][0-9]|2[0-3]):[0-5][0-9]$").expect("schedule time pattern")
});

/// The edge name for a step's exhausted failure.
pub(super) const ERROR_EXIT: &str = "error";
const OTHER_EXIT: &str = "other";

/// Checks version 2 source files before the host can use their dependencies.
pub struct GraphCompiler {
	blocks: BTreeMap<String, GraphBlock>,
}

impl GraphCompiler {
	/// Registers the built-in flow and control contracts plus the app's blocks.
	/// Duplicate registrations cannot override a metadata or execution boundary.
	pub fn new(blocks: impl IntoIterator<Item = GraphBlock>) -> Result<Self, GraphDefinitionError> {
		let mut compiler = Self {
			blocks: BTreeMap::new(),
		};
		for block in system_blocks().into_iter().chain(blocks) {
			if block.r#type.trim().is_empty() || compiler.blocks.contains_key(&block.r#type) {
				let mut failure = GraphDefinitionError::default();
				failure.add(
					"blocks",
					format!("invalid or duplicate block type {:?}", block.r#type),
				);
				return Err(failure);
			}
			compiler.blocks.insert(block.r#type.clone(), block);
		}
		Ok(compiler)
	}

	/// Projects the live registry into stable block contracts for the editor.
	pub fn block_metadata(&self) -> Vec<GraphBlockMetadata<'_>> {
		self.blocks.values().map(GraphBlockMetadata::from).collect()
	}

	/// Validates definitions, settings, edges, exits, reachability and references.
	/// Successful graphs carry the authoritative order and per-step contracts.
	pub fn compile(
		&self,
		definition: GraphDefinition,
	) -> Result<CompiledGraph, GraphDefinitionError> {
		let mut failure = GraphDefinitionError::default();
		if definition.schema_version != 2 {
			failure.add("schemaVersion", "expected schemaVersion 2");
		}
		if definition.id.len() != 26
			|| !matches!(definition.id.as_bytes().first(), Some(b'0'..=b'7'))
			|| definition.id.parse::<ulid::Ulid>().is_err()
		{
			failure.add("id", "flow id must be a ULID");
		}
		if !NAME.is_match(&definition.name) {
			failure.add("name", "invalid flow name");
		}
		if definition.steps.is_empty() {
			failure.add("steps", "a flow needs at least one step");
		}
		for (name, field) in &definition.inputs {
			check_schema(
				name,
				"inputs",
				field.r#type,
				field.default.as_ref(),
				&mut failure,
			);
		}
		for (name, field) in &definition.outputs {
			check_schema(
				name,
				"outputs",
				field.r#type,
				field.default.as_ref(),
				&mut failure,
			);
		}
		let mut steps = IndexMap::new();
		for (name, step) in &definition.steps {
			if let Some(compiled) = self.check_step(name, step, &mut failure) {
				steps.insert(name.clone(), compiled);
			}
		}
		self.check_triggers(&definition.triggers, &mut failure);
		check_edges(&definition, &mut steps, &mut failure);
		let ordered = run_order(&steps);
		if ordered.len() != steps.len() && steps.len() == definition.steps.len() {
			failure.add("edges", "a step depends on itself through a loop");
		}
		for step in ordered.values() {
			if step.incoming.is_empty() {
				failure.add(format!("steps.{}", step.name), "nothing leads to this step");
			}
			check_references(
				&format!("steps.{}.config", step.name),
				&step.step.config,
				&definition.inputs,
				&steps,
				&step.ancestors,
				&mut failure,
			);
		}
		let readable = ordered.keys().cloned().collect();
		for (name, field) in &definition.outputs {
			let value =
				Values::from([("value".into(), field.value.clone().unwrap_or(Value::Null))]);
			check_references(
				&format!("outputs.{name}.value"),
				&value,
				&definition.inputs,
				&steps,
				&readable,
				&mut failure,
			);
		}
		if !failure.issues.is_empty() {
			return Err(failure);
		}
		Ok(CompiledGraph {
			definition,
			steps: ordered,
		})
	}

	/// Validates configured settings and resolves metadata without invoking a block.
	fn check_step(
		&self,
		name: &str,
		step: &GraphStep,
		failure: &mut GraphDefinitionError,
	) -> Option<CompiledGraphStep> {
		let path = format!("steps.{name}");
		if !NAME.is_match(name)
			|| matches!(
				name,
				"input" | "env" | "output" | "outputs" | "trigger" | "request"
			) {
			failure.add(&path, "invalid or reserved step name");
		}
		let Some(block) = self
			.blocks
			.get(&step.r#type)
			.filter(|block| block.kind != GraphBlockKind::Trigger)
		else {
			failure.add(
				format!("{path}.type"),
				"step requires a registered non-trigger block",
			);
			return None;
		};
		if block.kind == GraphBlockKind::Flow
			&& !step.flow.as_deref().is_some_and(|name| NAME.is_match(name))
		{
			failure.add(format!("{path}.flow"), "name the child flow");
		}
		let fields: BTreeMap<_, _> = block.config.iter().chain(&block.inputs).collect();
		for (name, value) in &step.config {
			let at = format!("{path}.config.{name}");
			match fields.get(name) {
				None if block.kind != GraphBlockKind::Flow => {
					failure.add(at, "setting is not declared by this block")
				}
				Some(field)
					if !value.is_null()
						&& !has_template(value)
						&& !matches_kind(value, field.r#type) =>
				{
					failure.add(at, format!("expected {:?}", field.r#type));
				}
				_ => {}
			}
		}
		for (name, field) in fields {
			if field.required && field.default.is_none() && !step.config.contains_key(name) {
				failure.add(
					format!("{path}.config.{name}"),
					"required setting is missing",
				);
			}
		}
		let mut exits = block.exits.clone();
		if let Some(resolve) = &block.exits_for {
			match resolve(&step.config) {
				Ok(names) => exits = names,
				Err(error) => failure.add(format!("{path}.config"), error),
			}
		}
		let mut outputs = block.outputs.clone();
		if let Some(resolve) = &block.outputs_for {
			match resolve(&step.config) {
				Ok(fields) => outputs = fields,
				Err(error) => failure.add(format!("{path}.config"), error),
			}
		}
		if exits.iter().any(|exit| exit == ERROR_EXIT) {
			failure.add(path, "error is reserved for step failure");
		}
		Some(CompiledGraphStep {
			name: name.to_owned(),
			step: step.clone(),
			block: block.clone(),
			sequence: 0,
			outputs,
			exits,
			incoming: Vec::new(),
			outgoing: Vec::new(),
			ancestors: BTreeSet::new(),
		})
	}

	/// Validates metadata for public, scheduled and application-owned triggers.
	fn check_triggers(
		&self,
		triggers: &BTreeMap<String, GraphTrigger>,
		failure: &mut GraphDefinitionError,
	) {
		for (name, trigger) in triggers {
			let path = format!("triggers.{name}");
			if !NAME.is_match(name) {
				failure.add(&path, "invalid trigger name");
			}
			let config = &trigger.config;
			let at = format!("{path}.config");
			match trigger.r#type.as_str() {
				"trigger.webhook" => {
					if config
						.get("token")
						.and_then(|value| secret_name(value, false))
						.is_none()
					{
						failure.add(at, "a webhook needs a token secret reference");
					}
				}
				"trigger.form" => {
					if config.contains_key("turnstileSiteKey")
						&& config
							.get("turnstileSecret")
							.and_then(|value| secret_name(value, false))
							.is_none()
					{
						failure.add(at, "Turnstile needs a secret reference");
					}
				}
				"trigger.schedule" => {
					let every = config
						.get("every")
						.filter(|value| !value.is_null());
					if every.is_some_and(|value| {
						!matches!(javascript_text(value).as_str(), "minute" | "hour" | "day")
					}) {
						failure.add(&at, "every is minute, hour or day");
					}
					if config.get("at").is_some_and(|value| {
						every.is_some_and(|interval| interval.as_str() != Some("day"))
							|| !value.as_str().is_some_and(|time| SCHEDULE.is_match(time))
					}) {
						failure.add(&at, "at is a time of day for a daily schedule");
					}
					if config.get("input").is_some_and(|value| !value.is_object()) {
						failure.add(&at, "input is an object of flow input values");
					}
				}
				kind => {
					if !self
						.blocks
						.get(kind)
						.is_some_and(|block| block.kind == GraphBlockKind::Trigger)
					{
						failure.add(
							format!("{path}.type"),
							"type is not registered as a trigger",
						);
					}
				}
			}
		}
	}
}

/// Groups each checked connection by source and target while preserving order.
fn check_edges(
	definition: &GraphDefinition,
	steps: &mut IndexMap<String, CompiledGraphStep>,
	failure: &mut GraphDefinitionError,
) {
	let mut seen = BTreeSet::new();
	let mut has_start = false;
	for (index, pair) in definition.edges.iter().enumerate() {
		let path = format!("edges[{index}]");
		let [source, to] = pair.as_slice() else {
			failure.add(path, "edge must be a [from, to] pair");
			continue;
		};
		if !seen.insert((source, to)) {
			failure.add(&path, "edge is listed twice");
		}
		let (from, exit) = source
			.split_once('.')
			.map_or((source.as_str(), None), |(name, exit)| (name, Some(exit)));
		if !steps.contains_key(to) || (from != "input" && !steps.contains_key(from)) {
			if !definition.steps.contains_key(to)
				|| (from != "input" && !definition.steps.contains_key(from))
			{
				failure.add(path, "edge refers to a missing step");
			}
			continue;
		}
		if from == to {
			failure.add(path, "a step cannot lead to itself");
			continue;
		}
		let edge = GraphEdge {
			from: from.to_owned(),
			exit: exit.map(str::to_owned),
			to: to.clone(),
		};
		if let Some(parent) = steps.get_mut(from).filter(|_| from != "input") {
			let valid = match exit {
				None => parent.exits.is_empty(),
				Some(exit) => {
					exit == ERROR_EXIT || parent.exits.iter().any(|declared| declared == exit)
				}
			};
			if !valid {
				failure.add(path, "pick one of the source step's declared exits");
			}
			parent.outgoing.push(edge.clone());
		} else {
			has_start = true;
			if exit.is_some() {
				failure.add(path, "input has no exits");
			}
		}
		steps
			.get_mut(to)
			.expect("compiled edge target")
			.incoming
			.push(edge);
	}
	if !steps.is_empty() && !has_start {
		failure.add("edges", "connect input to the first step");
	}
}

/// Visits ready layers in source order and resolves each step's upstream set.
/// Cycles produce an incomplete order for the compiler to reject.
fn run_order(steps: &IndexMap<String, CompiledGraphStep>) -> IndexMap<String, CompiledGraphStep> {
	let mut order: IndexMap<String, CompiledGraphStep> = IndexMap::new();
	loop {
		let ready: Vec<_> = steps
			.values()
			.filter(|step| {
				!order.contains_key(&step.name)
					&& step
						.incoming
						.iter()
						.all(|edge| edge.from == "input" || order.contains_key(&edge.from))
			})
			.collect();
		if ready.is_empty() {
			return order;
		}
		for mut step in ready.into_iter().cloned() {
			for edge in &step.incoming {
				if let Some(parent) = order.get(&edge.from).filter(|_| edge.from != "input") {
					step.ancestors.insert(edge.from.clone());
					step.ancestors.extend(parent.ancestors.iter().cloned());
				}
			}
			step.sequence = order.len();
			order.insert(step.name.clone(), step);
		}
	}
}

/// Declares the native metadata for the browser-safe standard block types.
fn system_blocks() -> [GraphBlock; 4] {
	let value = ValueDefinition {
		required: false,
		..ValueDefinition::required(ValueKind::Json)
	};
	let outputs = BTreeMap::from([("value".into(), value.clone())]);
	[
		GraphBlock {
			r#type: "control.switch".into(),
			name: "Switch".into(),
			inputs: outputs.clone(),
			config: BTreeMap::from([("cases".into(), ValueDefinition::required(ValueKind::Array))]),
			outputs: outputs.clone(),
			..GraphBlock::default()
		}
		.with_exits_for(switch_exits)
		.with_runner(run_switch),
		GraphBlock {
			r#type: "control.if".into(),
			name: "If".into(),
			inputs: BTreeMap::from([("value".into(), value.clone()), ("compare".into(), value)]),
			config: BTreeMap::from([(
				"test".into(),
				ValueDefinition {
					required: false,
					default: Some(Value::String("is-true".into())),
					..ValueDefinition::required(ValueKind::String)
				},
			)]),
			outputs,
			exits: vec!["yes".into(), "no".into()],
			..GraphBlock::default()
		}
		.with_runner(run_if),
		GraphBlock {
			r#type: "flow.run".into(),
			name: "Run flow".into(),
			kind: GraphBlockKind::Flow,
			..GraphBlock::default()
		},
		GraphBlock {
			r#type: "flow.start".into(),
			name: "Start flow".into(),
			kind: GraphBlockKind::Flow,
			outputs: BTreeMap::from([(
				"runId".into(),
				ValueDefinition::required(ValueKind::String),
			)]),
			..GraphBlock::default()
		},
	]
}

/// Matches source labels for the switch's named exit edges.
fn switch_exits(config: &Values) -> Result<Vec<String>, String> {
	let mut exits: Vec<String> = config
		.get("cases")
		.and_then(Value::as_array)
		.filter(|values| !values.is_empty())
		.ok_or_else(|| "a switch needs at least one case".to_owned())?
		.iter()
		.map(javascript_text)
		.collect();
	if exits.iter().any(|exit| exit == OTHER_EXIT) {
		return Err("other is reserved for unmatched cases".into());
	}
	exits.push(OTHER_EXIT.into());
	Ok(exits)
}
