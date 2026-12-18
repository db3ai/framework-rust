//! Sequential graph compilation and strict JSON-safe value validation.

use super::*;
use crate::db::Database;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

/// Execution strategy declared by a registered block type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlockKind {
	Function,
	Trigger,
	Subflow,
}
/// Services and immutable identity exposed to one executing function block.
#[derive(Clone)]
pub struct BlockContext {
	pub flow_id: String,
	pub run_id: String,
	pub step_run_id: String,
	pub block: BlockInstance,
	pub config: Values,
	pub(crate) database: Database,
}
impl BlockContext {
	/// Persists a log entry immediately, including before a later block failure.
	pub async fn log(&self, level: &str, message: &str, data: Value) -> Result<(), FlowError> {
		if !matches!(level, "debug" | "info" | "warning" | "error") || message.len() > 4096 {
			return Err(FlowError::Validation("log".into()));
		}
		let data =
			serde_json::to_string(&data).map_err(|_| FlowError::Validation("log.data".into()))?;
		if data.len() > 65536 {
			return Err(FlowError::Validation("log.data".into()));
		}
		sqlx::query(
			"INSERT INTO db3_flow_events(run_id,step_id,kind,message,data) VALUES(?,?,?, ?,?)",
		)
		.bind(&self.run_id)
		.bind(&self.step_run_id)
		.bind(level)
		.bind(message)
		.bind(data)
		.execute(self.database.executor())
		.await?;
		Ok(())
	}
}
/// Immutable function contract with an explicitly registered executable callback.
#[derive(Clone)]
pub struct BlockDefinition {
	pub r#type: String,
	pub name: String,
	pub kind: BlockKind,
	pub inputs: ValueDefinitions,
	pub outputs: ValueDefinitions,
	pub config: ValueDefinitions,
	pub(crate) run: Arc<dyn Fn(Values, BlockContext) -> BlockFuture + Send + Sync>,
}
impl BlockDefinition {
	/// Defines an application block without serializing its executable callback.
	pub fn new<F, Fut>(
		kind: impl Into<String>,
		inputs: ValueDefinitions,
		outputs: ValueDefinitions,
		run: F,
	) -> Self
	where
		F: Fn(Values, BlockContext) -> Fut + Send + Sync + 'static,
		Fut: std::future::Future<Output = Result<Values, FlowError>> + Send + 'static,
	{
		let kind = kind.into();
		Self {
			r#type: kind.clone(),
			name: kind,
			kind: BlockKind::Function,
			inputs,
			outputs,
			config: BTreeMap::new(),
			run: Arc::new(move |values, context| Box::pin(run(values, context))),
		}
	}
	/// Declares strict configuration defaults independently from runtime inputs.
	pub fn configuration(mut self, config: ValueDefinitions) -> Self {
		self.config = config;
		self
	}
	/// Marks an externally activated source that cannot execute as an ordinary function.
	pub fn trigger(mut self) -> Self {
		self.kind = BlockKind::Trigger;
		self
	}
}
/// Stable executable block registry; duplicate type names cannot replace installed code.
#[derive(Default)]
pub struct BlockRegistry {
	blocks: RwLock<BTreeMap<String, BlockDefinition>>,
}
impl BlockRegistry {
	/// Registers one named executable and its serializable contracts.
	pub fn register(&self, block: BlockDefinition) -> Result<(), FlowError> {
		if block.r#type.trim().is_empty() || block.r#type.starts_with("flow.") {
			return Err(FlowError::Definition(
				"block type is empty or reserved".into(),
			));
		}
		let mut blocks = self.blocks.write().expect("flow block registry lock");
		if blocks.contains_key(&block.r#type) {
			return Err(FlowError::Definition("duplicate block type".into()));
		}
		blocks.insert(block.r#type.clone(), block);
		Ok(())
	}
	/// Returns a cloned immutable definition so callback execution holds no registry lock.
	pub fn block(&self, kind: &str) -> Result<BlockDefinition, FlowError> {
		self.blocks
			.read()
			.expect("flow block registry lock")
			.get(kind)
			.cloned()
			.ok_or_else(|| FlowError::Definition(format!("unknown block type {kind}")))
	}
}
/// Immutable per-occurrence contracts captured with durable graph snapshots.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResolvedContract {
	pub inputs: ValueDefinitions,
	pub outputs: ValueDefinitions,
	pub config: Values,
}
/// Deterministic sequential program with preserved source graph and resolved port contracts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompiledFlow {
	pub definition: FlowDefinition,
	pub order: Vec<String>,
	pub contracts: BTreeMap<String, ResolvedContract>,
	#[serde(default)]
	pub nested: BTreeMap<String, Box<CompiledFlow>>,
}

/// Compiles one connected path, rejecting unsupported graph scheduling semantics explicitly.
pub fn compile(
	definition: FlowDefinition,
	registry: &BlockRegistry,
) -> Result<CompiledFlow, FlowError> {
	compile_nested(definition, registry, BTreeMap::new())
}

/// Compiles subflow occurrences against immutable child snapshots rather than live definitions.
pub(crate) fn compile_nested(
	definition: FlowDefinition,
	registry: &BlockRegistry,
	nested: BTreeMap<String, Box<CompiledFlow>>,
) -> Result<CompiledFlow, FlowError> {
	if definition.schema_version != 1
		|| definition.name.trim().is_empty()
		|| definition.id.parse::<ulid::Ulid>().is_err()
		|| definition.blocks.is_empty()
		|| definition.blocks.len() > 1000
		|| definition.connections.len() > 10000
	{
		return Err(FlowError::Definition(
			"invalid version, identity, or graph size".into(),
		));
	}
	let mut instances = BTreeMap::new();
	let mut contracts = BTreeMap::new();
	let mut triggers = BTreeSet::new();
	for block in &definition.blocks {
		if !block.position.x.is_finite()
			|| !block.position.y.is_finite()
			|| block.id.parse::<ulid::Ulid>().is_err()
			|| instances.insert(block.id.clone(), block).is_some()
		{
			return Err(FlowError::Definition(
				"invalid or duplicate block ULID".into(),
			));
		}
		let (inputs, outputs, configuration) = match block.r#type.as_str() {
			"flow.input" => (
				definition.inputs.clone(),
				definition.inputs.clone(),
				BTreeMap::new(),
			),
			"flow.output" => (
				definition.outputs.clone(),
				definition.outputs.clone(),
				BTreeMap::new(),
			),
			"flow.subflow" => {
				let child = nested
					.get(&block.id)
					.ok_or_else(|| FlowError::Definition("subflow snapshot is missing".into()))?;
				if block.flow_id.as_deref() != Some(child.definition.id.as_str()) {
					return Err(FlowError::Definition(
						"subflow identity differs from its snapshot".into(),
					));
				}
				(
					child.definition.inputs.clone(),
					child.definition.outputs.clone(),
					BTreeMap::new(),
				)
			}
			kind => {
				let registered = registry.block(kind)?;
				if registered.kind == BlockKind::Trigger {
					triggers.insert(block.id.clone());
				}
				(registered.inputs, registered.outputs, registered.config)
			}
		};
		if block.flow_id.is_some() && block.r#type != "flow.subflow" {
			return Err(FlowError::Definition(
				"function blocks cannot declare nested flow IDs".into(),
			));
		}
		let config = validate_values(&block.config, &configuration, "config")?;
		contracts.insert(
			block.id.clone(),
			ResolvedContract {
				inputs,
				outputs,
				config,
			},
		);
	}
	let mut next = BTreeMap::<String, BTreeSet<String>>::new();
	let mut previous = BTreeMap::<String, BTreeSet<String>>::new();
	let mut targets = BTreeSet::new();
	let mut connection_ids = BTreeSet::new();
	for edge in &definition.connections {
		if edge.id.parse::<ulid::Ulid>().is_err() || !connection_ids.insert(&edge.id) {
			return Err(FlowError::Definition(
				"invalid or duplicate connection ULID".into(),
			));
		}
		let source = contracts
			.get(&edge.source_block_id)
			.ok_or_else(|| FlowError::Definition("connection source is missing".into()))?;
		let target = contracts
			.get(&edge.target_block_id)
			.ok_or_else(|| FlowError::Definition("connection target is missing".into()))?;
		let output = source
			.outputs
			.get(&edge.source_port)
			.ok_or_else(|| FlowError::Definition("undeclared output port".into()))?;
		let input = target
			.inputs
			.get(&edge.target_port)
			.ok_or_else(|| FlowError::Definition("undeclared input port".into()))?;
		if output.r#type != input.r#type && input.r#type != ValueKind::Json {
			return Err(FlowError::Definition(
				"incompatible connected value types".into(),
			));
		}
		if !targets.insert((&edge.target_block_id, &edge.target_port)) {
			return Err(FlowError::Definition(
				"multiple writers for one input port".into(),
			));
		}
		if triggers.contains(&edge.source_block_id) {
			if instances[&edge.target_block_id].r#type != "flow.input" {
				return Err(FlowError::Definition(
					"triggers must connect to flow.input".into(),
				));
			}
			continue;
		}
		if triggers.contains(&edge.target_block_id) {
			return Err(FlowError::Definition(
				"triggers cannot have incoming connections".into(),
			));
		}
		next.entry(edge.source_block_id.clone())
			.or_default()
			.insert(edge.target_block_id.clone());
		previous
			.entry(edge.target_block_id.clone())
			.or_default()
			.insert(edge.source_block_id.clone());
	}
	if next.values().any(|targets| targets.len() > 1)
		|| previous.values().any(|sources| sources.len() > 1)
	{
		return Err(FlowError::Definition(
			"branches and merges are not supported".into(),
		));
	}
	let executable = definition
		.blocks
		.iter()
		.filter(|block| !triggers.contains(&block.id))
		.map(|block| block.id.clone())
		.collect::<BTreeSet<_>>();
	let starts = executable
		.iter()
		.filter(|id| !previous.contains_key(*id))
		.cloned()
		.collect::<Vec<_>>();
	if starts.len() != 1 {
		return Err(FlowError::Definition(
			"graph must have one connected entry".into(),
		));
	}
	let mut order = vec![];
	let mut current = Some(starts[0].clone());
	let mut visited = BTreeSet::new();
	while let Some(id) = current {
		if !visited.insert(id.clone()) {
			return Err(FlowError::Definition("graph contains a cycle".into()));
		}
		order.push(id.clone());
		current = next.get(&id).and_then(|targets| targets.first()).cloned();
	}
	if visited != executable {
		return Err(FlowError::Definition(
			"graph has disconnected blocks or a cycle".into(),
		));
	}
	if !triggers.is_empty() && instances[&order[0]].r#type != "flow.input" {
		return Err(FlowError::Definition(
			"triggered graphs require flow.input".into(),
		));
	}
	for id in order.iter().skip(1) {
		for (name, schema) in &contracts[id].inputs {
			if schema.required && !targets.contains(&(id, name)) {
				return Err(FlowError::Definition(format!(
					"required port {name} is disconnected"
				)));
			}
		}
	}
	Ok(CompiledFlow {
		definition,
		order,
		contracts,
		nested,
	})
}

/// Applies detached defaults and rejects undeclared fields or invalid runtime value shapes.
pub fn validate_values(
	input: &Values,
	definitions: &ValueDefinitions,
	path: &str,
) -> Result<Values, FlowError> {
	if input.keys().any(|name| !definitions.contains_key(name)) {
		return Err(FlowError::Validation(path.into()));
	}
	let mut result = BTreeMap::new();
	for (name, definition) in definitions {
		let value = input
			.get(name)
			.cloned()
			.or_else(|| definition.default.clone())
			.unwrap_or(Value::Null);
		let valid = if value.is_null() {
			!definition.required
		} else {
			match definition.r#type {
				ValueKind::String => value.is_string(),
				ValueKind::Number => value.is_number(),
				ValueKind::Boolean => value.is_boolean(),
				ValueKind::Object => value.is_object(),
				ValueKind::Array => value.is_array(),
				ValueKind::Json => true,
			}
		};
		if !valid {
			return Err(FlowError::Validation(format!("{path}.{name}")));
		}
		validate_json(&value, 0, &mut 0)?;
		result.insert(name.clone(), value);
	}
	Ok(result)
}
/// Bounds JSON payload shape before any block or persistence operation.
fn validate_json(value: &Value, depth: usize, nodes: &mut usize) -> Result<(), FlowError> {
	*nodes += 1;
	if depth > 64 || *nodes > 20000 {
		return Err(FlowError::Validation("payload budget".into()));
	}
	match value {
		Value::Array(values) => {
			for value in values {
				validate_json(value, depth + 1, nodes)?
			}
		}
		Value::Object(values) => {
			for value in values.values() {
				validate_json(value, depth + 1, nodes)?
			}
		}
		_ => {}
	}
	if serde_json::to_vec(value)
		.map_err(|_| FlowError::Validation("payload".into()))?
		.len() > 1024 * 1024
	{
		return Err(FlowError::Validation("payload bytes".into()));
	}
	Ok(())
}
