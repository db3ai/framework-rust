//! Definition compilation and detached runtime value validation.
use super::*;
use std::collections::BTreeMap;

/// Produces a serializable one-field string port schema.
fn text_schema() -> ValueDefinitions {
	BTreeMap::from([("text".into(), ValueDefinition::required(ValueKind::String))])
}
/// Produces a complete sequential two-block source graph.
fn definition() -> FlowDefinition {
	let first = ulid::Ulid::new().to_string();
	let second = ulid::Ulid::new().to_string();
	FlowDefinition {
		schema_version: 1,
		id: ulid::Ulid::new().to_string(),
		name: "Text".into(),
		description: None,
		inputs: text_schema(),
		outputs: text_schema(),
		blocks: vec![
			BlockInstance {
				id: first.clone(),
				r#type: "text.uppercase".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: None,
			},
			BlockInstance {
				id: second.clone(),
				r#type: "text.uppercase".into(),
				name: None,
				config: BTreeMap::new(),
				position: Position::default(),
				flow_id: None,
			},
		],
		connections: vec![Connection {
			id: ulid::Ulid::new().to_string(),
			source_block_id: first,
			source_port: "text".into(),
			target_block_id: second,
			target_port: "text".into(),
		}],
	}
}
/// Produces a real registered function block instead of mocking the compiler registry.
fn registry() -> BlockRegistry {
	let registry = BlockRegistry::default();
	registry
		.register(BlockDefinition::new(
			"text.uppercase",
			text_schema(),
			text_schema(),
			|mut input, _| async move {
				let text = input["text"].as_str().unwrap().to_uppercase();
				input.insert("text".into(), serde_json::Value::String(text));
				Ok(input)
			},
		))
		.unwrap();
	registry
}

/// Compilation rejects unsupported branches, disconnected ports and unknown configuration.
#[test]
fn compiler_validates_sequential_graph_contracts() {
	let registry = registry();
	let source = definition();
	let compiled = compile(source.clone(), &registry).unwrap();
	assert_eq!(compiled.order.len(), 2);
	let mut invalid = source.clone();
	invalid.connections[0].target_port = "unknown".into();
	assert!(compile(invalid, &registry).is_err());
	let mut invalid = source.clone();
	invalid.blocks[0]
		.config
		.insert("unknown".into(), serde_json::Value::Bool(true));
	assert!(compile(invalid, &registry).is_err());
	let mut invalid = source;
	invalid.connections.clear();
	assert!(compile(invalid, &registry).is_err());
}

/// Defaults are detached and unknown fields cannot pass through block input silently.
#[test]
fn values_apply_independent_defaults_and_enforce_shapes() {
	let mut schema = text_schema();
	schema.insert(
		"options".into(),
		ValueDefinition {
			r#type: ValueKind::Object,
			required: false,
			default: Some(serde_json::json!({"count":1})),
			description: None,
			editor: None,
		},
	);
	let input = BTreeMap::from([("text".into(), serde_json::json!("hello"))]);
	let mut first = validate_values(&input, &schema, "input").unwrap();
	let second = validate_values(&input, &schema, "input").unwrap();
	first.get_mut("options").unwrap()["count"] = serde_json::json!(2);
	assert_eq!(second["options"]["count"], 1);
	let mut invalid = input;
	invalid.insert("unknown".into(), serde_json::Value::Null);
	assert!(validate_values(&invalid, &schema, "input").is_err());
}

/// Branches and cycles are rejected before any callback or SQL operation can run.
#[test]
fn compiler_rejects_branching_and_cycles() {
	let registry = registry();
	let source = definition();
	let mut branch = source.clone();
	let mut third = branch.blocks[1].clone();
	third.id = ulid::Ulid::new().to_string();
	branch.connections.push(Connection {
		id: ulid::Ulid::new().to_string(),
		source_block_id: branch.blocks[0].id.clone(),
		source_port: "text".into(),
		target_block_id: third.id.clone(),
		target_port: "text".into(),
	});
	branch.blocks.push(third);
	assert!(compile(branch, &registry).is_err());
	let mut cyclic = source;
	cyclic.connections.push(Connection {
		id: ulid::Ulid::new().to_string(),
		source_block_id: cyclic.blocks[1].id.clone(),
		source_port: "text".into(),
		target_block_id: cyclic.blocks[0].id.clone(),
		target_port: "text".into(),
	});
	assert!(compile(cyclic, &registry).is_err());
}
mod graph_contract;
