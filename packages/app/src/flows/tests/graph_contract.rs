use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::Value;

use crate::flows::graph::{
	GraphBlock, GraphBlockResult, GraphCompiler, GraphDefinition, GraphRunError, StepStatus,
};
use crate::flows::Values;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	blocks: Vec<GraphBlock>,
	order: Vec<String>,
	archive_ancestors: Vec<String>,
	route_exits: Vec<String>,
	invalid: Vec<InvalidGraph>,
	runs: Vec<RunCase>,
}

#[derive(Deserialize)]
struct InvalidGraph {
	at: Vec<Value>,
	value: Value,
	issue: String,
}

#[derive(Deserialize)]
struct RunCase {
	name: String,
	input: Values,
	output: Values,
	skipped: Vec<String>,
}

/// Reads fixture metadata and v2 source without going through a sorted JSON map.
fn fixture() -> Fixture {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let source =
		std::fs::read(root.join("fixtures/flow-graph-v2.json")).expect("read v2 graph fixture");
	serde_json::from_slice(&source).expect("parse v2 graph fixture")
}

/// Loads the flow file the reference apps can also mount.
fn definition() -> GraphDefinition {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let source =
		std::fs::read(root.join("fixtures/note-intake.flow.json")).expect("read note-intake flow");
	serde_json::from_slice(&source).expect("parse note-intake flow")
}

/// Checks branch ordering, paths and joined dependencies against the shared source.
#[test]
#[ignore = "requires the workspace shared contract fixtures"]
fn shared_flow_graph_v2() {
	let fixture = fixture();
	let compiler = GraphCompiler::new(fixture.blocks).expect("register v2 blocks");
	let source = serde_json::to_vec(&definition()).expect("serialize v2 source");
	let graph = compiler
		.compile(serde_json::from_slice(&source).expect("round-trip v2 source"))
		.expect("compile v2 graph");
	assert_eq!(
		graph.steps.keys().cloned().collect::<Vec<_>>(),
		fixture.order
	);
	assert_eq!(
		graph.steps["archive"]
			.ancestors
			.iter()
			.cloned()
			.collect::<Vec<_>>(),
		fixture.archive_ancestors
	);
	assert_eq!(graph.steps["route"].exits, fixture.route_exits);
	for invalid in fixture.invalid {
		let mut root: Value = serde_json::from_slice(&source).expect("parse mutation target");
		let mut cursor = &mut root;
		for segment in &invalid.at {
			cursor = match segment {
				Value::String(key) => cursor.get_mut(key).expect("declared mutation field"),
				key => cursor
					.get_mut(key.as_u64().expect("mutation index") as usize)
					.expect("declared mutation index"),
			};
		}
		*cursor = invalid.value;
		let mutated = serde_json::from_value(root).expect("parse mutated graph");
		let Err(error) = compiler.compile(mutated) else {
			panic!("expected validation issue {}", invalid.issue);
		};
		assert!(
			error.issues.iter().any(|issue| issue.path == invalid.issue),
			"{:?} missing in {:?}",
			invalid.issue,
			error.issues
		);
	}
}

/// Attaches tested application callbacks without replacing the graph engine or registry.
fn note_block(block: GraphBlock) -> GraphBlock {
	let kind = block.r#type.clone();
	block.with_runner(move |input, _| {
		let kind = kind.clone();
		async move {
			let output = match kind.as_str() {
				"notes.normalise" => {
					let body = input["body"].as_str().expect("validated body");
					Values::from([("body".into(), Value::String(body.trim().into()))])
				}
				"notes.summary" => {
					let body = input["body"].as_str().expect("validated body");
					if body == "provider unavailable" {
						return Err(GraphRunError::Step("Provider unavailable.".into()));
					}
					Values::from([(
						"summary".into(),
						Value::String(format!("Summary of {body}")),
					)])
				}
				"notes.record" => Values::from([("saved".into(), input["label"].clone())]),
				_ => return Err(GraphRunError::Failed),
			};
			Ok(GraphBlockResult { exit: None, output })
		}
	})
}

/// Verifies the same default, skipped outcomes, joins and recovery as TypeScript.
#[tokio::test]
#[ignore = "requires the workspace shared contract fixtures"]
async fn shared_flow_graph_v2_inline() {
	let fixture = fixture();
	let compiler = GraphCompiler::new(fixture.blocks.into_iter().map(note_block))
		.expect("register Notes blocks");
	let graph = compiler
		.compile(definition())
		.expect("compile note workflow");
	for run in fixture.runs {
		let result = graph
			.run_inline(run.input, &BTreeMap::new())
			.await
			.expect(&run.name);
		assert_eq!(result.output, run.output, "{}", run.name);
		let skipped: Vec<_> = result
			.steps
			.iter()
			.filter(|(_, step)| step.status == StepStatus::Skipped)
			.map(|(name, _)| name.clone())
			.collect();
		assert_eq!(skipped, run.skipped, "{}", run.name);
	}
}
