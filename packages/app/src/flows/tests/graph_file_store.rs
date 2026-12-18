use db3_app::flows::{
	graph::{FileGraphDefinitionStore, GraphDefinitionWriteOptions},
	FlowError,
};
use serde::Deserialize;
use serde_json::{json, Value};

/// Supplies one filesystem operation to the public Rust graph store.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
	operation: String,
	directory: String,
	#[serde(default)]
	id: String,
	#[serde(default)]
	definition: Value,
	path: Option<String>,
	revision: Option<String>,
	#[serde(default)]
	create_only: bool,
}

/// Runs the same public dependency as a source test and an installed Notes test.
#[test]
#[ignore = "uses the shared workflow file fixture"]
fn shared_flow_file_probe() {
	let request = std::env::var("DB3_FLOW_FILE_PROBE").expect("flow file probe request");
	let request = serde_json::from_str::<Request>(&request).expect("valid probe JSON");
	let result = match run(request) {
		Ok(value) => json!({ "value": value }),
		Err(FlowError::Revision) => json!({ "error": "conflict" }),
		Err(_) => json!({ "error": "invalid" }),
	};
	println!("DB3_FLOW_FILE {result}");
}

/// Dispatches a catalogue read or write and projects the portable result.
fn run(request: Request) -> Result<Value, FlowError> {
	let store = FileGraphDefinitionStore::new(request.directory);
	match request.operation.as_str() {
		"list" => Ok(Value::Array(
			store
				.list()?
				.into_iter()
				.map(|record| {
					json!({
						"id": record.graph.id,
						"name": record.graph.name,
						"path": record.path,
						"revision": record.revision,
					})
				})
				.collect(),
		)),
		"read" => Ok(json!(store.read(&request.id)?)),
		"write" => Ok(json!(store.write(
			request.definition,
			GraphDefinitionWriteOptions {
				path: request.path,
				expected_revision: request.revision,
				create_only: request.create_only,
				..Default::default()
			},
		)?)),
		_ => panic!("unsupported flow file operation"),
	}
}
