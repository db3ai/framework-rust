//! Validated sequential flow definitions and durable block-boundary execution.

mod compiler;
mod definitions;
pub mod graph;
mod runtime;
pub use compiler::{
	compile, validate_values, BlockContext, BlockDefinition, BlockKind, BlockRegistry, CompiledFlow,
};
pub use definitions::{FileDefinitionStore, FlowDefinitionStore, StoredDefinition};
pub use runtime::{FlowRun, Flows};

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// JSON-safe values keyed by public/configuration/port names.
pub type Values = BTreeMap<String, Value>;
/// Asynchronous application block result.
pub type BlockFuture = Pin<Box<dyn Future<Output = Result<Values, FlowError>> + Send>>;
/// Asynchronous definition-provider operation.
pub type FlowFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, FlowError>> + Send + 'a>>;

/// Safe flow errors distinguish declaration, validation, revision and runtime failures.
#[derive(Debug)]
pub enum FlowError {
	Definition(String),
	Validation(String),
	Missing,
	Revision,
	Database(sqlx::Error),
	Storage(crate::storage::StorageError),
	Block(String),
	Busy,
	Waiting,
	Queue(crate::queue::QueueError),
}
impl std::fmt::Display for FlowError {
	/// Formats reviewable declaration failures without revealing durable inputs or credentials.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Definition(message) => write!(f, "invalid flow definition: {message}"),
			Self::Validation(path) => write!(f, "invalid flow value at {path}"),
			Self::Missing => f.write_str("flow or run is missing"),
			Self::Revision => f.write_str("flow definition revision changed"),
			Self::Database(_) => f.write_str("flow database operation failed"),
			Self::Storage(_) => f.write_str("flow definition storage failed"),
			Self::Block(_) => f.write_str("flow block execution failed"),
			Self::Busy => f.write_str("flow step is already executing"),
			Self::Waiting => f.write_str("subflow is still running"),
			Self::Queue(_) => f.write_str("flow queue operation failed"),
		}
	}
}
impl std::error::Error for FlowError {}
impl From<sqlx::Error> for FlowError {
	/// Wraps database errors without leaking their public message.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}
impl From<crate::storage::StorageError> for FlowError {
	/// Preserves provider failures behind a safe flow category.
	fn from(error: crate::storage::StorageError) -> Self {
		Self::Storage(error)
	}
}
impl From<crate::queue::QueueError> for FlowError {
	/// Preserves durable dispatch failures for explicit recovery.
	fn from(error: crate::queue::QueueError) -> Self {
		Self::Queue(error)
	}
}

/// Runtime port types; editor hints never change validation semantics.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ValueKind {
	String,
	Number,
	Boolean,
	Object,
	Array,
	Json,
}
/// One serializable port/configuration value contract.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ValueDefinition {
	pub r#type: ValueKind,
	#[serde(default)]
	pub required: bool,
	#[serde(default, serialize_with = "serialize_flow_value")]
	pub default: Option<Value>,
	#[serde(default)]
	pub description: Option<String>,
	#[serde(default, serialize_with = "serialize_flow_value")]
	pub editor: Option<Value>,
}
impl ValueDefinition {
	/// Declares a required field of one runtime type.
	pub fn required(kind: ValueKind) -> Self {
		Self {
			r#type: kind,
			required: true,
			default: None,
			description: None,
			editor: None,
		}
	}
}
/// Named port schemas shared between graph designers and execution.
pub type ValueDefinitions = BTreeMap<String, ValueDefinition>;
/// Designer position retained independently from runtime behavior.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Position {
	pub x: f64,
	pub y: f64,
}
/// One configured occurrence of a registered executable block.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlockInstance {
	pub id: String,
	pub r#type: String,
	#[serde(default)]
	pub name: Option<String>,
	#[serde(default, serialize_with = "serialize_flow_values")]
	pub config: Values,
	#[serde(default)]
	pub position: Position,
	#[serde(default)]
	pub flow_id: Option<String>,
}
/// Directed value connection between named block ports.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Connection {
	pub id: String,
	pub source_block_id: String,
	pub source_port: String,
	pub target_block_id: String,
	pub target_port: String,
}
/// Serializable source-of-truth graph, preserving stable ULIDs and public contracts.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FlowDefinition {
	pub schema_version: u32,
	pub id: String,
	pub name: String,
	#[serde(default)]
	pub description: Option<String>,
	pub inputs: ValueDefinitions,
	pub outputs: ValueDefinitions,
	pub blocks: Vec<BlockInstance>,
	pub connections: Vec<Connection>,
}

/// Preserves the versioned source representation of JSON values nested in flow declarations.
fn serialize_flow_value<S: serde::Serializer>(
	value: &Option<Value>,
	serializer: S,
) -> Result<S::Ok, S::Error> {
	let mut value = value.clone();
	if let Some(value) = &mut value {
		value.sort_all_objects();
	}
	value.serialize(serializer)
}

/// Orders nested configuration objects while retaining the flow's named declaration order.
fn serialize_flow_values<S: serde::Serializer>(
	values: &Values,
	serializer: S,
) -> Result<S::Ok, S::Error> {
	let mut values = values.clone();
	values.values_mut().for_each(Value::sort_all_objects);
	values.serialize(serializer)
}

#[cfg(test)]
mod tests;
