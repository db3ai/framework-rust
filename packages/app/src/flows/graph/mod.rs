//! Version 2 source definitions and the portable named-step compiler.

mod agent_run;
mod compiler;
mod durable;
mod file_store;
mod metadata;
mod run;
mod step_context;
mod values;
pub use agent_run::{agent_run_block, AGENT_RUN_BLOCK_TYPE};
pub use compiler::GraphCompiler;
pub use durable::{
	flow_form_routes, flow_webhook_routes, graph_schedule_triggers, DurableGraph, DurableGraphRun,
	DurableGraphStep, GraphFormHost, GraphFormResponse, GraphFormSubmission, GraphQueueOptions,
	GraphReplay, GraphRunDetails, GraphRunEvent, GraphRunFailure, GraphRunPage, GraphRunQuery,
	GraphRunRecord, GraphScheduleCommands, GraphScheduleOccurrence, GraphScheduleTrigger,
	GraphStepRecord, GraphTriggerError, GraphWebhookError, GraphWebhookRequest, GraphWebhookResult,
	TurnstileVerification,
};
pub use file_store::{
	FileGraphDefinitionStore, GraphDefinitionWriteOptions, StoredGraphDefinition,
};
pub use metadata::GraphBlockMetadata;
pub use run::{GraphBlockResult, GraphRunError, GraphRunResult, GraphStepResult, StepStatus};
pub use step_context::{GraphLogLevel, GraphStepContext};

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{ValueDefinitions, ValueKind, Values};

/// A portable version 2 flow file. Source order breaks ties between ready
/// steps. Layout and attachments survive a source round trip.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphDefinition {
	pub schema_version: u32,
	pub id: String,
	pub name: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub title: Option<String>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub description: Option<String>,
	pub inputs: ValueDefinitions,
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub outputs: BTreeMap<String, GraphOutput>,
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub triggers: BTreeMap<String, GraphTrigger>,
	pub steps: IndexMap<String, GraphStep>,
	pub edges: Vec<Vec<String>>,
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub layout: BTreeMap<String, [f64; 2]>,
}

/// One application block or child flow with its authored settings.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphStep {
	pub r#type: String,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub title: Option<String>,
	#[serde(
		default,
		skip_serializing_if = "BTreeMap::is_empty",
		serialize_with = "super::serialize_flow_values"
	)]
	pub config: Values,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub flow: Option<String>,
	#[serde(
		default,
		skip_serializing_if = "BTreeMap::is_empty",
		serialize_with = "super::serialize_flow_values"
	)]
	pub attach: Values,
}

/// An entry point the host must authorize before starting a flow.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphTrigger {
	pub r#type: String,
	#[serde(
		default,
		skip_serializing_if = "BTreeMap::is_empty",
		serialize_with = "super::serialize_flow_values"
	)]
	pub config: Values,
}

/// A declared output with the literal or reference read when a run finishes.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GraphOutput {
	pub r#type: ValueKind,
	#[serde(default)]
	pub required: bool,
	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		serialize_with = "super::serialize_flow_value"
	)]
	pub default: Option<Value>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub description: Option<String>,
	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		serialize_with = "super::serialize_flow_value"
	)]
	pub editor: Option<Value>,
	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		serialize_with = "super::serialize_flow_value"
	)]
	pub value: Option<Value>,
}

/// Execution category of registered metadata.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum GraphBlockKind {
	#[default]
	Function,
	Trigger,
	Flow,
}

type ExitsFor = Arc<dyn Fn(&Values) -> Result<Vec<String>, String> + Send + Sync>;
type OutputsFor = Arc<dyn Fn(&Values) -> Result<ValueDefinitions, String> + Send + Sync>;
type BlockFuture = Pin<Box<dyn Future<Output = Result<GraphBlockResult, GraphRunError>> + Send>>;
type Runner = Arc<dyn Fn(Values, Values, GraphStepContext) -> BlockFuture + Send + Sync>;

/// Registered metadata for a function, trigger or child flow.
#[derive(Clone, Default, Deserialize)]
pub struct GraphBlock {
	pub r#type: String,
	pub name: String,
	#[serde(default)]
	pub description: Option<String>,
	#[serde(default)]
	pub kind: GraphBlockKind,
	#[serde(default)]
	pub inputs: ValueDefinitions,
	#[serde(default)]
	pub config: ValueDefinitions,
	#[serde(default)]
	pub outputs: ValueDefinitions,
	#[serde(default)]
	pub exits: Vec<String>,
	#[serde(skip)]
	exits_for: Option<ExitsFor>,
	#[serde(skip)]
	outputs_for: Option<OutputsFor>,
	#[serde(skip)]
	runner: Option<Runner>,
}

impl GraphBlock {
	/// Declares an ordinary registered block before attaching its runner.
	pub fn function(
		block_type: impl Into<String>,
		name: impl Into<String>,
		inputs: ValueDefinitions,
		outputs: ValueDefinitions,
	) -> Self {
		Self {
			r#type: block_type.into(),
			name: name.into(),
			inputs,
			outputs,
			..Self::default()
		}
	}

	/// Installs an app-owned callback, passing detached inputs and settings.
	pub fn with_runner<F, Fut>(self, run: F) -> Self
	where
		F: Fn(Values, Values) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<GraphBlockResult, GraphRunError>> + Send + 'static,
	{
		self.with_context_runner(move |input, config, _| run(input, config))
	}

	/// Attaches a callback that can read its run identity and write attempt diagnostics.
	pub fn with_context_runner<F, Fut>(mut self, run: F) -> Self
	where
		F: Fn(Values, Values, GraphStepContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<GraphBlockResult, GraphRunError>> + Send + 'static,
	{
		self.runner = Some(Arc::new(move |input, config, context| {
			Box::pin(run(input, config, context))
		}));
		self
	}

	/// Installs an exit resolver based on authored block settings.
	pub fn with_exits_for(
		mut self,
		resolve: impl Fn(&Values) -> Result<Vec<String>, String> + Send + Sync + 'static,
	) -> Self {
		self.exits_for = Some(Arc::new(resolve));
		self
	}

	/// Installs an output schema resolver based on authored block settings.
	pub fn with_outputs_for(
		mut self,
		resolve: impl Fn(&Values) -> Result<ValueDefinitions, String> + Send + Sync + 'static,
	) -> Self {
		self.outputs_for = Some(Arc::new(resolve));
		self
	}
}

/// One validated dependency from a named step, an exit or the flow input.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GraphEdge {
	pub from: String,
	pub exit: Option<String>,
	pub to: String,
}

/// One checked step and the blocks that may produce its referenced values.
#[derive(Clone)]
pub struct CompiledGraphStep {
	pub name: String,
	pub step: GraphStep,
	pub block: GraphBlock,
	pub sequence: usize,
	pub outputs: ValueDefinitions,
	pub exits: Vec<String>,
	pub incoming: Vec<GraphEdge>,
	pub outgoing: Vec<GraphEdge>,
	pub ancestors: BTreeSet<String>,
}

/// A checked source graph. Insertion order is the stable schedule order.
pub struct CompiledGraph {
	pub definition: GraphDefinition,
	pub steps: IndexMap<String, CompiledGraphStep>,
}

/// One declaration problem, with a source path suitable for an editor.
#[derive(Debug, Eq, PartialEq)]
pub struct GraphIssue {
	pub path: String,
	pub message: String,
}

/// Invalid definitions return their issues without a partial execution plan.
#[derive(Debug, Default)]
pub struct GraphDefinitionError {
	pub issues: Vec<GraphIssue>,
}

impl GraphDefinitionError {
	/// Records a problem while independent checks continue.
	fn add(&mut self, path: impl Into<String>, message: impl Into<String>) {
		self.issues.push(GraphIssue {
			path: path.into(),
			message: message.into(),
		});
	}
}

impl std::fmt::Display for GraphDefinitionError {
	/// Formats the first problem. Callers can inspect all issue paths.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self.issues.first() {
			Some(issue) => write!(formatter, "{}: {}", issue.path, issue.message),
			None => formatter.write_str("invalid flow definition"),
		}
	}
}

impl std::error::Error for GraphDefinitionError {}
