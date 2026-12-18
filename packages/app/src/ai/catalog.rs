//! Versioned agent and tool metadata for release discovery.

use super::defined_agent::present;
use super::{AgentOptions, ToolDefinition};
use serde::{Deserialize, Serialize};

/// Release metadata emitted before constructing an application or its providers.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCatalog {
	format_version: u8,
	pub agents: Vec<AgentDescription>,
	pub tools: Vec<CatalogTool>,
}

impl AgentCatalog {
	/// Creates the version 1 catalogue with the given agents and independently selectable tools.
	pub fn new(agents: Vec<AgentDescription>, tools: Vec<CatalogTool>) -> Self {
		Self {
			format_version: 1,
			agents,
			tools,
		}
	}
}

/// Describes one agent using the shared release JSON fields.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentDescription {
	pub name: String,
	pub kind: String,
	pub title: Option<String>,
	pub description: Option<String>,
	pub model: Option<String>,
	pub max_turns: Option<usize>,
	pub reasoning_effort: Option<String>,
	pub context: Vec<AgentContextField>,
	pub tools: Vec<String>,
	pub instructions: Option<String>,
	pub overrides: Vec<String>,
	pub path: Option<String>,
	pub revision: Option<String>,
	pub class_name: Option<String>,
}

impl AgentDescription {
	/// Projects a code-defined agent's budgets and tools without creating its execution context.
	pub fn code(name: impl Into<String>, options: &AgentOptions, tools: &[ToolDefinition]) -> Self {
		Self {
			name: name.into(),
			kind: "code".into(),
			max_turns: options.max_turns,
			tools: tools.iter().map(|tool| tool.name.clone()).collect(),
			..Self::default()
		}
	}
}

/// Declares one runtime-supplied context field without publishing any context value.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgentContextField {
	pub name: String,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub description: Option<String>,
	#[serde(
		default,
		deserialize_with = "present",
		skip_serializing_if = "Option::is_none"
	)]
	pub browser: Option<bool>,
}

/// A tool selectable outside one agent, with the runtime schema and a display title.
#[derive(Debug, Serialize)]
pub struct CatalogTool {
	#[serde(flatten)]
	pub definition: ToolDefinition,
	pub title: String,
}
