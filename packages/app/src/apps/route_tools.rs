//! Selects and describes the app routes offered as tools.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::http::Method;

use super::{AppError, RouteContract, RouteRisk, inventory::method_name};

/// Tool metadata and its source route. Executable details stay out of discovery.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteTool {
	/// The originating app action.
	#[serde(skip)]
	pub route: RouteContract,
	/// Parameters supplied by the agent in route order.
	#[serde(skip)]
	pub params: Vec<String>,
	/// Stable name derived from the route.
	pub name: String,
	/// Human-readable explanation supplied by the route.
	pub description: String,
	/// Allowed argument fields with the declared input schemas.
	pub input_schema: Value,
	/// Hints about the action's effects.
	pub annotations: ToolAnnotations,
}

/// The tool's displayed title and effect hints.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolAnnotations {
	/// Display title derived from the tool name.
	pub title: String,
	/// True for read and private read routes.
	pub read_only_hint: bool,
	/// True for destructive routes.
	pub destructive_hint: bool,
}

/// Chooses the described app actions available to an agent.
#[derive(Default)]
pub struct RouteToolOptions<'a> {
	/// Risks to include. Unspecified means read only.
	pub risks: Option<&'a [RouteRisk]>,
	/// Parameters supplied by the host from the caller identity.
	pub fixed: &'a [&'a str],
	/// Optional host-specific route filter.
	pub include: Option<&'a dyn Fn(&RouteContract) -> bool>,
}

/// Generates discoverable tool metadata from the mounted app routes.
pub fn route_tools(
	entries: &[RouteContract],
	options: RouteToolOptions<'_>,
) -> Result<Vec<RouteTool>, AppError> {
	let risks = options.risks.unwrap_or(&[RouteRisk::Read]);
	let mut names = BTreeMap::new();
	let mut tools = Vec::new();
	for route in entries {
		let Some(summary) = route.summary.as_ref().filter(|summary| !summary.is_empty()) else {
			continue;
		};
		if route.upload.is_some()
			|| route.download
			|| !route.risk.is_some_and(|risk| risks.contains(&risk))
			|| options.include.is_some_and(|include| !include(route))
		{
			continue;
		}
		let tool = describe_tool(route, options.fixed, summary);
		if let Some(other) = names.insert(tool.name.clone(), route) {
			let collision = format!(
				"routes {} {} and {} {} both use tool {:?}",
				method_name(other.method),
				other.path,
				method_name(route.method),
				route.path,
				tool.name
			);
			return Err(AppError::new(collision));
		}
		tools.push(tool);
	}
	Ok(tools)
}

/// Builds the argument shape for one route after removing caller-owned parameters.
fn describe_tool(route: &RouteContract, fixed: &[&str], summary: &str) -> RouteTool {
	let params: Vec<String> = route
		.parameters()
		.filter(|name| !fixed.contains(name))
		.map(str::to_owned)
		.collect();
	let declared = route
		.input
		.params
		.as_ref()
		.and_then(|schema| schema.get("properties"));
	let mut properties: Map<String, Value> = params
		.iter()
		.map(|name| {
			let schema = declared
				.and_then(|item| item.get(name))
				.cloned()
				.unwrap_or_else(|| {
					json!({
						"type": "string", "description": format!("The {name}'s id.")
					})
				});
			(name.clone(), schema)
		})
		.collect();
	if route.method == Method::Get {
		properties.insert("query".into(), route.input.query.clone().unwrap_or_else(|| json!({
			"type": "object", "additionalProperties": {"type": "string"}, "description": "Query string options the description names."
		})));
	} else {
		properties.insert(
			"body".into(),
			route.input.body.clone().unwrap_or_else(|| {
				json!({
					"type": "object", "description": "The request body the description names."
				})
			}),
		);
		properties.insert("reason".into(), json!({
			"type": "string", "maxLength": 500, "description": "Why you are making this change, for the people who review it."
		}));
	}
	let name = tool_name(route, fixed);
	RouteTool {
		route: route.clone(),
		input_schema: json!({
			"type": "object", "properties": properties, "required": params, "additionalProperties": false
		}),
		params,
		description: summary.to_owned(),
		annotations: ToolAnnotations {
			title: name.replace('_', " "),
			read_only_hint: matches!(route.risk, Some(RouteRisk::Read | RouteRisk::Private)),
			destructive_hint: route.risk == Some(RouteRisk::Destructive),
		},
		name,
	}
}

/// Converts the action's remaining literal segments to a stable tool name.
fn tool_name(route: &RouteContract, fixed: &[&str]) -> String {
	let parts: Vec<_> = route
		.path
		.split('/')
		.filter(|part| !part.is_empty())
		.collect();
	let words: Vec<_> = parts
		.iter()
		.enumerate()
		.filter_map(|(index, part)| {
			let supplied = parts
				.get(index + 1)
				.and_then(|next| next.strip_prefix(':'))
				.is_some_and(|name| fixed.contains(&name));
			(!supplied && !part.starts_with(':')).then_some(*part)
		})
		.collect();
	let name = if words.is_empty() {
		route.app_id.clone()
	} else {
		words.join("_")
	};
	let name: String = name
		.chars()
		.map(|char| {
			if char.is_ascii_alphanumeric() || char == '_' {
				char
			} else {
				'_'
			}
		})
		.collect();
	if route.method == Method::Get {
		name
	} else {
		format!("{}_{name}", method_name(route.method).to_ascii_lowercase())
	}
}
