//! Renders the published API and human reference from the mounted route contracts.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use serde_json::{Map, Value, json};

use super::{RouteContract, RouteTool, inventory::method_name, route_contract::ROUTE_RISKS};

/// Public title and version of the API.
pub struct OpenApiInfo<'a> {
	/// Title of the reference.
	pub title: &'a str,
	/// Application contract version.
	pub version: &'a str,
	/// Application-specific introduction above the framework risk explanation.
	pub description: &'a str,
}

/// Mount and grouping settings for publishing a route table.
pub struct OpenApiOptions<'a> {
	/// Public document identity.
	pub info: OpenApiInfo<'a>,
	/// App route prefix. Empty uses the default /api/apps mount.
	pub mount: &'a str,
	/// Tool names included on the matching operations.
	pub tools: &'a [RouteTool],
	/// Optional tag selector. By default each app has its own tag.
	pub tag: Option<&'a dyn Fn(&RouteContract) -> String>,
}

/// Produces the OpenAPI document served to API clients.
pub fn route_open_api(entries: &[RouteContract], options: OpenApiOptions<'_>) -> Value {
	let tools: BTreeMap<_, _> = options
		.tools
		.iter()
		.map(|tool| {
			(
				(
					method_name(tool.route.method),
					tool.route.open_api_path(options.mount),
				),
				tool.name.as_str(),
			)
		})
		.collect();
	let mut seen = BTreeSet::new();
	let mut tags = Vec::new();
	let mut paths = Map::new();
	for entry in entries {
		let tag = options
			.tag
			.map_or_else(|| entry.app_id.clone(), |select| select(entry));
		if seen.insert(tag.clone()) {
			tags.push(json!({"name": tag}));
		}
		let method = method_name(entry.method);
		let path = entry.open_api_path(options.mount);
		let tool = tools.get(&(method, path.clone())).copied();
		paths.entry(path).or_insert_with(|| json!({}))[method.to_ascii_lowercase()] =
			describe_operation(entry, &tag, tool);
	}
	let risks = ROUTE_RISKS
		.iter()
		.map(|(risk, meaning)| format!("`{}`: {meaning}", risk.as_str()))
		.collect::<Vec<_>>()
		.join(" ");
	let explanation =
		format!("Each route says how much a call can change in `x-db3-risk`. {risks}");
	let description = if options.info.description.is_empty() {
		explanation
	} else {
		format!("{}\n\n{explanation}", options.info.description)
	};
	json!({
		"openapi": "3.1.0",
		"info": {"title": options.info.title, "version": options.info.version, "description": description},
		"tags": tags,
		"paths": paths,
		"components": {"responses": {"Error": {
			"description": "Refused, with `{ message }` saying why",
			"content": {"application/json": {"schema": {
				"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]
			}}}
		}}}
	})
}

/// Includes the route's success status, input and optional media receipt.
fn describe_operation(route: &RouteContract, tag: &str, tool: Option<&str>) -> Value {
	let status = route.status.unwrap_or(200).to_string();
	let mut operation = json!({
		"operationId": operation_id(route), "tags": [tag],
		"responses": {status: {"description": "Done"}, "default": {"$ref": "#/components/responses/Error"}}
	});
	if let Some(summary) = route.summary.as_ref().filter(|summary| !summary.is_empty()) {
		operation["summary"] = json!(summary);
	}
	if let Some(risk) = route.risk {
		operation["x-db3-risk"] = json!(risk.as_str());
	}
	if let Some(tool) = tool {
		operation["x-db3-tool"] = json!(tool);
	}
	let mut parameters = describe_parameters(route);
	if let Some(upload) = &route.upload {
		operation["x-db3-upload"] = json!({"accept": upload.accept, "maxBytes": upload.max_bytes});
		if !upload.type_limits().is_empty() {
			operation["x-db3-upload"]["maxBytesByType"] = json!(upload.type_limits());
		}
		parameters.push(json!({
			"name": "x-file-name", "in": "header", "required": true, "schema": {"type": "string"},
			"description": "File name, URI-encoded; its extension decides the kind."
		}));
		let accept = if upload.accept.is_empty() { "any kind" } else { &upload.accept };
		operation["requestBody"] = json!({
			"required": true, "description": format!("One file of at most {} bytes: {accept}", upload.max_bytes),
			"content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}}
		});
	}
	if let Some(body) = &route.input.body {
		operation["requestBody"] =
			json!({"required": true, "content": {"application/json": {"schema": body}}});
	}
	if !parameters.is_empty() {
		operation["parameters"] = json!(parameters);
	}
	operation
}

/// Derives the operation identifier using the mounted app identity and path words.
fn operation_id(route: &RouteContract) -> String {
	let mut id = method_name(route.method).to_ascii_lowercase();
	let path = format!("{}{}", route.app_id, route.path);
	for word in path
		.split(|char: char| !char.is_ascii_alphanumeric())
		.filter(|word| !word.is_empty())
	{
		let (first, rest) = word.split_at(1);
		id.push_str(&first.to_ascii_uppercase());
		id.push_str(rest);
	}
	id
}

/// Matches the declared JSON Schemas to path segments and query names.
fn describe_parameters(route: &RouteContract) -> Vec<Value> {
	let declared = route
		.input
		.params
		.as_ref()
		.and_then(|schema| schema.get("properties"));
	let mut parameters: Vec<_> = route
		.parameters()
		.map(|name| {
			let schema = declared
				.and_then(|item| item.get(name))
				.cloned()
				.unwrap_or_else(|| json!({"type": "string"}));
			json!({"name": name, "in": "path", "required": true, "schema": schema})
		})
		.collect();
	if let Some(query) = &route.input.query {
		let properties = query.get("properties").and_then(Value::as_object);
		for (name, schema) in properties.into_iter().flatten() {
			parameters.push(
				json!({"name": name, "in": "query", "required": required(query, name), "schema": schema}),
			);
		}
	}
	parameters
}

/// Checks whether a JSON object schema requires a named property.
fn required(schema: &Value, name: &str) -> bool {
	schema["required"]
		.as_array()
		.is_some_and(|names| names.iter().any(|property| property.as_str() == Some(name)))
}

/// Renders Markdown from the same document supplied to OpenAPI consumers.
pub fn route_reference(spec: &Value, intro: &str, mount: &str) -> String {
	let operations = spec["paths"]
		.as_object()
		.into_iter()
		.flatten()
		.flat_map(|(path, methods)| {
			methods
				.as_object()
				.into_iter()
				.flatten()
				.map(move |(method, operation)| (path.as_str(), method.as_str(), operation))
		});
	render_reference(spec, intro, mount, operations)
}

/// Preserves the mounted path and method declaration order in the published Markdown reference.
pub fn route_reference_for_routes(
	spec: &Value,
	entries: &[RouteContract],
	intro: &str,
	mount: &str,
) -> String {
	let mut paths = indexmap::IndexMap::<String, Vec<String>>::new();
	for entry in entries {
		let methods = paths.entry(entry.open_api_path(mount)).or_default();
		let method = method_name(entry.method).to_ascii_lowercase();
		if !methods.contains(&method) {
			methods.push(method);
		}
	}
	let operations = paths.iter().flat_map(|(path, methods)| {
		methods.iter().filter_map(move |method| {
			let operation = spec["paths"].get(path)?.get(method)?;
			Some((path.as_str(), method.as_str(), operation))
		})
	});
	render_reference(spec, intro, mount, operations)
}

/// Formats tagged operations using the supplied traversal order.
fn render_reference<'a>(
	spec: &'a Value,
	intro: &str,
	mount: &str,
	operations: impl Iterator<Item = (&'a str, &'a str, &'a Value)>,
) -> String {
	let title = spec["info"]["title"].as_str().unwrap_or_default();
	let mut output = format!("# {title}\n\n");
	if !intro.is_empty() {
		let _ = writeln!(output, "{intro}\n");
	}
	output.push_str("| Risk | Meaning |\n| --- | --- |\n");
	for (risk, meaning) in ROUTE_RISKS {
		let _ = writeln!(output, "| `{}` | {meaning} |", risk.as_str());
	}
	let mut order: Vec<_> = spec["tags"]
		.as_array()
		.into_iter()
		.flatten()
		.filter_map(|tag| tag["name"].as_str())
		.collect();
	let mut sections: BTreeMap<_, Vec<String>> =
		order.iter().map(|name| (*name, Vec::new())).collect();
	for (path, method, operation) in operations {
		let tag = operation["tags"][0].as_str().unwrap_or("Other");
		let section = sections.entry(tag).or_insert_with(|| {
			order.push(tag);
			Vec::new()
		});
		section.push(operation_row(method, path, mount, operation));
	}
	for tag in order {
		if let Some(rows) = sections.get(tag).filter(|rows| !rows.is_empty()) {
			let _ = writeln!(
				output,
				"\n## {tag}\n\n| Route | Risk | Tool | What it does |\n| --- | --- | --- | --- |\n{}",
				rows.join("\n")
			);
		}
	}
	output
}

/// Formats one operation without allowing summary text to create extra table cells.
fn operation_row(method: &str, path: &str, mount: &str, operation: &Value) -> String {
	let mut shown = path.strip_prefix(mount).unwrap_or(path);
	if shown.is_empty() {
		shown = "/";
	}
	let schema = &operation["requestBody"]["content"]["application/json"]["schema"];
	let fields = schema["properties"]
		.as_object()
		.into_iter()
		.flatten()
		.map(|(name, field)| {
			let suffix = if required(schema, name) { "" } else { "?" };
			let kind = field["type"]
				.as_str()
				.map_or_else(String::new, |kind| format!(" ({kind})"));
			format!("`{name}`{suffix}{kind}")
		})
		.collect::<Vec<_>>();
	let body = if fields.is_empty() {
		String::new()
	} else {
		format!(" Body: {}.", fields.join(", "))
	};
	let summary = operation["summary"].as_str().unwrap_or_default();
	let text = format!("{summary}{body}")
		.trim()
		.replace('|', "\\|")
		.replace('\n', " ");
	let risk = code(&operation["x-db3-risk"]);
	let tool = code(&operation["x-db3-tool"]);
	format!(
		"| `{} {shown}` | {risk} | {tool} | {text} |",
		method.to_ascii_uppercase()
	)
}

/// Formats a present risk or tool as an inline code span.
fn code(value: &Value) -> String {
	value
		.as_str()
		.filter(|value| !value.is_empty())
		.map_or_else(String::new, |value| format!("`{value}`"))
}
