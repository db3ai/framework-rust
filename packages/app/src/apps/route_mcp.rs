//! Stateless JSON-RPC transport for described application tools.

use std::future::Future;

use serde_json::{Value, json};

use crate::http::{Method, Request, Response};

use super::{
	RouteCall, RouteCaller, RouteContract, RouteFailure, RouteResult, RouteTool, RouteToolAnswer,
	call_route_tool,
};

/// Protocol identity and tool set chosen by the mounting host.
pub struct RouteMcpOptions {
	/// Origin accepted when a client sends an Origin header.
	pub origin: String,
	/// Server identity in the initialization receipt.
	pub server_info: Value,
	/// Text accompanying the initialization receipt.
	pub instructions: Option<String>,
	/// Immutable, explicitly offered tools.
	pub tools: Vec<RouteTool>,
	/// Maximum response length before truncation. Zero uses the framework default.
	pub max_text: usize,
}

/// Serves one app tool request after the host verifies its bearer identity.
pub async fn route_mcp<A, AF, F, Fut>(
	request: &Request,
	options: &RouteMcpOptions,
	authorize: A,
	invoke: F,
) -> Response
where
	A: FnOnce(&Request) -> AF,
	AF: Future<Output = RouteResult<RouteCaller>>,
	F: FnOnce(RouteContract, RouteCall) -> Fut,
	Fut: Future<Output = RouteResult<Value>>,
{
	if request.method != Method::Post {
		let mut response = Response::text(405, "");
		response.headers.insert("allow".into(), "POST".into());
		return response;
	}
	if request
		.headers
		.get("origin")
		.is_some_and(|origin| !origin.is_empty() && origin != &options.origin)
	{
		return rpc_error(
			403,
			&Value::Null,
			-32600,
			"This MCP server takes no calls from web pages.",
		);
	}
	let caller = match authorize(request).await {
		Ok(caller) => caller,
		Err(error) => {
			if let Some(refusal) = error.downcast_ref::<RouteFailure>() {
				let status = if refusal.status == 403 { 403 } else { 401 };
				let mut response = rpc_error(status, &Value::Null, -32001, &refusal.message);
				response
					.headers
					.insert("www-authenticate".into(), "Bearer".into());
				return response;
			}
			return rpc_error(
				500,
				&Value::Null,
				-32603,
				"The request could not be completed.",
			);
		}
	};
	if request.body.len() > 1_000_000 {
		return rpc_error(413, &Value::Null, -32600, "Payload too large.");
	}
	let Ok(message) = serde_json::from_slice::<Value>(&request.body) else {
		return invalid_request();
	};
	let Some(method) = message["method"]
		.as_str()
		.filter(|_| message["jsonrpc"] == "2.0")
	else {
		return invalid_request();
	};
	let Some(id) = message.get("id") else {
		return Response::text(202, "");
	};
	let params = &message["params"];
	let result = match method {
		"initialize" => initialization(options, params),
		"ping" => json!({}),
		"tools/list" => json!({"tools": options.tools}),
		"tools/call" => {
			let name = params["name"].as_str().unwrap_or_default();
			let answer = match options.tools.iter().find(|tool| tool.name == name) {
				Some(tool) => {
					call_route_tool(
						tool,
						caller,
						params["arguments"].clone(),
						options.max_text,
						invoke,
					)
					.await
				}
				None => Ok(RouteToolAnswer {
					text: format!("There is no tool called {name}."),
					refused: true,
				}),
			};
			let Ok(answer) = answer else {
				return rpc_error(500, id, -32603, "The request could not be completed.");
			};
			let mut result = json!({"content": [{"type": "text", "text": answer.text}]});
			if answer.refused {
				result["isError"] = json!(true);
			}
			result
		}
		_ => return rpc_error(200, id, -32601, &format!("There is no method {method}.")),
	};
	send(200, json!({"jsonrpc": "2.0", "id": id, "result": result}))
}

/// Negotiates the protocol versions supported by the pinned framework edition.
fn initialization(options: &RouteMcpOptions, params: &Value) -> Value {
	let version = if params["protocolVersion"] == "2025-03-26" {
		"2025-03-26"
	} else {
		"2025-06-18"
	};
	let mut result = json!({
		"protocolVersion": version, "capabilities": {"tools": {"listChanged": false}},
		"serverInfo": options.server_info
	});
	if let Some(instructions) = options
		.instructions
		.as_ref()
		.filter(|text| !text.is_empty())
	{
		result["instructions"] = json!(instructions);
	}
	result
}

/// Reports malformed requests using the common JSON-RPC envelope.
fn invalid_request() -> Response {
	rpc_error(400, &Value::Null, -32600, "Send one JSON-RPC 2.0 request.")
}

/// Returns a protected protocol error reply.
fn rpc_error(status: u16, id: &Value, code: i32, message: &str) -> Response {
	send(
		status,
		json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}),
	)
}

/// Serializes the protocol's JSON values to the active HTTP response adapter.
fn send(status: u16, payload: Value) -> Response {
	Response::json(status, payload.to_string().into_bytes())
}
