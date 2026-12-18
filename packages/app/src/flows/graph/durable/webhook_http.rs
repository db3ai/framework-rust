//! Buffered workflow webhook routes shared by the framework HTTP adapters.

use std::sync::Arc;

use serde_json::{json, Value};

use super::{DurableGraph, GraphWebhookError, GraphWebhookRequest, MAX_SNAPSHOT_BYTES};
use crate::http::{path_parameters, Method, Request, Response, Router};

/// Mounts POST webhook delivery under the supplied trigger prefix.
/// Pass `"/_db3/flows"` to use the shared framework URL.
pub fn flow_webhook_routes(
	routes: &mut Router,
	flows: Arc<DurableGraph>,
	prefix: &str,
) -> Result<(), &'static str> {
	routes.route_with_body_limit(
		Method::Post,
		format!("{prefix}/:flow/:trigger"),
		MAX_SNAPSHOT_BYTES,
		move |request, app| {
			let flows = Arc::clone(&flows);
			async move {
				let parameters = path_parameters(&app);
				let parts = parameters.as_ref().and_then(|parameters| {
					Some((parameters.get("flow")?, parameters.get("trigger")?))
				});
				let Some((flow, trigger)) = parts else {
					return Ok(json_response(
						404,
						json!({"error":"There is no such trigger."}),
					));
				};
				Ok(handle_webhook(&flows, flow, trigger, request).await)
			}
		},
	)
}

/// Decodes bounded HTTP input and translates the durable admission result.
async fn handle_webhook(
	flows: &DurableGraph,
	flow: &str,
	trigger: &str,
	request: Request,
) -> Response {
	let body = match read_body(&request) {
		Ok(body) => body,
		Err((status, message)) => return json_response(status, json!({"error":message})),
	};
	let result = flows
		.webhook(
			flow,
			trigger,
			GraphWebhookRequest {
				authorization: request.headers.get("authorization").map(String::as_str),
				idempotency_key: request.headers.get("idempotency-key").map(String::as_str),
				body,
			},
		)
		.await;
	match result {
		Ok(result) => json_response(
			202,
			json!({"runId":result.run_id,"status":"accepted","duplicate":result.duplicate}),
		),
		Err(GraphWebhookError::Rejected { status, message }) => {
			json_response(status, json!({"error":message}))
		}
		Err(GraphWebhookError::Execution(_)) => {
			json_response(500, json!({"error":"The flow could not be started."}))
		}
	}
}

/// Limits webhook payload sizes independently of the app's other routes.
fn read_body(request: &Request) -> Result<Value, (u16, &'static str)> {
	if request.body.len() > MAX_SNAPSHOT_BYTES {
		return Err((413, "The body exceeds the webhook size limit."));
	}
	let media_type = request
		.headers
		.get("content-type")
		.and_then(|value| value.split(';').next())
		.map(str::trim);
	match media_type {
		Some(value) if value.eq_ignore_ascii_case("application/json") => {
			serde_json::from_slice(&request.body).map_err(|_| (400, "Send a valid JSON body."))
		}
		Some(value) if value.eq_ignore_ascii_case("text/plain") => {
			std::str::from_utf8(&request.body)
				.map(|text| Value::String(text.into()))
				.map_err(|_| (400, "Send a valid request body."))
		}
		_ => Err((415, "Send an application/json request body.")),
	}
}

/// Returns JSON and prevents intermediate caches from reusing admission replies.
pub(super) fn json_response(status: u16, body: Value) -> Response {
	let mut response = Response::json(status, body.to_string().into_bytes());
	response
		.headers
		.insert("cache-control".into(), "no-store".into());
	response
}
