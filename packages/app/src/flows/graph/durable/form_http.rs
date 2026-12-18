//! Buffered HTTP adapter for the hosted workflow form.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Value};

use super::super::values::javascript_text;
use super::webhook_http::json_response;
use super::{GraphFormHost, GraphFormSubmission, GraphTriggerError, MAX_SNAPSHOT_BYTES};
use crate::http::{path_parameters, Method, Request, RequestHandler, Response, RouteFuture, RouteHandler, Router};

const FORM_BODY_BYTES: usize = 64 * 1024;

/// Mounts a flow's GET and POST form handlers under the chosen trigger prefix.
pub fn flow_form_routes(
	routes: &mut Router,
	forms: GraphFormHost,
	prefix: &str,
) -> Result<(), &'static str> {
	let path = format!("{prefix}/:flow/:trigger/form");
	let handler: RouteHandler = Arc::new(move |request, app| -> RouteFuture {
		let forms = forms.clone();
		Box::pin(async move {
			let parameters = path_parameters(&app);
			let parts = parameters
				.as_ref()
				.and_then(|parameters| Some((parameters.get("flow")?, parameters.get("trigger")?)));
			let Some((flow, trigger)) = parts else {
				return Ok(json_response(
					404,
					json!({"error":"There is no such trigger."}),
				));
			};
			Ok(handle_form(&forms, flow, trigger, &request).await)
		})
	});
	routes.register_routes([Method::Get, Method::Head, Method::Post].into_iter().map(|method| (
		method,
		path.clone(),
		RequestHandler::Buffered {
			handler: Arc::clone(&handler),
			body_limit: (method == Method::Post).then_some(MAX_SNAPSHOT_BYTES),
			secret_input: false,
		},
	)))
}

/// Invokes rendering or submission inside the same HTTP request boundary.
async fn handle_form(
	forms: &GraphFormHost,
	flow: &str,
	trigger: &str,
	request: &Request,
) -> Response {
	let result = if request.method == Method::Post {
		let fields = match read_fields(request) {
			Ok(fields) => fields,
			Err((status, message)) => return json_response(status, json!({"error":message})),
		};
		forms
			.submit_form(
				flow,
				trigger,
				GraphFormSubmission {
					action: &request.path,
					fields: &fields,
					remote_ip: request.remote_address,
				},
			)
			.await
	} else {
		forms.form_page(flow, trigger, &request.path).await
	};
	match result {
		Ok(page) => Response {
			status: page.status,
			headers: page.headers,
			body: if request.method == Method::Head {
				Vec::new()
			} else {
				page.html.into_bytes()
			},
		},
		Err(GraphTriggerError::Rejected { status, message }) => {
			json_response(status, json!({"error":message}))
		}
		Err(GraphTriggerError::Execution(_)) => {
			json_response(500, json!({"error":"The flow could not be started."}))
		}
	}
}

/// Decodes form values under their HTTP media type's own limit.
fn read_fields(request: &Request) -> Result<BTreeMap<String, String>, (u16, &'static str)> {
	let media_type = request
		.headers
		.get("content-type")
		.and_then(|value| value.split(';').next())
		.map(|value| value.trim().to_ascii_lowercase());
	let limit = if media_type.as_deref() == Some("application/x-www-form-urlencoded") {
		FORM_BODY_BYTES
	} else {
		MAX_SNAPSHOT_BYTES
	};
	if request.body.len() > limit {
		return Err((413, "The body exceeds the form size limit."));
	}
	match media_type.as_deref() {
		Some("application/x-www-form-urlencoded") => Ok(url::form_urlencoded::parse(&request.body)
			.into_owned()
			.collect()),
		Some("application/json") => {
			let value: Value = serde_json::from_slice(&request.body)
				.map_err(|_| (400, "Send a valid JSON body."))?;
			if let Value::Object(fields) = value {
				Ok(fields
					.into_iter()
					.map(|(name, value)| (name, javascript_text(&value)))
					.collect())
			} else {
				Ok(BTreeMap::new())
			}
		}
		Some("text/plain") => Ok(BTreeMap::new()),
		None if request.body.is_empty() => Ok(BTreeMap::new()),
		_ => Err((415, "Send form-encoded data or JSON.")),
	}
}
