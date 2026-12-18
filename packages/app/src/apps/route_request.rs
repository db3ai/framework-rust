//! Translates a native HTTP request into the input shared with route tools.

use serde_json::{Map, Value, map::Entry};

use crate::http::Request;

use super::{RouteCall, RouteCaller, RouteFailure};

/// Reads the request body within the HTTP adapter's bound and preserves repeated query arguments.
/// The caller and its path bindings must come from the host's authentication and router.
/// Set `require_json` when the action requires the JSON media type even with an empty body.
pub fn read_route_request(
	request: &Request,
	caller: RouteCaller,
	require_json: bool,
) -> Result<RouteCall, RouteFailure> {
	let mut call = route_request_inputs(request, caller);
	let is_json = request
		.headers
		.get("content-type")
		.and_then(|value| value.split(';').next())
		.is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
	call.body_present = !request.body.is_empty();
	if !is_json && (call.body_present || require_json) {
		return Err(RouteFailure::new(400, "Send JSON."));
	}
	if call.body_present {
		call.body = serde_json::from_slice(&request.body)
			.map_err(|_| RouteFailure::new(400, "Send a valid JSON body."))?;
	}
	Ok(call)
}

/// Resolves request metadata without reading a buffered or streaming body.
pub(super) fn route_request_inputs(request: &Request, caller: RouteCaller) -> RouteCall {
	let mut query = Map::new();
	for (key, value) in
		url::form_urlencoded::parse(request.query.as_deref().unwrap_or("").as_bytes())
	{
		let value = Value::String(value.into_owned());
		match query.entry(key.into_owned()) {
			Entry::Vacant(entry) => {
				entry.insert(value);
			}
			Entry::Occupied(mut entry) => {
				let previous = entry.get_mut();
				if let Value::Array(values) = previous {
					values.push(value);
				} else {
					*previous = Value::Array(vec![previous.take(), value]);
				}
			}
		}
	}
	RouteCall {
		caller,
		query,
		body: Value::Null,
		body_present: false,
	}
}
