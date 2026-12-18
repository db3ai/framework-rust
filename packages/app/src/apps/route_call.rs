//! Shared invocation and refusal semantics for tools made from app routes.

use std::{collections::BTreeMap, future::Future};

use serde_json::{Map, Value, json};

use crate::http::Method;

use super::{RouteContract, RouteTool};

/// Verified identity and metadata selected by the application host.
#[derive(Clone)]
pub struct RouteActor {
	/// The authenticated identity.
	pub id: String,
	/// Explanation supplied with a change.
	pub reason: Option<String>,
	/// Other identity data supplied by the host.
	pub attributes: Map<String, Value>,
}

/// Verified caller and the scope its host binds before dispatch.
#[derive(Clone)]
pub struct RouteCaller {
	/// Identity passed to the app.
	pub actor: RouteActor,
	/// Host-owned values for fixed path parameters.
	pub params: BTreeMap<String, String>,
}

/// Action inputs shared by HTTP and direct tool callers.
pub struct RouteCall {
	/// Verified identity and resolved path bindings.
	pub caller: RouteCaller,
	/// Query data supplied by the caller.
	pub query: Map<String, Value>,
	/// The original JSON body for the route's own validation.
	pub body: Value,
	/// Whether a null body was supplied explicitly.
	pub body_present: bool,
}

/// A deliberately public application refusal.
#[derive(Debug)]
pub struct RouteFailure {
	/// Status for HTTP callers.
	pub status: u16,
	/// Safe explanation for people and agents.
	pub message: String,
}

impl RouteFailure {
	/// Creates a public refusal with an app-defined message.
	pub fn new(status: u16, message: impl Into<String>) -> Self {
		Self {
			status,
			message: message.into(),
		}
	}
}

impl std::fmt::Display for RouteFailure {
	/// Writes the declared safe error message.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(&self.message)
	}
}
impl std::error::Error for RouteFailure {}

/// Internal failures remain boxed to keep diagnostics away from the transport.
pub type RouteResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Agent text and whether the route refused the action.
pub struct RouteToolAnswer {
	/// JSON result or a safe refusal message.
	pub text: String,
	/// True for a refused action or invalid arguments.
	pub refused: bool,
}

/// Calls the same business operation as the app's HTTP handler.
pub async fn call_route_tool<F, Fut>(
	tool: &RouteTool,
	mut caller: RouteCaller,
	arguments: Value,
	max_text: usize,
	invoke: F,
) -> RouteResult<RouteToolAnswer>
where
	F: FnOnce(RouteContract, RouteCall) -> Fut,
	Fut: Future<Output = RouteResult<Value>>,
{
	for name in &tool.params {
		let Some(value) = arguments[name].as_str().filter(|value| {
			!value.is_empty()
				&& !value.contains('/')
				&& value.encode_utf16().take(201).count() <= 200
		}) else {
			return Ok(RouteToolAnswer {
				text: format!("Give {name} as an id."),
				refused: true,
			});
		};
		caller
			.params
			.entry(name.clone())
			.or_insert_with(|| value.to_owned());
	}
	let (body, body_present) = if tool.route.method == Method::Get {
		(json!({}), true)
	} else {
		if let Some(reason) = arguments["reason"].as_str() {
			caller.actor.reason = Some(take_text(reason, 500).to_owned());
		}
		let value = arguments.get("body");
		if tool.route.input.body.is_some() || value.is_some_and(Value::is_object) {
			(value.cloned().unwrap_or_default(), value.is_some())
		} else {
			(json!({}), true)
		}
	};
	let query = arguments["query"].as_object().cloned().unwrap_or_default();
	match invoke(
		tool.route.clone(),
		RouteCall {
			caller,
			query,
			body,
			body_present,
		},
	)
	.await
	{
		Ok(value) => {
			let full = serde_json::to_string(&value)?;
			let max_text = if max_text == 0 { 200_000 } else { max_text };
			let included = take_text(&full, max_text);
			let text = if included.len() == full.len() {
				full
			} else {
				format!("{included}\n…cut at {max_text} characters; narrow the query.")
			};
			Ok(RouteToolAnswer {
				text,
				refused: false,
			})
		}
		Err(error) => match error.downcast_ref::<RouteFailure>() {
			Some(refusal) => Ok(RouteToolAnswer {
				text: refusal.message.clone(),
				refused: true,
			}),
			None => Err(error),
		},
	}
}

/// Bounds a response in JavaScript string units at a valid UTF-8 boundary.
fn take_text(value: &str, mut remaining: usize) -> &str {
	for (offset, character) in value.char_indices() {
		let units = character.len_utf16();
		if units > remaining {
			return &value[..offset];
		}
		remaining -= units;
	}
	value
}
