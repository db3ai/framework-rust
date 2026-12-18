//! Applies a described action's input decoders after admission.

use std::sync::Arc;

use serde_json::{Map, Value};

use super::{RouteCall, RouteCaller, RouteFailure, RouteInput};

pub(super) type RouteParser =
	Arc<dyn Fn(Option<Value>) -> Result<Option<Value>, RouteInputIssue> + Send + Sync>;

/// A public first failure and its path within the current request part.
#[derive(Debug)]
pub struct RouteInputIssue {
	/// Field names or array indices starting within the request part.
	pub path: Vec<String>,
	/// Diagnostic text suitable for the HTTP client or model.
	pub message: String,
}

impl RouteInputIssue {
	/// Describes a public refusal at the supplied input path.
	pub fn new(path: &[&str], message: impl Into<String>) -> Self {
		Self {
			path: path.iter().map(|part| (*part).to_owned()).collect(),
			message: message.into(),
		}
	}

	/// Reports the actual JSON type, preserving the distinction between null and absent.
	pub fn expected(path: &[&str], kind: &str, value: Option<&Value>) -> Self {
		let received = match value {
			None => "undefined",
			Some(Value::Null) => "null",
			Some(Value::Bool(_)) => "boolean",
			Some(Value::Number(_)) => "number",
			Some(Value::String(_)) => "string",
			Some(Value::Array(_)) => "array",
			Some(Value::Object(_)) => "object",
		};
		Self::new(
			path,
			format!("Invalid input: expected {kind}, received {received}"),
		)
	}
}

/// Decoded request inputs alongside the original, verified caller and route bindings.
#[derive(Clone)]
pub struct RouteArguments {
	/// Host-owned identity and original path segments.
	pub caller: RouteCaller,
	/// Path input after its decoder.
	pub params: Option<Value>,
	/// Query input after its decoder.
	pub query: Option<Value>,
	/// Body input after its decoder. Explicit JSON null is `Some(Value::Null)`.
	pub body: Option<Value>,
}

impl RouteInput {
	/// Binds the advertised path schema to its request decoder.
	pub fn with_params(
		mut self,
		schema: Value,
		parser: impl Fn(Option<Value>) -> Result<Option<Value>, RouteInputIssue> + Send + Sync + 'static,
	) -> Self {
		self.params = Some(schema);
		self.params_parser = Some(Arc::new(parser));
		self
	}

	/// Binds the advertised query schema to its request decoder.
	pub fn with_query(
		mut self,
		schema: Value,
		parser: impl Fn(Option<Value>) -> Result<Option<Value>, RouteInputIssue> + Send + Sync + 'static,
	) -> Self {
		self.query = Some(schema);
		self.query_parser = Some(Arc::new(parser));
		self
	}

	/// Binds the advertised body schema to its request decoder.
	pub fn with_body(
		mut self,
		schema: Value,
		parser: impl Fn(Option<Value>) -> Result<Option<Value>, RouteInputIssue> + Send + Sync + 'static,
	) -> Self {
		self.body = Some(schema);
		self.body_parser = Some(Arc::new(parser));
		self
	}

	/// Checks path, query and body in order after the host has authorized the caller.
	pub fn parse(&self, call: RouteCall) -> Result<RouteArguments, RouteFailure> {
		self.parse_parts(call, true)
	}

	/// Checks only path and query for routes that handle their stream separately.
	pub(super) fn parse_media(&self, call: RouteCall) -> Result<RouteArguments, RouteFailure> {
		self.parse_parts(call, false)
	}

	/// Keeps path and query decoding identical across JSON and raw-file actions.
	fn parse_parts(
		&self,
		call: RouteCall,
		decode_body: bool,
	) -> Result<RouteArguments, RouteFailure> {
		let params = Map::from_iter(
			call.caller
				.params
				.iter()
				.map(|(key, value)| (key.clone(), Value::String(value.clone()))),
		);
		let body = (call.body_present || !call.body.is_null()).then_some(call.body);
		Ok(RouteArguments {
			params: parse_part(
				"params",
				self.params_parser.as_ref(),
				Some(Value::Object(params)),
			)?,
			query: parse_part(
				"query",
				self.query_parser.as_ref(),
				Some(Value::Object(call.query)),
			)?,
			body: if decode_body {
				parse_part("body", self.body_parser.as_ref(), body)?
			} else {
				None
			},
			caller: call.caller,
		})
	}
}

/// Prefixes a parser's first public diagnostic with the part of the request it handles.
fn parse_part(
	part: &str,
	parser: Option<&RouteParser>,
	value: Option<Value>,
) -> Result<Option<Value>, RouteFailure> {
	let Some(parser) = parser else {
		return Ok(value);
	};
	parser(value).map_err(|issue| {
		let path = std::iter::once(part)
			.chain(issue.path.iter().map(String::as_str))
			.collect::<Vec<_>>()
			.join(".");
		RouteFailure::new(400, format!("{path}: {}", issue.message))
	})
}
