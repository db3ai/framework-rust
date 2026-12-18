//! Opt-in development HTTP inspection without consuming streams or exposing credential fields.

use super::{Level, Log, LogError};
use crate::http::{Request, Response};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Adapter-owned payload classification; a streaming body is never read by this monitor.
pub enum BodyInput<'a> {
	Empty,
	Stream,
	Bytes(&'a [u8]),
	Text(&'a str),
	Json(&'a Value),
}
/// Browser-safe bounded body metadata, independently redacted before structured logging.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BodyCapture {
	pub kind: String,
	pub content_type: Option<String>,
	pub size_bytes: Option<usize>,
	pub truncated: bool,
	pub value: Option<Value>,
	pub note: Option<String>,
}
/// Host-controlled payload policy for interactive exchanges and request-only opt-in.
#[derive(Clone)]
pub struct HttpExchangeOptions {
	pub environment: String,
	pub enabled: bool,
	pub max_body_bytes: usize,
	pub exclude: Option<ExchangeExclusion>,
}
/// Host policy deciding which development routes must remain outside HTTP capture.
pub type ExchangeExclusion = Arc<dyn Fn(&Request) -> bool + Send + Sync>;
impl Default for HttpExchangeOptions {
	/// Requires an explicitly interactive development environment before capture is enabled.
	fn default() -> Self {
		Self {
			environment: std::env::var("NODE_ENV").unwrap_or_else(|_| "production".into()),
			enabled: true,
			max_body_bytes: 16384,
			exclude: None,
		}
	}
}
/// Transport-independent monitor for the framework's buffered request/response contract.
pub struct HttpExchangeMonitor {
	options: HttpExchangeOptions,
	request_bodies: bool,
	log_hidden_request_bodies: bool,
}
impl HttpExchangeMonitor {
	/// Caps configured body retention at 64 KiB.
	pub fn new(mut options: HttpExchangeOptions) -> Self {
		if options.max_body_bytes == 0 {
			options.max_body_bytes = 16384;
		}
		options.max_body_bytes = options.max_body_bytes.min(65536);
		Self { options, request_bodies: false, log_hidden_request_bodies: false }
	}
	/// Enables redacted request-only records outside interactive development.
	pub fn with_request_bodies(mut self) -> Self {
		self.request_bodies = true;
		self
	}

	/// Allows production request-only logs for excluded routes with a declared secret input.
	pub fn with_hidden_request_body_logs(mut self) -> Self {
		self.log_hidden_request_bodies = true;
		self
	}
	/// Applies the same host exclusions before reading or retaining any payload.
	fn allows(&self, request: &Request) -> bool {
		self.options.enabled && !self.options.environment.trim().eq_ignore_ascii_case("test")
			&& !self.options.exclude.as_ref().is_some_and(|exclude| exclude(request))
	}
	/// Returns redacted exchange data only when the host's development and route policy allows it.
	pub fn capture(&self, request: &Request, response: &Response) -> Option<Value> {
		if !self.allows(request) || !crate::devtools::interactive(&self.options.environment) {
			return None;
		}
		Some(json!({
			"request": self.request_capture(request, BodyInput::Bytes(&request.body), false),
			"response": self.response_capture(response),
		}))
	}

	/// Redacts and bounds request metadata before the router owns dispatch.
	fn request_capture(&self, request: &Request, body: BodyInput<'_>, secret_input: bool) -> Value {
		let captured = if secret_input {
			json!({"kind": "hidden", "note": "This route marks its input secret."})
		} else {
			json!(self.body(body, header(&request.headers, "content-type")))
		};
		json!({
			"method": format!("{:?}", request.method).to_uppercase(),
			"url": redact_query(request),
			"headers": redact_headers(&request.headers),
			"body": captured,
		})
	}

	/// Captures a buffered reply without reading transport-owned streams.
	fn response_capture(&self, response: &Response) -> Value {
		let response_type = header(&response.headers, "content-type");
		json!({
			"statusCode": response.status,
			"headers": redact_headers(&response.headers),
			"body": self.body(BodyInput::Bytes(&response.body), response_type),
		})
	}
	/// Wraps the framework dispatch boundary so translated errors are captured without changing responses.
	pub async fn dispatch(
		&self,
		router: &crate::http::Router,
		request: Request,
		app: Arc<crate::App>,
	) -> Response {
		let development = crate::devtools::interactive(&self.options.environment);
		let capture = development || self.request_bodies && !request.body.is_empty();
		let secret_input = router.request_body_is_secret(request.method, &request.path);
		let private_capture = secret_input && self.log_hidden_request_bodies && self.options.enabled
			&& self.options.environment.trim().eq_ignore_ascii_case("production");
		let Some(log) = app.log().ok().filter(|log| log.level() <= Level::Info && capture && (private_capture || self.allows(&request))) else {
			return router.dispatch(request, app).await;
		};
		let observed = self.request_capture(&request, BodyInput::Bytes(&request.body), secret_input);
		let response = router.dispatch(request, app).await;
		if development {
			let _ = log.write(Level::Info, "request exchange", BTreeMap::from([
				("httpExchange".into(), json!({"request": observed, "response": self.response_capture(&response)})),
			]));
		} else {
			let _ = log.write(Level::Info, "request body", BTreeMap::from([
				("requestHeaders".into(), observed["headers"].clone()),
				("requestBody".into(), observed["body"].clone()),
			]));
		}
		response
	}

	/// Emits an exchange without altering either body or transport semantics.
	pub fn log(&self, log: &Log, request: &Request, response: &Response) -> Result<(), LogError> {
		if let Some(exchange) = self.capture(request, response) {
			log.write(
				Level::Info,
				"request exchange",
				BTreeMap::from([("httpExchange".into(), exchange)]),
			)?;
		}
		Ok(())
	}

	/// Reports an exchange at its streaming boundary without consuming either stream.
	pub fn log_stream(
		&self,
		log: &Log,
		request: &Request,
		status: u16,
		headers: &BTreeMap<String, String>,
	) -> Result<(), LogError> {
		self.log_stream_with_input_privacy(log, request, status, headers, false)
	}

	/// Reports a streamed exchange with the input privacy selected by the router.
	pub fn log_stream_with_input_privacy(
		&self,
		log: &Log,
		request: &Request,
		status: u16,
		headers: &BTreeMap<String, String>,
		secret_input: bool,
	) -> Result<(), LogError> {
		if log.level() > Level::Info || !self.allows(request) || !crate::devtools::interactive(&self.options.environment) {
			return Ok(());
		}
		let body = match request.method {
			crate::http::Method::Get | crate::http::Method::Head => BodyInput::Empty,
			_ => BodyInput::Stream,
		};
		log.write(Level::Info, "request exchange", BTreeMap::from([(
			"httpExchange".into(),
			json!({
				"request": self.request_capture(request, body, secret_input),
				"response": {
					"statusCode": status,
					"headers": redact_headers(headers),
					"body": self.body(BodyInput::Stream, header(headers, "content-type")),
				},
			}),
		)]))
	}
	/// Captures an explicitly classified payload while preserving binary/stream omission.
	pub fn body(&self, input: BodyInput<'_>, content_type: Option<&str>) -> BodyCapture {
		let base = BodyCapture {
			kind: "empty".into(),
			content_type: content_type.map(str::to_owned),
			size_bytes: None,
			truncated: false,
			value: None,
			note: None,
		};
		match input {
			BodyInput::Empty => base,
			BodyInput::Stream => BodyCapture {
				kind: "stream".into(),
				note: Some("Streaming body omitted.".into()),
				..base
			},
			BodyInput::Bytes([]) => base,
			BodyInput::Bytes(bytes) => {
				let text = content_type.is_some_and(|kind| {
					let kind = kind.to_lowercase();
					kind.starts_with("text/")
						|| ["json", "xml", "javascript", "x-www-form-urlencoded", "svg"]
							.iter()
							.any(|needle| kind.contains(needle))
				});
				if !text {
					return BodyCapture {
						kind: "binary".into(),
						size_bytes: Some(bytes.len()),
						note: Some("Binary body omitted.".into()),
						..base
					};
				}
				if bytes.len() > self.options.max_body_bytes {
					return BodyCapture {
						kind: if content_type.is_some_and(|kind| kind.contains("json") || kind.contains("x-www-form-urlencoded")) {
							"json".into()
						} else {
							"text".into()
						},
						size_bytes: Some(bytes.len()),
						truncated: true,
						..base
					};
				}
				self.body(
					BodyInput::Text(&String::from_utf8_lossy(bytes)),
					content_type,
				)
			}
			BodyInput::Text("") => base,
			BodyInput::Text(text) => {
				let json =
					if content_type.is_some_and(|kind| kind.contains("x-www-form-urlencoded")) {
						let mut form = Map::new();
						for (key, value) in url::form_urlencoded::parse(text.as_bytes()) {
							let key = key.into_owned();
							let value = Value::String(value.into_owned());
							if let Some(previous) = form.remove(&key) {
								let values = match previous {
									Value::Array(mut values) => {
										values.push(value);
										values
									}
									previous => vec![previous, value],
								};
								form.insert(key, Value::Array(values));
							} else {
								form.insert(key, value);
							}
						}
						Some(Value::Object(form))
					} else {
						let trimmed = text.trim();
						if content_type.is_some_and(|kind| kind.contains("json"))
							|| (trimmed.starts_with('{') && trimmed.ends_with('}'))
							|| (trimmed.starts_with('[') && trimmed.ends_with(']'))
						{
							serde_json::from_str(text).ok()
						} else {
							None
						}
					};
				if let Some(value) = json {
					return self.body(BodyInput::Json(&value), content_type);
				}
				let text = super::email::redact_text(text);
				let size = text.len();
				BodyCapture {
					kind: "text".into(),
					size_bytes: Some(size),
					truncated: size > self.options.max_body_bytes,
					value: Some(truncate(&text, self.options.max_body_bytes).into()),
					..base
				}
			}
			BodyInput::Json(Value::Null) => base,
			BodyInput::Json(value) => {
				let mut remaining = 2000;
				let value = sanitize(value, "", 0, &mut remaining);
				let encoded = value.to_string();
				let size = encoded.len();
				BodyCapture {
					kind: "json".into(),
					size_bytes: Some(size),
					truncated: size > self.options.max_body_bytes,
					value: Some(if size > self.options.max_body_bytes {
						truncate(&encoded, self.options.max_body_bytes).into()
					} else {
						value
					}),
					..base
				}
			}
		}
	}
}
/// Retrieves a case-insensitive content header without retaining any other raw header.
fn header<'a>(headers: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
	headers
		.iter()
		.find(|(key, _)| key.eq_ignore_ascii_case(name))
		.map(|(_, value)| value.as_str())
}
/// Bounds header values and removes credential/session headers before any destination sees them.
fn redact_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, Value> {
	headers
		.iter()
		.take(64)
		.map(|(key, value)| {
			let name = super::canonical_name(key);
			(
				key.clone(),
				if sensitive(&name) || credential_word(&name) || ["key", "auth", "signature"].iter().any(|word| name.contains(word)) {
					"[Redacted]".into()
				} else {
					truncate(value, 4096).into()
				},
			)
		})
		.collect()
}
/// Keeps ordinary query diagnostics while redacting token/password values at the request boundary.
fn redact_query(request: &Request) -> String {
	let Some(query) = &request.query else {
		return request.path.clone();
	};
	let values = url::form_urlencoded::parse(query.as_bytes()).map(|(key, value)| {
		let value = if sensitive(&key) {
			"[Redacted]".to_owned()
		} else {
			value.into_owned()
		};
		(key.into_owned(), value)
	});
	let mut encoder = url::form_urlencoded::Serializer::new(String::new());
	encoder.extend_pairs(values);
	format!("{}?{}", request.path, encoder.finish())
}
/// Applies a shared depth/property budget while recursively removing common secrets.
fn sanitize(value: &Value, key: &str, depth: usize, remaining: &mut usize) -> Value {
	let name = super::canonical_name(key);
	if sensitive(&name) || (value.is_string() || value.is_array()) && credential_word(&name) {
		return "[Redacted]".into();
	}
	if depth >= 12 && (value.is_array() || value.is_object()) {
		return "[Maximum depth reached]".into();
	}
	match value {
		Value::Object(values) => {
			let mut output = Map::new();
			for (key, value) in values {
				if *remaining == 0 {
					output.insert("[capture]".into(), "Property limit reached".into());
					break;
				}
				*remaining -= 1;
				output.insert(key.clone(), sanitize(value, key, depth + 1, remaining));
			}
			Value::Object(output)
		}
		Value::Array(values) => {
			let mut output = vec![];
			for value in values {
				if *remaining == 0 {
					output.push("[Capture limit reached]".into());
					break;
				}
				*remaining -= 1;
				output.push(sanitize(value, "", depth + 1, remaining));
			}
			Value::Array(output)
		}
		value => value.clone(),
	}
}

/// Protects credential-shaped names such as newPassword without masking numeric counts.
fn credential_word(name: &str) -> bool {
	["password", "passphrase", "secret", "token", "apikey", "privatekey", "authorization", "cookie"]
		.iter().any(|word| name.contains(word))
}

/// Normalizes separator/case variants for the reference's credential field policy.
fn sensitive(name: &str) -> bool {
	matches!(
		super::canonical_name(name).as_str(),
		"authorization"
			| "proxyauthorization"
			| "cookie"
			| "setcookie"
			| "password"
			| "passwd"
			| "passphrase"
			| "secret"
			| "clientsecret"
			| "credential"
			| "code"
			| "otp"
			| "twofactor"
			| "recoverycodes"
			| "challenge"
			| "token" | "accesstoken"
			| "refreshtoken"
			| "apikey"
			| "xapikey"
	)
}

/// Retains a complete UTF-8 prefix within the configured byte budget.
fn truncate(text: &str, max: usize) -> String {
	let mut end = text.len().min(max);
	while !text.is_char_boundary(end) {
		end -= 1;
	}
	text[..end].into()
}
