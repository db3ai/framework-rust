//! Server-only HTTP diagnostics and response replacement before headers are committed.

use super::{HttpError, Method, Request, Response, StreamingResponse};
use crate::App;
use crate::logging::Level;
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use std::any::Any;
use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

const PRIVATE_FAILURE: &str = "db3.http.private_failure";
const PUBLIC_FAILURE: &str = "Unexpected server error";
const MAX_EVIDENCE: usize = 16 * 1024;
type Failure = Arc<dyn Error + Send + Sync>;
type Observer = Arc<dyn Fn(&HttpServerErrorContext) -> Result<(), String> + Send + Sync>;

struct PrivateFailure(Failure);

/// Server-only evidence associated with a response reference.
pub struct HttpServerErrorContext {
	/// Framework-validated request method.
	pub method: Method,
	/// Request path, without the query string.
	pub path: String,
	/// Status selected by the boundary.
	pub status_code: u16,
	/// ULID shared with the client and server log.
	pub reference: String,
	/// Original exception or an explicit response marker.
	pub error: Arc<dyn Error + Send + Sync>,
	/// Bounded detail from an explicitly buffered failure.
	pub response_body: Option<String>,
}

/// Explicitly installs framework diagnostics and production-safe 5xx replies.
pub struct HttpErrorBoundary {
	development: bool,
	observe: Option<Observer>,
}

/// Records an original internal error before an application maps its response.
///
/// The scope belongs only to the current HTTP action. An installed boundary
/// keeps the captured failure private, even if a nested mapper returns a 2xx or 4xx.
pub fn record_http_error(app: &App, error: impl Into<Box<dyn Error + Send + Sync>>) {
	if recorded_failure(app).is_none() {
		let failure = PrivateFailure(Arc::from(error.into()));
		let _ = app.request_context().set(PRIVATE_FAILURE, failure);
	}
}

pub(super) struct ErrorRequest {
	method: Method,
	path: String,
}

impl ErrorRequest {
	/// Captures only method and path for correlating a later response.
	pub(super) fn from_request(request: &Request) -> Self {
		Self {
			method: request.method,
			path: request.path.clone(),
		}
	}
}

impl HttpErrorBoundary {
	/// Enables public diagnostics only in a named development environment.
	pub fn new(environment: &str) -> Self {
		Self {
			development: matches!(
				environment.trim().to_ascii_lowercase().as_str(),
				"dev" | "develop" | "development" | "local" | "test"
			),
			observe: None,
		}
	}

	/// Adds a server-only support observer whose failure cannot change the response.
	pub fn with_observer(
		mut self,
		observe: impl Fn(&HttpServerErrorContext) -> Result<(), String> + Send + Sync + 'static,
	) -> Self {
		self.observe = Some(Arc::new(observe));
		self
	}

	/// Finishes buffered dispatch while the original request scope is active.
	pub(super) async fn buffered(
		&self,
		app: &App,
		request: ErrorRequest,
		future: impl Future<Output = Result<Response, HttpError>>,
	) -> Response {
		let result = recover_action(future).await;
		match result {
			Ok(response) => self.finish(app, request, response, None),
			Err(error) => {
				let status = if (400..600).contains(&error.status) {
					error.status
				} else {
					500
				};
				let response = Response::text(status, error.message.clone());
				self.finish(
					app,
					request,
					response,
					(status >= 500).then(|| Arc::new(error) as Failure),
				)
			}
		}
	}

	/// Protects a failure known before stream commitment and leaves pending success bodies unbuffered.
	pub(super) async fn streaming(
		&self,
		app: &App,
		request: ErrorRequest,
		future: impl Future<Output = Result<StreamingResponse, HttpError>>,
	) -> StreamingResponse {
		let mut response = match recover_action(future).await {
			Ok(response) => response,
			Err(error) => {
				let status = if (400..600).contains(&error.status) {
					error.status
				} else {
					500
				};
				let response = Response::text(status, error.message.clone());
				return StreamingResponse::buffered(self.finish(
					app,
					request,
					response,
					(status >= 500).then(|| Arc::new(error) as Failure),
				));
			}
		};
		if !(100..600).contains(&response.status) {
			response.status = 500;
		}
		let failure = recorded_failure(app);
		if (500..600).contains(&response.status) || failure.is_some() {
			let status = if (500..600).contains(&response.status) {
				response.status
			} else {
				500
			};
			let reference = self.record(app, request, status, failure.clone(), None);
			if self.development && failure.is_none() {
				return response;
			}
			let mut replacement = Response {
				status,
				headers: response.headers,
				body: Vec::new(),
			};
			self.replace(&mut replacement, &reference, failure.as_deref());
			return StreamingResponse::buffered(replacement);
		}
		let first = catch_unwind(AssertUnwindSafe(|| response.body.next().now_or_never()));
		let cause = recorded_failure(app).or_else(|| match &first {
			Err(panic) => Some(Arc::new(panic_error(panic.as_ref())) as Failure),
			Ok(Some(Some(Err(error)))) => Some(Arc::new(error.clone()) as Failure),
			_ => None,
		});
		if let Some(error) = cause {
			let details = Response {
				status: 500,
				headers: response.headers,
				body: Vec::new(),
			};
			return StreamingResponse::buffered(self.finish(app, request, details, Some(error)));
		}
		match first {
			Ok(Some(Some(Ok(first)))) => {
				response.body =
					Box::pin(futures_util::stream::once(async { Ok(first) }).chain(response.body));
				response
			}
			Ok(Some(None)) => {
				response.body = Box::pin(futures_util::stream::empty());
				response
			}
			_ => response,
		}
	}

	/// Replaces 5xx bodies even if the handler returned an explicit response.
	fn finish(
		&self,
		app: &App,
		request: ErrorRequest,
		mut response: Response,
		thrown: Option<Failure>,
	) -> Response {
		if !(100..600).contains(&response.status) {
			response.status = 500;
		}
		let failure = recorded_failure(app).or(thrown);
		if !(500..600).contains(&response.status) {
			if failure.is_none() {
				return response;
			}
			response.status = 500;
		}
		let body = failure.is_none().then(|| evidence(&response.body));
		let reference = self.record(app, request, response.status, failure.clone(), body);
		if !self.development || failure.is_some() {
			self.replace(&mut response, &reference, failure.as_deref());
		}
		response
	}

	/// Encodes the boundary-owned JSON and removes headers tied to the replaced bytes.
	fn replace(
		&self,
		response: &mut Response,
		reference: &str,
		failure: Option<&(dyn Error + Send + Sync)>,
	) {
		let message = if self.development {
			failure.map_or_else(|| PUBLIC_FAILURE.to_owned(), |error| diagnostic(error))
		} else {
			PUBLIC_FAILURE.into()
		};
		response.headers.retain(|name, _| {
			!matches!(
				name.to_ascii_lowercase().as_str(),
				"content-type"
					| "content-length"
					| "content-encoding"
					| "content-range"
					| "content-disposition"
					| "etag" | "digest"
					| "content-digest"
					| "content-md5"
					| "trailer" | "transfer-encoding"
					| "cache-control"
			)
		});
		response
			.headers
			.insert("content-type".into(), "application/json".into());
		response
			.headers
			.insert("cache-control".into(), "no-store".into());
		response.body =
			json!({ "error": "server_error", "message": message, "reference": reference })
				.to_string()
				.into_bytes();
	}

	/// Records one failure with its original cause and isolates the optional observer.
	fn record(
		&self,
		app: &App,
		request: ErrorRequest,
		status: u16,
		error: Option<Failure>,
		body: Option<String>,
	) -> String {
		let reference = ulid::Ulid::new().to_string();
		let record = HttpServerErrorContext {
			method: request.method,
			path: request.path,
			status_code: status,
			reference: reference.clone(),
			error: error.unwrap_or_else(|| {
				Arc::new(HttpError {
					status,
					message: format!("HTTP {status} response"),
				})
			}),
			response_body: body,
		};
		log_failure(
			app,
			"Request failed with server error",
			BTreeMap::from([
				("reference".into(), json!(reference)),
				("requestPath".into(), json!(record.path)),
				(
					"requestMethod".into(),
					json!(format!("{:?}", record.method).to_ascii_uppercase()),
				),
				("statusCode".into(), json!(record.status_code)),
				("err".into(), json!(diagnostic(record.error.as_ref()))),
				("responseBody".into(), json!(record.response_body)),
			]),
		);
		if let Some(observe) = &self.observe {
			let result = catch_unwind(AssertUnwindSafe(|| observe(&record)));
			if !matches!(result, Ok(Ok(()))) {
				log_failure(
					app,
					"Server error observer failed",
					BTreeMap::from([("reference".into(), json!(reference))]),
				);
			}
		}
		reference
	}
}

/// Reads the first surviving internal cause from the active request scope.
fn recorded_failure(app: &App) -> Option<Failure> {
	app.request_context()
		.get::<PrivateFailure>(PRIVATE_FAILURE)
		.map(|error| Arc::clone(&error.0))
}

/// Keeps source-chain diagnostics while bounding their serialized size.
fn diagnostic(error: &dyn Error) -> String {
	let mut message = error.to_string();
	let mut source = error.source();
	for _ in 0..4 {
		let Some(error) = source else { break };
		message.push_str(": ");
		message.push_str(&error.to_string());
		source = error.source();
	}
	evidence(message.as_bytes())
}

/// Retains a bounded body for the private support record.
fn evidence(bytes: &[u8]) -> String {
	String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_EVIDENCE)]).into_owned()
}

/// Formats the existing transport's fallback diagnostics without writing to the response.
fn log_failure(app: &App, message: &str, fields: BTreeMap<String, Value>) {
	if let Ok(log) = app.log() {
		let _ = log.write(Level::Error, message, fields);
	} else {
		eprintln!("{}", json!({ "message": message, "fields": fields }));
	}
}

/// Converts a pre-response panic into the same private failure path as a returned error.
async fn recover_action<T>(
	future: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
	match AssertUnwindSafe(future).catch_unwind().await {
		Ok(result) => result,
		Err(panic) => Err(panic_error(panic.as_ref())),
	}
}

/// Retains a textual panic as a private error without formatting an arbitrary panic payload.
fn panic_error(panic: &(dyn Any + Send)) -> HttpError {
	let message = panic
		.downcast_ref::<String>()
		.map(String::as_str)
		.or_else(|| panic.downcast_ref::<&str>().copied())
		.unwrap_or("Request handler panicked");
	HttpError {
		status: 500,
		message: message.to_owned(),
	}
}
