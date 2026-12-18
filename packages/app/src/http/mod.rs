//! Transport-independent HTTP contracts and route dispatch.
//!
//! HTTP adapters translate requests and responses at the process boundary.
//! Framework services and application handlers use only the types in this module.

mod browser_json;
mod errors;
pub use errors::{record_http_error, HttpErrorBoundary, HttpServerErrorContext};
mod lifetime;
pub use lifetime::{request_cancellation, RequestCancellation};
mod streaming;
pub use streaming::*;
mod pattern;
pub use pattern::{PathError, PathParameters, PathPattern};

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::server::App;
use crate::websocket::{Handler as WebSocketHandler, HandlerFuture, Socket};
use errors::ErrorRequest;
use lifetime::RequestLifetime;

/// Supported HTTP verbs for framework-owned routes.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Method {
	Get,
	Post,
	Put,
	Patch,
	Delete,
	Head,
	Options,
}

impl Method {
	/// Parses a standard HTTP verb without accepting arbitrary method strings.
	pub fn parse(value: &str) -> Option<Self> {
		match value {
			"GET" => Some(Self::Get),
			"POST" => Some(Self::Post),
			"PUT" => Some(Self::Put),
			"PATCH" => Some(Self::Patch),
			"DELETE" => Some(Self::Delete),
			"HEAD" => Some(Self::Head),
			"OPTIONS" => Some(Self::Options),
			_ => None,
		}
	}
}

/// Request data accepted by a framework route handler.
#[derive(Clone, Debug)]
pub struct Request {
	/// Transport-proven peer IP; user headers cannot supply or replace this identity.
	pub remote_address: Option<std::net::IpAddr>,
	/// Parsed method selected by the HTTP adapter.
	pub method: Method,
	/// URL path without the query string.
	pub path: String,
	/// Raw query string without the leading question mark.
	pub query: Option<String>,
	/// Lowercase header names and the values supplied by the transport adapter.
	pub headers: BTreeMap<String, String>,
	/// Request body after the adapter's configured size limit.
	pub body: Vec<u8>,
}

/// HTTP response independent of a concrete server implementation.
#[derive(Debug, Eq, PartialEq)]
pub struct Response {
	/// Status code returned to the client.
	pub status: u16,
	/// Response headers selected by the handler or framework.
	pub headers: BTreeMap<String, String>,
	/// Complete response body for this initial buffered route contract.
	pub body: Vec<u8>,
}

impl Response {
	/// Creates a text response with an explicit status.
	pub fn text(status: u16, body: impl Into<String>) -> Self {
		Self {
			status,
			headers: BTreeMap::from([("content-type".into(), "text/plain; charset=utf-8".into())]),
			body: body.into().into_bytes(),
		}
	}

	/// Creates a JSON response from an already serialized body.
	pub fn json(status: u16, body: impl Into<Vec<u8>>) -> Self {
		Self {
			status,
			headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
			body: body.into(),
		}
	}
}

/// A deliberately public route error. Internal failures should remain private.
#[derive(Debug)]
pub struct HttpError {
	/// Safe client-facing HTTP status in the 4xx range.
	pub status: u16,
	/// Safe client-facing message.
	pub message: String,
}

impl std::fmt::Display for HttpError {
	/// Formats the handler's own message for server-only diagnostics.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(&self.message)
	}
}
impl std::error::Error for HttpError {}

impl HttpError {
	/// Creates a client error; server errors cannot be exposed through this type.
	pub fn client(status: u16, message: impl Into<String>) -> Result<Self, &'static str> {
		if !(400..500).contains(&status) {
			return Err("public HTTP errors require a 4xx status");
		}
		Ok(Self {
			status,
			message: message.into(),
		})
	}
}

/// Future returned by a framework route handler.
pub type RouteFuture = Pin<Box<dyn Future<Output = Result<Response, HttpError>> + Send>>;

/// Framework route callback with explicit access to the application service hub.
pub type RouteHandler = Arc<dyn Fn(Request, Arc<App>) -> RouteFuture + Send + Sync>;

/// Pre-upgrade policy result carrying a safe HTTP refusal without accepting a socket.
pub type UpgradeFuture = Pin<Box<dyn Future<Output = Result<(), Response>> + Send>>;
/// Request-aware upgrade guard, independent from the transport adapter.
pub type UpgradeGuard = Arc<dyn Fn(Request, Arc<App>) -> UpgradeFuture + Send + Sync>;

/// An admitted upgrade whose handler owns any capacity reserved for the connection.
pub type PreparedUpgrade = Box<dyn FnOnce(Box<dyn Socket>) -> HandlerFuture + Send>;

/// Reserves resources before sending a successful HTTP upgrade response.
pub type PrepareUpgrade =
	Arc<dyn Fn(Request, Arc<App>) -> Result<PreparedUpgrade, Response> + Send + Sync>;

/// Selects how the adapter handles buffered input after the request head is admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BufferedBodyFormat {
	/// Passes bytes directly to the owner, including signed webhook and binary data.
	Raw,
	/// Checks application/json syntax before entering a buffered handler.
	Json,
}

/// Synchronous policy evaluated against the request head and matched route template.
type RequestAdmission = Arc<dyn Fn(&Request, Option<&str>) -> Result<BufferedBodyFormat, Response> + Send + Sync>;

/// A route registry shared by any supported HTTP transport adapter.
#[derive(Default)]
pub struct Router {
	routes: HashMap<(Method, String), RequestHandler>,
	patterns: Vec<PatternRoute>,
	websockets: HashMap<String, WebSocketHandler>,
	websocket_guards: HashMap<String, UpgradeGuard>,
	websocket_preparers: HashMap<String, PrepareUpgrade>,
	websocket_frame_limits: HashMap<String, usize>,
	fallback: Option<RouteHandler>,
	request_admission: Option<RequestAdmission>,
	error_boundary: Option<HttpErrorBoundary>,
	browser_json_formatting: bool,
}

/// One buffered or streamed route with validated named path segments.
struct PatternRoute {
	method: Method,
	path: String,
	pattern: PathPattern,
	shape: String,
	specificity: Vec<u8>,
	handler: RequestHandler,
}

pub(crate) enum RequestHandler {
	Buffered {
		handler: RouteHandler,
		body_limit: Option<usize>,
		secret_input: bool,
	},
	Streaming {
		handler: StreamingHandler,
		body_limit: Option<usize>,
		secret_input: bool,
	},
}

/// Request-body admission selected by the route that would actually dispatch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestBodyLimit {
	/// Maximum bytes collected before invoking a buffered handler.
	Buffered(usize),
	/// Maximum bytes the adapter may pass through a streaming handler's input.
	Streaming(usize),
}

enum RouteMatch<'a> {
	Found { handler: &'a RequestHandler, path: &'a str, parameters: Option<PathParameters> },
	MethodNotAllowed,
	Missing,
}

const PATH_PARAMETERS_KEY: &str = "db3.http.path_parameters";

/// Returns the named path segments of the current handler's request.
pub fn path_parameters(app: &App) -> Option<Arc<PathParameters>> {
	app.request_context().get(PATH_PARAMETERS_KEY)
}

/// Installs validated captures inside a fresh request context before running a handler.
fn bind_path_parameters(app: &App, parameters: Option<PathParameters>) -> Result<(), HttpError> {
	if let Some(values) = parameters {
		app.request_context().set(PATH_PARAMETERS_KEY, values).map_err(|_| HttpError {
			status: 500,
			message: "Request context unavailable".into(),
		})?;
	}
	Ok(())
}

impl Router {
	/// Creates an empty framework-owned route registry.
	pub fn new() -> Self {
		Self::default()
	}

	/// Enables the error boundary and browser JSON negotiation on this router.
	pub fn set_http_error_boundary(&mut self, boundary: HttpErrorBoundary) {
		self.error_boundary = Some(boundary);
		self.enable_browser_json_formatting();
	}

	/// Enables readable buffered JSON for direct browser page navigation.
	pub fn enable_browser_json_formatting(&mut self) {
		self.browser_json_formatting = true;
	}

	/// Installs a header-only policy for HTTP transports before they read or stream input.
	/// The policy receives a matched registration template, or None for unmatched requests.
	/// Transport adapters invoke it through admit_request_head. Socket upgrades use their own guard.
	pub fn set_request_admission<F>(&mut self, policy: F)
	where
		F: Fn(&Request, Option<&str>) -> Result<BufferedBodyFormat, Response> + Send + Sync + 'static,
	{
		self.request_admission = Some(Arc::new(policy));
	}

	/// Installs one application-owned route matcher inside the same isolated HTTP boundary.
	///
	/// Explicit framework routes and their method errors keep precedence. The
	/// fallback owns its own path matching and public 404/405 responses; callback
	/// setup receives fresh request/auth state exactly like an ordinary action.
	pub fn fallback<F, Fut>(&mut self, handler: F) -> Result<(), &'static str>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Response, HttpError>> + Send + 'static,
	{
		if self.fallback.is_some() { return Err("HTTP fallback is already registered"); }
		self.fallback = Some(Arc::new(move |request, app|Box::pin(handler(request,app))));
		Ok(())
	}

	/// Registers an exact path, named `:parameter` segments or a terminal `*remainder` for one method.
	pub fn route<F, Fut>(
		&mut self,
		method: Method,
		path: impl Into<String>,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Response, HttpError>> + Send + 'static,
	{
		let path = path.into();
		let handler: RouteHandler = Arc::new(move |request, app| Box::pin(handler(request, app)));
		self.routes_batch(vec![(method, path, handler)])
	}

	/// Registers a buffered route with its own inclusive request byte limit.
	pub fn route_with_body_limit<F, Fut>(
		&mut self,
		method: Method,
		path: impl Into<String>,
		body_limit: usize,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Response, HttpError>> + Send + 'static,
	{
		if body_limit == 0 {
			return Err("buffered body limit must be positive");
		}
		let handler: RouteHandler = Arc::new(move |request, app| Box::pin(handler(request, app)));
		self.register_routes([(
			method,
			path.into(),
			RequestHandler::Buffered { handler, body_limit: Some(body_limit), secret_input: false },
		)])
	}

	/// Registers a complete contribution batch only after every route passes validation.
	///
	/// A collision with existing HTTP routes, WebSocket endpoints or another batch
	/// entry leaves the registry unchanged. App composition can therefore fail
	/// before exposing only part of an app's actions.
	pub fn routes_batch(
		&mut self,
		routes: Vec<(Method, String, RouteHandler)>,
	) -> Result<(), &'static str> {
		self.register_routes(routes.into_iter().map(|(method, path, handler)| {
			(method, path, RequestHandler::Buffered { handler, body_limit: None, secret_input: false })
		}))
	}

	/// Shares collision checks and specificity ordering across both transport styles.
	pub(crate) fn register_routes(
		&mut self,
		routes: impl IntoIterator<Item = (Method, String, RequestHandler)>,
	) -> Result<(), &'static str> {
		let mut keys = std::collections::HashSet::new();
		let mut pattern_keys = std::collections::HashSet::new();
		let mut exact = Vec::new();
		let mut patterns = Vec::new();
		for (method, path, handler) in routes {
			if !path.starts_with('/') || path.contains('?') || path.contains('#') {
				return Err("route path must be an absolute path without query or fragment");
			}
			let key = (method, path.clone());
			if self.routes.contains_key(&key)
				|| self.websockets.contains_key(&path)
				|| !keys.insert(key.clone())
			{
				return Err("route method and path already registered");
			}
			if path.split('/').any(|segment| segment.starts_with([':', '*'])) {
				let pattern = PathPattern::new(path).map_err(|error| error.0)?;
				let shape = pattern.shape();
				if self.patterns.iter().any(|route| route.method == method && route.shape == shape)
					|| !pattern_keys.insert((method, shape.clone()))
				{
					return Err("route method and path pattern already registered");
				}
				patterns.push(PatternRoute { method, path: key.1, specificity: pattern.specificity(), pattern, shape, handler });
				continue;
			}
			exact.push((key, handler));
		}
		self.routes.extend(exact);
		if !patterns.is_empty() {
			self.patterns.extend(patterns);
			self.patterns.sort_by(|left, right| right.specificity.cmp(&left.specificity));
		}
		Ok(())
	}

	/// Registers a WebSocket path independently of the HTTP transport adapter.
	pub fn websocket<F, Fut>(
		&mut self,
		path: impl Into<String>,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(Box<dyn Socket>, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ()> + Send + 'static,
	{
		self.websocket_with_request(path, move |socket, app, _request| handler(socket, app))
	}

	/// Registers a socket handler with the original upgrade path, query and request headers.
	pub fn websocket_with_request<F, Fut>(
		&mut self,
		path: impl Into<String>,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(Box<dyn Socket>, Arc<App>, Request) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ()> + Send + 'static,
	{
		let path = path.into();
		if !path.starts_with('/') || path.contains('?') || path.contains('#') {
			return Err("WebSocket path must be an absolute path without query or fragment");
		}
		if self.websockets.contains_key(&path)
			|| self
				.routes
				.keys()
				.any(|(_, route_path)| route_path == &path)
		{
			return Err("WebSocket path already registered as a route");
		}
		let handler: WebSocketHandler = Arc::new(move |socket, app, request| -> HandlerFuture {
			Box::pin(handler(socket, app, request))
		});
		self.websockets.insert(path, handler);
		Ok(())
	}

	/// Attaches one pre-upgrade policy to an already registered socket endpoint.
	pub fn websocket_preflight<F, Fut>(&mut self, path: &str, guard: F) -> Result<(), &'static str>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), Response>> + Send + 'static,
	{
		if !self.websockets.contains_key(path) || self.websocket_guards.contains_key(path) {
			return Err("socket guard requires a unique registered endpoint");
		}
		self.websocket_guards.insert(
			path.to_owned(),
			Arc::new(move |request, app| Box::pin(guard(request, app))),
		);
		Ok(())
	}

	/// Returns a configured pre-upgrade policy for an HTTP transport adapter.
	pub fn websocket_guard(&self, path: &str) -> Option<UpgradeGuard> {
		self.websocket_guards.get(path).cloned()
	}

	/// Attaches a capacity reservation to a registered endpoint before its transport upgrade.
	/// Dropping the prepared handler after a failed upgrade releases the reserved resources.
	pub fn websocket_prepare<F>(&mut self, path: &str, prepare: F) -> Result<(), &'static str>
	where
		F: Fn(Request, Arc<App>) -> Result<PreparedUpgrade, Response> + Send + Sync + 'static,
	{
		if !self.websockets.contains_key(path) || self.websocket_preparers.contains_key(path) {
			return Err("socket preparation requires a unique registered endpoint");
		}
		self.websocket_preparers.insert(path.to_owned(), Arc::new(prepare));
		Ok(())
	}

	/// Returns the capacity reservation for a transport to invoke after preflight and before upgrade.
	pub fn websocket_preparer(&self, path: &str) -> Option<PrepareUpgrade> {
		self.websocket_preparers.get(path).cloned()
	}

	/// Sets the transport payload bound for an already registered endpoint.
	pub fn websocket_frame_limit(
		&mut self,
		path: &str,
		maximum: usize,
	) -> Result<(), &'static str> {
		if maximum == 0 || !self.websockets.contains_key(path) {
			return Err("socket frame limit requires a registered endpoint and positive size");
		}
		self.websocket_frame_limits.insert(path.into(), maximum);
		Ok(())
	}

	/// Reads one endpoint's transport payload bound without exposing implementation types.
	pub fn websocket_max_frame(&self, path: &str) -> Option<usize> {
		self.websocket_frame_limits.get(path).copied()
	}

	/// Registers a request/response stream on an exact path or named path pattern.
	pub fn stream_route<F, Fut>(
		&mut self,
		method: Method,
		path: impl Into<String>,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(StreamingRequest, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<StreamingResponse, HttpError>> + Send + 'static,
	{
		let handler: StreamingHandler = Arc::new(move |request, app| Box::pin(handler(request, app)));
		self.register_routes([(
			method,
			path.into(),
			RequestHandler::Streaming { handler, body_limit: None, secret_input: false },
		)])
	}
	/// Registers a streamed route with its own maximum request bytes, independent of buffered routes.
	pub fn stream_route_with_body_limit<F, Fut>(
		&mut self,
		method: Method,
		path: impl Into<String>,
		body_limit: usize,
		handler: F,
	) -> Result<(), &'static str>
	where
		F: Fn(StreamingRequest, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<StreamingResponse, HttpError>> + Send + 'static,
	{
		if body_limit == 0 {
			return Err("stream body limit must be positive");
		}
		let handler: StreamingHandler = Arc::new(move |request, app| Box::pin(handler(request, app)));
		self.register_routes([(
			method,
			path.into(),
			RequestHandler::Streaming { handler, body_limit: Some(body_limit), secret_input: false },
		)])
	}
	/// Allows adapters to select streaming before collecting a request body.
	pub fn has_stream_route(&self, method: Method, path: &str) -> bool {
		self.stream_body_limit(method, path, 0).is_some()
	}
	/// Resolves the request limit for a streaming route using the same specificity as dispatch.
	pub fn stream_body_limit(
		&self,
		method: Method,
		path: &str,
		default_limit: usize,
	) -> Option<usize> {
		match self.request_body_limit(method, path, default_limit) {
			RequestBodyLimit::Streaming(limit) => Some(limit),
			RequestBodyLimit::Buffered(_) => None,
		}
	}

	/// Applies an explicit route limit or the transport default using normal route precedence.
	pub fn request_body_limit(&self, method: Method, path: &str, default_limit: usize) -> RequestBodyLimit {
		selected_body_limit(self.resolve(method, path).ok().as_ref(), default_limit)
	}

	/// Selects the declared input privacy from the same route the request will dispatch.
	pub fn request_body_is_secret(&self, method: Method, path: &str) -> bool {
		matches!(self.resolve(method, path), Ok(RouteMatch::Found {
			handler: RequestHandler::Buffered { secret_input: true, .. }
				| RequestHandler::Streaming { secret_input: true, .. },
			..
		}))
	}

	/// Runs header admission and chooses the body policy using the same route precedence as dispatch.
	/// Adapters supply an empty body and call this before consuming any input bytes.
	pub fn admit_request_head(&self, head: &Request, default_limit: usize) -> Result<(RequestBodyLimit, BufferedBodyFormat), Response> {
		let route = self.resolve(head.method, &head.path).ok();
		let path = match &route {
			Some(RouteMatch::Found { path, .. }) => Some(*path),
			_ => None,
		};
		let format = match &self.request_admission {
			Some(policy) => policy(head, path)?,
			None => BufferedBodyFormat::Raw,
		};
		Ok((selected_body_limit(route.as_ref(), default_limit), format))
	}

	/// Produces a safe pre-dispatch failure for rejected buffered transport input.
	pub fn request_body_failure(&self, failure: StreamError) -> Response {
		if self.error_boundary.is_none() {
			return failure.request_response();
		}
		match failure {
			StreamError::Limit => protected_input_failure(413, "request_failed", "Request body is too large"),
			StreamError::Transport | StreamError::Closed => protected_input_failure(400, "bad_request", "Invalid request."),
		}
	}

	/// Validates the syntax of opted-in buffered JSON before application handlers execute.
	pub fn validate_buffered_body(&self, request: &Request, format: BufferedBodyFormat) -> Result<(), Response> {
		if format == BufferedBodyFormat::Raw {
			return Ok(());
		}
		let media_type = request.headers.get("content-type").and_then(|value| value.split(';').next());
		if !media_type.is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json")) {
			return Ok(());
		}
		let message = if request.body.is_empty() {
			"Body cannot be empty when content-type is set to 'application/json'"
		} else if std::str::from_utf8(&request.body).is_err()
			|| serde_json::from_slice::<serde::de::IgnoredAny>(&request.body).is_err()
		{
			"Body is not valid JSON but content-type is set to 'application/json'"
		} else {
			return Ok(());
		};
		Err(if self.error_boundary.is_some() {
			protected_input_failure(400, "bad_request", message)
		} else {
			StreamError::Transport.request_response()
		})
	}
	/// Dispatches streaming setup in a fresh scope and retains that scope during later body polls.
	pub async fn dispatch_stream(
		&self,
		request: StreamingRequest,
		app: Arc<App>,
	) -> Result<StreamingResponse, HttpError> {
		let matched = self.resolve(request.metadata.method, &request.metadata.path)
			.map_err(|error| HttpError { status: 400, message: error.0.into() })?;
		let RouteMatch::Found { handler: RequestHandler::Streaming { handler, .. }, parameters, .. } = matched else {
			return Err(HttpError {
				status: 404,
				message: "Not found".into(),
			});
		};
		let owner = Arc::clone(&app);
		let authentication = app.provided::<crate::auth::Auth>();
		let safety = self.error_boundary.as_ref().map(|boundary| (boundary, ErrorRequest::from_request(&request.metadata)));
		let lifetime = RequestLifetime::new();
		let initial_values = lifetime.initial_values();
		let setup = async move {
			let action = async {
				bind_path_parameters(&owner, parameters)?;
				handler(request, Arc::clone(&owner)).await
			};
			let mut response = if let Some((boundary, metadata)) = safety {
				boundary.streaming(&owner, metadata, action).await
			} else {
				action.await?
			};
			let body: ByteStream = match owner.provided::<crate::auth::Auth>() {
				Some(auth) => Box::pin(auth.bind_stream(response.body)),
				None => Box::pin(crate::auth::bind_empty_auth_stream(response.body)),
			};
			response.body = lifetime.track(Box::pin(owner.request_context().bind_stream(body)));
			Ok(response)
		};
		app.request_context()
			.run_with(&initial_values, async move {
				match authentication {
					Some(auth) => auth.run(setup).await,
					None => crate::auth::run_empty_auth_scope(setup).await,
				}
			})
			.await
	}

	/// Returns WebSocket paths and handlers for a transport adapter to mount.
	pub fn websocket_routes(&self) -> Vec<(String, WebSocketHandler)> {
		self.websockets
			.iter()
			.map(|(path, handler)| (path.clone(), Arc::clone(handler)))
			.collect()
	}

	/// Resolves exact routes first, then named routes by literal specificity.
	fn resolve(&self, method: Method, path: &str) -> Result<RouteMatch<'_>, PathError> {
		if let Some(((_, path), handler)) = self.routes.get_key_value(&(method, path.to_owned())) {
			return Ok(RouteMatch::Found { handler, path, parameters: None });
		}
		if self.routes.keys().any(|(_, exact)| exact == path) {
			return Ok(RouteMatch::MethodNotAllowed);
		}
		let mut known_path = false;
		for route in &self.patterns {
			if let Some(parameters) = route.pattern.captures(path)? {
				if route.method == method {
					return Ok(RouteMatch::Found { handler: &route.handler, path: &route.path, parameters: Some(parameters) });
				}
				known_path = true;
			}
		}
		if known_path { Ok(RouteMatch::MethodNotAllowed) } else { Ok(RouteMatch::Missing) }
	}

	/// Dispatches a request to its registered handler or returns a safe 404/405.
	pub async fn dispatch(&self, request: Request, app: Arc<App>) -> Response {
		let (handler, parameters) = match self.resolve(request.method, &request.path) {
			Ok(RouteMatch::Found { handler: RequestHandler::Buffered { handler, body_limit, .. }, parameters, .. }) => {
				if body_limit.is_some_and(|limit| request.body.len() > limit) {
					return self.request_body_failure(StreamError::Limit);
				}
				(Some(handler), parameters)
			}
			Ok(RouteMatch::Missing) => (self.fallback.as_ref(), None),
			Ok(_) => return Response::text(405, "Method not allowed"),
			Err(error) => return Response::text(400, error.0),
		};
		if let Some(handler) = handler {
			let navigation = if self.browser_json_formatting {
				browser_json::navigation(&request)
			} else {
				None
			};
			let handler_app = Arc::clone(&app);
			let authentication = app.provided::<crate::auth::Auth>();
			let safety = self.error_boundary.as_ref().map(|boundary| (boundary, ErrorRequest::from_request(&request)));
			let lifetime = RequestLifetime::new();
			let initial_values = lifetime.initial_values();
			let operation = async move {
				let action = async {
					bind_path_parameters(&handler_app, parameters)?;
					handler(request, Arc::clone(&handler_app)).await
				};
				if let Some((boundary, metadata)) = safety {
					return boundary.buffered(&handler_app, metadata, action).await;
				}
				match action.await {
					Ok(response) => response,
					Err(error) => Response::text(error.status, error.message),
				}
			};
			let mut response = app
				.request_context()
				.run_with(&initial_values, async move {
					match authentication {
						Some(auth) => auth.run(operation).await,
						None => crate::auth::run_empty_auth_scope(operation).await,
					}
				})
				.await;
			if let Some(navigate) = navigation {
				browser_json::format_response(&mut response, navigate);
			}
			return response;
		}
		Response::text(404, "Not found")
	}
}

/// Selects the registered handler's budget or inherits the transport default.
fn selected_body_limit(matched: Option<&RouteMatch<'_>>, default_limit: usize) -> RequestBodyLimit {
	match matched {
		Some(RouteMatch::Found { handler: RequestHandler::Buffered { body_limit, .. }, .. }) => {
			RequestBodyLimit::Buffered(body_limit.unwrap_or(default_limit))
		}
		Some(RouteMatch::Found { handler: RequestHandler::Streaming { body_limit, .. }, .. }) => {
			RequestBodyLimit::Streaming(body_limit.unwrap_or(default_limit))
		}
		_ => RequestBodyLimit::Buffered(default_limit),
	}
}

/// Encodes a parser rejection without private input or server-error references.
fn protected_input_failure(status: u16, code: &str, message: &str) -> Response {
	let mut response = Response::json(status, serde_json::json!({"error":code,"message":message}).to_string());
	response.headers.insert("cache-control".into(), "no-store".into());
	response.headers.insert("x-content-type-options".into(), "nosniff".into());
	response
}

/// Registers the framework's health endpoint without importing an HTTP server.
pub fn register_health_route(router: &mut Router) -> Result<(), &'static str> {
	router.route(Method::Get, "/health", |_request, app| async move {
		let report = app.health().report().await;
		let status = if report.healthy() { 200 } else { 503 };
		let mut response = Response::json(status, report.to_json().to_string());
		response
			.headers
			.insert("cache-control".into(), "no-store".into());
		Ok(response)
	})
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/streaming.rs"]
mod streaming_tests;

#[cfg(test)]
#[path = "tests/errors.rs"]
mod error_tests;

#[cfg(test)]
#[path = "tests/browser_json.rs"]
mod browser_json_tests;
