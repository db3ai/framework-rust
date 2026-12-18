//! Axum transport for framework-owned HTTP route contracts.

pub mod browser_capture;
pub mod browser_proxy;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Extension, OriginalUri, Request as AxumRequest, State};
use axum::http::{header::CONTENT_LENGTH, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response as AxumResponse;
use axum::routing::any;
use axum::Router as AxumRouter;
use db3_app::apps::{HostLease, ManagedHost};
use db3_app::http::{
	Method, PreparedUpgrade, Request, RequestBodyLimit, Response, Router, StreamError, StreamingRequest,
};
use db3_app::logging::{HttpExchangeMonitor, RequestLog};
use db3_app::queue::Cancellation;
use db3_app::websocket::{Message, Socket, SocketFuture};
use db3_app::App;
use futures_util::{Stream, StreamExt, TryStreamExt};
use tower::ServiceExt;

/// Maximum buffered request size accepted by the initial route contract.
pub const DEFAULT_BODY_LIMIT: usize = 1024 * 1024;

/// Shared state attached to the Axum router for request dispatch.
#[derive(Clone)]
struct AdapterState {
	app: Arc<App>,
	routes: Arc<Router>,
	body_limit: usize,
}

/// Keeps a managed generation admitted until its socket or streaming response ends.
type ManagedLease = Arc<HostLease<AxumRouter>>;

/// Builds an Axum router that delegates application behavior to `db3-app`.
///
/// The returned router can be served by Axum or composed with transport-owned
/// routes. The framework's route registry remains independent of Axum types.
pub fn axum_router(app: Arc<App>, routes: Router, body_limit: usize) -> AxumRouter {
	let socket_routes = routes.websocket_routes();
	let state = AdapterState {
		app,
		routes: Arc::new(routes),
		body_limit,
	};
	let mut router = AxumRouter::new();
	for (path, handler) in socket_routes {
		let guard = state.routes.websocket_guard(&path);
		let prepare = state.routes.websocket_preparer(&path);
		let maximum_frame = state.routes.websocket_max_frame(&path).unwrap_or(65_536);
		router = router.route(
			&path,
			any(
				move |State(state): State<AdapterState>,
				      upgrade: WebSocketUpgrade,
				      peer: Option<axum::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>>,
				      lease: Option<Extension<ManagedLease>>,
				      headers: HeaderMap,
				      OriginalUri(uri): OriginalUri| {
					let handler = Arc::clone(&handler);
					let guard = guard.clone();
					let prepare = prepare.clone();
					async move {
						let request = Request {
							remote_address: peer.map(|axum::Extension(axum::extract::ConnectInfo(peer))| peer.ip()),
							method: Method::Get,
							path: uri.path().into(),
							query: uri.query().map(str::to_owned),
							headers: request_headers(&headers),
							body: vec![],
						};
						if let Some(guard) = guard {
							if let Err(response) =
								guard(request.clone(), Arc::clone(&state.app)).await
							{
								return into_axum(response);
							}
						}
						let app = Arc::clone(&state.app);
						let ready: PreparedUpgrade = if let Some(prepare) = prepare {
							match prepare(request, Arc::clone(&app)) {
								Ok(ready) => ready,
								Err(response) => return into_axum(response),
							}
						} else {
							let app = Arc::clone(&app);
							Box::new(move |socket| handler(socket, app, request))
						};
						upgrade
							.max_message_size(maximum_frame)
							.max_frame_size(maximum_frame)
							.on_upgrade(move |socket| async move {
								let _lease = lease;
								app.request_context().run(ready(Box::new(AxumSocket(socket)))).await;
							})
					}
				},
			),
		);
	}
	let app = Arc::clone(&state.app);
	router.fallback(dispatch)
		.layer(axum::middleware::from_fn_with_state(app, trace_request))
		.with_state(state)
}

/// Correlates requests, framework errors and transport completion without consuming streams.
async fn trace_request(
	State(app): State<Arc<App>>,
	request: AxumRequest,
	next: axum::middleware::Next,
) -> AxumResponse {
	let Ok(log) = app.log() else {
		return next.run(request).await;
	};
	let trace = RequestLog::start(log, request.method().as_str(), request.uri().path());
	let response = trace.scope(next.run(request)).await;
	trace.complete(response.status().as_u16());
	response
}

/// Preserves application headers and marks ambiguous Origins for exact origin policies.
fn request_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
	let mut values = BTreeMap::new();
	for (name, value) in headers {
		if let Ok(value) = value.to_str() {
			values
				.entry(name.as_str().to_owned())
				.or_insert_with(|| value.to_owned());
		}
	}
	let mut origins = headers.get_all("origin").iter();
	if let Some(origin) = origins.next() {
		let single_origin = origin.to_str().ok().filter(|_| origins.next().is_none());
		values.insert("origin".into(), single_origin.unwrap_or_default().into());
	}
	values
}

/// Translates one Axum WebSocket to the framework's transport-neutral socket.
struct AxumSocket(WebSocket);

impl Socket for AxumSocket {
	/// Reads one Axum message into the framework's message contract.
	fn receive(&mut self) -> SocketFuture<'_, Option<Message>> {
		Box::pin(async {
			match self.0.recv().await {
				None => Ok(None),
				Some(Err(error)) => match error.into_inner().downcast::<tungstenite::Error>() {
					Ok(error) if matches!(
						*error,
						tungstenite::Error::Capacity(tungstenite::error::CapacityError::MessageTooLong { .. })
					) => Ok(Some(Message::CloseCode(1009))),
					Ok(error) => Err(error.to_string()),
					Err(error) => Err(error.to_string()),
				},
				Some(Ok(message)) => Ok(Some(match message {
					AxumMessage::Text(value) => Message::Text(value.to_string()),
					AxumMessage::Binary(value) => Message::Binary(value.to_vec()),
					AxumMessage::Ping(value) => Message::Ping(value.to_vec()),
					AxumMessage::Pong(value) => Message::Pong(value.to_vec()),
					AxumMessage::Close(_) => Message::Close,
				})),
			}
		})
	}

	/// Writes one framework message through the Axum connection.
	fn send(&mut self, message: Message) -> SocketFuture<'_, ()> {
		Box::pin(async {
			let message = match message {
				Message::Text(value) => AxumMessage::Text(value.into()),
				Message::Binary(value) => AxumMessage::Binary(value.into()),
				Message::Ping(value) => AxumMessage::Ping(value.into()),
				Message::Pong(value) => AxumMessage::Pong(value.into()),
				Message::Close => AxumMessage::Close(None),
				Message::CloseCode(code) => {
					AxumMessage::Close(Some(axum::extract::ws::CloseFrame {
						code,
						reason: "".into(),
					}))
				}
			};
			self.0
				.send(message)
				.await
				.map_err(|error| error.to_string())
		})
	}
}

/// Converts one Axum request to the framework contract and dispatches it.
async fn dispatch(State(state): State<AdapterState>, request: AxumRequest) -> AxumResponse {
	let remote_address=request.extensions().get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|peer|peer.0.ip());
	let method = match Method::parse(request.method().as_str()) {
		Some(method) => method,
		None => return into_axum(Response::text(405, "Method not allowed")),
	};
	let mut input = Request {
		remote_address,
		method,
		path: request.uri().path().to_owned(),
		query: request.uri().query().map(str::to_owned),
		headers: request_headers(request.headers()),
		body: Vec::new(),
	};
	let (body_limit, format) = match state.routes.admit_request_head(&input, state.body_limit) {
		Ok(admission) => admission,
		Err(refusal) => return into_axum(refusal),
	};
	let body_limit = match body_limit {
		RequestBodyLimit::Buffered(limit) => limit,
		RequestBodyLimit::Streaming(limit) => return dispatch_stream(state, request, input, limit).await,
	};
	let declared = request.headers().get(CONTENT_LENGTH)
		.and_then(|header| header.to_str().ok())
		.and_then(|length| length.parse::<u64>().ok());
	if declared.is_some_and(|length| length > body_limit as u64) {
		return into_axum(state.routes.request_body_failure(StreamError::Limit));
	}
	input.body = match bounded_body(request.into_body(), body_limit).try_fold(Vec::new(), |mut body, chunk| async move {
		body.extend_from_slice(&chunk);
		Ok(body)
	}).await {
		Ok(body) => body,
		Err(error) => return into_axum(state.routes.request_body_failure(error)),
	};
	if let Err(refusal) = state.routes.validate_buffered_body(&input, format) {
		return into_axum(refusal);
	}
	let response = if let Some(monitor) = state.app.provided::<HttpExchangeMonitor>() {
		monitor.dispatch(&state.routes, input, state.app).await
	} else {
		state.routes.dispatch(input, state.app).await
	};
	into_axum(response)
}

/// Pulls at most the selected number of bytes and drops the input on its first failure.
fn bounded_body(body: Body, limit: usize) -> impl Stream<Item = Result<Bytes, StreamError>> {
	futures_util::stream::try_unfold((body.into_data_stream(), limit), |(mut body, remaining)| async move {
		let Some(chunk) = body.next().await else { return Ok(None); };
		let chunk = chunk.map_err(|_| StreamError::Transport)?;
		let remaining = remaining.checked_sub(chunk.len()).ok_or(StreamError::Limit)?;
		Ok(Some((chunk, (body, remaining))))
	})
}

/// Dispatches a streamed request without buffering it or taking over application authorization.
async fn dispatch_stream(state: AdapterState, request: AxumRequest, metadata: Request, limit: usize) -> AxumResponse {
	let lease = request.extensions().get::<ManagedLease>().cloned();
	let stream_log = state.app.provided::<HttpExchangeMonitor>()
		.zip(state.app.log().ok())
		.map(|(monitor, log)| (monitor, log, metadata.clone()));
	let chunks = bounded_body(request.into_body(), limit).map_ok(|chunk| chunk.to_vec());
	match state.routes.dispatch_stream(StreamingRequest {
		metadata,
		body: Box::pin(chunks),
	}, Arc::clone(&state.app)).await {
		Ok(response) => {
			if let Some((monitor, log, metadata)) = stream_log {
				let secret_input = state.routes.request_body_is_secret(metadata.method, &metadata.path);
				let _ = monitor.log_stream_with_input_privacy(
					&log, &metadata, response.status, &response.headers, secret_input,
				);
			}
			let stream = response.body.map(move |chunk| {
				let _keep_alive = &lease;
				chunk
			});
			let mut output = AxumResponse::new(Body::from_stream(stream));
			*output.status_mut() = StatusCode::from_u16(response.status)
				.unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
			for (name, value) in response.headers {
				if let (Ok(name), Ok(value)) = (
					HeaderName::from_bytes(name.as_bytes()),
					HeaderValue::from_str(&value),
				) {
					output.headers_mut().insert(name, value);
				}
			}
			output
		}
		Err(error) => into_axum(Response::text(error.status, error.message)),
	}
}

/// Converts a framework response into Axum's transport response.
fn into_axum(response: Response) -> AxumResponse {
	let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
	let mut output = AxumResponse::new(Body::from(response.body));
	*output.status_mut() = status;
	for (name, value) in response.headers {
		if let (Ok(name), Ok(value)) = (
			HeaderName::from_bytes(name.as_bytes()),
			HeaderValue::from_str(&value),
		) {
			output.headers_mut().insert(name, value);
		}
	}
	output
}

#[cfg(test)]
mod tests;

/// Provides a stable transport fallback that admits the current application generation.
/// The host mounts authorized control routes ahead of this fallback.
pub fn managed_router(host: Arc<ManagedHost<AxumRouter>>) -> AxumRouter {
	AxumRouter::new().fallback(managed_dispatch).with_state(host)
}

/// Dispatches one admitted operation and transfers its lease into long-lived transport work.
async fn managed_dispatch(
	State(host): State<Arc<ManagedHost<AxumRouter>>>,
	mut request: AxumRequest,
) -> AxumResponse {
	let Ok(lease) = host.acquire() else {
		let mut response = Response::json(503, br#"{"message":"Apps are changing. Try again shortly."}"#.to_vec());
		response.headers.insert("cache-control".into(), "no-store".into());
		return into_axum(response);
	};
	let lease = Arc::new(lease);
	request.extensions_mut().insert(lease.clone());
	match lease.service().clone().oneshot(request).await {
		Ok(response) => response,
		Err(never) => match never {},
	}
}

/// Serves framework routes and upgrades with cooperative transport shutdown.
pub async fn serve(
	listener: tokio::net::TcpListener,
	app: Arc<App>,
	routes: Router,
	body_limit: usize,
	stop: Cancellation,
) -> std::io::Result<()> {
	serve_router(listener, axum_router(app, routes, body_limit), stop).await
}

/// Serves a composed Axum router with the same peer metadata and cooperative shutdown.
pub async fn serve_router(
	listener: tokio::net::TcpListener,
	router: AxumRouter,
	stop: Cancellation,
) -> std::io::Result<()> {
	let router = router.layer(axum::middleware::from_fn_with_state(stop.clone(), admit_request));
	axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>())
		.with_graceful_shutdown(async move { stop.cancelled().await })
		.await
}

/// Refuses new handlers while transport tasks are observing shutdown on existing connections.
async fn admit_request(
	State(stop): State<Cancellation>,
	request: AxumRequest,
	next: axum::middleware::Next,
) -> AxumResponse {
	if stop.is_cancelled() {
		let mut response = Response::json(503, br#"{"message":"The server is shutting down."}"#.to_vec());
		response.headers.insert("cache-control".into(), "no-store".into());
		return into_axum(response);
	}
	next.run(request).await
}
