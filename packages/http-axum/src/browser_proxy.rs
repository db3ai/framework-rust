//! Authenticated Chromium proxy using the framework's checked network connector.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::http::{
	HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, Version, header,
};
use db3_app::network::{
	BrowserOrigin, BrowserProxyCredentials, BrowserProxySettings, NetworkError, assert_public_url,
	connect_browser_destination,
};
use db3_app::queue::Cancellation;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, Sleep};

/// An observer of refused destinations called by the connection guard.
pub type BrowserBlockObserver = Arc<dyn Fn(&str, NetworkError) + Send + Sync>;

/// Immutable host-selected policy for one isolated Chromium context.
pub struct BrowserProxyOptions {
	/// Allows local destinations for an explicitly trusted development context.
	pub allow_private: bool,
	pub allowed_origin: Option<BrowserOrigin>,
	/// Closes connections after this period without progress in either direction.
	pub idle_timeout: Duration,
	pub on_blocked: Option<BrowserBlockObserver>,
}

impl Default for BrowserProxyOptions {
	/// Uses the public-only policy and a thirty-second inactivity limit.
	fn default() -> Self {
		Self {
			allow_private: false,
			allowed_origin: None,
			idle_timeout: Duration::from_secs(30),
			on_blocked: None,
		}
	}
}

/// A separate loopback proxy owned by one browser context.
pub struct BrowserProxy {
	state: Arc<ProxyState>,
	server: Option<JoinHandle<()>>,
}

type ProxyTask = Pin<Box<dyn Future<Output = ()> + Send>>;

struct ProxyState {
	policy: BrowserProxyOptions,
	credentials: BrowserProxyCredentials,
	cancellation: Cancellation,
	tasks: mpsc::UnboundedSender<ProxyTask>,
}

impl BrowserProxy {
	/// Binds a fresh loopback endpoint and starts accepting authenticated browser requests.
	pub async fn start(policy: BrowserProxyOptions) -> Result<Self, NetworkError> {
		if policy.idle_timeout.is_zero() {
			return Err(NetworkError::InvalidUrl);
		}
		let listener = TcpListener::bind(("127.0.0.1", 0))
			.await
			.map_err(|_| NetworkError::Transport)?;
		let endpoint = listener.local_addr().map_err(|_| NetworkError::Transport)?;
		let (tasks, pending) = mpsc::unbounded_channel();
		let state = Arc::new(ProxyState {
			policy,
			credentials: BrowserProxyCredentials::new(endpoint)?,
			cancellation: Cancellation::new(),
			tasks,
		});
		let server = tokio::spawn(run(listener, state.clone(), pending));
		Ok(Self {
			state,
			server: Some(server),
		})
	}

	/// Supplies the credentials to the trusted caller that creates the browser context.
	pub fn settings(&self) -> &BrowserProxySettings {
		self.state.credentials.settings()
	}

	/// Waits for the listener and its active requests and tunnels to close.
	pub async fn close(mut self) {
		self.state.cancellation.cancel();
		if let Some(server) = self.server.take() {
			let _ = server.await;
		}
	}
}

impl Drop for BrowserProxy {
	/// Signals shutdown when a failed or cancelled browser operation drops the owner.
	fn drop(&mut self) {
		self.state.cancellation.cancel();
	}
}

/// Owns the inbound connections and all upstream drivers until proxy shutdown.
async fn run(
	listener: TcpListener,
	state: Arc<ProxyState>,
	mut pending: mpsc::UnboundedReceiver<ProxyTask>,
) {
	let mut connections = JoinSet::new();
	loop {
		tokio::select! {
			biased;
			_ = state.cancellation.cancelled() => break,
			Some(_) = connections.join_next(), if !connections.is_empty() => {},
			Some(task) = pending.recv() => { connections.spawn(task); },
			accepted = listener.accept() => match accepted {
				Ok((stream, _)) => { connections.spawn(serve_socket(state.clone(), stream)); },
				Err(_) => break,
			},
		}
	}
	drop(listener);
	drop(pending);
	connections.shutdown().await;
}

/// Processes proxy HTTP messages and leaves only authenticated CONNECT upgrades enabled.
async fn serve_socket(state: Arc<ProxyState>, stream: TcpStream) {
	let stream = TokioIo::new(IdleSocket::new(stream, state.policy.idle_timeout));
	let deadline = state.policy.idle_timeout;
	let _ = hyper::server::conn::http1::Builder::new()
		.timer(TokioTimer::new())
		.header_read_timeout(deadline)
		.serve_connection(
			stream,
			service_fn(move |request| serve_request(state.clone(), request)),
		)
		.with_upgrades()
		.await;
}

/// Requires the owned browser credential before interpreting the request destination.
async fn serve_request(
	state: Arc<ProxyState>,
	request: Request<Incoming>,
) -> Result<Response<Body>, NetworkError> {
	let mut credentials = request
		.headers()
		.get_all(header::PROXY_AUTHORIZATION)
		.iter();
	let accepted = credentials
		.next()
		.is_some_and(|value| state.credentials.accepts(value.as_bytes()))
		&& credentials.next().is_none();
	if !accepted {
		let mut response = Response::new(Body::empty());
		*response.status_mut() = StatusCode::PROXY_AUTHENTICATION_REQUIRED;
		response.headers_mut().insert(
			header::PROXY_AUTHENTICATE,
			HeaderValue::from_static(r#"Basic realm="db3-browser""#),
		);
		return Ok(response);
	}
	if request.method() == Method::CONNECT {
		return tunnel(&state, request).await;
	}
	forward_http(&state, request).await
}

/// Checks a destination and opens the actual upstream socket through the shared address guard.
async fn open_destination(state: &ProxyState, raw: &str) -> Result<IdleSocket, NetworkError> {
	let result = async {
		let destination = assert_public_url(raw, state.policy.allow_private)?;
		if let Some(origin) = &state.policy.allowed_origin {
			origin.require(&destination)?;
		}
		connect_browser_destination(
			&destination,
			state.policy.allow_private,
			state.policy.idle_timeout,
		)
		.await
	}
	.await;
	if matches!(result, Err(NetworkError::Blocked)) {
		report_refusal(state, raw);
	}
	result.map(|stream| IdleSocket::new(stream, state.policy.idle_timeout))
}

/// Delivers a refusal to the host without letting an observer alter network admission.
fn report_refusal(state: &ProxyState, destination: &str) {
	if let Some(observer) = &state.policy.on_blocked {
		let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
			observer(destination, NetworkError::Blocked);
		}));
	}
}

/// Opens an opaque TLS tunnel once the exact CONNECT authority is allowed.
async fn tunnel(
	state: &ProxyState,
	mut request: Request<Incoming>,
) -> Result<Response<Body>, NetworkError> {
	let authority = request.uri().authority().ok_or(NetworkError::InvalidUrl)?;
	if request.uri().scheme().is_some()
		|| request.uri().path_and_query().is_some()
		|| !authority.port_u16().is_some_and(|port| port > 0)
		|| request.headers().contains_key(header::TRANSFER_ENCODING)
		|| request
			.headers()
			.get(header::CONTENT_LENGTH)
			.is_some_and(|header| header.as_bytes() != b"0")
	{
		return Err(NetworkError::InvalidUrl);
	}
	let raw = format!("https://{authority}/");
	let mut upstream = open_destination(state, &raw).await?;
	let browser = hyper::upgrade::on(&mut request);
	let relay = async move {
		if let Ok(browser) = browser.await {
			let _ = tokio::io::copy_bidirectional(&mut TokioIo::new(browser), &mut upstream).await;
		}
	};
	state
		.tasks
		.send(Box::pin(relay))
		.map_err(|_| NetworkError::Transport)?;
	Ok(Response::new(Body::empty()))
}

/// Streams one HTTP request and response while preserving their browser-side representation.
async fn forward_http(
	state: &ProxyState,
	mut request: Request<Incoming>,
) -> Result<Response<Body>, NetworkError> {
	let raw = request.uri().to_string();
	if request.headers().contains_key(header::UPGRADE) {
		report_refusal(state, &raw);
		return Err(NetworkError::Blocked);
	}
	if request.uri().scheme_str() != Some("http") {
		return Err(NetworkError::InvalidUrl);
	}
	let authority = request.uri().authority().ok_or(NetworkError::InvalidUrl)?;
	let host = HeaderValue::from_str(authority.as_str()).map_err(|_| NetworkError::InvalidUrl)?;
	let path = request.uri().path_and_query().cloned();
	let upstream = open_destination(state, &raw).await?;
	let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(upstream))
		.await
		.map_err(|_| NetworkError::Transport)?;
	state
		.tasks
		.send(Box::pin(async move {
			let _ = connection.await;
		}))
		.map_err(|_| NetworkError::Transport)?;

	strip_hop_headers(request.headers_mut());
	request.headers_mut().remove("forwarded");
	request.headers_mut().remove("x-forwarded-for");
	request.headers_mut().remove("x-forwarded-host");
	request.headers_mut().remove("x-forwarded-proto");
	request.headers_mut().insert(header::HOST, host);
	request
		.headers_mut()
		.insert(header::CONNECTION, HeaderValue::from_static("close"));
	*request.uri_mut() = path.map(Uri::from).unwrap_or_else(|| Uri::from_static("/"));
	*request.version_mut() = Version::HTTP_11;
	let mut response = sender
		.send_request(request)
		.await
		.map_err(|_| NetworkError::Transport)?;
	strip_hop_headers(response.headers_mut());
	Ok(response.map(Body::new))
}

/// Keeps each hop's connection metadata and credentials on its own socket.
fn strip_hop_headers(headers: &mut HeaderMap) {
	let named: Vec<_> = headers
		.get_all(header::CONNECTION)
		.iter()
		.flat_map(|value| value.to_str().unwrap_or_default().split(','))
		.filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
		.collect();
	for name in named {
		headers.remove(name);
	}
	for name in [
		"connection",
		"keep-alive",
		"proxy-authenticate",
		"proxy-authorization",
		"proxy-connection",
		"te",
		"trailer",
		"transfer-encoding",
		"upgrade",
	] {
		headers.remove(name);
	}
}

struct IdleSocket {
	stream: TcpStream,
	deadline: Pin<Box<Sleep>>,
	timeout: Duration,
}

impl IdleSocket {
	/// Starts a deadline shared by both directions of a single socket.
	fn new(stream: TcpStream, timeout: Duration) -> Self {
		Self {
			stream,
			deadline: Box::pin(tokio::time::sleep(timeout)),
			timeout,
		}
	}

	/// Rearms on progress and returns a timeout when a pending socket stops moving.
	fn activity<T>(
		&mut self,
		context: &mut Context<'_>,
		result: Poll<io::Result<T>>,
	) -> Poll<io::Result<T>> {
		match result {
			Poll::Ready(Ok(value)) => {
				self.deadline.as_mut().reset(Instant::now() + self.timeout);
				Poll::Ready(Ok(value))
			}
			Poll::Pending if self.deadline.as_mut().poll(context).is_ready() => Poll::Ready(Err(
				io::Error::new(io::ErrorKind::TimedOut, "browser socket inactive"),
			)),
			other => other,
		}
	}
}

impl AsyncRead for IdleSocket {
	/// Observes network reads for the shared inactivity deadline.
	fn poll_read(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		buffer: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		let result = Pin::new(&mut self.stream).poll_read(context, buffer);
		self.activity(context, result)
	}
}

impl AsyncWrite for IdleSocket {
	/// Preserves the deadline while a response or tunnel is streaming.
	fn poll_write(
		mut self: Pin<&mut Self>,
		context: &mut Context<'_>,
		bytes: &[u8],
	) -> Poll<io::Result<usize>> {
		let result = Pin::new(&mut self.stream).poll_write(context, bytes);
		self.activity(context, result)
	}

	/// Flushes the socket's pending bytes.
	fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.stream).poll_flush(context)
	}

	/// Closes the writing direction of a finished connection.
	fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.stream).poll_shutdown(context)
	}
}
