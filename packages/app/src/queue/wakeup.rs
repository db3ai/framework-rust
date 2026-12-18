//! Coalesced local wakeups and a private, data-free relay for committed MariaDB work.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::{stream, StreamExt};
use reqwest::{header, Client, Url};
use sha2::{Digest, Sha256};
use tokio::sync::{watch, Semaphore};

use super::{Cancellation, QueueError};
use crate::http::{Method, Request, Response, Router, StreamingResponse};
use crate::security::verify_token_digest;

const WAKE_TYPE: &str = "text/event-stream; charset=utf-8";
const WAKE_FRAME: &[u8] = b":\n\n";
const OPEN_TIMEOUT: Duration = Duration::from_secs(3);
const SEND_TIMEOUT: Duration = Duration::from_secs(1);
const INITIAL_BACKOFF: Duration = Duration::from_millis(250);

/// One wakeup source per admitted queue runtime. Hints carry no job data and grant no ownership.
pub struct QueueWakeups {
	local: watch::Sender<()>,
	relay: OnceLock<RelayClient>,
}

struct RelayClient {
	client: Client,
	url: Url,
	token: String,
	on_unavailable: Box<dyn Fn() + Send + Sync>,
}

impl Default for QueueWakeups {
	/// Creates a process-local signal without opening any connections.
	fn default() -> Self {
		let (local, _) = watch::channel(());
		Self {
			local,
			relay: OnceLock::new(),
		}
	}
}

impl QueueWakeups {
	/// Connects this runtime to a trusted private queue relay endpoint for both sending and listening.
	/// The optional diagnostic reports transmission failure without changing the committed result.
	pub fn configure_remote(
		&self,
		endpoint: &str,
		token: &str,
		on_unavailable: impl Fn() + Send + Sync + 'static,
	) -> Result<(), QueueError> {
		validate_token(token)?;
		let url = Url::parse(endpoint).map_err(|_| invalid_endpoint())?;
		if !matches!(url.scheme(), "http" | "https")
			|| url.host().is_none()
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| url.fragment().is_some()
			|| url.query().is_some()
		{
			return Err(invalid_endpoint());
		}
		let client = Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.connect_timeout(OPEN_TIMEOUT)
			.build()
			.map_err(|_| {
				QueueError::Runtime("could not initialize the queue relay client".into())
			})?;
		self.relay
			.set(RelayClient {
				client,
				url,
				token: token.into(),
				on_unavailable: Box::new(on_unavailable),
			})
			.map_err(|_| {
				QueueError::Definition("the queue relay client is already configured".into())
			})
	}

	/// Subscribes before querying so commits racing a claim or a deadline lookup remain observable.
	pub(super) fn subscribe(&self) -> watch::Receiver<()> {
		self.local.subscribe()
	}

	/// Signals local workers after an observed commit or relayed hint.
	pub fn notify(&self) {
		self.local.send_replace(());
	}

	/// Wakes all applicable observers after a successful queue commit.
	pub(super) async fn committed(&self) {
		self.notify();
		if let Some(relay) = self.relay.get() {
			let response = relay
				.client
				.post(relay.url.clone())
				.bearer_auth(&relay.token)
				.timeout(SEND_TIMEOUT)
				.send()
				.await;
			if !response.is_ok_and(|response| response.status() == 204) {
				let _ = catch_unwind(AssertUnwindSafe(|| (relay.on_unavailable)()));
			}
		}
	}

	/// Registers authenticated POST hints and a coalesced stream for remote queue workers.
	/// Cancel `shutdown` before stopping the HTTP listener to close every live response.
	pub fn mount_relay(
		self: &Arc<Self>,
		router: &mut Router,
		path: &str,
		token: &str,
		shutdown: Cancellation,
	) -> Result<(), QueueError> {
		validate_token(token)?;
		let digest = Arc::new(format!("{:x}", Sha256::digest(token.as_bytes())));
		let producer = self.clone();
		let producer_digest = digest.clone();
		router
			.stream_route(Method::Post, path, move |request, _| {
				let producer = producer.clone();
				let digest = producer_digest.clone();
				async move {
					let status = if authorized(&request.metadata, &digest) {
						producer.notify();
						204
					} else {
						401
					};
					Ok(relay_response(status))
				}
			})
			.map_err(|error| QueueError::Definition(error.into()))?;
		let signal = self.clone();
		let capacity = Arc::new(Semaphore::new(128));
		router.stream_route(Method::Get, path, move |request, _| {
			let signal = signal.clone();
			let digest = digest.clone();
			let shutdown = shutdown.clone();
			let capacity = capacity.clone();
			async move {
				if !authorized(&request.metadata, &digest) {
					return Ok(relay_response(401));
				}
				let Ok(permit) = capacity.try_acquire_owned() else {
					return Ok(relay_response(503));
				};
				let state = (signal.subscribe(), shutdown, permit);
				// Subscribing before the initial frame covers a commit racing the reconnect.
				let body = stream::once(async { Ok(WAKE_FRAME.to_vec()) }).chain(stream::unfold(
					state, |(mut signal, stop, permit)| async move {
						tokio::select! {
							biased;
							_ = stop.cancelled() => None,
							changed = signal.changed() => changed.ok().map(|()| (Ok(WAKE_FRAME.to_vec()), (signal, stop, permit))),
						}
					},
				));
				Ok(StreamingResponse {
					status: 200,
					headers: BTreeMap::from([
						("content-type".into(), WAKE_TYPE.into()),
						("cache-control".into(), "no-store, no-transform".into()),
						("x-accel-buffering".into(), "no".into()),
					]),
					body: Box::pin(body),
				})
			}
		}).map_err(|error| QueueError::Definition(error.into()))
	}

	/// Receives wakeups until stopped and rechecks durable work after every authenticated reconnect.
	/// The caller owns this future and stops it before releasing the queue runtime.
	pub async fn follow_remote(&self, stop: &Cancellation, connected: impl Fn() + Send + Sync) {
		let Some(relay) = self.relay.get() else {
			return;
		};
		let mut backoff = INITIAL_BACKOFF;
		while !stop.is_cancelled() {
			let established = tokio::select! {
				biased;
				_ = stop.cancelled() => return,
				established = self.follow(relay, &connected) => established,
			};
			if established {
				backoff = INITIAL_BACKOFF;
			}
			tokio::select! {
				_ = stop.cancelled() => return,
				_ = tokio::time::sleep(backoff) => { backoff = (backoff * 2).min(Duration::from_secs(4)); }
			}
		}
	}

	/// Reads authenticated SSE comments without holding application data or assembling frames.
	async fn follow(&self, relay: &RelayClient, connected: &impl Fn()) -> bool {
		let open = async {
			let mut response = relay
				.client
				.get(relay.url.clone())
				.bearer_auth(&relay.token)
				.send()
				.await
				.ok()?;
			if response.status() != 200
				|| response
					.headers()
					.get(header::CONTENT_TYPE)
					.and_then(|value| value.to_str().ok())
					!= Some(WAKE_TYPE)
			{
				return None;
			}
			let first = response.chunk().await.ok()??;
			(wake_chunk(&first) == Some(true)).then_some(response)
		};
		let Ok(Some(mut response)) = tokio::time::timeout(OPEN_TIMEOUT, open).await else {
			return false;
		};
		self.notify();
		connected();
		while let Ok(Some(chunk)) = response.chunk().await {
			match wake_chunk(&chunk) {
				Some(true) => self.notify(),
				Some(false) => {}
				None => break,
			}
		}
		true
	}
}

/// Counts a comment start as a wakeup and accepts newline fragments without another claim.
fn wake_chunk(chunk: &[u8]) -> Option<bool> {
	chunk
		.iter()
		.all(|byte| matches!(byte, b':' | b'\n'))
		.then(|| chunk.contains(&b':'))
}

/// Returns an empty relay acknowledgement or refusal without cacheable data.
fn relay_response(status: u16) -> StreamingResponse {
	let mut response = Response::text(status, "");
	response
		.headers
		.insert("cache-control".into(), "no-store".into());
	StreamingResponse::buffered(response)
}

/// Checks the trusted worker bearer and refuses requests carrying a browser origin.
fn authorized(request: &Request, digest: &str) -> bool {
	!request.headers.contains_key("origin")
		&& request
			.headers
			.get("authorization")
			.and_then(|value| value.strip_prefix("Bearer "))
			.is_some_and(|token| verify_token_digest(token, digest))
}

/// Checks the same URL-safe service token shape as the Notes publication endpoint.
fn validate_token(token: &str) -> Result<(), QueueError> {
	if !(32..=256).contains(&token.len())
		|| !token
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
	{
		return Err(QueueError::Definition(
			"a queue relay requires a URL-safe service token".into(),
		));
	}
	Ok(())
}

/// Rejects a relay URL without echoing credentials or private configuration.
fn invalid_endpoint() -> QueueError {
	QueueError::Definition("a queue relay requires a trusted HTTP(S) endpoint".into())
}
