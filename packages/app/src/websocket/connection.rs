//! Bounded per-socket actors with fresh authentication for every action and send.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use futures_util::FutureExt;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Semaphore};
use zeroize::Zeroizing;

use super::*;
use crate::http::Request;
use crate::queue::Cancellation;
use crate::App;

/// One controller action context; retained handles always perform fresh access checks.
#[derive(Clone)]
pub struct SocketContext {
	pub access: AccessContext,
	pub(crate) connection: Arc<Connection>,
}
impl SocketContext {
	/// Sends one application payload after fresh connection identity and endpoint authorization.
	pub async fn send(&self, data: Value) -> bool {
		self.connection.send(data, None).await
	}
	/// Sends only when an additional pure resource policy authorizes the same fresh context.
	pub async fn send_if<F, Fut>(&self, data: Value, authorize: F) -> bool
	where
		F: Fn(AccessContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = bool> + Send + 'static,
	{
		self.connection
			.send(
				data,
				Some(Arc::new(move |context| Box::pin(authorize(context)))),
			)
			.await
	}
	/// Starts connection cancellation and discards any future application delivery.
	pub fn close(&self) {
		self.connection.stop(1000);
	}
	/// Returns the stable connection ID without exposing session material.
	pub fn id(&self) -> &str {
		&self.access.id
	}
	/// Returns the freshly authenticated user identity on a session endpoint.
	pub fn user_id(&self) -> Option<&str> {
		self.access.user_id.as_deref()
	}
	/// Returns the freshly authenticated service principal on a token endpoint.
	pub fn principal(&self) -> Option<&WebSocketPrincipal> {
		self.access.principal.as_ref()
	}
	/// Returns the cooperative cancellation signal owned by this connection.
	pub fn signal(&self) -> &Cancellation {
		&self.access.signal
	}
}

/// Bounded queued wire message with its retained-payload accounting size.
pub(crate) struct Outbound {
	pub message: Message,
	pub bytes: usize,
}
/// One live connection; application state is never a cached authorization decision.
pub(crate) struct Connection {
	pub id: String,
	pub path: String,
	pub endpoint: Arc<WebSocketEndpoint>,
	pub request: Request,
	pub app: Arc<App>,
	pub service: Weak<WebSockets>,
	pub signal: Cancellation,
	pub ready: AtomicBool,
	pub identity_id: Mutex<Option<String>>,
	pub alive: AtomicBool,
	pub outgoing: mpsc::Sender<Outbound>,
	pub buffered: AtomicUsize,
	pub pending_messages: AtomicUsize,
	pub close_code: AtomicU16,
	pub pending_sends: Arc<Semaphore>,
	token: Mutex<Option<Zeroizing<String>>>,
}
impl Connection {
	/// Allocates bounded connection state without authenticating an untrusted caller.
	pub(crate) fn new(
		service: &Arc<WebSockets>,
		path: String,
		endpoint: Arc<WebSocketEndpoint>,
		request: Request,
		app: Arc<App>,
		outgoing: mpsc::Sender<Outbound>,
	) -> Arc<Self> {
		Arc::new(Self {
			id: ulid::Ulid::new().to_string(),
			path,
			endpoint,
			request,
			app,
			service: Arc::downgrade(service),
			signal: Cancellation::new(),
			ready: AtomicBool::new(false),
			identity_id: Mutex::new(None),
			alive: AtomicBool::new(true),
			outgoing,
			buffered: AtomicUsize::new(0),
			pending_messages: AtomicUsize::new(0),
			close_code: AtomicU16::new(0),
			pending_sends: Arc::new(Semaphore::new(service.options.limits.max_pending_sends)),
			token: Mutex::new(None),
		})
	}

	/// Atomically starts closure, clears bearer memory and wakes all retained cancellation observers.
	pub(crate) fn stop(&self, code: u16) {
		if self
			.close_code
			.compare_exchange(0, code, Ordering::SeqCst, Ordering::SeqCst)
			.is_ok()
		{
			self.token.lock().expect("socket token lock").take();
			self.signal.cancel();
		}
	}

	/// Enqueues one bounded wire frame without replay or delivery receipts.
	pub(crate) fn write(&self, frame: Value) -> bool {
		let Some(service) = self.service.upgrade() else {
			return false;
		};
		if self.signal.is_cancelled() {
			return false;
		}
		let Ok(text) = serde_json::to_string(&frame) else {
			self.stop(1011);
			return false;
		};
		let bytes = text.len();
		if bytes > service.options.limits.max_payload_bytes
			|| self
				.buffered
				.try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
					current
						.checked_add(bytes)
						.filter(|total| *total <= service.options.limits.max_buffered_bytes)
				})
				.is_err()
		{
			self.stop(1009);
			return false;
		}
		if self
			.outgoing
			.try_send(Outbound {
				message: Message::Text(text),
				bytes,
			})
			.is_err()
		{
			self.buffered.fetch_sub(bytes, Ordering::SeqCst);
			self.stop(1013);
			return false;
		}
		true
	}

	/// Runs one operation inside fresh request/Auth scopes, rechecking identity and endpoint policy.
	/// Pins action state before entering the two task-local scopes, including when an action sends
	/// a response that needs its own fresh authorization.
	pub(crate) async fn authorized<T, F, Fut>(
		self: &Arc<Self>,
		action: F,
	) -> Result<Option<T>, WebSocketError>
	where
		F: FnOnce(SocketContext) -> Fut,
		Fut: Future<Output = Result<T, WebSocketError>>,
	{
		if self.signal.is_cancelled() {
			return Ok(None);
		}
		let Some(service) = self.service.upgrade() else {
			return Ok(None);
		};
		let this = Arc::clone(self);
		let auth = Arc::clone(&service.auth);
		let action_auth = Arc::clone(&auth);
		self.app
			.request_context()
			.run(auth.run(Box::pin(async move {
				let token = this.token.lock().expect("socket token lock").clone();
				let (user, principal) = match (&this.endpoint.auth, token) {
					(EndpointAuth::Public, _) => (None, None),
					(EndpointAuth::Session, Some(token)) => {
						let user = action_auth
							.authenticate_token(&token)
							.await
							.map_err(|_| WebSocketError("socket authentication failed"))?;
						let Some(user) = user else {
							this.stop(4401);
							return Ok(None);
						};
						(Some(user), None)
					}
					(EndpointAuth::Token(authenticate), Some(token)) => {
						let principal = action_auth
							.run(async { authenticate(token, this.request.clone()).await })
							.await
							.map_err(|_| WebSocketError("socket service authentication failed"))?;
						let Some(principal) =
							principal.filter(|principal| !principal.id.is_empty())
						else {
							this.stop(4401);
							return Ok(None);
						};
						(None, Some(principal))
					}
					_ => {
						this.stop(4401);
						return Ok(None);
					}
				};
				if this.signal.is_cancelled() {
					return Ok(None);
				}
				let user_id = user.as_ref().map(|user| user.id.clone());
				let identity = user_id
					.as_ref()
					.or_else(|| principal.as_ref().map(|principal| &principal.id));
				{
					let mut previous = this.identity_id.lock().expect("socket identity lock");
					if previous.is_some() && previous.as_ref() != identity {
						this.stop(4401);
						return Ok(None);
					}
					*previous = identity.cloned();
				}
				let access = AccessContext {
					id: this.id.clone(),
					user_id,
					user,
					principal,
					request: this.request.clone(),
					signal: this.signal.clone(),
					app: Arc::clone(&this.app),
				};
				if let Some(authorize) = &this.endpoint.authorize {
					if !authorize(access.clone()).await {
						this.stop(4403);
						return Ok(None);
					}
				}
				if this.signal.is_cancelled() {
					return Ok(None);
				}
				action(SocketContext {
					access,
					connection: Arc::clone(&this),
				})
				.await
				.map(Some)
			})))
			.await
	}

	/// Bounds pending send authorization before retaining unbounded payloads or starting SQL checks.
	pub(crate) async fn send(
		self: &Arc<Self>,
		data: Value,
		resource: Option<AccessPolicy>,
	) -> bool {
		if self.signal.is_cancelled() {
			return false;
		}
		let Ok(_permit) = Arc::clone(&self.pending_sends).try_acquire_owned() else {
			self.stop(1013);
			return false;
		};
		let Some(service) = self.service.upgrade() else {
			return false;
		};
		let this = Arc::clone(self);
		let operation = AssertUnwindSafe(self.authorized(move |context| async move {
			if let Some(policy) = resource {
				if !policy(context.access.clone()).await {
					return Ok(false);
				}
			}
			Ok(this.write(json!({"type":"message","data":data})))
		}))
		.catch_unwind();
		match tokio::time::timeout(service.options.limits.heartbeat, operation).await {
			Ok(Ok(Ok(Some(sent)))) => sent,
			_ => {
				self.stop(1011);
				false
			}
		}
	}

	/// Executes sequential inbound controller work while the wire reader remains independently bounded.
	pub(crate) async fn worker(self: Arc<Self>, mut incoming: mpsc::Receiver<String>) {
		while let Some(text) = incoming.recv().await {
			if self.signal.is_cancelled() {
				break;
			}
			let Ok(frame) = serde_json::from_str::<Value>(&text) else {
				self.stop(1007);
				break;
			};
			let operation = AssertUnwindSafe(self.handle(frame)).catch_unwind().await;
			self.pending_messages.fetch_sub(1, Ordering::SeqCst);
			if !matches!(operation, Ok(Ok(()))) {
				self.stop(1011);
				break;
			}
		}
	}

	/// Validates first-frame authentication and application envelopes before invoking controller actions.
	async fn handle(self: &Arc<Self>, frame: Value) -> Result<(), WebSocketError> {
		let Some(service) = self.service.upgrade() else {
			return Ok(());
		};
		if !self.ready.load(Ordering::SeqCst) {
			if matches!(&self.endpoint.auth, EndpointAuth::Public) {
				if frame.get("type").and_then(Value::as_str) != Some("connect") {
					self.stop(1008);
					return Ok(());
				}
			} else {
				if frame.get("type").and_then(Value::as_str) != Some("authenticate") {
					self.stop(4401);
					return Ok(());
				}
				let token = match (&self.endpoint.auth, &service.options.resolve_token) {
					(EndpointAuth::Session, Some(resolve)) => resolve(self.request.clone()).await,
					_ => frame
						.get("token")
						.and_then(Value::as_str)
						.map(str::to_owned),
				};
				let Some(token) = token.filter(|token| !token.is_empty() && token.len() <= 4096)
				else {
					self.stop(4401);
					return Ok(());
				};
				*self.token.lock().expect("socket token lock") = Some(Zeroizing::new(token));
			}
			let this = Arc::clone(self);
			self.authorized(move |context| async move {
				this.ready.store(true, Ordering::SeqCst);
				this.write(json!({"type":"ready"}));
				if let Some(service) = this.service.upgrade() {
					service.presence_changed(&this.path);
				}
				if let Some(open) = &this.endpoint.open {
					open(context).await?;
				}
				Ok(())
			})
			.await?;
			return Ok(());
		}
		if frame.get("type").and_then(Value::as_str) != Some("message")
			|| frame.get("data").is_none()
		{
			self.stop(1008);
			return Ok(());
		}
		let data = frame["data"].clone();
		let this = Arc::clone(self);
		self.authorized(move |context| async move {
			if !matches!(&this.endpoint.auth, EndpointAuth::Token(_)) {
				if let Some(service) = this.service.upgrade() {
					if service.subscription_command(&context, &data).await? {
						return Ok(());
					}
				}
			}
			let data = if let Some(parse) = &this.endpoint.parse {
				match parse(data) {
					Ok(data) => data,
					Err(_) => {
						this.stop(1008);
						return Ok(());
					}
				}
			} else {
				data
			};
			if !this.signal.is_cancelled() {
				if let Some(message) = &this.endpoint.message {
					message(context, data).await?;
				}
			}
			Ok(())
		})
		.await?;
		Ok(())
	}

	/// Checks live session/policy on heartbeats and detects dead peers without retaining an auth cache.
	pub(crate) async fn heartbeat(self: Arc<Self>) {
		let Some(service) = self.service.upgrade() else {
			return;
		};
		let period = service.options.limits.heartbeat;
		let mut interval = tokio::time::interval(period);
		interval.tick().await;
		loop {
			tokio::select! {_ = self.signal.cancelled()=>break,_ = interval.tick()=>{}}
			if !self.alive.swap(false, Ordering::SeqCst) {
				self.stop(1011);
				break;
			}
			if self
				.outgoing
				.try_send(Outbound {
					message: Message::Ping(vec![]),
					bytes: 0,
				})
				.is_err()
			{
				self.stop(1013);
				break;
			}
			if self.ready.load(Ordering::SeqCst) {
				let check = AssertUnwindSafe(self.authorized(|_| async { Ok(()) })).catch_unwind();
				if !matches!(
					tokio::time::timeout(period, check).await,
					Ok(Ok(Ok(Some(()))))
				) {
					self.stop(1011);
					break;
				}
			}
		}
	}
}
