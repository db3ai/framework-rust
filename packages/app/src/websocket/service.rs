//! Local socket ownership, authorized channels, presence and authenticated worker publication.

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{broadcast, mpsc, Notify, OwnedSemaphorePermit, Semaphore};

use super::connection::{Connection, Outbound};
use super::*;
use crate::auth::Auth;
use crate::http::{Method, Request, Response, Router, StreamingResponse};
use crate::queue::Cancellation;
use crate::App;

const PUBLICATION_LIMIT: usize = 64 * 1024;

/// One resource-authorized browser subscription, held weakly to avoid retaining closed sockets.
#[derive(Clone)]
struct Subscription {
	connection: Weak<Connection>,
	definition: ChannelDefinition,
	params: BTreeMap<String, String>,
}
/// One trusted controller membership, with independently owned join handles.
struct Member {
	connection: Weak<Connection>,
	owners: usize,
}

/// Counts pending and active public upgrades using only the transport peer.
#[derive(Default)]
struct PublicConnections {
	total: usize,
	sources: HashMap<Option<IpAddr>, usize>,
}

impl PublicConnections {
	/// Checks capacity without trusting client-supplied proxy headers.
	fn admits(&self, limits: &SocketLimits, source: Option<IpAddr>) -> bool {
		self.total < limits.max_public_connections
			&& self.sources.get(&source).copied().unwrap_or_default()
				< limits.max_public_connections_per_source
	}
}

/// Releases public capacity on failed upgrades and when the owning socket ends.
struct PublicSlot {
	service: Arc<WebSockets>,
	source: Option<IpAddr>,
}

impl Drop for PublicSlot {
	/// Removes this connection and discards empty source entries.
	fn drop(&mut self) {
		let mut registry = self.service.public.lock().expect("public connection lock");
		registry.total -= 1;
		let count = registry.sources.get_mut(&self.source).expect("public source slot");
		*count -= 1;
		if *count == 0 {
			registry.sources.remove(&self.source);
		}
	}
}

/// Holds shared and optional public capacity from HTTP admission through socket cleanup.
struct ConnectionSlot {
	_connection: OwnedSemaphorePermit,
	_public: Option<PublicSlot>,
}

/// Framework WebSocket service; all socket state and presence belong to one process.
pub struct WebSockets {
	pub(crate) auth: Arc<Auth>,
	pub(crate) options: SocketOptions,
	connections: Mutex<HashMap<String, Arc<Connection>>>,
	subscriptions: Mutex<HashMap<String, HashMap<String, Subscription>>>,
	members: Mutex<HashMap<String, HashMap<String, Member>>>,
	slots: Arc<Semaphore>,
	public: Mutex<PublicConnections>,
	changes: broadcast::Sender<String>,
	finished: Notify,
	closed: AtomicBool,
	mounted: AtomicBool,
	remote_client: Option<reqwest::Client>,
	shutdown: Cancellation,
}

impl WebSockets {
	/// Validates bounded runtime options without opening another server or authenticating a user.
	pub fn new(auth: Arc<Auth>, mut options: SocketOptions) -> Result<Arc<Self>, WebSocketError> {
		let limits = &mut options.limits;
		if limits.max_public_connections == 0 {
			limits.max_public_connections = (limits.max_connections / 4).max(1);
		}
		if limits.max_public_connections_per_source == 0 {
			limits.max_public_connections_per_source = limits.max_public_connections.min(16);
		}
		if limits.max_connections > Semaphore::MAX_PERMITS
			|| limits.max_pending_sends > Semaphore::MAX_PERMITS
			|| limits.max_pending_messages > Semaphore::MAX_PERMITS
			|| limits.max_connections == 0
			|| limits.max_public_connections > limits.max_connections.saturating_sub(1).max(1)
			|| limits.max_public_connections_per_source > limits.max_public_connections
			|| limits.max_payload_bytes == 0
			|| limits.max_buffered_bytes == 0
			|| limits.max_pending_messages == 0
			|| limits.max_pending_sends == 0
			|| limits.auth_timeout.is_zero()
			|| limits.heartbeat.is_zero()
			|| limits.shutdown_timeout.is_zero()
		{
			return Err(WebSocketError("invalid WebSocket limits"));
		}
		for origin in &mut options.origins {
			let url =
				url::Url::parse(origin).map_err(|_| WebSocketError("invalid WebSocket origin"))?;
			if !matches!(url.scheme(), "http" | "https")
				|| !url.username().is_empty()
				|| url.password().is_some()
				|| url.query().is_some()
				|| url.fragment().is_some()
				|| url.path() != "/"
			{
				return Err(WebSocketError("invalid WebSocket origin"));
			}
			*origin = url.origin().ascii_serialization();
		}
		if let Some(remote) = &options.remote_publish {
			validate_secret(&remote.token)?;
			let url = url::Url::parse(&remote.url)
				.map_err(|_| WebSocketError("invalid publication URL"))?;
			if !matches!(url.scheme(), "http" | "https")
				|| !url.username().is_empty()
				|| url.password().is_some()
				|| url.query().is_some()
				|| url.fragment().is_some()
				|| remote.timeout.is_zero()
			{
				return Err(WebSocketError("invalid publication URL"));
			}
		}
		let remote_client = options
			.remote_publish
			.as_ref()
			.map(|remote| {
				reqwest::Client::builder()
					.timeout(remote.timeout)
					.redirect(reqwest::redirect::Policy::none())
					.build()
					.map_err(|_| WebSocketError("publication client failed"))
			})
			.transpose()?;
		let (changes, _) = broadcast::channel(64);
		Ok(Arc::new(Self {
			slots: Arc::new(Semaphore::new(options.limits.max_connections)),
			public: Mutex::new(PublicConnections::default()),
			auth,
			options,
			connections: Mutex::new(HashMap::new()),
			subscriptions: Mutex::new(HashMap::new()),
			members: Mutex::new(HashMap::new()),
			changes,
			finished: Notify::new(),
			closed: AtomicBool::new(false),
			mounted: AtomicBool::new(false),
			remote_client,
			shutdown: Cancellation::new(),
		}))
	}

	/// Mounts an endpoint on the existing HTTP router, preserving original request metadata.
	pub fn mount(
		self: &Arc<Self>,
		router: &mut Router,
		path: &str,
		endpoint: WebSocketEndpoint,
	) -> Result<(), WebSocketError> {
		if self.options.origins.is_empty() || self.closed.load(Ordering::SeqCst) {
			return Err(WebSocketError(
				"WebSocket origins must be explicitly configured",
			));
		}
		let accepts_machine_credentials = matches!(&endpoint.auth, EndpointAuth::Token(_));
		let public = matches!(&endpoint.auth, EndpointAuth::Public);
		if accepts_machine_credentials && !endpoint.channels.is_empty() {
			return Err(WebSocketError("token endpoints cannot mount browser channels"));
		}
		let endpoint = Arc::new(endpoint);
		let fallback_service = Arc::downgrade(self);
		let fallback_endpoint = Arc::clone(&endpoint);
		let endpoint_path = path.to_owned();
		let fallback_path = endpoint_path.clone();
		router
			.websocket_with_request(path, move |socket, app, request| {
				let service = fallback_service.upgrade();
				let endpoint = Arc::clone(&fallback_endpoint);
				let path = fallback_path.clone();
				async move {
					if let Some(service) = service {
						service.serve_after_upgrade(socket, app, request, path, endpoint).await;
					}
				}
			})
			.map_err(WebSocketError)?;
		let weak = Arc::downgrade(self);
		router
			.websocket_preflight(path, move |request, _app| {
				let service = weak.upgrade();
				async move {
					match service {
						Some(service)
							if service.allowed_origin(&request, accepts_machine_credentials)
								&& !service.closed.load(Ordering::SeqCst) =>
						{
							Ok(())
						}
						_ => Err(Response::text(403, "WebSocket origin is unavailable")),
					}
				}
			})
			.map_err(WebSocketError)?;
		let weak = Arc::downgrade(self);
		router
			.websocket_prepare(path, move |request, app| {
				let service = weak
					.upgrade()
					.ok_or_else(|| Response::text(403, "WebSocket service is unavailable"))?;
				let slot = service
					.reserve_connection(public, request.remote_address)
					.ok_or_else(|| Response::text(403, "WebSocket capacity is unavailable"))?;
				let endpoint = Arc::clone(&endpoint);
				let path = endpoint_path.clone();
				Ok(Box::new(move |socket| {
					Box::pin(service.serve(socket, app, request, path, endpoint, slot))
				}))
			})
			.map_err(WebSocketError)?;
		router
			.websocket_frame_limit(path, self.options.limits.max_payload_bytes)
			.map_err(WebSocketError)?;
		self.mounted.store(true, Ordering::SeqCst);
		Ok(())
	}

	/// Reserves shared capacity, including public and peer-specific allowances where applicable.
	fn reserve_connection(
		self: &Arc<Self>,
		public: bool,
		source: Option<IpAddr>,
	) -> Option<ConnectionSlot> {
		if self.closed.load(Ordering::SeqCst) {
			return None;
		}
		let connection = Arc::clone(&self.slots).try_acquire_owned().ok()?;
		let public = if public { Some(self.reserve_public(source)?) } else { None };
		Some(ConnectionSlot { _connection: connection, _public: public })
	}

	/// Reserves public capacity atomically and returns it when the owning upgrade ends.
	fn reserve_public(self: &Arc<Self>, source: Option<IpAddr>) -> Option<PublicSlot> {
		let mut registry = self.public.lock().expect("public connection lock");
		if !registry.admits(&self.options.limits, source) {
			return None;
		}
		registry.total += 1;
		*registry.sources.entry(source).or_default() += 1;
		Some(PublicSlot { service: Arc::clone(self), source })
	}

	/// Lists authenticated local presence only; applications own permission to expose this information.
	pub fn presence(&self, path: &str) -> Vec<Presence> {
		let mut users = BTreeMap::new();
		for connection in self
			.connections
			.lock()
			.expect("socket registry lock")
			.values()
		{
			if connection.path == path
				&& matches!(&connection.endpoint.auth, EndpointAuth::Session)
				&& connection.ready.load(Ordering::SeqCst)
				&& !connection.signal.is_cancelled()
			{
				if let Some(user) = connection
					.identity_id
					.lock()
					.expect("socket identity lock")
					.as_ref()
				{
					*users.entry(user.clone()).or_insert(0_usize) += 1;
				}
			}
		}
		users
			.into_iter()
			.map(|(user_id, connections)| Presence {
				user_id,
				connections,
			})
			.collect()
	}

	/// Owns a local presence listener; dropping the returned handle aborts all pending listener work.
	pub fn on_presence<F, Fut>(self: &Arc<Self>, path: &str, listener: F) -> PresenceListener
	where
		F: Fn() -> Fut + Send + Sync + 'static,
		Fut: std::future::Future<Output = ()> + Send + 'static,
	{
		let mut receiver = self.changes.subscribe();
		let path = path.to_owned();
		let weak = Arc::downgrade(self);
		let shutdown = self.shutdown.clone();
		let task = tokio::spawn(async move {
			loop {
				let event = tokio::select! { _ = shutdown.cancelled() => break, event = receiver.recv() => event };
				let changed = match event {
					Ok(changed) => changed == path,
					Err(broadcast::error::RecvError::Lagged(_)) => true,
					Err(_) => break,
				};
				if changed {
					let outcome = tokio::select! { _ = shutdown.cancelled() => break, outcome = AssertUnwindSafe(async { listener().await }).catch_unwind() => outcome };
					if outcome.is_err() {
						if let Some(service) = weak.upgrade() {
							service.report("presence listener failed");
						}
					}
				}
			}
		});
		PresenceListener { task }
	}

	/// Joins trusted controller-selected local membership; browsers cannot grant themselves this access.
	pub fn join(
		self: &Arc<Self>,
		name: &str,
		context: &SocketContext,
	) -> Result<ChannelMembership, WebSocketError> {
		if !valid_channel(name)
			|| context.signal().is_cancelled()
			|| !context
				.connection
				.service
				.upgrade()
				.is_some_and(|service| Arc::ptr_eq(self, &service))
		{
			return Err(WebSocketError("invalid local membership"));
		}
		let mut channels = self.members.lock().expect("local membership lock");
		let members = channels.entry(name.into()).or_default();
		let member = members.entry(context.id().into()).or_insert(Member {
			connection: Arc::downgrade(&context.connection),
			owners: 0,
		});
		member.owners += 1;
		Ok(ChannelMembership {
			service: Arc::downgrade(self),
			name: name.into(),
			id: context.id().into(),
			left: AtomicBool::new(false),
		})
	}

	/// Publishes to trusted local members, rechecking every recipient's current session and endpoint access.
	pub async fn publish_members(&self, name: &str, data: Value) -> Result<usize, WebSocketError> {
		if !valid_channel(name) {
			return Err(WebSocketError("invalid local channel"));
		}
		let members: Vec<_> = self
			.members
			.lock()
			.expect("local membership lock")
			.get(name)
			.map(|members| {
				members
					.values()
					.filter_map(|member| member.connection.upgrade())
					.collect()
			})
			.unwrap_or_default();
		let results = futures_util::future::join_all(members.into_iter().map(|connection| {
			let data = data.clone();
			async move { connection.send(data, None).await }
		}))
		.await;
		Ok(results.into_iter().filter(|sent| *sent).count())
	}

	/// Publishes a named resource event locally or through the explicitly configured worker HTTP receiver.
	pub async fn publish(
		self: &Arc<Self>,
		name: &str,
		event: &str,
		data: Value,
	) -> Result<usize, WebSocketError> {
		if self.closed.load(Ordering::SeqCst) {
			return Err(WebSocketError("WebSocket service is closed"));
		}
		let remote = self.options.remote_publish.as_ref()
			.filter(|_| !self.mounted.load(Ordering::SeqCst));
		let limit = self.options.limits.max_payload_bytes;
		let limit = if remote.is_some() { limit.min(PUBLICATION_LIMIT) } else { limit };
		validate_publication(name, event, &data, limit)?;
		if let Some(remote) = remote {
			let client = self
				.remote_client
				.as_ref()
				.ok_or(WebSocketError("publication client unavailable"))?;
			let response = client
				.post(&remote.url)
				.bearer_auth(&remote.token)
				.json(&json!({"channel":name,"event":event,"data":data}))
				.send()
				.await
				.map_err(|_| WebSocketError("remote publication failed"))?;
			if !response.status().is_success() {
				return Err(WebSocketError("remote publication refused"));
			}
			return Ok(0);
		}
		self.publish_local(name, event, data).await
	}

	/// Registers a server-only publication receiver, rejecting browser origins before JSON parsing.
	pub fn register_publish_receiver(
		self: &Arc<Self>,
		router: &mut Router,
		path: &str,
		secret: String,
	) -> Result<(), WebSocketError> {
		validate_secret(&secret)?;
		if !path.starts_with('/')
			|| path.starts_with("//")
			|| path.len() < 2
			|| !path.bytes().all(|byte| {
				byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'_' | b'-')
			})
		{
			return Err(WebSocketError("invalid publication path"));
		}
		let expected = Sha256::digest(format!("Bearer {secret}"));
		let service = Arc::downgrade(self);
		router
			.stream_route(Method::Post, path, move |request, _app| {
				let service = service.upgrade();
				async move {
					let supplied = request
						.metadata
						.headers
						.get("authorization")
						.map(String::as_str)
						.unwrap_or("");
					let supplied = Sha256::digest(supplied);
					if request.metadata.headers.contains_key("origin")
						|| !bool::from(supplied.ct_eq(&expected))
					{
						return Ok(publication_response(401, "Unauthorized"));
					}
					let Some(service) = service else {
						return Ok(publication_response(503, "Unavailable"));
					};
					let (_, body) = match request.read_bounded(PUBLICATION_LIMIT).await {
						Ok(body) => body,
						Err(error) => return Ok(publication_response(error.status, &error.message)),
					};
					let envelope: PublishEnvelope = match serde_json::from_slice(&body) {
						Ok(value) => value,
						Err(_) => return Ok(publication_response(400, "Invalid publication")),
					};
					if validate_publication(
						&envelope.channel,
						&envelope.event,
						&envelope.data,
						service.options.limits.max_payload_bytes.min(PUBLICATION_LIMIT),
					)
					.is_err()
					{
						return Ok(publication_response(400, "Invalid publication"));
					}
					match service
						.publish_local(&envelope.channel, &envelope.event, envelope.data)
						.await
					{
						Ok(_) => Ok(publication_response(204, "")),
						Err(_) => Ok(publication_response(503, "Publication unavailable")),
					}
				}
			})
			.map_err(WebSocketError)
	}

	/// Stops admission and cancels all sockets before waiting a bounded time for owned cleanup.
	pub async fn close(&self) {
		self.closed.store(true, Ordering::SeqCst);
		self.shutdown.cancel();
		for connection in self
			.connections
			.lock()
			.expect("socket registry lock")
			.values()
		{
			connection.stop(1001);
		}
		let deadline = tokio::time::Instant::now() + self.options.limits.shutdown_timeout;
		loop {
			let notified = self.finished.notified();
			if self
				.connections
				.lock()
				.expect("socket registry lock")
				.is_empty()
			{
				break;
			}
			if tokio::time::timeout_at(deadline, notified).await.is_err() {
				break;
			}
		}
		self.connections
			.lock()
			.expect("socket registry lock")
			.clear();
		self.subscriptions
			.lock()
			.expect("subscription lock")
			.clear();
		self.members.lock().expect("membership lock").clear();
	}

	/// Signals approximate local presence without exposing any account data in the event itself.
	pub(crate) fn presence_changed(&self, path: &str) {
		let _ = self.changes.send(path.into());
	}

	/// Handles private channel subscription commands before application parser/controller actions.
	pub(crate) async fn subscription_command(
		self: &Arc<Self>,
		context: &SocketContext,
		data: &Value,
	) -> Result<bool, WebSocketError> {
		let kind = data.get("type").and_then(Value::as_str);
		if !matches!(kind, Some("channel.subscribe" | "channel.unsubscribe")) {
			return Ok(false);
		}
		let Some(name) = data
			.get("channel")
			.and_then(Value::as_str)
			.filter(|name| valid_channel(name))
		else {
			context.connection.stop(1008);
			return Ok(true);
		};
		if kind == Some("channel.unsubscribe") {
			self.remove_subscription(name, context.id());
			return Ok(true);
		}
		let matches: Vec<_> = context
			.connection
			.endpoint
			.channels
			.iter()
			.filter_map(|definition| {
				match_channel(&definition.pattern, name).map(|params| (definition.clone(), params))
			})
			.collect();
		if context.user_id().is_none() || matches.len() != 1 {
			self.remove_subscription(name, context.id());
			context
				.send(json!({"type":"channel.denied","channel":name}))
				.await;
			return Ok(true);
		}
		let (definition, params) = matches.into_iter().next().expect("one channel match");
		if !(definition.authorize)(ChannelContext {
			connection: context.access.clone(),
			channel: name.into(),
			params: params.clone(),
		})
		.await
		{
			self.remove_subscription(name, context.id());
			context
				.send(json!({"type":"channel.denied","channel":name}))
				.await;
			return Ok(true);
		}
		if context.signal().is_cancelled() {
			return Ok(true);
		}
		let accepted = {
			let mut subscriptions = self.subscriptions.lock().expect("subscription lock");
			let count = subscriptions
				.values()
				.filter(|members| members.contains_key(context.id()))
				.count();
			if count >= 128
				&& !subscriptions
					.get(name)
					.is_some_and(|members| members.contains_key(context.id()))
			{
				false
			} else {
				subscriptions.entry(name.into()).or_default().insert(
					context.id().into(),
					Subscription {
						connection: Arc::downgrade(&context.connection),
						definition,
						params,
					},
				);
				true
			}
		};
		context
			.send(
				json!({"type":if accepted{"channel.subscribed"}else{"channel.denied"},"channel":name}),
			)
			.await;
		Ok(true)
	}

	/// Sends only to currently subscribed resource members and removes access revoked during delivery.
	async fn publish_local(
		self: &Arc<Self>,
		name: &str,
		event: &str,
		data: Value,
	) -> Result<usize, WebSocketError> {
		let members: Vec<_> = self
			.subscriptions
			.lock()
			.expect("subscription lock")
			.get(name)
			.map(|members| {
				members
					.iter()
					.map(|(id, member)| (id.clone(), member.clone()))
					.collect()
			})
			.unwrap_or_default();
		let results = futures_util::future::join_all(members.into_iter().map(|(id, member)| {
			let service = Arc::clone(self);
			let name = name.to_owned();
			let event = event.to_owned();
			let data = data.clone();
			async move {
				let Some(connection) = member.connection.upgrade() else {
					service.remove_subscription(&name, &id);
					return false;
				};
				let guard_service = Arc::clone(&service);
				let guard_name = name.clone();
				let guard_id = id.clone();
				let denied = Arc::new(AtomicBool::new(false));
				let guard_denied = Arc::clone(&denied);
				let resource: AccessPolicy = Arc::new(move |access| {
					let service = Arc::clone(&guard_service);
					let name = guard_name.clone();
					let id = guard_id.clone();
					let member = member.clone();
					let denied = Arc::clone(&guard_denied);
					Box::pin(async move {
						if !service.is_subscribed(&name, &id) {
							return false;
						}
						if access.user.is_none()
							|| !(member.definition.authorize)(ChannelContext {
								connection: access,
								channel: name.clone(),
								params: member.params,
							})
							.await
						{
							denied.store(true, Ordering::SeqCst);
							service.remove_subscription(&name, &id);
							return false;
						}
						service.is_subscribed(&name, &id)
					})
				});
				let sent = connection
					.send(
						json!({"type":"channel.event","channel":name,"event":event,"data":data}),
						Some(resource),
					)
					.await;
				if denied.load(Ordering::SeqCst) {
					if !connection
						.send(json!({"type":"channel.denied","channel":name}), None)
						.await
					{
						connection.stop(1000);
					}
				} else if !sent && service.is_subscribed(&name, &id) {
					connection.stop(1000);
				}
				sent
			}
		}))
		.await;
		Ok(results.into_iter().filter(|sent| *sent).count())
	}

	/// Owns the bounded reader/writer loops independently of sequential application controller work.
	/// Owns the limits for transports which dispatch the socket handler after upgrading.
	async fn serve_after_upgrade(
		self: Arc<Self>,
		mut socket: Box<dyn Socket>,
		app: Arc<App>,
		request: Request,
		path: String,
		endpoint: Arc<WebSocketEndpoint>,
	) {
		if !self.allowed_origin(&request, matches!(&endpoint.auth, EndpointAuth::Token(_)))
			|| self.closed.load(Ordering::SeqCst)
		{
			let _ = socket.send(Message::CloseCode(1008)).await;
			return;
		}
		let public = matches!(&endpoint.auth, EndpointAuth::Public);
		let Some(slot) = self.reserve_connection(public, request.remote_address) else {
			let _ = socket.send(Message::CloseCode(1013)).await;
			return;
		};
		self.serve(socket, app, request, path, endpoint, slot).await;
	}

	/// Runs one admitted socket and retains its reservation until transport and controller cleanup finish.
	async fn serve(
		self: Arc<Self>,
		mut socket: Box<dyn Socket>,
		app: Arc<App>,
		request: Request,
		path: String,
		endpoint: Arc<WebSocketEndpoint>,
		_slot: ConnectionSlot,
	) {
		let (outgoing, mut output) = mpsc::channel(
			self.options.limits.max_buffered_bytes.min(Semaphore::MAX_PERMITS),
		);
		let (input, incoming) = mpsc::channel(self.options.limits.max_pending_messages);
		let connection = Connection::new(&self, path, endpoint, request, app, outgoing);
		let admitted = {
			let mut connections = self.connections.lock().expect("socket registry lock");
			if self.closed.load(Ordering::SeqCst) {
				false
			} else {
				connections.insert(connection.id.clone(), Arc::clone(&connection));
				true
			}
		};
		if !admitted {
			let _ = tokio::time::timeout(
				self.options.limits.shutdown_timeout,
				socket.send(Message::CloseCode(1001)),
			)
			.await;
			return;
		}
		let mut worker = tokio::spawn(Arc::clone(&connection).worker(incoming));
		let heartbeat = tokio::spawn(Arc::clone(&connection).heartbeat());
		let auth_connection = Arc::clone(&connection);
		let auth_timeout = self.options.limits.auth_timeout;
		let auth_timer = tokio::spawn(async move {
			tokio::select! {_ = auth_connection.signal.cancelled()=>{},_ = tokio::time::sleep(auth_timeout)=>{if !auth_connection.ready.load(Ordering::SeqCst){auth_connection.stop(4401);}}}
		});
		loop {
			tokio::select! {biased;_ = connection.signal.cancelled()=>break,
				incoming=socket.receive()=>{match incoming{
					Ok(Some(Message::Text(text)))=>{if text.len()>self.options.limits.max_payload_bytes{connection.stop(1009);}else if connection.pending_messages.fetch_add(1, Ordering::SeqCst) >= self.options.limits.max_pending_messages { connection.pending_messages.fetch_sub(1, Ordering::SeqCst); connection.stop(1008); } else if input.try_send(text).is_err(){connection.stop(1008);}},
					Ok(Some(Message::Pong(_)))=>{connection.alive.store(true,Ordering::SeqCst);},
					Ok(Some(Message::Ping(bytes)))=>{if tokio::time::timeout(self.options.limits.shutdown_timeout,socket.send(Message::Pong(bytes))).await.is_err(){connection.stop(1011);}},
					Ok(Some(Message::Binary(_)))=>connection.stop(1003),
					Ok(Some(Message::CloseCode(code))) => { connection.stop(code); break; },
					Ok(Some(Message::Close)) | Ok(None) => { connection.stop(1000); break; },
					Err(_) => { connection.stop(1011); break; },
				}},
				outbound = output.recv() => {
					let Some(Outbound { message, bytes }) = outbound else { break; };
					let sent = tokio::select! {
						biased;
						_ = connection.signal.cancelled() => break,
						sent = tokio::time::timeout(self.options.limits.shutdown_timeout, socket.send(message)) => sent,
					};
					connection.buffered.fetch_sub(bytes, Ordering::SeqCst);
					if !matches!(sent, Ok(Ok(()))) {
						connection.stop(1011);
					}
				}
			}
		}
		connection.stop(1000);
		let deadline = tokio::time::Instant::now() + self.options.limits.shutdown_timeout;
		let code = connection.close_code.load(Ordering::SeqCst);
		let _ = tokio::time::timeout_at(deadline, socket.send(Message::CloseCode(code))).await;
		heartbeat.abort();
		auth_timer.abort();
		let _ = heartbeat.await;
		let _ = auth_timer.await;
		drop(input);
		if tokio::time::timeout_at(deadline, &mut worker)
			.await
			.is_err()
		{
			worker.abort();
			let _ = worker.await;
		}
		self.remove_connection_memberships(&connection.id);
		if connection.ready.load(Ordering::SeqCst) {
			self.presence_changed(&connection.path);
			if let Some(close) = &connection.endpoint.close {
				let identity = connection.identity_id.lock().expect("socket identity lock").clone();
				let (user_id, principal_id) = match &connection.endpoint.auth {
					EndpointAuth::Session => (identity, None),
					EndpointAuth::Token(_) => (None, identity),
					EndpointAuth::Public => (None, None),
				};
				let metadata = ClosedContext {
					id: connection.id.clone(),
					user_id,
					principal_id,
					code,
				};
				let auth = Arc::clone(&self.auth);
				let callback = connection
					.app
					.request_context()
					.run(auth.run(async { close(metadata).await }));
				let _ =
					tokio::time::timeout_at(deadline, AssertUnwindSafe(callback).catch_unwind())
						.await;
			}
		}
		self.connections
			.lock()
			.expect("socket registry lock")
			.remove(&connection.id);
		self.finished.notify_waiters();
	}

	/// Checks every supplied Origin. Explicit service credentials may omit the header.
	fn allowed_origin(&self, request: &Request, accepts_machine_credentials: bool) -> bool {
		match request.headers.get("origin") {
			Some(origin) => self.options.origins.iter().any(|allowed| allowed == origin),
			None => accepts_machine_credentials,
		}
	}
	/// Checks membership without holding a registry lock across asynchronous authorization.
	fn is_subscribed(&self, name: &str, id: &str) -> bool {
		self.subscriptions
			.lock()
			.expect("subscription lock")
			.get(name)
			.is_some_and(|members| members.contains_key(id))
	}
	/// Removes one browser-controlled subscription and drops empty resource registries.
	fn remove_subscription(&self, name: &str, id: &str) {
		let mut subscriptions = self.subscriptions.lock().expect("subscription lock");
		if let Some(members) = subscriptions.get_mut(name) {
			members.remove(id);
			if members.is_empty() {
				subscriptions.remove(name);
			}
		}
	}
	/// Removes only one connection's trusted membership owner, preserving independently retained joins.
	fn leave_member(&self, name: &str, id: &str) {
		let mut channels = self.members.lock().expect("membership lock");
		if let Some(members) = channels.get_mut(name) {
			if let Some(member) = members.get_mut(id) {
				member.owners -= 1;
				if member.owners == 0 {
					members.remove(id);
				}
			}
			if members.is_empty() {
				channels.remove(name);
			}
		}
	}
	/// Drops all memberships immediately on disconnect, regardless of retained application handles.
	fn remove_connection_memberships(&self, id: &str) {
		self.subscriptions
			.lock()
			.expect("subscription lock")
			.retain(|_, members| {
				members.remove(id);
				!members.is_empty()
			});
		self.members
			.lock()
			.expect("membership lock")
			.retain(|_, members| {
				members.remove(id);
				!members.is_empty()
			});
	}
	/// Reports only safe static lifecycle diagnostics and contains application reporter panics.
	pub(crate) fn report(&self, message: &str) {
		if let Some(report) = &self.options.on_error {
			let _ = std::panic::catch_unwind(AssertUnwindSafe(|| report(message)));
		}
	}
}

/// Cleanup-owned presence subscription; dropping it cancels pending listener work.
pub struct PresenceListener {
	task: tokio::task::JoinHandle<()>,
}
impl PresenceListener {
	/// Reports whether the owned listener has stopped, including service-wide shutdown.
	pub fn is_closed(&self) -> bool {
		self.task.is_finished()
	}

	/// Explicitly disposes the listener without affecting any other observer.
	pub fn close(&self) {
		self.task.abort();
	}
}
impl Drop for PresenceListener {
	/// Releases the observer task when its application owner leaves scope.
	fn drop(&mut self) {
		self.task.abort();
	}
}

/// Cleanup-owned trusted local membership, automatically invalid after socket disconnection.
pub struct ChannelMembership {
	service: Weak<WebSockets>,
	name: String,
	id: String,
	left: AtomicBool,
}
impl ChannelMembership {
	/// Leaves once and preserves independently owned membership handles.
	pub fn leave(&self) {
		if !self.left.swap(true, Ordering::SeqCst) {
			if let Some(service) = self.service.upgrade() {
				service.leave_member(&self.name, &self.id);
			}
		}
	}
}
impl Drop for ChannelMembership {
	/// Releases membership on ordinary application ownership cleanup.
	fn drop(&mut self) {
		self.leave();
	}
}

/// Strict internal publication envelope; arbitrary unexpected fields are rejected.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishEnvelope {
	channel: String,
	event: String,
	#[serde(default)]
	data: Value,
}
/// Acknowledges reception without exposing recipient counts or allowing intermediary caching.
fn publication_response(status: u16, message: &str) -> StreamingResponse {
	let mut response = Response::text(status, message);
	response.headers.insert("cache-control".into(), "no-store".into());
	StreamingResponse::buffered(response)
}
/// Validates private worker authentication keys before exposing any receiver or client.
fn validate_secret(secret: &str) -> Result<(), WebSocketError> {
	if !(32..=256).contains(&secret.len())
		|| !secret
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
	{
		Err(WebSocketError(
			"publication secret must be 32 to 256 URL-safe characters",
		))
	} else {
		Ok(())
	}
}
/// Validates publication names and bounded envelope bytes before retaining or contacting recipients.
fn validate_publication(
	name: &str,
	event: &str,
	data: &Value,
	max: usize,
) -> Result<(), WebSocketError> {
	if !valid_channel(name)
		|| event.is_empty()
		|| event.len() > 256
		|| event.chars().any(char::is_control)
		|| serde_json::to_vec(&json!({"channel":name,"event":event,"data":data}))
			.map_err(|_| WebSocketError("invalid publication"))?
			.len() > max
	{
		Err(WebSocketError("invalid or oversized channel publication"))
	} else {
		Ok(())
	}
}
