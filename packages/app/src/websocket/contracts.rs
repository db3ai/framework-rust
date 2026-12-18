//! Typed JSON endpoint, access-policy and bounded-runtime contracts.

use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use zeroize::Zeroizing;

use super::SocketContext;
use crate::auth::Identity;
use crate::http::Request;
use crate::queue::Cancellation;
use crate::App;

/// Safe WebSocket setup/protocol/publisher failures without raw frames or credentials.
#[derive(Clone, Debug)]
pub struct WebSocketError(pub &'static str);
impl std::fmt::Display for WebSocketError {
	/// Exposes only static safe explanations selected by the service.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(self.0)
	}
}
impl std::error::Error for WebSocketError {}

/// Fresh immutable access context; authorization callbacks cannot send through this interface.
#[derive(Clone)]
pub struct AccessContext {
	pub id: String,
	pub user_id: Option<String>,
	pub user: Option<Identity>,
	/// Application-verified service identity and fresh claims on token endpoints.
	pub principal: Option<WebSocketPrincipal>,
	pub request: Request,
	pub signal: Cancellation,
	pub app: Arc<App>,
}

/// Fresh resource authorization with extracted whole-segment channel parameters.
#[derive(Clone)]
pub struct ChannelContext {
	pub connection: AccessContext,
	pub channel: String,
	pub params: BTreeMap<String, String>,
}
/// Endpoint/resource access decisions are pure and explicitly asynchronous.
pub type CheckFuture = Pin<Box<dyn Future<Output = bool> + Send>>;
/// One sequential controller action result.
pub type ActionFuture = Pin<Box<dyn Future<Output = Result<(), WebSocketError>> + Send>>;
/// Explicit cleanup callback without authenticated request state.
pub type CloseFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
/// Cookie-token resolver, invoked instead of accepting an untrusted frame token.
pub type TokenFuture = Pin<Box<dyn Future<Output = Option<String>> + Send>>;
/// Upgrade token policy receives only the original request metadata.
pub type TokenResolver = Arc<dyn Fn(Request) -> TokenFuture + Send + Sync>;
/// The result of resolving an explicit service bearer against current credentials.
pub type PrincipalFuture =
	Pin<Box<dyn Future<Output = Result<Option<WebSocketPrincipal>, WebSocketError>> + Send>>;
type TokenAuthenticator = Arc<dyn Fn(Zeroizing<String>, Request) -> PrincipalFuture + Send + Sync>;
/// Endpoint authorization cannot send data while deciding access.
pub type AccessPolicy = Arc<dyn Fn(AccessContext) -> CheckFuture + Send + Sync>;
/// Resource policy must decide current channel membership independently of connection authentication.
pub type ChannelPolicy = Arc<dyn Fn(ChannelContext) -> CheckFuture + Send + Sync>;

/// Cleanup metadata; close callbacks must not rely on an authenticated caller scope.
#[derive(Clone)]
pub struct ClosedContext {
	pub id: String,
	pub user_id: Option<String>,
	/// The original authenticated service principal ID, separate from user identity.
	pub principal_id: Option<String>,
	pub code: u16,
}

/// A service principal resolved by application policy. Its ID must stay stable for one connection.
#[derive(Clone)]
pub struct WebSocketPrincipal {
	pub id: String,
	claims: Option<Arc<dyn Any + Send + Sync>>,
}

impl WebSocketPrincipal {
	/// Starts with an application-owned stable ID without additional claims.
	pub fn new(id: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			claims: None,
		}
	}
	/// Attaches fresh, typed application claims for endpoint policies and controller actions.
	pub fn with_claims(mut self, claims: impl Any + Send + Sync) -> Self {
		self.claims = Some(Arc::new(claims));
		self
	}

	/// Reads the claims returned by the current token check when their type matches.
	pub fn claims<T: Any>(&self) -> Option<&T> {
		self.claims.as_deref()?.downcast_ref::<T>()
	}
}

/// One private channel pattern, such as website:{websiteId}:jobs.
#[derive(Clone)]
pub struct ChannelDefinition {
	pub(crate) pattern: String,
	pub(crate) authorize: ChannelPolicy,
}
impl ChannelDefinition {
	/// Validates a whole-segment pattern and records an explicit resource policy.
	pub fn new<F, Fut>(pattern: impl Into<String>, authorize: F) -> Result<Self, WebSocketError>
	where
		F: Fn(ChannelContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = bool> + Send + 'static,
	{
		let pattern = pattern.into();
		let mut names = std::collections::HashSet::new();
		if pattern.is_empty()
			|| pattern.len() > 256
			|| pattern.split(':').any(|segment| {
				if let Some(name) = segment
					.strip_prefix('{')
					.and_then(|part| part.strip_suffix('}'))
				{
					let mut bytes = name.bytes();
					!bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
						|| !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
						|| !names.insert(name.to_owned())
				} else {
					!valid_segment(segment)
				}
			}) {
			return Err(WebSocketError("invalid channel pattern"));
		}
		Ok(Self {
			pattern,
			authorize: Arc::new(move |context| Box::pin(authorize(context))),
		})
	}
}

/// Synchronous application JSON validation before an endpoint controller action.
pub type MessageParser = Arc<dyn Fn(Value) -> Result<Value, WebSocketError> + Send + Sync>;
/// Server-only diagnostic callback that receives safe service-selected messages.
pub type SocketErrorReporter = Arc<dyn Fn(&str) + Send + Sync>;

/// Selects the credential source and isolation policy for an endpoint.
#[derive(Clone, Default)]
pub(crate) enum EndpointAuth {
	#[default]
	Session,
	Public,
	Token(TokenAuthenticator),
}

/// Controller-style endpoint with required authentication unless explicitly public.
#[derive(Clone, Default)]
pub struct WebSocketEndpoint {
	pub(crate) auth: EndpointAuth,
	pub(crate) authorize: Option<AccessPolicy>,
	pub(crate) channels: Vec<ChannelDefinition>,
	pub(crate) open: Option<Arc<dyn Fn(SocketContext) -> ActionFuture + Send + Sync>>,
	pub(crate) message: Option<Arc<dyn Fn(SocketContext, Value) -> ActionFuture + Send + Sync>>,
	pub(crate) parse: Option<MessageParser>,
	pub(crate) close: Option<Arc<dyn Fn(ClosedContext) -> CloseFuture + Send + Sync>>,
}
impl WebSocketEndpoint {
	/// Creates an authenticated endpoint with no implicit actions or permissions.
	pub fn new() -> Self {
		Self::default()
	}
	/// Explicitly opts into anonymous connections with no cookie-derived identity.
	pub fn public(mut self) -> Self {
		self.auth = EndpointAuth::Public;
		self
	}
	/// Authenticates explicit bearer frames with application policy on actions, sends and heartbeats.
	/// A token endpoint has no session user or browser subscriptions. Return `Ok(None)` to deny or revoke.
	pub fn token<F, Fut>(mut self, authenticate: F) -> Self
	where
		F: Fn(Zeroizing<String>, Request) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Option<WebSocketPrincipal>, WebSocketError>> + Send + 'static,
	{
		self.auth = EndpointAuth::Token(Arc::new(move |token, request| {
			Box::pin(authenticate(token, request))
		}));
		self
	}
	/// Attaches a pure access policy rechecked before actions, sends and heartbeats.
	pub fn authorize<F, Fut>(mut self, policy: F) -> Self
	where
		F: Fn(AccessContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = bool> + Send + 'static,
	{
		self.authorize = Some(Arc::new(move |context| Box::pin(policy(context))));
		self
	}
	/// Adds a private named-channel resource authorization definition.
	pub fn channel(mut self, definition: ChannelDefinition) -> Self {
		self.channels.push(definition);
		self
	}
	/// Adds one action called after successful authentication and ready acknowledgement.
	pub fn on_open<F, Fut>(mut self, action: F) -> Self
	where
		F: Fn(SocketContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), WebSocketError>> + Send + 'static,
	{
		self.open = Some(Arc::new(move |context| Box::pin(action(context))));
		self
	}
	/// Adds a sequential JSON-message controller action.
	pub fn on_message<F, Fut>(mut self, action: F) -> Self
	where
		F: Fn(SocketContext, Value) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), WebSocketError>> + Send + 'static,
	{
		self.message = Some(Arc::new(move |context, value| {
			Box::pin(action(context, value))
		}));
		self
	}
	/// Validates application payloads before the controller action can run.
	pub fn parse(
		mut self,
		parse: impl Fn(Value) -> Result<Value, WebSocketError> + Send + Sync + 'static,
	) -> Self {
		self.parse = Some(Arc::new(parse));
		self
	}
	/// Attaches bounded cleanup that runs without a retained authenticated request context.
	pub fn on_close<F, Fut>(mut self, action: F) -> Self
	where
		F: Fn(ClosedContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ()> + Send + 'static,
	{
		self.close = Some(Arc::new(move |context| Box::pin(action(context))));
		self
	}
}

/// Limits include unauthenticated connections and pending authorization work.
#[derive(Clone)]
pub struct SocketLimits {
	pub max_connections: usize,
	/// Zero selects one quarter of total capacity, leaving space for authenticated connections.
	pub max_public_connections: usize,
	/// Zero selects the lower of 16 peers and the total public capacity.
	pub max_public_connections_per_source: usize,
	pub max_payload_bytes: usize,
	pub max_buffered_bytes: usize,
	pub max_pending_messages: usize,
	pub max_pending_sends: usize,
	pub auth_timeout: Duration,
	pub heartbeat: Duration,
	pub shutdown_timeout: Duration,
}
impl Default for SocketLimits {
	/// Uses the reference defaults for sockets, frames, queues and lifecycle deadlines.
	fn default() -> Self {
		Self {
			max_connections: 1000,
			max_public_connections: 0,
			max_public_connections_per_source: 0,
			max_payload_bytes: 65_536,
			max_buffered_bytes: 262_144,
			max_pending_messages: 16,
			max_pending_sends: 32,
			auth_timeout: Duration::from_secs(5),
			heartbeat: Duration::from_secs(30),
			shutdown_timeout: Duration::from_secs(3),
		}
	}
}

/// Optional trusted worker-to-API publication endpoint.
#[derive(Clone)]
pub struct RemotePublisher {
	pub url: String,
	pub token: String,
	pub timeout: Duration,
}
/// Explicit origin/token policies and bounded process-local runtime configuration.
#[derive(Clone)]
pub struct SocketOptions {
	pub origins: Vec<String>,
	pub resolve_token: Option<TokenResolver>,
	pub limits: SocketLimits,
	pub remote_publish: Option<RemotePublisher>,
	pub on_error: Option<SocketErrorReporter>,
}
impl Default for SocketOptions {
	/// Requires consuming applications to provide allowed origins explicitly.
	fn default() -> Self {
		Self {
			origins: vec![],
			resolve_token: None,
			limits: SocketLimits::default(),
			remote_publish: None,
			on_error: None,
		}
	}
}

/// Approximate authenticated local presence; this does not grant permission to enumerate other users.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Presence {
	pub user_id: String,
	pub connections: usize,
}

/// Matches literal colon segments and extracts parameters without separator ambiguity.
pub(crate) fn match_channel(pattern: &str, name: &str) -> Option<BTreeMap<String, String>> {
	let expected: Vec<_> = pattern.split(':').collect();
	let actual: Vec<_> = name.split(':').collect();
	if expected.len() != actual.len() {
		return None;
	}
	let mut params = BTreeMap::new();
	for (expected, actual) in expected.into_iter().zip(actual) {
		if let Some(parameter) = expected
			.strip_prefix('{')
			.and_then(|value| value.strip_suffix('}'))
		{
			params.insert(parameter.into(), actual.into());
		} else if expected != actual {
			return None;
		}
	}
	Some(params)
}
/// Validates concrete channel/event segments without allowing control characters or empty separators.
pub(crate) fn valid_segment(segment: &str) -> bool {
	!segment.is_empty()
		&& segment
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}
/// Validates a concrete channel name before touching membership registries.
pub(crate) fn valid_channel(name: &str) -> bool {
	!name.is_empty() && name.len() <= 256 && name.split(':').all(valid_segment)
}
