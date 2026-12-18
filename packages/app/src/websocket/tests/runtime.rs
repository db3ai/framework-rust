//! Real network sockets and actual MariaDB sessions for service access and lifecycle verification.

#[path = "../../testing/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::future::Future;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use db3_app::auth::{Auth, AuthOptions, TokenOptions};
use db3_app::http::{Method, Request, Router};
use db3_app::queue::Cancellation;
use db3_app::security::{ScryptOptions, ScryptPasswordHash};
use db3_app::websocket::*;
use db3_app::{App, AppOptions};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use support::{with_database, TestResult};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_hdr_async, connect_async, tungstenite, WebSocketStream};
use tungstenite::client::IntoClientRequest;

/// Real Tokio/Tungstenite transport used only to exercise the framework's adapter-neutral service.
struct Wire(WebSocketStream<TcpStream>);
impl Socket for Wire {
	/// Decodes a real wire frame into the framework transport contract.
	fn receive(&mut self) -> SocketFuture<'_, Option<Message>> {
		Box::pin(async {
			match self.0.next().await {
				None => Ok(None),
				Some(Err(_)) => Err("socket read failed".into()),
				Some(Ok(frame)) => Ok(Some(match frame {
					tungstenite::Message::Text(text) => Message::Text(text.to_string()),
					tungstenite::Message::Binary(bytes) => Message::Binary(bytes.into()),
					tungstenite::Message::Ping(bytes) => Message::Ping(bytes.into()),
					tungstenite::Message::Pong(bytes) => Message::Pong(bytes.into()),
					tungstenite::Message::Close(_) => Message::Close,
					_ => return Err("unsupported frame".into()),
				})),
			}
		})
	}
	/// Sends actual protocol frames through the owned local TCP WebSocket.
	fn send(&mut self, message: Message) -> SocketFuture<'_, ()> {
		Box::pin(async {
			let frame = match message {
				Message::Text(text) => tungstenite::Message::Text(text.into()),
				Message::Binary(bytes) => tungstenite::Message::Binary(bytes.into()),
				Message::Ping(bytes) => tungstenite::Message::Ping(bytes.into()),
				Message::Pong(bytes) => tungstenite::Message::Pong(bytes.into()),
				Message::Close => tungstenite::Message::Close(None),
				Message::CloseCode(code) => {
					tungstenite::Message::Close(Some(tungstenite::protocol::CloseFrame {
						code: code.into(),
						reason: "".into(),
					}))
				}
			};
			self.0
				.send(frame)
				.await
				.map_err(|_| "socket send failed".into())
		})
	}
}

/// Starts a real protocol listener and guarantees task/socket cleanup even when a case panics.
#[allow(clippy::result_large_err)] // Tungstenite fixes its handshake callback error to an owned HTTP response.
async fn with_server<F, Fut>(
	service: Arc<WebSockets>,
	endpoint: WebSocketEndpoint,
	test: F,
) -> TestResult
where
	F: FnOnce(String, Arc<WebSockets>) -> Fut,
	Fut: Future<Output = TestResult>,
{
	let mut router = Router::new();
	service.mount(&mut router, "/ws", endpoint)?;
	let handler = router.websocket_routes().pop().unwrap().1;
	let app = Arc::new(App::new(AppOptions::default())?);
	let listener = TcpListener::bind("127.0.0.1:0").await?;
	let address = listener.local_addr()?;
	let stop = Cancellation::new();
	let stopping = stop.clone();
	let server = tokio::spawn(async move {
		let mut clients = tokio::task::JoinSet::new();
		loop {
			tokio::select! {_ = stopping.cancelled()=>break,accepted=listener.accept()=>{let Ok((stream,_))=accepted else{break;};let handler=Arc::clone(&handler);let app=Arc::clone(&app);clients.spawn(async move{
				let metadata=Arc::new(Mutex::new(None));let captured=Arc::clone(&metadata);
				let socket=accept_hdr_async(stream,move|request:&tungstenite::handshake::server::Request,response:tungstenite::handshake::server::Response|{let headers=request.headers().iter().filter_map(|(name,value)|value.to_str().ok().map(|value|(name.as_str().into(),value.into()))).collect::<BTreeMap<_,_>>();*captured.lock().unwrap()=Some(Request{ remote_address: None,method:Method::Get,path:request.uri().path().into(),query:request.uri().query().map(str::to_owned),headers,body:vec![]});Ok(response)}).await;
				if let Ok(socket)=socket{let request=metadata.lock().unwrap().take().unwrap();handler(Box::new(Wire(socket)),app,request).await;}
			});}}
		}
		clients.abort_all();
		while clients.join_next().await.is_some() {}
	});
	let result = AssertUnwindSafe(test(format!("ws://{address}/ws"), Arc::clone(&service)))
		.catch_unwind()
		.await;
	service.close().await;
	stop.cancel();
	let _ = server.await;
	match result {
		Ok(result) => result,
		Err(panic) => resume_unwind(panic),
	}
}

/// Opens an accepted-origin real socket, optionally carrying an HttpOnly-style session cookie.
async fn connect(
	url: &str,
	cookie: Option<&str>,
) -> Result<
	WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
	Box<dyn std::error::Error + Send + Sync>,
> {
	let mut request = url.into_client_request()?;
	request
		.headers_mut()
		.insert("origin", "http://fixture.invalid".parse()?);
	if let Some(cookie) = cookie {
		request.headers_mut().insert("cookie", cookie.parse()?);
	}
	Ok(connect_async(request).await?.0)
}
/// Sends one client protocol JSON frame without queueing or replay.
async fn send(
	client: &mut WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
	frame: Value,
) -> TestResult {
	client
		.send(tungstenite::Message::Text(frame.to_string().into()))
		.await?;
	Ok(())
}
/// Reads an application frame while replying to real heartbeat pings.
async fn next(
	client: &mut WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
) -> Result<Option<Value>, Box<dyn std::error::Error + Send + Sync>> {
	tokio::time::timeout(Duration::from_secs(3), async {
		loop {
			match client.next().await {
				Some(Ok(tungstenite::Message::Text(text))) => {
					return Ok(Some(serde_json::from_str(&text)?))
				}
				Some(Ok(tungstenite::Message::Ping(bytes))) => {
					client.send(tungstenite::Message::Pong(bytes)).await?;
				}
				Some(Ok(tungstenite::Message::Close(_))) | None => return Ok(None),
				Some(Err(error)) => {
					return Err(Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
				}
				_ => {}
			}
		}
	})
	.await?
}
/// Configures real crypto/password persistence with inexpensive fixture-only cost parameters.
async fn auth(
	database: db3_app::db::Database,
) -> Result<Arc<Auth>, Box<dyn std::error::Error + Send + Sync>> {
	let passwords = Arc::new(ScryptPasswordHash::new(ScryptOptions {
		cost: 1024,
		block_size: 1,
		..ScryptOptions::default()
	})?);
	let auth = Arc::new(Auth::new(database, AuthOptions::default(), passwords)?);
	auth.install_schema().await?;
	Ok(auth)
}
/// Chooses explicit origin ownership and short deterministic heartbeat deadlines.
fn options() -> SocketOptions {
	SocketOptions {
		origins: vec!["http://fixture.invalid".into()],
		limits: SocketLimits {
			heartbeat: Duration::from_millis(200),
			auth_timeout: Duration::from_millis(500),
			shutdown_timeout: Duration::from_millis(500),
			..SocketLimits::default()
		},
		..SocketOptions::default()
	}
}

/// Isolates two live accounts, rechecks server sends, removes private channel membership and revokes sessions.
#[tokio::test]
async fn fresh_actions_channels_and_presence_follow_current_authorization() -> TestResult {
	with_database("ws_accounts", |database| async move {
		let auth = auth(database).await?;
		let ada = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?;
		let grace = auth
			.register_with_password(
				"Grace",
				"grace@example.com",
				"correct password two",
				TokenOptions::default(),
			)
			.await?;
		let service = WebSockets::new(auth.clone(), options())?;
		let allowed = Arc::new(AtomicBool::new(true));
		let policy = allowed.clone();
		let action_auth = auth.clone();
		let endpoint = WebSocketEndpoint::new()
			.channel(ChannelDefinition::new("user:{userId}", move |context| {
				let allowed = policy.load(Ordering::SeqCst);
				async move {
					allowed
						&& context.connection.user_id.as_deref()
							== context.params.get("userId").map(String::as_str)
				}
			})?)
			.on_message(move |context, data| {
				let auth = action_auth.clone();
				async move {
					assert_eq!(auth.require_user().unwrap().id, context.user_id().unwrap());
					context
						.send(json!({"userId":context.user_id(),"data":data}))
						.await;
					Ok(())
				}
			});
		with_server(service, endpoint, move |url, service| async move {
			let mut left = connect(&url, None).await?;
			let mut right = connect(&url, None).await?;
			send(&mut left, json!({"type":"authenticate","token":ada.token})).await?;
			send(
				&mut right,
				json!({"type":"authenticate","token":grace.token}),
			)
			.await?;
			assert_eq!(next(&mut left).await?.unwrap()["type"], "ready");
			assert_eq!(next(&mut right).await?.unwrap()["type"], "ready");
			send(&mut left, json!({"type":"message","data":"left"})).await?;
			send(&mut right, json!({"type":"message","data":"right"})).await?;
			assert_eq!(
				next(&mut left).await?.unwrap()["data"]["userId"],
				ada.user.id
			);
			assert_eq!(
				next(&mut right).await?.unwrap()["data"]["userId"],
				grace.user.id
			);
			assert_eq!(service.presence("/ws").len(), 2);
			let channel = format!("user:{}", ada.user.id);
			send(
				&mut left,
				json!({"type":"message","data":{"type":"channel.subscribe","channel":channel}}),
			)
			.await?;
			assert_eq!(
				next(&mut left).await?.unwrap()["data"]["type"],
				"channel.subscribed"
			);
			send(
				&mut right,
				json!({"type":"message","data":{"type":"channel.subscribe","channel":channel}}),
			)
			.await?;
			assert_eq!(
				next(&mut right).await?.unwrap()["data"]["type"],
				"channel.denied"
			);
			assert_eq!(
				service
					.publish(&channel, "changed", json!({"revision":1}))
					.await?,
				1
			);
			assert_eq!(next(&mut left).await?.unwrap()["data"]["event"], "changed");
			allowed.store(false, Ordering::SeqCst);
			assert_eq!(
				service
					.publish(&channel, "changed", json!({"revision":2}))
					.await?,
				0
			);
			assert_eq!(
				next(&mut left).await?.unwrap()["data"]["type"],
				"channel.denied"
			);
			auth.revoke_all_tokens(&ada.user).await?;
			assert!(next(&mut left).await?.is_none());
			send(&mut right, json!({"type":"message","data":"still live"})).await?;
			assert_eq!(
				next(&mut right).await?.unwrap()["data"]["userId"],
				grace.user.id
			);
			let _ = right.close(None).await;
			Ok(())
		})
		.await
	})
	.await
}

/// Cookie resolution replaces a forged frame bearer, while public endpoints never inherit cookie identity.
#[tokio::test]
async fn cookie_resolution_replaces_frame_token_and_public_auth_remains_anonymous() -> TestResult {
	with_database("ws_cookie", |database| async move {
		let auth = auth(database).await?;
		let user = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?;
		let mut config = options();
		config.resolve_token = Some(Arc::new(|request| {
			Box::pin(async move {
				request
					.headers
					.get("cookie")
					.and_then(|cookie| cookie.strip_prefix("session="))
					.map(str::to_owned)
			})
		}));
		let service = WebSockets::new(auth.clone(), config.clone())?;
		let endpoint = WebSocketEndpoint::new().on_open(|context| async move {
			context.send(json!({"userId":context.user_id()})).await;
			Ok(())
		});
		let token = user.token;
		let id = user.user.id;
		with_server(service, endpoint, move |url, _| async move {
			let mut client = connect(&url, Some(&format!("session={token}"))).await?;
			send(&mut client, json!({"type":"authenticate","token":"forged"})).await?;
			assert_eq!(next(&mut client).await?.unwrap()["type"], "ready");
			assert_eq!(next(&mut client).await?.unwrap()["data"]["userId"], id);
			client.close(None).await?;
			Ok(())
		})
		.await?;
		let service = WebSockets::new(auth, config)?;
		let public = WebSocketEndpoint::new()
			.public()
			.on_open(|context| async move {
				assert!(context.access.user.is_none());
				context
					.send(json!({"anonymous":context.user_id().is_none()}))
					.await;
				Ok(())
			});
		with_server(service, public, move |url, _| async move {
			let mut client = connect(&url, Some("session=invalid-token")).await?;
			send(&mut client, json!({"type":"connect"})).await?;
			assert_eq!(next(&mut client).await?.unwrap()["type"], "ready");
			assert_eq!(next(&mut client).await?.unwrap()["data"]["anonymous"], true);
			client.close(None).await?;
			Ok(())
		})
		.await
	})
	.await
}

/// Checks fresh service claims, retained sends, idle revocation and separate principal cleanup metadata.
#[tokio::test]
async fn token_endpoints_recheck_retained_sends_and_idle_connections() -> TestResult {
	with_database("ws_machine", |database| async move {
		let auth = auth(database).await?;
		let browser = auth.register_with_password(
			"Ada", "ada@example.com", "correct password one", TokenOptions::default(),
		).await?;
		let mut options = options();
		options.limits.heartbeat = Duration::from_secs(1);
		options.resolve_token = Some(Arc::new(|_| panic!("token endpoints use the explicit bearer")));
		let service = WebSockets::new(Arc::clone(&auth), options)?;
		let active = Arc::new(AtomicBool::new(true));
		let live_grant = Arc::clone(&active);
		let (open, mut opens) = tokio::sync::mpsc::unbounded_channel();
		let (close, mut closes) = tokio::sync::mpsc::unbounded_channel();
		let endpoint = WebSocketEndpoint::new()
			.token(move |token, _| {
				let live_grant = Arc::clone(&live_grant);
				async move {
					Ok((token.as_str() == "fixture-machine-bearer" && live_grant.load(Ordering::SeqCst))
						.then(|| WebSocketPrincipal::new("notes-worker").with_claims("notes.read")))
				}
			})
			.authorize(|access| async move {
				access.principal.as_ref().and_then(|principal| principal.claims::<&str>()) == Some(&"notes.read")
			})
			.on_open(move |context| {
				assert!(auth.user().is_none());
				assert!(context.user_id().is_none());
				assert!(context.access.user.is_none());
				assert_eq!(context.principal().map(|principal| principal.id.as_str()), Some("notes-worker"));
				let _ = open.send(context);
				async { Ok(()) }
			})
			.on_close(move |metadata| {
				let _ = close.send(metadata);
				async {}
			});
		let with_channel = endpoint.clone().channel(ChannelDefinition::new("notes:{owner}", |_| async { true })?);
		assert!(service.mount(&mut Router::new(), "/invalid", with_channel).is_err());
		with_server(service, endpoint, move |url, service| async move {
			let bearer = json!({"type":"authenticate","token":"fixture-machine-bearer"});
			let mut client = connect(&url, Some(&format!("session={}", browser.token))).await?;
			send(&mut client, bearer.clone()).await?;
			assert_eq!(next(&mut client).await?, Some(json!({"type":"ready"})));
			let context = tokio::time::timeout(Duration::from_secs(3), opens.recv()).await?
				.ok_or("open context unavailable")?;
			assert!(service.presence("/ws").is_empty());
			active.store(false, Ordering::SeqCst);
			assert!(!context.send(json!({"type":"private"})).await);
			assert!(next(&mut client).await?.is_none());
			let metadata = tokio::time::timeout(Duration::from_secs(3), closes.recv()).await?
				.ok_or("machine cleanup did not run")?;
			assert_eq!(metadata.code, 4401);
			assert_eq!(metadata.principal_id.as_deref(), Some("notes-worker"));
			assert!(metadata.user_id.is_none());

			active.store(true, Ordering::SeqCst);
			let mut idle = connect(&url, None).await?;
			send(&mut idle, bearer).await?;
			assert_eq!(next(&mut idle).await?, Some(json!({"type":"ready"})));
			active.store(false, Ordering::SeqCst);
			assert!(next(&mut idle).await?.is_none());
			let metadata = tokio::time::timeout(Duration::from_secs(3), closes.recv()).await?
				.ok_or("idle machine cleanup did not run")?;
			assert_eq!(metadata.code, 4401);
			Ok(())
		}).await
	}).await
}

/// Authentication deadlines, malformed input and frame bounds disconnect before application work.
#[tokio::test]
async fn protocol_and_pending_authentication_are_bounded() -> TestResult {
	with_database("ws_limits", |database| async move {
		let auth = auth(database).await?;
		let mut config = options();
		config.limits.max_payload_bytes = 256;
		config.limits.max_buffered_bytes = 1024;
		let service = WebSockets::new(auth, config)?;
		with_server(
			service,
			WebSocketEndpoint::new().public(),
			move |url, service| async move {
				let mut pending = connect(&url, None).await?;
				assert!(next(&mut pending).await?.is_none());
				let mut malformed = connect(&url, None).await?;
				malformed
					.send(tungstenite::Message::Text("not JSON".into()))
					.await?;
				assert!(next(&mut malformed).await?.is_none());
				let mut oversized = connect(&url, None).await?;
				oversized
					.send(tungstenite::Message::Text("x".repeat(300).into()))
					.await?;
				assert!(next(&mut oversized).await?.is_none());
				let mut live = connect(&url, None).await?;
				send(&mut live, json!({"type":"connect"})).await?;
				assert_eq!(next(&mut live).await?.unwrap()["type"], "ready");
				service.close().await;
				assert!(next(&mut live).await?.is_none());
				Ok(())
			},
		)
		.await
	})
	.await
}
