use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use db3_app::http::{Method, Response, Router};
use db3_app::{App, AppOptions};
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite};
use tower::ServiceExt;

use super::axum_router;

mod body_limits;
mod request_lifetime;

/// Axum sends the original path to the framework-owned pattern matcher.
#[tokio::test]
async fn serves_named_application_paths() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.route(Method::Get, "/notes/:id", |_, app| async move {
			let parameters = db3_app::http::path_parameters(&app).unwrap();
			Ok(Response::text(200, parameters["id"].clone()))
		})
		.unwrap();
	let server = axum_router(app, routes, 1024);
	let response = server
		.oneshot(Request::builder().uri("/notes/a%20b").body(Body::empty()).unwrap())
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	assert_eq!(to_bytes(response.into_body(), 100).await.unwrap().as_ref(), b"a b");
}

/// Owns a test listener task so an assertion cannot leave the transport running.
struct OwnedServer(tokio::task::JoinHandle<std::io::Result<()>>);
impl Drop for OwnedServer {
	/// Aborts only the task-created local transport if graceful cleanup has not completed.
	fn drop(&mut self){self.0.abort();}
}

/// Client-controlled proxy headers cannot overwrite the native TCP peer used by rate limits and sessions.
#[tokio::test]
async fn transport_peer_is_independent_of_forwarded_headers() {
	use tokio::io::{AsyncReadExt,AsyncWriteExt};
	let app=Arc::new(App::new(AppOptions::default()).unwrap());let mut routes=Router::new();
	routes.route(Method::Get,"/peer",|request,_|async move{Ok(Response::text(200,request.remote_address.map(|address|address.to_string()).unwrap_or_else(||"missing".into())))}).unwrap();
	let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();let stop=db3_app::queue::Cancellation::new();let signal=stop.clone();let host=Arc::clone(&app);
	let mut server=OwnedServer(tokio::spawn(async move{super::serve(listener,host,routes,1024,signal).await}));
	let mut stream=tokio::net::TcpStream::connect(address).await.unwrap();
	stream.write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.55\r\nForwarded: for=198.51.100.56\r\nConnection: close\r\n\r\n").await.unwrap();
	let mut output=Vec::new();tokio::time::timeout(std::time::Duration::from_secs(3),stream.read_to_end(&mut output)).await.unwrap().unwrap();
	let response=String::from_utf8(output).unwrap();assert!(response.ends_with("127.0.0.1"),"native peer: {response}");assert!(!response.contains("198.51.100"));
	stop.cancel();tokio::time::timeout(std::time::Duration::from_secs(3),&mut server.0).await.unwrap().unwrap().unwrap();app.close().await.unwrap();
}

/// Tests the real adapter with an in-process Axum HTTP request.
#[tokio::test]
async fn routes_without_leaking_axum_into_application_handlers() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.route(Method::Post, "/echo", |request, _app| async move {
			Ok(Response::text(
				200,
				String::from_utf8(request.body).unwrap(),
			))
		})
		.unwrap();
	let server = axum_router(app, routes, 4);
	let request = Request::builder()
		.method("POST")
		.uri("/echo")
		.body(Body::from("okay"))
		.unwrap();
	let response = server.clone().oneshot(request).await.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	assert_eq!(
		to_bytes(response.into_body(), 100).await.unwrap().as_ref(),
		b"okay"
	);

	let oversized = Request::builder()
		.method("POST")
		.uri("/echo")
		.body(Body::from("too long"))
		.unwrap();
	let response = server.oneshot(oversized).await.unwrap();
	assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

/// Upgrades a real socket while keeping the application handler Axum-free.
#[tokio::test]
async fn upgrades_and_echoes_websocket_messages() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.websocket("/ws", |mut socket, _app| async move {
			if let Ok(Some(message)) = socket.receive().await {
				let _ = socket.send(message).await;
			}
		})
		.unwrap();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		axum::serve(listener, axum_router(app, routes, 1024))
			.await
			.unwrap();
	});
	let (mut client, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
	client
		.send(tungstenite::Message::Text("hello".into()))
		.await
		.unwrap();
	let response = client.next().await.unwrap().unwrap();
	assert_eq!(response.into_text().unwrap(), "hello");
	client.close(None).await.unwrap();
	server.abort();
	let _ = server.await;
}

/// Preserves Origin, HttpOnly-cookie headers and query metadata for transport-independent socket handlers.
#[tokio::test]
async fn socket_upgrade_preserves_original_request_metadata() {
	use tokio_tungstenite::tungstenite::client::IntoClientRequest;
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.websocket_with_request("/metadata", |mut socket, _app, request| async move {
			let metadata = format!(
				"{}|{}|{}|{}",
				request.path,
				request.query.unwrap_or_default(),
				request.headers.get("origin").cloned().unwrap_or_default(),
				request.headers.get("cookie").cloned().unwrap_or_default()
			);
			let _ = socket
				.send(db3_app::websocket::Message::Text(metadata))
				.await;
		})
		.unwrap();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		axum::serve(listener, axum_router(app, routes, 1024))
			.await
			.unwrap();
	});
	let result = async {
		let mut request = format!("ws://{address}/metadata?room=one")
			.into_client_request()
			.unwrap();
		request
			.headers_mut()
			.insert("origin", "http://fixture.invalid".parse().unwrap());
		request
			.headers_mut()
			.insert("cookie", "session=fixture-token".parse().unwrap());
		let (mut client, _) = connect_async(request).await.unwrap();
		let response = client.next().await.unwrap().unwrap().into_text().unwrap();
		assert_eq!(
			response,
			"/metadata|room=one|http://fixture.invalid|session=fixture-token"
		);
		let _ = client.close(None).await;
	};
	let outcome = std::panic::AssertUnwindSafe(result).catch_unwind().await;
	server.abort();
	let _ = server.await;
	if let Err(panic) = outcome {
		std::panic::resume_unwind(panic);
	}
}

/// Refuses an origin before HTTP upgrade or application socket work can run.
#[tokio::test]
async fn socket_preflight_refuses_before_upgrade() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.websocket("/guarded", |_socket, _app| async {
			panic!("refused upgrade cannot run handler")
		})
		.unwrap();
	routes
		.websocket_preflight("/guarded", |_request, _app| async {
			Err(Response::text(403, "Forbidden"))
		})
		.unwrap();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		axum::serve(listener, axum_router(app, routes, 1024))
			.await
			.unwrap();
	});
	let result = connect_async(format!("ws://{address}/guarded")).await;
	server.abort();
	let _ = server.await;
	assert!(
		matches!(result,Err(tungstenite::Error::Http(response))if response.status()==StatusCode::FORBIDDEN)
	);
}

/// Streams responses incrementally and rejects oversized streamed requests before application use.
#[tokio::test]
async fn streaming_routes_use_real_body_backpressure_and_request_limits() {
	use db3_app::http::{Response as FrameworkResponse, StreamingResponse};
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.stream_route(Method::Post, "/stream", |request, _| async move {
			let (_, bytes) = request.read_bounded(4).await?;
			Ok(StreamingResponse::buffered(FrameworkResponse::text(
				200,
				String::from_utf8(bytes).unwrap(),
			)))
		})
		.unwrap();
	let server = axum_router(app, routes, 4);
	let response = server
		.clone()
		.oneshot(
			Request::builder()
				.method("POST")
				.uri("/stream")
				.body(Body::from("okay"))
				.unwrap(),
		)
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::OK);
	assert_eq!(
		to_bytes(response.into_body(), 100).await.unwrap().as_ref(),
		b"okay"
	);
	let response = server
		.oneshot(
			Request::builder()
				.method("POST")
				.uri("/stream")
				.body(Body::from("too long"))
				.unwrap(),
		)
		.await
		.unwrap();
	assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
