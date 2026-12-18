//! Request lifetimes exercised through a real peer socket and the production adapter.

use std::sync::Arc;
use std::time::Duration;

use db3_app::http::{
	request_cancellation, Method, RequestCancellation, Response, Router, StreamingResponse,
};
use db3_app::queue::Cancellation;
use db3_app::{App, AppOptions};
use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

const BUDGET: Duration = Duration::from_secs(3);

/// Opens an HTTP stream and waits until the application's first bytes reach the client.
async fn start_stream(address: std::net::SocketAddr) -> TcpStream {
	let mut client = TcpStream::connect(address).await.unwrap();
	client
		.write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n")
		.await
		.unwrap();
	timeout(BUDGET, async {
		let mut response = Vec::new();
		let mut chunk = [0; 256];
		while !response.windows(12).any(|value| value == b"ready-to-cut") {
			let read = client.read(&mut chunk).await.unwrap();
			assert!(read > 0, "response ended before its first chunk");
			response.extend_from_slice(&chunk[..read]);
			assert!(
				response.len() <= 4096,
				"response exceeded the test's header bound"
			);
		}
		assert!(response.starts_with(b"HTTP/1.1 200"));
	})
	.await
	.unwrap();
	client
}

/// Releases only the work belonging to a disconnected client, even after response headers.
#[tokio::test]
async fn disconnect_cancels_the_matching_request_lifetime() {
	let application = Arc::new(App::new(AppOptions::default()).unwrap());
	let (observed, mut signals) = mpsc::channel::<RequestCancellation>(2);
	let mut routes = Router::new();
	let buffered = observed.clone();
	routes
		.route(Method::Get, "/pending", move |_, app| {
			let buffered = buffered.clone();
			async move {
				buffered
					.send(request_cancellation(&app).unwrap())
					.await
					.unwrap();
				std::future::pending().await
			}
		})
		.unwrap();
	routes
		.stream_route(Method::Get, "/stream", move |_, app| {
			let observed = observed.clone();
			async move {
				let cancellation = request_cancellation(&app).unwrap();
				observed.send(cancellation).await.unwrap();
				let mut response = StreamingResponse::buffered(Response::text(200, "ready-to-cut"));
				response.body = Box::pin(response.body.chain(futures_util::stream::pending()));
				Ok(response)
			}
		})
		.unwrap();
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let stop = Cancellation::new();
	let mut server = super::OwnedServer(tokio::spawn(crate::serve(
		listener,
		application,
		routes,
		1024,
		stop.clone(),
	)));
	let first = start_stream(address).await;
	let first_signal = timeout(BUDGET, signals.recv()).await.unwrap().unwrap();
	let second = start_stream(address).await;
	let second_signal = timeout(BUDGET, signals.recv()).await.unwrap().unwrap();

	drop(first);
	timeout(BUDGET, first_signal.cancelled()).await.unwrap();
	assert!(!second_signal.is_cancelled());
	drop(second);
	timeout(BUDGET, second_signal.cancelled()).await.unwrap();
	let mut pending = TcpStream::connect(address).await.unwrap();
	pending
		.write_all(b"GET /pending HTTP/1.1\r\nHost: localhost\r\n\r\n")
		.await
		.unwrap();
	let pending_signal = timeout(BUDGET, signals.recv()).await.unwrap().unwrap();
	assert!(!pending_signal.is_cancelled());
	drop(pending);
	timeout(BUDGET, pending_signal.cancelled()).await.unwrap();
	stop.cancel();
	timeout(BUDGET, &mut server.0)
		.await
		.unwrap()
		.unwrap()
		.unwrap();
}
