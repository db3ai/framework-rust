//! Real HTTP/socket tests for guarded transport and deterministic address policy.

use super::*;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A decoded prefix ignores oversized advertised representation lengths, cancels the remaining body and retains DNS/decompression bounds.
#[tokio::test]
async fn prefix_fetch_bounds_decoded_evidence_and_cancels_large_bodies() {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	let (observed, closed) = tokio::sync::oneshot::channel();
	let task = tokio::spawn(async move {
		let (mut socket, _) = listener.accept().await.unwrap();
		let mut request = [0; 4096];
		let _ = socket.read(&mut request).await;
		socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 25000000\r\n\r\nfirst evidence prefix, unread representation").await.unwrap();
		let mut byte = [0; 1];
		let end = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte)).await;
		let _ = observed.send(matches!(end, Ok(Ok(0))));
		while let Ok((mut socket, _)) = listener.accept().await {
			let mut request = [0; 4096];
			let _ = socket.read(&mut request).await;
			let body = [
				31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 75, 76, 28, 5, 163, 96, 20, 140, 84, 0, 0, 185,
				151, 85, 124, 0, 4, 0, 0,
			];
			let head=format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
			if socket.write_all(head.as_bytes()).await.is_ok() {
				let _ = socket.write_all(&body).await;
			}
		}
	});
	let server = Server { url, task };
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 64,
		..Default::default()
	})
	.unwrap();
	let prefix = client
		.fetch_prefix(GuardedRequest::get(&server.url), 8)
		.await
		.unwrap();
	assert_eq!(prefix.body, b"first ev");
	assert_eq!(prefix.headers["content-length"], "25000000");
	assert!(tokio::time::timeout(Duration::from_secs(3), closed)
		.await
		.unwrap()
		.unwrap());
	assert_eq!(
		client
			.fetch_prefix(GuardedRequest::get(&server.url), 64)
			.await
			.unwrap()
			.body,
		vec![b'a'; 64]
	);
	assert_eq!(
		client
			.fetch_prefix(GuardedRequest::get(&server.url), 65)
			.await
			.unwrap_err(),
		NetworkError::InvalidUrl
	);
	let public = GuardedClient::new(NetworkOptions::default()).unwrap();
	assert_eq!(
		public
			.fetch_prefix(GuardedRequest::get(&server.url), 8)
			.await
			.unwrap_err(),
		NetworkError::Blocked
	);
}
use tokio::task::JoinHandle;

/// Streaming callers choose a smaller body limit after inspecting headers without resetting the decoded byte budget.
#[tokio::test]
async fn streaming_limits_are_tightened_after_headers_and_do_not_buffer_full_bodies() {
	let server = Server::start(|_| {
		response(
			"200 OK",
			"Content-Type: application/pdf\r\n",
			"small PDF payload",
		)
	})
	.await;
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 1024,
		..Default::default()
	})
	.unwrap();
	let mut streamed = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	assert_eq!(streamed.headers[CONTENT_TYPE], "application/pdf");
	streamed.limit(32).unwrap();
	streamed.limit(1024).unwrap();
	assert_eq!(streamed.read_all().await.unwrap(), b"small PDF payload");
	let mut streamed = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	assert_eq!(streamed.limit(4), Err(NetworkError::BodyLimit));
	assert!(streamed.chunk().await.unwrap().is_none());
	let public = GuardedClient::new(NetworkOptions::default()).unwrap();
	assert_eq!(
		public
			.fetch_stream(GuardedRequest::get(&server.url))
			.await
			.unwrap_err(),
		NetworkError::Blocked
	);
}

/// Header acquisition and caller pauses consume the same total body deadline; no fresh timeout begins when reading starts.
#[tokio::test]
async fn streaming_body_keeps_the_original_total_deadline() {
	let server = Server::start(|_| response("200 OK", "", "body already available")).await;
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		timeout: Duration::from_millis(60),
		..Default::default()
	})
	.unwrap();
	let mut streamed = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	tokio::time::sleep(Duration::from_millis(90)).await;
	assert_eq!(streamed.chunk().await, Err(NetworkError::Timeout));
	assert!(streamed.chunk().await.unwrap().is_none());
}

/// Dropping a header-complete body actually cancels its owned socket, rather than retaining a background download.
#[tokio::test]
async fn dropped_stream_closes_the_undrained_connection() {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	let (observed, closed) = tokio::sync::oneshot::channel();
	let task = tokio::spawn(async move {
		let (mut socket, _) = listener.accept().await.unwrap();
		let mut request = [0; 4096];
		let _ = socket.read(&mut request).await;
		socket
			.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\n")
			.await
			.unwrap();
		let mut byte = [0; 1];
		let result = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte)).await;
		let _ = observed.send(matches!(result, Ok(Ok(0))));
	});
	let server = Server { url, task };
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 2000000,
		..Default::default()
	})
	.unwrap();
	let stream = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	drop(stream);
	assert!(tokio::time::timeout(Duration::from_secs(3), closed)
		.await
		.unwrap()
		.unwrap());
}

/// Chunked decoded bytes remain bounded even when no Content-Length hint exists and the consumer streams into its own storage.
#[tokio::test]
async fn chunked_stream_copy_stops_before_excess_decoded_bytes() {
	let server=Server::start(|_|"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n4\r\nfour\r\n4\r\nfive\r\n0\r\n\r\n".into()).await;
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 6,
		..Default::default()
	})
	.unwrap();
	let mut response = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	let (mut writer, mut reader) = tokio::io::duplex(64);
	assert_eq!(
		response.copy_to(&mut writer).await,
		Err(NetworkError::BodyLimit)
	);
	drop(writer);
	let mut bytes = vec![];
	reader.read_to_end(&mut bytes).await.unwrap();
	assert!(bytes.len() <= 6);
	assert!(response.chunk().await.unwrap().is_none());
}

/// Compression cannot turn a small accepted wire representation into an unbounded retained decoded body.
#[tokio::test]
async fn streaming_limit_counts_actual_decoded_gzip_bytes() {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	let task = tokio::spawn(async move {
		while let Ok((mut socket, _)) = listener.accept().await {
			let mut request = [0; 4096];
			let _ = socket.read(&mut request).await;
			let body = [
				31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 75, 76, 28, 5, 163, 96, 20, 140, 84, 0, 0, 185,
				151, 85, 124, 0, 4, 0, 0,
			];
			let head=format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
			if socket.write_all(head.as_bytes()).await.is_ok() {
				let _ = socket.write_all(&body).await;
			}
		}
	});
	let server = Server { url, task };
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 100,
		..Default::default()
	})
	.unwrap();
	let mut streamed = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap();
	assert_eq!(streamed.chunk().await, Err(NetworkError::BodyLimit));
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 2048,
		..Default::default()
	})
	.unwrap();
	let bytes = client
		.fetch_stream(GuardedRequest::get(&server.url))
		.await
		.unwrap()
		.read_all()
		.await
		.unwrap();
	assert_eq!(bytes, vec![b'a'; 1024]);
}

/// Header probes do not reject large destinations or bypass the same private-network guard.
#[tokio::test]
async fn header_probes_cancel_body_and_preserve_destination_policy() {
	let server=Server::start(|_|"HTTP/1.1 200 OK\r\nContent-Length: 20000000\r\nX-Synthetic: probe\r\nConnection: close\r\n\r\n".into()).await;
	let client = GuardedClient::new(NetworkOptions {
		allow_private: true,
		max_response_bytes: 32,
		..Default::default()
	})
	.unwrap();
	let request = || GuardedRequest {
		url: server.url.clone(),
		method: Method::GET,
		headers: HeaderMap::new(),
		body: None,
	};
	assert_eq!(
		client.fetch(request()).await.unwrap_err(),
		NetworkError::BodyLimit
	);
	let response = client.fetch_headers(request()).await.unwrap();
	assert_eq!(response.status, StatusCode::OK);
	assert_eq!(response.headers["x-synthetic"], "probe");
	assert!(response.body.is_empty());
	let public = GuardedClient::new(NetworkOptions::default()).unwrap();
	assert_eq!(
		public.fetch_headers(request()).await.unwrap_err(),
		NetworkError::Blocked
	);
}

/// Owned local provider fixture whose listener task is aborted on every exit path.
struct Server {
	url: String,
	task: JoinHandle<()>,
}
impl Server {
	/// Serves complete synthetic HTTP responses without using the product transport as a mock.
	async fn start(handler: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!("http://{}", listener.local_addr().unwrap());
		let task = tokio::spawn(async move {
			while let Ok((mut socket, _)) = listener.accept().await {
				let mut bytes = vec![0; 16 * 1024];
				let Ok(count) = socket.read(&mut bytes).await else {
					continue;
				};
				let request = String::from_utf8_lossy(&bytes[..count]);
				let response = handler(&request);
				let _ = socket.write_all(response.as_bytes()).await;
			}
		});
		Self { url, task }
	}
}
impl Drop for Server {
	/// Releases only the task/listener allocated by this test fixture.
	fn drop(&mut self) {
		self.task.abort();
	}
}
/// Formats a bounded-body response consumed by actual reqwest socket IO.
fn response(status: &str, headers: &str, body: &str) -> String {
	format!(
		"HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{body}",
		body.len()
	)
}
/// Creates explicit trusted private-network policy for local integration fixtures.
fn local_options() -> NetworkOptions {
	NetworkOptions {
		allow_private: true,
		..NetworkOptions::default()
	}
}

/// Mirrors reserved IPv4/IPv6 and embedded-address semantics without network access.
#[test]
fn address_policy_blocks_obfuscated_and_embedded_private_ranges() {
	for value in [
		"127.0.0.1",
		"10.1.2.3",
		"100.64.1.2",
		"192.0.2.1",
		"198.51.100.1",
		"203.0.113.2",
		"224.0.0.1",
		"::",
		"::1",
		"::ffff:127.0.0.1",
		"64:ff9b::7f00:1",
		"2002:7f00:1::",
		"2001:db8::1",
		"fc00::1",
		"fe80::1",
	] {
		assert!(is_private_ip(value.parse().unwrap()), "{value}");
	}
	for value in [
		"1.1.1.1",
		"8.8.8.8",
		"2606:4700:4700::1111",
		"64:ff9b::808:808",
	] {
		assert!(!is_private_ip(value.parse().unwrap()), "{value}");
	}
	for value in [
		"http://2130706433/",
		"http://0x7f.1/",
		"http://localhost./",
		"http://test.localhost/",
	] {
		assert_eq!(assert_public_url(value, false), Err(NetworkError::Blocked));
	}
	assert!(assert_public_url("https://name:secret@example.com", true).is_err());
}
/// Connector DNS validation rejects local answers rather than trusting URL preflight alone.
#[tokio::test]
async fn connector_resolver_rejects_actual_private_answers() {
	let resolver = PublicResolver {
		allow_private: false,
	};
	assert!(resolver
		.resolve("localhost".parse().unwrap())
		.await
		.is_err());
}
/// Checks POST303 rewriting and same-origin header/body handling over real sockets.
#[tokio::test]
async fn follows_redirects_and_rewrites_post_without_body_headers() {
	let requests = Arc::new(Mutex::new(Vec::new()));
	let observed = Arc::clone(&requests);
	let server = Server::start(move |request| {
		observed.lock().unwrap().push(request.to_owned());
		if request.starts_with("POST /start ") {
			response("303 See Other", "Location: /done\r\n", "")
		} else {
			response("200 OK", "", "done")
		}
	})
	.await;
	let mut request = GuardedRequest::get(format!("{}/start", server.url));
	request.method = Method::POST;
	request.body = Some(b"payload".to_vec());
	request
		.headers
		.insert(CONTENT_TYPE, "text/plain".parse().unwrap());
	let result = GuardedClient::new(local_options())
		.unwrap()
		.fetch(request)
		.await
		.unwrap();
	assert_eq!(result.text().unwrap(), "done");
	assert!(result.final_url.path().ends_with("done"));
	let saved = requests.lock().unwrap();
	assert!(saved[1].starts_with("GET /done "));
	assert!(!saved[1].to_lowercase().contains("content-type:"));
	assert!(!saved[1].contains("payload"));
}
/// Credentials are stripped whenever a redirect changes origin, including a port change.
#[tokio::test]
async fn strips_cross_origin_credentials() {
	let observed = Arc::new(Mutex::new(String::new()));
	let saved = Arc::clone(&observed);
	let destination = Server::start(move |request| {
		*saved.lock().unwrap() = request.to_owned();
		response("200 OK", "", "ok")
	})
	.await;
	let url = destination.url.clone();
	let origin =
		Server::start(move |_| response("302 Found", &format!("Location: {url}/final\r\n"), ""))
			.await;
	let mut request = GuardedRequest::get(&origin.url);
	request
		.headers
		.insert(AUTHORIZATION, "Bearer synthetic".parse().unwrap());
	request
		.headers
		.insert(COOKIE, "session=synthetic".parse().unwrap());
	GuardedClient::new(local_options())
		.unwrap()
		.fetch(request)
		.await
		.unwrap();
	let request = observed.lock().unwrap().to_lowercase();
	assert!(!request.contains("authorization:"));
	assert!(!request.contains("cookie:"));
}
/// Manual redirects, hop budgets and decoded byte budgets are independent controls.
#[tokio::test]
async fn enforces_redirect_and_body_limits() {
	let server = Server::start(|request| {
		if request.starts_with("GET /large ") {
			response("200 OK", "", "0123456789")
		} else {
			response("302 Found", "Location: /again\r\n", "")
		}
	})
	.await;
	let mut options = local_options();
	options.max_redirects = 1;
	assert_eq!(
		GuardedClient::new(options.clone())
			.unwrap()
			.fetch(GuardedRequest::get(&server.url))
			.await
			.unwrap_err(),
		NetworkError::RedirectLimit
	);
	options.manual_redirects = true;
	assert_eq!(
		GuardedClient::new(options.clone())
			.unwrap()
			.fetch(GuardedRequest::get(&server.url))
			.await
			.unwrap()
			.status,
		StatusCode::FOUND
	);
	options.max_response_bytes = 4;
	assert_eq!(
		GuardedClient::new(options)
			.unwrap()
			.fetch(GuardedRequest::get(format!("{}/large", server.url)))
			.await
			.unwrap_err(),
		NetworkError::BodyLimit
	);
}
