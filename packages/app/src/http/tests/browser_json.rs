use super::{browser_json, Method, Request, Response, Router, StreamingRequest, StreamingResponse};
use crate::{App, AppOptions};
use futures_util::{stream, StreamExt};
use std::sync::Arc;

/// Makes transport-shaped metadata for an ordinary page visit or API request.
fn request(method: Method, path: &str, mode: Option<&str>) -> Request {
	let mut headers = std::collections::BTreeMap::from([("accept".into(), "text/html".into())]);
	if let Some(mode) = mode {
		headers.insert("sec-fetch-mode".into(), mode.into());
	}
	Request {
		remote_address: None,
		method,
		path: path.into(),
		query: None,
		headers,
		body: Vec::new(),
	}
}

/// Sends raw numeric and string tokens that would change under a JSON decode and encode.
#[tokio::test]
async fn selects_buffered_browser_and_api_representations() {
	const RAW: &str = r#"{"id":9007199254740993,"huge":1e309,"zero":-0,"text":"{, \"escaped\" : [ ]}","empty":[{},[]],"nonAscii":"🤝"}"#;
	const PRETTY: &str = r#"{
  "id": 9007199254740993,
  "huge": 1e309,
  "zero": -0,
  "text": "{, \"escaped\" : [ ]}",
  "empty": [
    {},
    []
  ],
  "nonAscii": "🤝"
}"#;
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router.enable_browser_json_formatting();
	for method in [Method::Get, Method::Post] {
		router
			.route(method, "/raw", |_, _| async {
				let mut response = Response::json(201, RAW);
				response
					.headers
					.insert("Content-Length".into(), RAW.len().to_string());
				response.headers.insert("Vary".into(), "Origin".into());
				Ok(response)
			})
			.unwrap();
	}
	for (method, mode, text, vary) in [
		(
			Method::Get,
			Some("navigate"),
			PRETTY,
			"Origin, Sec-Fetch-Mode",
		),
		(
			Method::Get,
			Some("same-origin"),
			RAW,
			"Origin, Sec-Fetch-Mode",
		),
		(Method::Get, None, RAW, "Origin, Sec-Fetch-Mode"),
		(Method::Post, Some("navigate"), RAW, "Origin"),
	] {
		let response = router
			.dispatch(request(method, "/raw", mode), Arc::clone(&app))
			.await;
		assert_eq!(response.status, 201);
		assert_eq!(response.body, text.as_bytes());
		assert_eq!(response.headers["Vary"], vary);
		let length = response
			.headers
			.iter()
			.find(|(name, _)| name.eq_ignore_ascii_case("content-length"));
		assert_eq!(length.unwrap().1, &text.len().to_string());
	}
}

/// Preserves bodies used for attachments, content integrity and compression.
#[test]
fn protected_bodies_keep_original_bytes() {
	for name in [
		"Content-Encoding",
		"Content-Disposition",
		"ETag",
		"Content-Digest",
		"Digest",
		"Content-MD5",
	] {
		let mut response = Response::json(200, br#"{"value":1}"#.to_vec());
		response.headers.insert(name.into(), "preserved".into());
		browser_json::format_response(&mut response, true);
		assert_eq!(response.body, br#"{"value":1}"#);
		assert!(!response.headers.contains_key("vary"));
	}
}

/// Checks explicit streams still expose their original chunks during page navigation.
#[tokio::test]
async fn leaves_stream_body_and_delivery_unchanged() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router.enable_browser_json_formatting();
	router
		.stream_route(Method::Get, "/stream", |_, _| async {
			Ok(StreamingResponse {
				status: 200,
				headers: std::collections::BTreeMap::from([(
					"content-type".into(),
					"application/json".into(),
				)]),
				body: Box::pin(stream::iter([
					Ok(b"{\"value\":".to_vec()),
					Ok(b"1}".to_vec()),
				])),
			})
		})
		.unwrap();
	let response = router
		.dispatch_stream(
			StreamingRequest {
				metadata: request(Method::Get, "/stream", Some("navigate")),
				body: Box::pin(stream::empty()),
			},
			app,
		)
		.await
		.unwrap();
	assert!(!response.headers.contains_key("vary"));
	assert_eq!(
		response.body.collect::<Vec<_>>().await,
		[Ok(b"{\"value\":".to_vec()), Ok(b"1}".to_vec())]
	);
}

/// Rejects oversize input, excessive depth or output expansion while measuring the same unit as JavaScript.
#[test]
fn bounds_input_nesting_and_output() {
	let deep = format!("{}0{}", "[".repeat(65), "]".repeat(65));
	let expanded = format!(
		"{}{}0{}",
		"[".repeat(64),
		"0,".repeat(32_000),
		"]".repeat(64)
	);
	for body in [deep, expanded, r#"{"invalid":}"#.into()] {
		let mut response = Response::json(200, body.as_bytes());
		browser_json::format_response(&mut response, true);
		assert_eq!(response.body, body.as_bytes());
		assert_eq!(response.headers["vary"], "Sec-Fetch-Mode");
	}
	for body in [
		format!("\"{}\"", "z".repeat(999_999)),
		format!("\"{}\"", "🤝".repeat(500_000)),
	] {
		let mut response = Response::json(200, body.as_bytes());
		browser_json::format_response(&mut response, true);
		assert_eq!(response.body, body.as_bytes());
		assert!(!response.headers.contains_key("vary"));
	}
	let body = format!("{{\"u\":\"{}\"}}", "界".repeat(999_992));
	let mut response = Response::json(200, body.as_bytes());
	browser_json::format_response(&mut response, true);
	assert!(response.body.starts_with(b"{\n  "));
}
