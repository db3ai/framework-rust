//! Error-boundary contracts independent of the HTTP adapter.

use super::{
	HttpError, HttpErrorBoundary, Method, Request, Response, Router, StreamError, StreamingRequest,
	StreamingResponse, record_http_error,
};
use crate::{App, AppOptions};
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Creates the same request shape an adapter passes after parsing the transport.
fn request(path: &str) -> Request {
	Request {
		remote_address: None,
		method: Method::Get,
		path: path.into(),
		query: Some("private_query".into()),
		headers: BTreeMap::new(),
		body: Vec::new(),
	}
}

/// Verifies a support reference after an application attempts to downgrade a recorded failure.
#[tokio::test]
async fn error_boundary_retains_captured_failures() {
	for (environment, diagnostic) in [
		("production", false),
		("staging", false),
		("unknown", false),
		("", false),
		("dev", true),
		("development", true),
		("local", true),
		("test", true),
	] {
		let app = Arc::new(App::new(AppOptions::default()).unwrap());
		let records = Arc::new(Mutex::new(Vec::new()));
		let capture = Arc::clone(&records);
		let mut router = Router::new();
		router.set_http_error_boundary(HttpErrorBoundary::new(environment).with_observer(
			move |record| {
				capture.lock().unwrap().push((
					record.reference.clone(),
					record.path.clone(),
					record.status_code,
					record.error.to_string(),
				));
				Err("unavailable support database".into())
			},
		));
		router
			.route(Method::Get, "/captured", |_request, app| async move {
				record_http_error(&app, std::io::Error::other("driver detail"));
				let mut response = Response::text(200, "private response from a nested handler");
				response
					.headers
					.insert("Content-Encoding".into(), "gzip".into());
				response
					.headers
					.insert("Content-Length".into(), "127".into());
				Ok(response)
			})
			.unwrap();
		let response = router.dispatch(request("/captured"), app).await;
		assert_eq!(response.status, 500);
		assert_eq!(
			response.headers.get("cache-control").map(String::as_str),
			Some("no-store")
		);
		assert!(!response.headers.contains_key("Content-Encoding"));
		assert!(!response.headers.contains_key("Content-Length"));
		let body: Value = serde_json::from_slice(&response.body).unwrap();
		let reference = body["reference"].as_str().expect("support reference");
		assert!(reference.parse::<ulid::Ulid>().is_ok());
		assert_eq!(
			body,
			json!({"error": "server_error", "message": if diagnostic { "driver detail" } else { "Unexpected server error" }, "reference": reference})
		);
		assert_eq!(
			*records.lock().unwrap(),
			vec![(
				reference.into(),
				"/captured".into(),
				500,
				"driver detail".into()
			)]
		);
	}
}

/// Confirms ordinary client failures, explicit server errors, and both sides of stream commitment.
#[tokio::test]
async fn error_boundary_preserves_client_status_and_stream_contracts() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router.set_http_error_boundary(HttpErrorBoundary::new("production"));
	router
		.route(Method::Get, "/client", |_request, _app| async {
			Err(HttpError::client(422, "Choose a note.").unwrap())
		})
		.unwrap();
	router
		.route(Method::Get, "/explicit", |_request, _app| async {
			Ok(Response::text(503, "private backend diagnostic"))
		})
		.unwrap();
	router
		.route(Method::Get, "/invalid-status", |_request, _app| async {
			Ok(Response::text(1_000, "private backend diagnostic"))
		})
		.unwrap();
	router
		.stream_route(Method::Get, "/early", |_request, _app| async {
			Ok(StreamingResponse {
				status: 200,
				headers: BTreeMap::new(),
				body: Box::pin(stream::iter([Err(StreamError::Transport)])),
			})
		})
		.unwrap();
	router
		.stream_route(Method::Get, "/explicit-stream", |_request, _app| async {
			Ok(StreamingResponse {
				status: 502,
				headers: BTreeMap::new(),
				body: Box::pin(stream::iter([Ok(b"private stream".to_vec())])),
			})
		})
		.unwrap();
	router
		.stream_route(Method::Get, "/captured-stream", |_request, app| async {
			Ok(StreamingResponse {
				status: 200,
				headers: BTreeMap::new(),
				body: Box::pin(stream::once(async move {
					record_http_error(&app, std::io::Error::other("private read failure"));
					Ok(b"private first bytes".to_vec())
				})),
			})
		})
		.unwrap();
	router
		.stream_route(Method::Get, "/late", |_request, _app| async {
			Ok(StreamingResponse {
				status: 200,
				headers: BTreeMap::new(),
				body: Box::pin(stream::iter([
					Ok(b"first".to_vec()),
					Err(StreamError::Transport),
				])),
			})
		})
		.unwrap();
	let client = router.dispatch(request("/client"), Arc::clone(&app)).await;
	assert_eq!(client, Response::text(422, "Choose a note."));
	let unavailable = router
		.dispatch(request("/explicit"), Arc::clone(&app))
		.await;
	assert_eq!(unavailable.status, 503);
	assert!(!String::from_utf8_lossy(&unavailable.body).contains("private backend"));
	let invalid = router
		.dispatch(request("/invalid-status"), Arc::clone(&app))
		.await;
	assert_eq!(invalid.status, 500);
	assert!(!String::from_utf8_lossy(&invalid.body).contains("private backend"));
	for (path, status) in [
		("/early", 500),
		("/explicit-stream", 502),
		("/captured-stream", 500),
	] {
		let incoming = StreamingRequest {
			metadata: request(path),
			body: Box::pin(stream::empty()),
		};
		let mut response = router
			.dispatch_stream(incoming, Arc::clone(&app))
			.await
			.unwrap();
		assert_eq!(response.status, status);
		let bytes = response.body.next().await.unwrap().unwrap();
		let body: Value = serde_json::from_slice(&bytes).unwrap();
		assert_eq!(body["message"], "Unexpected server error");
		assert!(response.body.next().await.is_none());
	}
	let incoming = StreamingRequest {
		metadata: request("/late"),
		body: Box::pin(stream::empty()),
	};
	let mut response = router.dispatch_stream(incoming, app).await.unwrap();
	assert_eq!(response.status, 200);
	assert_eq!(response.body.next().await.unwrap().unwrap(), b"first");
	assert_eq!(
		response.body.next().await.unwrap(),
		Err(StreamError::Transport)
	);
}
