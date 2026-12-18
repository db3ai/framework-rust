//! Exercises body admission in the production adapter and route registry.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body, Bytes};
use axum::http::{Request, StatusCode};
use db3_app::http::{Method, Response, Router};
use db3_app::{App, AppOptions};
use tower::ServiceExt;

/// Selects the literal override over a named route and counts actual UTF-8 bytes.
#[tokio::test]
async fn selects_buffered_body_limits_before_dispatch() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let calls = Arc::new(AtomicUsize::new(0));
	let mut routes = Router::new();
	for (path, limit) in [
		("/notes/:id", None),
		("/notes/import", Some(4)),
		("/notes/large", Some(12)),
	] {
		let calls = calls.clone();
		let echo = move |request: db3_app::http::Request, _| {
			calls.fetch_add(1, Ordering::Relaxed);
			async move {
				Ok(Response::text(
					200,
					String::from_utf8(request.body).unwrap(),
				))
			}
		};
		match limit {
			Some(limit) => routes.route_with_body_limit(Method::Post, path, limit, echo),
			None => routes.route(Method::Post, path, echo),
		}
		.unwrap();
	}
	let server = super::super::axum_router(app, routes, 8);
	for (path, input, status) in [
		("/notes/1", "αβγδ", StatusCode::OK),
		("/notes/import", "αβ", StatusCode::OK),
		("/notes/import", "αβ!", StatusCode::PAYLOAD_TOO_LARGE),
		("/notes/large", "αβγδεζ", StatusCode::OK),
	] {
		let bytes = input.as_bytes();
		let chunks = [
			Ok::<_, std::io::Error>(Bytes::copy_from_slice(&bytes[..1])),
			Ok(Bytes::copy_from_slice(&bytes[1..])),
		];
		let request = Request::builder()
			.method("POST")
			.uri(path)
			.body(Body::from_stream(futures_util::stream::iter(chunks)))
			.unwrap();
		let reply = server.clone().oneshot(request).await.unwrap();
		assert_eq!(reply.status(), status, "{path}");
		let body = to_bytes(reply.into_body(), 128).await.unwrap();
		if status == StatusCode::OK {
			assert_eq!(body.as_ref(), bytes);
		} else {
			assert_eq!(body.as_ref(), br#"{"message":"Payload too large."}"#);
		}
	}

	let too_large = Body::from_stream(futures_util::stream::poll_fn(
		|_| -> std::task::Poll<Option<Result<Bytes, std::io::Error>>> {
			panic!("The server must reject this size before reading the request.");
		},
	));
	let request = Request::builder()
		.method("POST")
		.uri("/notes/import")
		.header("content-length", "5")
		.body(too_large)
		.unwrap();
	let reply = server.clone().oneshot(request).await.unwrap();
	assert_eq!(reply.status(), StatusCode::PAYLOAD_TOO_LARGE);

	let broken = Body::from_stream(futures_util::stream::iter([Err::<Bytes, _>(
		std::io::Error::other("private"),
	)]));
	let request = Request::builder()
		.method("POST")
		.uri("/notes/import")
		.body(broken)
		.unwrap();
	let reply = server.oneshot(request).await.unwrap();
	assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
	assert_eq!(
		to_bytes(reply.into_body(), 128).await.unwrap().as_ref(),
		br#"{"message":"Invalid request."}"#
	);
	assert_eq!(calls.load(Ordering::Relaxed), 3);
}
