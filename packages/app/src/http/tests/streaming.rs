//! Observable backpressure, request limits and deferred request-scope behavior.
use super::*;
use futures_util::StreamExt;
use serde_json::json;
use std::sync::Arc;

/// Keeps a route's signal live through the response body and stops it at the first terminal result.
#[tokio::test]
async fn response_lifetime_ends_after_completion_or_stream_error() {
	let app = Arc::new(App::new(crate::AppOptions::default()).unwrap());
	for fail in [false, true] {
		let mut routes = Router::new();
		let (observed, mut signals) = tokio::sync::mpsc::channel(1);
		routes.stream_route(Method::Get, "/stream", move |_, app| {
			let observed = observed.clone();
			async move {
				let cancellation = request_cancellation(&app).unwrap();
				observed.send(cancellation.clone()).await.unwrap();
				let response = Response::text(200, "first");
				let mut response = StreamingResponse::buffered(response);
				response.body = Box::pin(response.body.chain(futures_util::stream::iter(
					fail.then_some(Err(StreamError::Transport)),
				)));
				Ok(response)
			}
		}).unwrap();
		let request = StreamingRequest {
			metadata: Request {
				remote_address: None, method: Method::Get, path: "/stream".into(), query: None,
				headers: Default::default(), body: Vec::new(),
			},
			body: Box::pin(futures_util::stream::empty()),
		};
		let mut response = routes.dispatch_stream(request, Arc::clone(&app)).await.unwrap();
		let signal = signals.try_recv().unwrap();
		assert!(request_cancellation(&app).is_none());
		assert_eq!(response.body.next().await.unwrap().unwrap(), b"first");
		assert!(!signal.is_cancelled());
		assert_eq!(response.body.next().await, fail.then_some(Err(StreamError::Transport)));
		assert!(signal.is_cancelled());
	}
}

/// Retains distinct request values while response chunks are polled concurrently later.
#[tokio::test]
async fn response_streams_keep_request_context_after_setup_returns() {
	let app = Arc::new(App::new(crate::AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes
		.stream_route(Method::Get, "/stream", |request, app| async move {
			let id = request.metadata.query.unwrap().parse::<u32>().unwrap();
			app.request_context()
				.remember("request", || async { Ok::<_, std::io::Error>(id) })
				.await
				.unwrap();
			let body = futures_util::stream::once(async move {
				tokio::task::yield_now().await;
				Ok(app
					.request_context()
					.remember("request", || async { Ok::<_, std::io::Error>(0u32) })
					.await
					.unwrap()
					.to_string()
					.into_bytes())
			});
			Ok(StreamingResponse {
				status: 200,
				headers: Default::default(),
				body: Box::pin(body),
			})
		})
		.unwrap();
	let make = |id: u32| StreamingRequest {
		metadata: Request { remote_address: None,
			method: Method::Get,
			path: "/stream".into(),
			query: Some(id.to_string()),
			headers: Default::default(),
			body: vec![],
		},
		body: Box::pin(futures_util::stream::empty()),
	};
	let a = routes
		.dispatch_stream(make(1), Arc::clone(&app))
		.await
		.unwrap();
	let b = routes
		.dispatch_stream(make(2), Arc::clone(&app))
		.await
		.unwrap();
	let (a, b) = tokio::join!(a.body.collect::<Vec<_>>(), b.body.collect::<Vec<_>>());
	assert_eq!(a[0].as_ref().unwrap(), b"1");
	assert_eq!(b[0].as_ref().unwrap(), b"2");
	assert!(!app.request_context().active());
	assert!(routes
		.route(Method::Get, "/stream", |_, _| async {
			Ok(Response::text(200, "collision"))
		})
		.is_err());
}

/// Uses one precedence rule across buffered and streaming captures and preserves captures inside the body.
#[tokio::test]
async fn named_streams_respect_buffered_precedence_and_request_captures() {
	let app = Arc::new(App::new(crate::AppOptions::default()).unwrap());
	let mut routes = Router::new();
	routes.stream_route_with_body_limit(Method::Get, "/files/:id", 256, |_, app| async move {
		let content = futures_util::stream::once(async move {
			Ok(path_parameters(&app).unwrap()["id"].as_bytes().to_vec())
		});
		Ok(StreamingResponse { status: 200, headers: Default::default(), body: Box::pin(content) })
	}).unwrap();
	assert!(routes.route(Method::Get, "/files/:different", |_, _| async {
		Ok(Response::text(200, "collision"))
	}).is_err());
	routes.route(Method::Get, "/files/current", |_, _| async {
		Ok(Response::text(200, "buffered"))
	}).unwrap();

	assert!(!routes.has_stream_route(Method::Get, "/files/current"));
	assert!(!routes.has_stream_route(Method::Get, "/files/bad%2fpath"));
	assert!(routes.has_stream_route(Method::Get, "/files/notes%20today"));
	assert_eq!(routes.stream_body_limit(Method::Get, "/files/notes%20today", 64), Some(256));
	assert_eq!(routes.stream_body_limit(Method::Get, "/files/current", 64), None);
	assert_eq!(routes.stream_body_limit(Method::Get, "/files/bad%2fpath", 64), None);
	let request = StreamingRequest {
		metadata: Request { remote_address: None, method: Method::Get, path: "/files/notes%20today".into(),
			query: None, headers: Default::default(), body: vec![] },
		body: Box::pin(futures_util::stream::empty()),
	};
	let mut stream = routes.dispatch_stream(request, Arc::clone(&app)).await.unwrap();
	assert_eq!(stream.body.next().await.unwrap().unwrap(), b"notes today");
	assert!(!app.request_context().active());
}
/// An SSE sender cannot build an unbounded queue and observes browser disconnect.
#[tokio::test]
async fn sse_backpressure_and_disconnect_cancel_producers() {
	let (sender, mut response) = StreamingResponse::sse(1).unwrap();
	sender.send("first", &json!({"line":"a\nb"})).await.unwrap();
	let other = sender.clone();
	let pending = tokio::spawn(async move { other.send("second", &json!({})).await });
	tokio::task::yield_now().await;
	assert!(!pending.is_finished());
	let chunk = response.body.next().await.unwrap().unwrap();
	assert!(String::from_utf8(chunk).unwrap().contains("a\\nb"));
	pending.await.unwrap().unwrap();
	drop(response);
	sender.closed().await;
	assert_eq!(
		sender.send("closed", &json!({})).await,
		Err(StreamError::Closed)
	);
	assert!(sender.send("injected\nevent", &json!({})).await.is_err());
}
/// Explicit collection stops at the application byte budget and returns a safe413.
#[tokio::test]
async fn request_collection_obeys_its_explicit_limit() {
	let request = StreamingRequest {
		metadata: Request { remote_address: None,
			method: Method::Post,
			path: "/upload".into(),
			query: None,
			headers: Default::default(),
			body: vec![],
		},
		body: Box::pin(futures_util::stream::iter([Ok(vec![1, 2]), Ok(vec![3, 4])])),
	};
	assert_eq!(request.read_bounded(3).await.unwrap_err().status, 413);
}
