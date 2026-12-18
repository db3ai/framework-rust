use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use super::{path_parameters, register_health_route, Method, Request, Response, Router};
use crate::server::{App, AppOptions};

/// Polls futures that are expected to finish without an async runtime.
fn ready<F: std::future::Future>(future: F) -> F::Output {
	let mut context = Context::from_waker(Waker::noop());
	let mut future = Box::pin(future);
	match future.as_mut().poll(&mut context) {
		Poll::Ready(value) => value,
		Poll::Pending => panic!("test future unexpectedly pending"),
	}
}

/// Creates a request for the transport-independent route tests.
fn request(method: Method, path: &str) -> Request {
	Request { remote_address: None,
		method,
		path: path.into(),
		query: None,
		headers: Default::default(),
		body: Vec::new(),
	}
}

/// Confirms handlers use the application service hub without Axum types.
#[test]
fn dispatches_application_route_and_method_errors() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router
		.route(Method::Get, "/hello", |_request, app| async move {
			Ok(Response::text(
				200,
				app.config().get("greeting").unwrap_or("Hello"),
			))
		})
		.unwrap();
	assert_eq!(
		ready(router.dispatch(request(Method::Get, "/hello"), Arc::clone(&app))).body,
		b"Hello".to_vec()
	);
	assert_eq!(
		ready(router.dispatch(request(Method::Post, "/hello"), Arc::clone(&app))).status,
		405
	);
	assert_eq!(
		ready(router.dispatch(request(Method::Get, "/missing"), app)).status,
		404
	);
}

/// Pattern matching preserves exact routes, scope isolation and method errors.
#[test]
fn dispatches_named_path_segments_in_request_context() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router
		.route(Method::Get, "/teams/:team/:note", |_, app| async move {
			let values = path_parameters(&app).unwrap();
			Ok(Response::text(200, format!("{}/{}", values["team"], values["note"])))
		})
		.unwrap();
	router
		.route(Method::Get, "/teams/current/:note", |_, app| async move {
			Ok(Response::text(200, format!("current {}", path_parameters(&app).unwrap()["note"])))
		})
		.unwrap();
	router
		.route(Method::Get, "/teams/current/home", |_, app| async move {
			assert!(path_parameters(&app).is_none());
			Ok(Response::text(200, "home"))
		})
		.unwrap();
	assert_eq!(ready(router.dispatch(request(Method::Get, "/teams/a/first%20note"), Arc::clone(&app))).body, b"a/first note");
	assert_eq!(ready(router.dispatch(request(Method::Get, "/teams/current/42"), Arc::clone(&app))).body, b"current 42");
	assert_eq!(ready(router.dispatch(request(Method::Get, "/teams/current/home"), Arc::clone(&app))).body, b"home");
	assert_eq!(ready(router.dispatch(request(Method::Post, "/teams/a/42"), Arc::clone(&app))).status, 405);
	assert_eq!(ready(router.dispatch(request(Method::Get, "/teams/a/"), Arc::clone(&app))).status, 404);
	assert!(path_parameters(&app).is_none());
}

/// A renamed parameter collides without exposing an earlier batch entry.
#[test]
fn parameterized_route_batches_are_atomic() {
	let mut router = Router::new();
	let handler: super::RouteHandler =
		Arc::new(|_, _| Box::pin(async { Ok(Response::text(200, "batch")) }));
	router.routes_batch(vec![(Method::Get, "/notes/:id".into(), handler.clone())]).unwrap();
	assert!(router.routes_batch(vec![
		(Method::Get, "/other/:id".into(), handler.clone()),
		(Method::Get, "/notes/:note".into(), handler),
	]).is_err());
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	assert_eq!(ready(router.dispatch(request(Method::Get, "/other/42"), app)).status, 404);
}

/// Connects the shared health service to a framework-owned route.
#[tokio::test]
async fn health_route_reports_unhealthy_components() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	app.health()
		.register("database", || Err("offline".into()))
		.unwrap();
	let mut router = Router::new();
	register_health_route(&mut router).unwrap();
	let response = ready(router.dispatch(request(Method::Get, "/health"), app));
	assert_eq!(response.status, 503);
	assert_eq!(
		response.headers.get("cache-control").map(String::as_str),
		Some("no-store")
	);
}

/// A late collision cannot publish earlier actions from a failed app contribution.
#[test]
fn route_batches_are_atomic_against_http_and_websocket_collisions() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let handler: super::RouteHandler =
		Arc::new(|_, _| Box::pin(async { Ok(Response::text(200, "batch")) }));
	let mut router = Router::new();
	router
		.route(Method::Get, "/existing", |_, _| async {
			Ok(Response::text(200, "original"))
		})
		.unwrap();
	router.websocket("/ws", |_, _| async {}).unwrap();
	for conflict in ["/existing", "/ws", "/new", "relative"] {
		assert!(router
			.routes_batch(vec![
				(Method::Get, "/new".into(), Arc::clone(&handler)),
				(Method::Get, conflict.into(), Arc::clone(&handler)),
			])
			.is_err());
		assert_eq!(
			ready(router.dispatch(request(Method::Get, "/new"), Arc::clone(&app))).status,
			404
		);
	}
	assert_eq!(
		ready(router.dispatch(request(Method::Get, "/existing"), app)).body,
		b"original"
	);
}

/// Synchronous callback setup cannot read or overwrite an outer caller's request values.
#[tokio::test]
async fn route_factory_runs_inside_its_fresh_scope() {
	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	router
		.route(Method::Get, "/scope", |_, app| {
			assert!(app.request_context().active());
			assert!(app.request_context().get::<String>("actor").is_none());
			app.request_context()
				.set("actor", String::from("route"))
				.unwrap();
			async move {
				Ok(Response::text(
					200,
					app.request_context()
						.get::<String>("actor")
						.unwrap()
						.as_str(),
				))
			}
		})
		.unwrap();
	app.request_context()
		.run(async {
			app.request_context()
				.set("actor", String::from("outer"))
				.unwrap();
			let response = router
				.dispatch(request(Method::Get, "/scope"), Arc::clone(&app))
				.await;
			assert_eq!(response.body, b"route");
			assert_eq!(
				app.request_context()
					.get::<String>("actor")
					.unwrap()
					.as_str(),
				"outer"
			);
		})
		.await;
	assert!(!app.request_context().active());
}

/// Fallback setup receives fresh context and cannot override an explicitly owned path's method error.
#[tokio::test]
async fn fallback_keeps_explicit_route_precedence_and_request_isolation() {
	let app=Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router=Router::new();
	router.route(Method::Get,"/owned",|_,_|async{Ok(Response::text(200,"owned"))}).unwrap();
	router.fallback(|request,app|{
		assert!(app.request_context().active());
		assert!(app.request_context().get::<String>("outer").is_none());
		async move { Ok(Response::text(201,request.path)) }
	}).unwrap();
	assert!(router.fallback(|_,_|async{Ok(Response::text(200,"replacement"))}).is_err());
	assert_eq!(router.dispatch(request(Method::Get,"/owned"),Arc::clone(&app)).await.status,200);
	assert_eq!(router.dispatch(request(Method::Post,"/owned"),Arc::clone(&app)).await.status,405);
	app.request_context().run(async {
		app.request_context().set("outer","private".to_owned()).unwrap();
		let response=router.dispatch(request(Method::Get,"/dynamic/123"),Arc::clone(&app)).await;
		assert_eq!(response.status,201);assert_eq!(response.body,b"/dynamic/123");
		assert_eq!(app.request_context().get::<String>("outer").unwrap().as_str(),"private");
	}).await;
}
