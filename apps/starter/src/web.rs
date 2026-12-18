//! The HTTP adapter uses the same admitted runtime as jobs and console commands.

use std::sync::Arc;

use db3_app::apps::RuntimeSession;
use db3_app::http::{register_health_route, Method, Response, Router};
use db3_app::queue::Cancellation;
use db3_app::App;
use db3_http_axum::DEFAULT_BODY_LIMIT;

use crate::StarterResult;

/// Serves installed public demo actions and drains requests before runtime cleanup.
pub(crate) async fn serve(
	host: Arc<App>,
	runtime: Arc<RuntimeSession>,
	stop: Cancellation,
) -> StarterResult {
	host.health().register("starter", || Ok(()))?;
	let mut routes = Router::new();
	// These greeting actions are deliberately public; product apps supply verified-user policy.
	runtime.mount_routes(&mut routes, |_, request, _| async { Ok(request) })?;
	register_health_route(&mut routes)?;
	routes.route(Method::Get, "/", |_, _| async {
		Ok(Response::text(200, "Hello from db3 Rust"))
	})?;
	routes.websocket("/ws", |mut socket, _| async move {
		while let Ok(Some(message)) = socket.receive().await {
			if socket.send(message).await.is_err() {
				break;
			}
		}
	})?;
	let listener = tokio::net::TcpListener::bind("127.0.0.1:3001").await?;
	println!("db3 starter listening on http://{}", listener.local_addr()?);
	db3_http_axum::serve(listener, host, routes, DEFAULT_BODY_LIMIT, stop).await?;
	Ok(())
}
