//! Owner-scoped Notes statistics over the shared model and cache services.

use std::sync::Arc;
use std::time::Duration;

use db3_app::App;
use db3_app::cache::{Cache, CacheError, SharedValue, ValueCacheOptions};
use db3_app::db::Value as FieldValue;
use db3_app::http::{Method, Response, Router};
use serde_json::{Value, json};

use super::{DemoResult, DemoServices};

/// Registers the portable Notes count endpoint through the framework router.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>) -> DemoResult {
	router.route(Method::Get, "/api/notes/stats", move |request, host| {
		let services = Arc::clone(&services);
		async move {
			let owner = match services.viewer(&request).await {
				Ok(Some(user)) => user.id,
				Ok(None) => return Ok(response(401, json!({"message":"Please sign in."}))),
				Err(_) => {
					return Ok(response(
						503,
						json!({"message":"The workspace is unavailable."}),
					));
				}
			};
			let Ok(cache) = host.cache() else {
				return Ok(response(
					503,
					json!({"message":"The workspace is unavailable."}),
				));
			};
			let count = cached_count(&cache, services, owner).await;
			match count {
				Ok(count) => Ok(response(200, count)),
				Err(_) => Ok(response(
					503,
					json!({"message":"The workspace is unavailable."}),
				)),
			}
		}
	})?;
	Ok(())
}

/// Loads the authorized projection through the selected cache ownership mode.
async fn cached_count(
	cache: &Cache,
	services: Arc<DemoServices>,
	owner: String,
) -> Result<Value, CacheError> {
	let key = count_key(&owner);
	let loader = move || async move {
		let count = services
			.model
			.query(&services.database)
			.where_eq("owner", FieldValue::Text(owner))
			.map_err(|_| CacheError("Notes query unavailable".into()))?
			.count()
			.await
			.map_err(|_| CacheError("Notes count unavailable".into()))?;
		Ok(json!({"count":count}))
	};
	let options = ValueCacheOptions {
		ttl: Some(Arc::new(|value| {
			Duration::from_secs(if populated_count(value) { 30 } else { 5 })
		})),
		refresh_threshold: Some(Arc::new(|value| {
			Duration::from_secs(if populated_count(value) { 2 } else { 0 })
		})),
		..Default::default()
	};
	if cache.shares_values() {
		let value = cache
			.get_or_set_shared(
				&key,
				|| async move { loader().await.map(SharedValue::new) },
				options,
			)
			.await?;
		return Ok(value.snapshot());
	}
	cache.get_or_set_with_policy(&key, loader, options).await
}

/// Identifies an active workspace from the cached projection.
fn populated_count(value: &serde_json::Value) -> bool {
	value["count"].as_u64().is_some_and(|count| count > 0)
}

/// Invalidates the cached projection after the demo's note creation commits.
pub(super) async fn forget(host: &App, owner: &str) {
	if let Ok(cache) = host.cache() {
		let _ = cache.forget(&count_key(owner)).await;
	}
}

/// Uses the same key namespace and field purposes as the other editions.
fn count_key(owner: &str) -> String {
	format!("notes:v1:{owner}:count")
}

/// Keeps private counts out of HTTP intermediary caches.
fn response(status: u16, body: serde_json::Value) -> Response {
	let mut response = Response::json(status, body.to_string());
	response
		.headers
		.insert("cache-control".into(), "no-store".into());
	response
		.headers
		.insert("x-content-type-options".into(), "nosniff".into());
	response
}
