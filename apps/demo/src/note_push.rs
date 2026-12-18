//! Account-scoped Web Push settings for the Notes reference app.

use std::sync::Arc;

use db3_app::http::{Method, Request, Response, Router};
use db3_app::push::{BrowserKeys, Push, PushError, Subscription};
use serde::Deserialize;
use serde_json::json;

use super::provider_routes::{error, response};
use super::{DemoResult, DemoServices};

const PATH: &str = "/api/push/devices";

/// Enrolment input carries only device data. The session supplies the recipient.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enrollment {
	subscription: BrowserSubscription,
	label: Option<String>,
}

/// Accepts the optional expiry returned by the browser without treating it as a receipt.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserSubscription {
	endpoint: String,
	keys: BrowserKeys,
	#[serde(rename = "expirationTime")]
	_expiration_time: Option<f64>,
}

/// Identifies one existing subscription using the browser's current endpoint.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Removal {
	endpoint: String,
}

/// Applies the same session and write-origin rules to the three device operations.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	push: Arc<Push>,
	origin: &str,
) -> DemoResult {
	for method in [Method::Get, Method::Post, Method::Delete] {
		let services = services.clone();
		let push = push.clone();
		let origin = origin.to_owned();
		router.route(method, PATH, move |request, _| {
			let services = services.clone();
			let push = push.clone();
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let viewer = match services.viewer(&request).await {
					Ok(Some(user)) => user,
					Ok(None) => return Ok(error(401, "Please sign in.")),
					Err(_) => return Ok(error(500, "Device settings are unavailable.")),
				};
				Ok(match handle(&push, &viewer.id, request).await {
					Ok(reply) => reply,
					Err(PushError::Invalid) => error(400, "Invalid push subscription."),
					Err(_) => error(500, "Device settings are unavailable."),
				})
			}
		})?;
	}
	Ok(())
}

/// Returns only the user's public device projection.
async fn handle(push: &Push, user: &str, request: Request) -> Result<Response, PushError> {
	if request.body.len() > 12 * 1024 {
		return Err(PushError::Invalid);
	}
	match request.method {
		Method::Get => Ok(response(
			200,
			json!({"publicKey":push.public_key(),"devices":push.devices(user).await?}),
		)),
		Method::Post => {
			let input: Enrollment =
				serde_json::from_slice(&request.body).map_err(|_| PushError::Invalid)?;
			if input
				.label
				.as_ref()
				.is_some_and(|label| label.encode_utf16().count() > 120)
			{
				return Err(PushError::Invalid);
			}
			let device = push
				.subscribe(
					user,
					Subscription {
						endpoint: input.subscription.endpoint,
						keys: input.subscription.keys,
					},
					input.label.as_deref(),
				)
				.await?;
			Ok(response(201, json!({"device":device})))
		}
		Method::Delete => {
			let input: Removal =
				serde_json::from_slice(&request.body).map_err(|_| PushError::Invalid)?;
			if input.endpoint.is_empty() || input.endpoint.encode_utf16().count() > 2048 {
				return Err(PushError::Invalid);
			}
			Ok(response(
				200,
				json!({"removed":push.unsubscribe(user, &input.endpoint).await?}),
			))
		}
		_ => Err(PushError::Invalid),
	}
}
