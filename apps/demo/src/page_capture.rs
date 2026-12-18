//! Optional private viewport capture through the same Notes attachment library.

use super::{DemoResult, DemoServices, attachment_routes, provider_routes::response};
use db3_app::{
	App,
	http::{Method, Request, Response, Router},
	network::NetworkError,
};
use db3_http_axum::browser_capture::BrowserCapture;
use serde::Deserialize;
use serde_json::json;
use std::{io::Cursor, sync::Arc};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureInput {
	url: String,
}

/// Installs the note capture route with configuration selected by the trusted host.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str, maximum: usize) -> DemoResult {
	let worker = std::env::var("DB3_NOTES_CAPTURE_WORKER").unwrap_or_default();
	let allowed = std::env::var("DB3_NOTES_CAPTURE_ORIGIN").unwrap_or_default();
	let capture = if worker.trim().is_empty() {
		None
	} else {
		Some(Arc::new(BrowserCapture::new(
			worker.trim(),
			&std::env::var("DB3_NOTES_CAPTURE_TOKEN")?,
			Some(allowed.trim()).filter(|origin| !origin.is_empty()),
		)?))
	};
	let origin = origin.to_owned();
	router.route_with_body_limit(
		Method::Post,
		"/api/notes/:id/attachments/capture",
		4_096,
		move |request, host| {
			let services = Arc::clone(&services);
			let capture = capture.clone();
			let origin = origin.clone();
			async move {
				Ok(capture_attachment(
					&services,
					&host,
					&origin,
					&request,
					capture.as_deref(),
					maximum,
				)
				.await)
			}
		},
	)?;
	Ok(())
}

/// Authorizes the note, captures a bounded PNG and saves it through the private media service.
async fn capture_attachment(
	services: &DemoServices,
	host: &App,
	origin: &str,
	request: &Request,
	capture: Option<&BrowserCapture>,
	maximum: usize,
) -> Response {
	let (note, owner) = match attachment_routes::authorize(services, host, request, origin).await {
		Ok(note) => note,
		Err(failure) => return failure,
	};
	let input: CaptureInput = match serde_json::from_slice(&request.body) {
		Ok(input) => input,
		_ => return capture_failure(NetworkError::InvalidUrl),
	};
	let Some(capture) = capture else {
		return response(
			503,
			json!({"code":"capture_unavailable","message":"Page capture is unavailable."}),
		);
	};
	let png = match capture.capture(&input.url, maximum).await {
		Ok(png) => png,
		Err(failure) => return capture_failure(failure),
	};
	if let Err(failure) = attachment_routes::authorize(services, host, request, origin).await {
		return failure;
	}
	match attachment_routes::store_note_attachment(
		services,
		&note,
		"page-capture.png",
		"image/png",
		Box::pin(Cursor::new(png)),
		maximum as u64,
		Some(&owner),
	)
	.await
	{
		Ok(attachment) => response(201, json!({"attachment":attachment})),
		Err(failure) => failure,
	}
}

/// Maps a worker or destination failure to the public capture response.
fn capture_failure(failure: NetworkError) -> Response {
	let (status, code, message) = match failure {
		NetworkError::InvalidUrl => (400, "invalid_capture", "Supply one HTTP or HTTPS page URL."),
		NetworkError::Blocked => (
			400,
			"capture_destination",
			"The page is outside the capture destination policy.",
		),
		NetworkError::BodyLimit => (
			413,
			"capture_too_large",
			"The screenshot exceeds the attachment limit.",
		),
		NetworkError::Timeout => (
			504,
			"capture_timeout",
			"The page did not finish capturing in time.",
		),
		_ => (
			502,
			"capture_unavailable",
			"The page could not be captured.",
		),
	};
	response(status, json!({"code":code,"message":message}))
}
