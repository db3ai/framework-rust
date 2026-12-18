//! A signed-in Notes import through the framework's guarded network service.

use super::{
	DemoResult, DemoServices, note_routes,
	provider_routes::{error, response},
};
use db3_app::http::{Method, Request, Response, Router};
use db3_app::network::{
	GuardedClient, GuardedRequest, NetworkError, NetworkOptions, assert_public_url,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const MAXIMUM_BYTES: usize = 20_000;
const IMPORT_BODY_LIMIT: usize = 8_192;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Import {
	url: String,
	title: String,
}

/// Mounts the import on the authenticated Notes listener.
pub(super) fn mount(router: &mut Router, services: &Arc<DemoServices>, origin: &str) -> DemoResult {
	let source_client = Arc::new(read_source_client()?);
	let services = Arc::clone(services);
	let origin = origin.to_owned();
	router.route_with_body_limit(Method::Post, "/api/notes/import", IMPORT_BODY_LIMIT, move |request, host| {
		let source_client = Arc::clone(&source_client);
		let services = Arc::clone(&services);
		let origin = origin.clone();
		async move {
			if request.headers.get("origin") != Some(&origin) {
				return Ok(error(403, "Request origin is not allowed."));
			}
			let reply = match services.viewer(&request).await {
				Ok(Some(user)) => match import_text(&source_client, &request).await {
					Ok((title, body, url)) => {
						match note_routes::create(&services, &host, &user.id, &title, &body).await {
							Ok(Some(note)) => response(201, json!({"note":note,"sourceUrl":url})),
							Ok(None) => error(401, "Please sign in."),
							Err(_) => error(500, "The request could not be completed."),
						}
					}
					Err(failure) => failure,
				},
				Ok(None) => error(401, "Please sign in."),
				Err(_) => error(500, "The request could not be completed."),
			};
			Ok(reply)
		}
	})?;
	Ok(())
}

/// Selects one trusted import origin when configured, with an exact literal loopback exception.
fn read_source_client() -> DemoResult<GuardedClient> {
	let configured = std::env::var("DB3_NOTES_IMPORT_ORIGIN").unwrap_or_default();
	let origin = configured.trim();
	let allow_private = if origin.is_empty() {
		false
	} else {
		let url = assert_public_url(origin, true)
			.map_err(|_| "DB3_NOTES_IMPORT_ORIGIN must be one exact HTTP(S) origin")?;
		matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"))
	};
	let client = GuardedClient::new(NetworkOptions {
		allow_private,
		timeout: Duration::from_secs(5),
		max_response_bytes: MAXIMUM_BYTES,
		..Default::default()
	})?;
	if origin.is_empty() {
		Ok(client)
	} else {
		Ok(client.with_origin(origin)?)
	}
}

/// Retrieves the full plain-text source before passing any values to note creation.
async fn import_text(
	client: &GuardedClient,
	request: &Request,
) -> Result<(String, String, String), Response> {
	let input: Import = serde_json::from_slice(&request.body).map_err(|_| invalid_input())?;
	let title = input.title.trim();
	let url = input.url.trim();
	if title.is_empty() || title.encode_utf16().count() > 120 || url.is_empty() || url.len() > 2048
	{
		return Err(invalid_input());
	}
	let mut outgoing = GuardedRequest::get(url);
	outgoing.headers.insert(
		"accept",
		"text/plain".parse().expect("constant header is valid"),
	);
	let source = client
		.fetch_stream(outgoing)
		.await
		.map_err(network_failure)?;
	if !source.status.is_success() {
		return Err(failure(
			502,
			"link_unavailable",
			"The source could not be read.",
		));
	}
	let content_type = source
		.headers
		.get("content-type")
		.and_then(|value| value.to_str().ok())
		.and_then(|value| value.split(';').next())
		.unwrap_or_default()
		.trim();
	if !content_type.eq_ignore_ascii_case("text/plain") {
		return Err(failure(
			415,
			"link_type",
			"The source must return plain text.",
		));
	}
	let final_url = source.final_url.to_string();
	let bytes = source.read_all().await.map_err(network_failure)?;
	let body = std::str::from_utf8(&bytes)
		.ok()
		.map(|text| text.strip_prefix('\u{feff}').unwrap_or(text).trim())
		.filter(|text| !text.is_empty())
		.ok_or_else(|| {
			failure(
				422,
				"link_text",
				"The source must contain nonempty UTF-8 text.",
			)
		})?;
	Ok((title.into(), body.into(), final_url))
}

/// Groups destination, size and transport failures into the shared import API.
fn network_failure(error: NetworkError) -> Response {
	match error {
		NetworkError::InvalidUrl | NetworkError::Blocked | NetworkError::RedirectLimit => failure(
			400,
			"link_destination",
			"The link or redirect is outside the allowed destination policy.",
		),
		NetworkError::BodyLimit => failure(
			413,
			"link_too_large",
			"The source text exceeds the note size limit.",
		),
		NetworkError::Timeout => {
			failure(504, "link_timeout", "The source did not respond in time.")
		}
		NetworkError::Transport => {
			failure(502, "link_unavailable", "The source could not be read.")
		}
	}
}

/// Rejects missing or malformed request data before making an outbound connection.
fn invalid_input() -> Response {
	failure(400, "invalid_link", "Enter a link and a note title.")
}

/// Returns a stable response without embedding the source URL or body.
fn failure(status: u16, code: &str, message: &str) -> Response {
	response(status, json!({"code":code,"message":message}))
}
