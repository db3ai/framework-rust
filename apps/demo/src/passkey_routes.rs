//! Browser enrollment, credential management and ordinary Notes sign-in over WebAuthn.

use super::{
	provider_routes::{error, read_body, response, session_reply},
	session_routes::session_options,
	session_token, DemoResult, DemoServices,
};
use db3_app::auth::{Auth, AuthError, Identity, PasskeyProof};
use db3_app::http::{path_parameters, Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rename {
	name: String,
}

/// Installs the browser endpoints on an application that has configured its relying party.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path) in [
		(Method::Get, "/api/account/passkeys"),
		(Method::Post, "/api/account/passkeys"),
		(Method::Post, "/api/account/passkeys/options"),
		(Method::Post, "/api/account/passkeys/:id/rename"),
		(Method::Post, "/api/account/passkeys/:id/remove"),
		(Method::Post, "/api/login/passkey/options"),
		(Method::Post, "/api/login/passkey"),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		router.route_with_body_limit(method, path, 32 * 1024, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let auth = &services.auth;
				if path == "/api/login/passkey/options" {
					return Ok(match auth.passkey_sign_in_options() {
						Ok(ceremony) => response(200, json!(ceremony)),
						Err(failure) => passkey_error(failure, 401),
					});
				}
				if path == "/api/login/passkey" {
					return Ok(auth
						.run(sign_in(auth, &request, origin.starts_with("https://")))
						.await);
				}
				let id = path_parameters(&host).and_then(|params| params.get("id").cloned());
				Ok(auth
					.run(account_action(auth, &request, path, id.as_deref()))
					.await)
			}
		})?;
	}
	Ok(())
}

/// Issues an ordinary session only when the credential assertion and its claim succeed.
async fn sign_in(auth: &Auth, request: &Request, secure: bool) -> Response {
	let Some(proof) = read_body::<PasskeyProof>(request) else {
		return invalid_fields();
	};
	match auth
		.issue_token_for_passkey(proof, session_options(request))
		.await
	{
		Ok(issued) => session_reply(&issued.token, secure),
		Err(failure) => passkey_error(failure, 401),
	}
}

/// Applies credential changes as the owner identified by the current Notes session.
async fn account_action(auth: &Auth, request: &Request, path: &str, id: Option<&str>) -> Response {
	let enrollment = request.method == Method::Post
		&& matches!(
			path,
			"/api/account/passkeys" | "/api/account/passkeys/options"
		);
	let user = match owner(auth, request, enrollment).await {
		Ok(user) => user,
		Err(reply) => return reply,
	};
	let result = match (request.method, path) {
		(Method::Get, "/api/account/passkeys") => auth
			.list_passkeys(&user)
			.await
			.map(|keys| json!({"passkeys":keys})),
		(_, "/api/account/passkeys/options") => auth
			.start_passkey_registration(&user)
			.await
			.map(|options| json!(options)),
		(_, "/api/account/passkeys") => {
			let Some(proof) = read_body::<PasskeyProof>(request) else {
				return invalid_fields();
			};
			auth.register_passkey(&user, proof, None)
				.await
				.map(|key| json!({"passkey":key}))
		}
		_ => return manage(auth, request, &user, path, id.unwrap_or_default()).await,
	};
	match result {
		Ok(value) => response(200, value),
		Err(failure) => passkey_error(failure, 400),
	}
}

/// Renames or retires one active credential without disclosing other accounts' IDs.
async fn manage(auth: &Auth, request: &Request, user: &Identity, path: &str, id: &str) -> Response {
	let result = if path == "/api/account/passkeys/:id/rename" {
		let Some(input) = read_body::<Rename>(request) else {
			return invalid_fields();
		};
		auth.rename_passkey(user, id, &input.name).await
	} else {
		auth.remove_passkey(user, id).await
	};
	match result {
		Ok(true) => response(200, json!({"ok":true})),
		Ok(false) => error(404, "Passkey not found."),
		Err(failure) => passkey_error(failure, 400),
	}
}

/// Requires a current session and enforces fresh authentication for both enrollment actions.
async fn owner(auth: &Auth, request: &Request, enrollment: bool) -> Result<Identity, Response> {
	let cookie = session_token(request).ok_or_else(|| error(401, "Please sign in."))?;
	let user = if enrollment {
		auth.authenticate_recent_token(&cookie, Duration::from_secs(15 * 60))
			.await
	} else {
		auth.authenticate_token(&cookie).await
	};
	user.map_err(|failure| passkey_error(failure, 401))?
		.ok_or_else(|| error(401, "Please sign in."))
}

/// Maps verification and storage failures without returning credentials or database details.
fn passkey_error(failure: AuthError, status: u16) -> Response {
	match failure {
		AuthError::Passkey => error(status, "That passkey did not work. Try again."),
		AuthError::SessionStale => error(401, "Sign in again to add a passkey."),
		AuthError::Unauthenticated => error(401, "Please sign in."),
		AuthError::PasskeysUnavailable => error(503, "Passkeys are not set up for this app."),
		AuthError::InvalidInput => invalid_fields(),
		_ => error(500, "The request could not be completed."),
	}
}

/// Returns the common input validation response for malformed browser requests.
fn invalid_fields() -> Response {
	error(400, "Check the supplied fields and their length limits.")
}
