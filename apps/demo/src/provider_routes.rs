//! Same-origin Notes routes for account-owned sign-in providers.

use super::{DemoResult, DemoServices, session_token};
use super::session_routes::{SESSION_LIFETIME, session_options};
use db3_app::auth::{Auth, AuthError, Identity};
use db3_app::http::{Method, Request, Response, Router, path_parameters};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

const RECENT_SIGN_IN: Duration = Duration::from_secs(15 * 60);

/// Selects an account action after routing has resolved its parameters.
#[derive(Clone, Copy)]
enum Action {
	List,
	Link,
	Unlink,
	SignIn,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
	credential: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Password {
	password: String,
}

/// Mounts the portable Notes endpoints using the installed authentication service.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str, renew_password_session: bool) -> DemoResult {
	for (method, path, action) in [
		(Method::Get, "/api/auth/providers", Action::List),
		(Method::Post, "/api/auth/providers/:provider", Action::Link),
		(Method::Delete, "/api/auth/providers/:id", Action::Unlink),
		(Method::Post, "/api/auth/sign-in/:provider", Action::SignIn),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		let limit = if method == Method::Post { 32 * 1024 } else { crate::NOTES_BODY_LIMIT };
		router.route_with_body_limit(method, path, limit, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let parameters = path_parameters(&host).unwrap_or_default();
				let target = parameters
					.get("provider")
					.or_else(|| parameters.get("id"))
					.map(String::as_str)
					.unwrap_or_default();
				Ok(handle(
					&services.auth,
					action,
					&request,
					target,
					origin.starts_with("https://"),
					renew_password_session,
				)
				.await)
			}
		})?;
	}
	Ok(())
}

/// Authorizes the request before reading or changing a sign-in method.
async fn handle(
	auth: &Auth,
	action: Action,
	request: &Request,
	target: &str,
	secure: bool,
	renew_password_session: bool,
) -> Response {
	if matches!(action, Action::SignIn) {
		return sign_in(auth, request, target, secure).await;
	}
	let user = match actor(auth, request, !matches!(action, Action::List)).await {
		Ok(user) => user,
		Err(response) => return response,
	};
	match action {
		Action::List => match auth.providers_for(&user).await {
			Ok(mut providers) => {
				providers.sort_by(|left, right| left.provider.cmp(&right.provider));
				let mut view = json!({"providers": providers});
				if renew_password_session {
					view["passwordChangeRenewsSession"] = json!(true);
				}
				response(200, view)
			}
			Err(failure) => auth_error(failure),
		},
		Action::Link => link(auth, request, &user, target).await,
		Action::Unlink => {
			if !provider_name(target)
				&& !target
					.parse::<ulid::Ulid>()
					.is_ok_and(|id| id.to_string() == target)
			{
				return auth_error(AuthError::ProviderUnavailable);
			}
			match auth.unlink_provider(&user, target).await {
				Ok(true) => response(200, json!({"status":"unlinked", "id":target})),
				Ok(false) => auth_error(AuthError::ProviderUnavailable),
				Err(failure) => auth_error(failure),
			}
		}
		Action::SignIn => unreachable!("sign-in handled before account authorization"),
	}
}

/// Verifies the proposed method with the authorized account from the cookie.
async fn link(auth: &Auth, request: &Request, user: &Identity, name: &str) -> Response {
	if !provider_name(name) {
		return auth_error(AuthError::ProviderUnavailable);
	}
	let result = if name == "password" {
		let Some(body) = read_body::<Password>(request)
			.filter(|body| (12..=128).contains(&body.password.encode_utf16().count()))
		else {
			return auth_error(AuthError::InvalidInput);
		};
		auth.add_password_provider(user, &body.password)
			.await
			.map(Some)
	} else {
		let Some(proof) = read_credential(request) else {
			return auth_error(AuthError::InvalidInput);
		};
		auth.link_provider(user, name, proof).await
	};
	match result {
		Ok(Some(provider)) => response(200, json!({"status":"linked", "provider":provider})),
		Ok(None) => error(401, "The provider credential was not accepted."),
		Err(failure) => auth_error(failure),
	}
}

/// Creates a cookie session only from an external provider's verified subject.
async fn sign_in(auth: &Auth, request: &Request, name: &str, secure: bool) -> Response {
	if name == "password" || !provider_name(name) {
		return auth_error(AuthError::ProviderUnavailable);
	}
	let Some(proof) = read_credential(request) else {
		return auth_error(AuthError::InvalidInput);
	};
	match auth.issue_token_for_provider(name, proof, session_options(request)).await {
		Ok(Some(issued)) => session_reply(&issued.token, secure),
		Ok(None) => error(401, "The provider credential was not accepted."),
		Err(failure) => {
			super::two_factor_routes::factor_sign_in(failure).unwrap_or_else(auth_error)
		}
	}
}

/// Creates the usual cookie only after all required sign-in proof has completed.
pub(super) fn session_reply(token: &str, secure: bool) -> Response {
	set_session(response(200, json!({"ok":true})), token, secure)
}

/// Attaches the application's host-only cookie to a response for an admitted session.
pub(super) fn set_session(mut reply: Response, token: &str, secure: bool) -> Response {
	let secure = if secure { "; Secure" } else { "" };
	reply.headers.insert(
		"set-cookie".into(),
		format!(
			"db3_demo_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}{secure}",
			SESSION_LIFETIME.as_secs()
		),
	);
	reply
}

/// Resolves a current cookie and checks its issuance timestamp for settings changes.
async fn actor(auth: &Auth, request: &Request, recent: bool) -> Result<Identity, Response> {
	let cookie = session_token(request).ok_or_else(|| error(401, "Please sign in."))?;
	let user = if recent {
		auth.authenticate_recent_token(&cookie, RECENT_SIGN_IN)
			.await
	} else {
		auth.authenticate_token(&cookie).await
	};
	user.map_err(auth_error)?
		.ok_or_else(|| error(401, "Please sign in."))
}

/// Applies the common Notes provider namespace format.
fn provider_name(name: &str) -> bool {
	name.len() <= 64
		&& name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
		&& name.bytes().all(|byte| {
			byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
		})
}

/// Decodes a bounded JSON request with the selected action's exact fields.
pub(super) fn read_body<T: serde::de::DeserializeOwned>(request: &Request) -> Option<T> {
	(request.body.len() <= 32 * 1024)
		.then(|| serde_json::from_slice::<T>(&request.body).ok())
		.flatten()
}

/// Forwards only a single bounded and nonblank credential to the provider.
fn read_credential(request: &Request) -> Option<Value> {
	let input = read_body::<Credential>(request)?;
	(input.credential.len() <= 16_384 && !input.credential.trim().is_empty())
		.then(|| json!({"credential":input.credential}))
}

/// Maps domain failures without returning account identifiers or verification details.
fn auth_error(failure: AuthError) -> Response {
	match failure {
		AuthError::IdentityExists | AuthError::ProviderLinked { .. } => {
			error(409, "That sign-in provider could not be connected.")
		}
		AuthError::LastProvider => {
			error(409, "Add another sign-in method before removing this one.")
		}
		AuthError::ProviderUnavailable => error(404, "Sign-in provider not found."),
		AuthError::SessionStale => error(401, "Sign in again to manage sign-in providers."),
		AuthError::Unauthenticated => error(401, "Please sign in."),
		AuthError::InvalidInput => error(400, "Check the supplied fields and their length limits."),
		_ => error(500, "The request could not be completed."),
	}
}

/// Creates a private JSON response using the common Notes error envelope.
pub(super) fn error(status: u16, message: &str) -> Response {
	response(status, json!({"message":message}))
}

/// Prevents caching settings or sign-in responses in shared HTTP caches.
pub(super) fn response(status: u16, body: Value) -> Response {
	let mut reply = Response::json(status, body.to_string());
	reply
		.headers
		.insert("cache-control".into(), "no-store".into());
	reply
}
