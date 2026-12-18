//! Account authenticator management and second-factor sign-in.

use super::{
	DemoResult, DemoServices,
	provider_routes::{error, read_body, response, session_reply},
	session_token,
};
use super::session_routes::session_options;
use db3_app::auth::{Auth, AuthError, Identity};
use db3_app::http::{Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy)]
enum Action {
	Password,
	Complete,
	Status,
	Start,
	Confirm,
	Regenerate,
	Disable,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Code {
	code: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Completion {
	challenge: String,
	code: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Password {
	email: String,
	password: String,
}

/// Installs the shared Notes endpoints on the normal application router.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path, action) in [
		(Method::Post, "/api/login", Action::Password),
		(Method::Post, "/api/login/two-factor", Action::Complete),
		(Method::Get, "/api/account/two-factor", Action::Status),
		(Method::Post, "/api/account/two-factor/start", Action::Start),
		(
			Method::Post,
			"/api/account/two-factor/confirm",
			Action::Confirm,
		),
		(
			Method::Post,
			"/api/account/two-factor/recovery-codes",
			Action::Regenerate,
		),
		(
			Method::Post,
			"/api/account/two-factor/disable",
			Action::Disable,
		),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		router.route(method, path, move |request, _| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let auth = &services.auth;
				Ok(match action {
					Action::Password => {
						password_sign_in(auth, &request, origin.starts_with("https://")).await
					}
					Action::Complete => {
						complete(auth, &request, origin.starts_with("https://")).await
					}
					_ => account_action(auth, action, &request).await,
				})
			}
		})?;
	}
	Ok(())
}

/// Starts password sign-in through the installed Auth service.
async fn password_sign_in(auth: &Auth, request: &Request, secure: bool) -> Response {
	let Some(input) = read_body::<Password>(request)
		.filter(|body| (12..=128).contains(&body.password.encode_utf16().count()))
	else {
		return invalid_fields();
	};
	match auth
		.issue_token_for_password(&input.email, &input.password, session_options(request))
		.await
	{
		Ok(Some(issued)) => session_reply(&issued.token, secure),
		Ok(None) => error(401, "Email or password is incorrect."),
		Err(failure) => {
			factor_sign_in(failure).unwrap_or_else(|failure| factor_error(failure, 401))
		}
	}
}

/// Completes a pending sign-in and issues the ordinary Notes session cookie.
async fn complete(auth: &Auth, request: &Request, secure: bool) -> Response {
	let Some(input) = read_body::<Completion>(request).filter(|body| {
		(20..=1000).contains(&body.challenge.len()) && (6..=20).contains(&body.code.len())
	}) else {
		return invalid_fields();
	};
	match auth
		.complete_two_factor(&input.challenge, &input.code, session_options(request))
		.await
	{
		Ok(issued) => session_reply(&issued.token, secure),
		Err(failure) => factor_error(failure, 401),
	}
}

/// Dispatches settings only after authorizing the account from its persisted session.
async fn account_action(auth: &Auth, action: Action, request: &Request) -> Response {
	let user = match account_owner(auth, request, matches!(action, Action::Start)).await {
		Ok(user) => user,
		Err(response) => return response,
	};
	match action {
		Action::Status => match auth.two_factor_status(&user).await {
			Ok(status) => response(200, json!(status)),
			Err(failure) => factor_error(failure, 400),
		},
		Action::Start => match auth.start_two_factor(&user, "db3 Notes").await {
			Ok(setup) => response(200, json!(setup)),
			Err(failure) => factor_error(failure, 400),
		},
		Action::Confirm | Action::Regenerate | Action::Disable => {
			let Some(input) =
				read_body::<Code>(request).filter(|body| (6..=20).contains(&body.code.len()))
			else {
				return invalid_fields();
			};
			let result = match action {
				Action::Confirm => auth
					.confirm_two_factor(&user, &input.code)
					.await
					.map(|codes| json!({"recoveryCodes":codes})),
				Action::Regenerate => auth
					.regenerate_recovery_codes(&user, &input.code)
					.await
					.map(|codes| json!({"recoveryCodes":codes})),
				_ => auth
					.disable_two_factor(&user, &input.code)
					.await
					.map(|()| json!({"ok":true})),
			};
			match result {
				Ok(value) => response(200, value),
				Err(failure) => factor_error(failure, 400),
			}
		}
		_ => unreachable!("sign-in is dispatched before settings"),
	}
}

/// Resolves the cookie actor and requires recent sign-in for enrollment.
async fn account_owner(auth: &Auth, request: &Request, recent: bool) -> Result<Identity, Response> {
	let cookie = session_token(request).ok_or_else(|| error(401, "Please sign in."))?;
	let user = if recent {
		auth.authenticate_recent_token(&cookie, Duration::from_secs(15 * 60))
			.await
	} else {
		auth.authenticate_token(&cookie).await
	};
	user.map_err(|failure| match failure {
		AuthError::SessionStale => error(401, "Sign in again to set up two-factor sign-in."),
		_ => factor_error(failure, 401),
	})?
	.ok_or_else(|| error(401, "Please sign in."))
}

/// Returns a pending challenge instead of a cookie after successful first-factor proof.
pub(super) fn factor_sign_in(failure: AuthError) -> Result<Response, AuthError> {
	match failure {
		AuthError::TwoFactorRequired(challenge) => {
			Ok(response(200, json!({"twoFactor":challenge.0})))
		}
		AuthError::TwoFactorUnavailable => Ok(factor_error(failure, 401)),
		AuthError::Suspended { .. } => Ok(factor_error(failure, 401)),
		_ => Err(failure),
	}
}

/// Maps the durable factor's refusals without exposing credentials or key details.
pub(super) fn factor_error(failure: AuthError, code_status: u16) -> Response {
	match failure {
		AuthError::TwoFactorCode | AuthError::TwoFactorExpired => {
			error(code_status, &failure.to_string())
		}
		AuthError::TwoFactorLimited => error(429, &failure.to_string()),
		AuthError::Suspended { .. } => response(429, json!({"error":"too_many_attempts","message":failure.to_string()})),
		AuthError::TwoFactorUnavailable => error(503, &failure.to_string()),
		AuthError::TwoFactorEnabled => error(409, &failure.to_string()),
		AuthError::InvalidInput => invalid_fields(),
		_ => error(500, "The request could not be completed."),
	}
}

/// Returns the shared validation error for untrusted authentication fields.
fn invalid_fields() -> Response {
	error(400, "Check the supplied fields and their length limits.")
}
