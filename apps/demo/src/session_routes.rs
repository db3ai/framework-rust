//! Shared Notes account entry points using the existing cookie and Auth policy.

use super::{
	DemoResult, DemoServices,
	provider_routes::{error, read_body, response, session_reply, set_session},
};
use db3_app::auth::{Auth, AuthError, Identity, SessionData, TokenOptions};
use db3_app::http::{Method, Request, Response, Router, path_parameters};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

pub(super) const SESSION_LIFETIME: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Serialize)]
struct Device {
	#[serde(flatten)]
	data: SessionData,
	current: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
	name: String,
	email: String,
	password: String,
}

/// Carries the current proof and the validated replacement for the signed-in account.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PasswordChange {
	current_password: String,
	password: String,
}

/// Installs signup, password change, the current viewer, and device session management.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str, renew_password_session: bool) -> DemoResult {
	let reserved_admin_email = crate::password_policy::reserved_admin_email().map(Arc::<str>::from);
	for (method, path) in [
		(Method::Post, "/api/register"),
		(Method::Get, "/api/me"),
		(Method::Post, "/api/logout"),
		(Method::Post, "/api/account/password"),
		(Method::Get, "/api/account/sessions"),
		(Method::Post, "/api/account/sessions/:id/revoke"),
		(Method::Post, "/api/account/sessions/revoke-all"),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		let reserved_admin_email = reserved_admin_email.clone();
		let limit = if path == "/api/account/password" { 32 * 1024 } else { crate::NOTES_BODY_LIMIT };
		router.route_with_body_limit(method, path, limit, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			let reserved_admin_email = reserved_admin_email.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let secure = origin.starts_with("https://");
				Ok(match path {
					"/api/register" => {
						register(&services.auth, &request, secure, reserved_admin_email.as_deref()).await
					}
					"/api/me" => viewer(&services, &request).await,
					"/api/account/password" => services.auth.run(change_password(&services, &request, secure, renew_password_session)).await,
					"/api/account/sessions" => services.auth.run(list(&services, &request)).await,
					"/api/account/sessions/:id/revoke" => {
						let id = path_parameters(&host)
							.and_then(|params| params.get("id").cloned())
							.unwrap_or_default();
						services.auth.run(revoke(&services, &request, &id)).await
					}
					"/api/account/sessions/revoke-all" => {
						services
							.auth
							.run(revoke_all(&services, &request, secure))
							.await
					}
					_ => services.auth.run(logout(&services, &request, secure)).await,
				})
			}
		})?;
	}
	Ok(())
}

/// Checks the public enrollment policy before registering and issuing a session.
async fn register(
	auth: &Auth,
	request: &Request,
	secure: bool,
	reserved_admin_email: Option<&str>,
) -> Response {
	let invalid = || error(400, "Check the supplied fields and their length limits.");
	let Some(input) = read_body::<Registration>(request).filter(|body| {
		!body.name.trim().is_empty()
			&& body.name.encode_utf16().count() <= 120
			&& (12..=128).contains(&body.password.encode_utf16().count())
			&& body.email.encode_utf16().count() <= 255
	}) else {
		return invalid();
	};
	if reserved_admin_email.is_some_and(|reserved| input.email.trim().to_lowercase() == reserved) {
		return error(403, "Registration is unavailable for this address.");
	}
	match auth
		.register_with_password(
			&input.name,
			&input.email,
			&input.password,
			session_options(request),
		)
		.await
	{
		Ok(session) => {
			let mut reply = session_reply(&session.token, secure);
			reply.status = 201;
			reply
		}
		Err(AuthError::IdentityExists) => error(
			409,
			"An account with that email already exists. Try signing in.",
		),
		Err(AuthError::InvalidInput) => invalid(),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Changes the verified account's password and applies the configured cookie policy after commit.
async fn change_password(services: &DemoServices, request: &Request, secure: bool, renew: bool) -> Response {
	let user = match signed_in(services, request).await {
		Ok(user) => user,
		Err(reply) => return reply,
	};
	let invalid = || error(400, "Check the supplied fields and their length limits.");
	let Some(input) = read_body::<PasswordChange>(request).filter(|body| {
		(1..=200).contains(&body.current_password.encode_utf16().count())
			&& (12..=128).contains(&body.password.encode_utf16().count())
	}) else {
		return invalid();
	};
	if renew {
		let Some(session_id) = services.auth.current_token_id() else {
			return error(401, "Please sign in.");
		};
		return match services.auth.change_password_and_create_token(
			&user, &session_id, &input.current_password, &input.password, session_options(request),
		).await {
			Ok(Some(issued)) => set_session(response(200, json!({"ok": true, "sessionRenewed": true})), &issued.token, secure),
			Ok(None) => error(401, "Current password is incorrect."),
			Err(AuthError::ProviderUnavailable) => error(404, "Sign-in provider not found."),
			Err(AuthError::InvalidInput) => invalid(),
			Err(_) => error(500, "The request could not be completed."),
		};
	}
	match services.auth.change_password_provider(&user, &input.current_password, &input.password).await {
		Ok(true) => clear_session(response(200, json!({"ok": true})), secure),
		Ok(false) => error(401, "Current password is incorrect."),
		Err(AuthError::ProviderUnavailable) => error(404, "Sign-in provider not found."),
		Err(AuthError::InvalidInput) => invalid(),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Projects the current cookie owner into the shared account response.
async fn viewer(services: &DemoServices, request: &Request) -> Response {
	match services.viewer(request).await {
		Ok(user) => response(
			200,
			json!({"user": user.map(|user| json!({
				"id": user.id, "name": user.name, "email": user.email
			}))}),
		),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Revokes the session used for this request before clearing its browser cookie.
async fn logout(services: &DemoServices, request: &Request, secure: bool) -> Response {
	if let Err(reply) = signed_in(services, request).await {
		return reply;
	}
	if services.auth.revoke_current_token().await.is_err() {
		return error(500, "The request could not be completed.");
	}
	clear_session(response(200, json!({"ok":true})), secure)
}

/// Expires the host-only cookie with the same transport attributes as issuance.
fn clear_session(mut reply: Response, secure: bool) -> Response {
	let secure = if secure { "; Secure" } else { "" };
	reply.headers.insert(
		"set-cookie".into(),
		format!("db3_demo_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0{secure}"),
	);
	reply
}

/// Resolves a live account before any session inventory query or mutation.
async fn signed_in(services: &DemoServices, request: &Request) -> Result<Identity, Response> {
	match services.viewer(request).await {
		Ok(Some(user)) => Ok(user),
		Ok(None) => Err(error(401, "Please sign in.")),
		Err(_) => Err(error(500, "The request could not be completed.")),
	}
}

/// Lists the account's active devices and identifies the calling session.
async fn list(services: &DemoServices, request: &Request) -> Response {
	let user = match signed_in(services, request).await {
		Ok(user) => user,
		Err(reply) => return reply,
	};
	let current = services.auth.current_token_id();
	let Ok(sessions) = services.auth.tokens_for(&user).await else {
		return error(500, "The request could not be completed.");
	};
	let devices: Vec<_> = sessions
		.iter()
		.map(|session| Device {
			data: session.to_session_data(),
			current: current.as_deref() == Some(session.id.as_str()),
		})
		.collect();
	let mut reply = response(200, json!({"sessions": devices}));
	reply
		.headers
		.insert("cache-control".into(), "private, no-store".into());
	reply
}

/// Signs out one other session belonging to the authenticated account.
async fn revoke(services: &DemoServices, request: &Request, id: &str) -> Response {
	let user = match signed_in(services, request).await {
		Ok(user) => user,
		Err(reply) => return reply,
	};
	if services.auth.current_token_id().as_deref() == Some(id) {
		return error(400, "Use sign out to end this session.");
	}
	match services.auth.revoke_token(&user, id).await {
		Ok(true) => response(200, json!({"ok": true})),
		Ok(false) => error(404, "Session not found."),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Signs out every device for the account and expires the calling cookie.
async fn revoke_all(services: &DemoServices, request: &Request, secure: bool) -> Response {
	let user = match signed_in(services, request).await {
		Ok(user) => user,
		Err(reply) => return reply,
	};
	match services.auth.revoke_all_tokens(&user).await {
		Ok(revoked) => clear_session(response(200, json!({"revoked": revoked})), secure),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Supplies the Notes lifetime, browser description, and peer set by the HTTP transport.
pub(super) fn session_options(request: &Request) -> TokenOptions {
	TokenOptions {
		expires_in: Some(SESSION_LIFETIME),
		ip_address: request.remote_address.map(|address| address.to_string()),
		user_agent: request.headers.get("user-agent").cloned(),
		..Default::default()
	}
}
