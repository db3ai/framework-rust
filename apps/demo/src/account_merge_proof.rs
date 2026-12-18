//! Browser source sign-in for the Notes account merge.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use db3_app::auth::{Auth, AuthError, Identity, IssuedToken, TokenOptions};
use db3_app::http::{Request, Response};
use db3_app::security::{Security, SecurityError};
use db3_app::App;
use serde::Deserialize;
use serde_json::{json, Value};

use super::account_merge::recent_destination;
use super::provider_routes::{error, read_body, response};
use super::{session_token, two_factor_routes::factor_error};

const COOKIE: &str = "db3_notes_merge";
const PATH: &str = "/api/account/merge";
const TTL: Duration = Duration::from_secs(5 * 60);
const CREDENTIAL: &str = "Sign in to an existing source account.";
const UNAVAILABLE: &str = "Browser account merging is unavailable.";

/// Accepts exactly one bounded proof shape from the browser.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum SourceProof {
	Password { email: String, password: String },
	Google { credential: String, nonce: String },
	Factor { challenge: String, code: String },
}

/// Exposes the destination and an optional nonce for Google's browser client.
pub(super) async fn settings(auth: &Auth, host: &App, request: &Request, google: bool) -> Response {
	let (destination, token) = match recent_destination(auth, request).await {
		Ok(actor) => actor,
		Err(reply) => return reply,
	};
	let Ok(security) = host.security() else {
		return error(503, UNAVAILABLE);
	};
	let nonce = if google {
		match seal(&security, &token, "google", "") {
			Ok(value) => Some(value),
			Err(_) => return error(500, "The request could not be completed."),
		}
	} else {
		None
	};
	response(
		200,
		json!({"destination":summary(&destination), "googleNonce":nonce}),
	)
}

/// Checks the second account and stages an expiring HttpOnly receipt for explicit confirmation.
pub(super) async fn prove_source(
	auth: &Auth,
	host: &App,
	request: &Request,
	google: bool,
	secure: bool,
) -> Response {
	let (destination, token) = match recent_destination(auth, request).await {
		Ok(actor) => actor,
		Err(reply) => return reply,
	};
	let Ok(security) = host.security() else {
		return error(503, UNAVAILABLE);
	};
	let Some(proof) = read_body::<SourceProof>(request) else {
		return invalid();
	};
	let result = auth
		.run(issue_source(auth, &security, proof, &token, google))
		.await;
	let issued = match result {
		Ok(Some(issued)) => issued,
		Ok(None) => return error(401, CREDENTIAL),
		Err(AuthError::TwoFactorRequired(factor)) => {
			return match seal(&security, &token, "factor", &factor.0) {
				Ok(challenge) => response(200, json!({"twoFactor":challenge})),
				Err(_) => error(500, "The request could not be completed."),
			};
		}
		Err(AuthError::ProviderUnavailable) => return error(401, CREDENTIAL),
		Err(failure) => return factor_error(failure, 401),
	};
	if issued.user.id == destination.id {
		let _ = auth.revoke_token(&issued.user, &issued.session_id).await;
		return error(400, "Choose two different accounts.");
	}
	let sealed = seal(&security, &token, "source", &issued.token);
	let ready = match sealed {
		Ok(value) if release_staged(auth, host, request).await.is_ok() => value,
		_ => {
			let _ = auth.revoke_token(&issued.user, &issued.session_id).await;
			return error(500, "The request could not be completed.");
		}
	};
	let mut reply = response(200, json!({"source":summary(&issued.user)}));
	set_cookie(&mut reply, &ready, TTL.as_secs(), secure);
	reply
}

/// Reuses installed password, provider and factor services with a restricted session lifetime.
async fn issue_source(
	auth: &Auth,
	security: &Security,
	proof: SourceProof,
	token: &str,
	google: bool,
) -> Result<Option<IssuedToken>, AuthError> {
	let options = TokenOptions {
		expires_in: Some(TTL),
		name: Some("Notes account merge".into()),
		..Default::default()
	};
	match proof {
		SourceProof::Password { email, password }
			if email.encode_utf16().count() <= 255
				&& (12..=128).contains(&password.encode_utf16().count()) =>
		{
			auth.issue_token_for_password(&email, &password, options)
				.await
		}
		SourceProof::Google { credential, nonce }
			if !credential.trim().is_empty()
				&& credential.len() <= 16_384
				&& (20..=2000).contains(&nonce.len()) =>
		{
			if !google || open(security, token, "google", &nonce).as_deref() != Some("") {
				return Ok(None);
			}
			auth.issue_token_for_linked_provider(
				"google",
				json!({"credential":credential, "expectedNonce":nonce}),
				options,
			)
			.await
		}
		SourceProof::Factor { challenge, code }
			if (20..=2000).contains(&challenge.len()) && (6..=20).contains(&code.len()) =>
		{
			let challenge =
				open(security, token, "factor", &challenge).ok_or(AuthError::TwoFactorExpired)?;
			auth.complete_two_factor(&challenge, &code, options)
				.await
				.map(Some)
		}
		_ => Err(AuthError::InvalidInput),
	}
}

/// Revokes the browser's staged session without signing out the retained account.
pub(super) async fn cancel(auth: &Auth, host: &App, request: &Request, secure: bool) -> Response {
	if release_staged(auth, host, request).await.is_err() {
		return error(500, "The request could not be completed.");
	}
	let mut reply = response(204, Value::Null);
	reply.body.clear();
	reply.headers.remove("content-type");
	clear_cookie(&mut reply, secure);
	reply
}

/// Releases a previous bearer when the browser cancels or verifies a different source.
async fn release_staged(auth: &Auth, host: &App, request: &Request) -> Result<(), AuthError> {
	if let Some(token) = staged_source(host, request) {
		auth.run(async {
			if auth.authenticate_token(&token).await?.is_some() {
				auth.revoke_current_token().await?;
			}
			Ok::<(), AuthError>(())
		})
		.await?;
	}
	Ok(())
}

/// Opens the source bearer only for the session that received the scoped receipt.
pub(super) fn staged_source(host: &App, request: &Request) -> Option<String> {
	let destination = session_token(request)?;
	let proof = request.headers.get("cookie")?.split(';').find_map(|item| {
		let (name, value) = item.trim().split_once('=')?;
		(name == COOKIE).then_some(value)
	})?;
	let security = host.security().ok()?;
	open(&security, &destination, "source", proof)
}

/// Clears the scoped receipt after cancellation or a committed transfer.
pub(super) fn clear_cookie(reply: &mut Response, secure: bool) {
	set_cookie(reply, "", 0, secure);
}

/// Limits the encrypted browser receipt to the merge route.
fn set_cookie(reply: &mut Response, value: &str, seconds: u64, secure: bool) {
	let secure = if secure { "; Secure" } else { "" };
	reply.headers.insert(
		"set-cookie".into(),
		format!(
			"{COOKIE}={value}; Path={PATH}; HttpOnly; SameSite=Strict; Max-Age={seconds}{secure}"
		),
	);
}

/// Binds opaque state to the authenticated destination and a distinct verification phase.
fn seal(
	security: &Security,
	destination: &str,
	purpose: &str,
	value: &str,
) -> Result<String, SecurityError> {
	security.encrypt_json(
		&json!({"value": value, "expiresAt": now_ms() + TTL.as_millis() as i64}),
		format!("db3.notes.merge.v1:{purpose}:{destination}").as_bytes(),
	)
}

/// Refuses malformed, expired or differently bound proof without exposing its contents.
fn open(security: &Security, destination: &str, purpose: &str, sealed: &str) -> Option<String> {
	if sealed.len() > 2000 {
		return None;
	}
	let proof = security
		.decrypt_json(
			sealed,
			format!("db3.notes.merge.v1:{purpose}:{destination}").as_bytes(),
		)
		.ok()?;
	(proof.get("expiresAt")?.as_i64()? > now_ms())
		.then(|| proof.get("value")?.as_str().map(str::to_owned))
		.flatten()
}

/// Provides wall-clock expiry compatible with the persisted session.
fn now_ms() -> i64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default()
		.as_millis() as i64
}

/// Projects only the identity that completed its required sign-in proofs.
fn summary(user: &Identity) -> Value {
	json!({"id":user.id, "name":user.name, "email":user.email})
}

/// Returns the common account input validation error.
fn invalid() -> Response {
	error(400, "Check the supplied fields and their length limits.")
}
