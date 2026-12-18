//! Same-origin account consolidation over the Notes application's owned data.

use std::sync::Arc;
use std::time::Duration;

use db3_app::auth::{Auth, AuthError, Identity, MergeSessions, MergeUsersOptions};
use db3_app::http::{Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::json;
use sqlx::mysql::MySqlConnection;

use super::account_merge_proof::{clear_cookie, prove_source, settings, staged_source};
use super::provider_routes::{error, read_body, response};
use super::{notes_stats, session_token, DemoResult, DemoServices};

const RECENT_AGE: Duration = Duration::from_secs(15 * 60);
pub(super) const MERGE_SIGN_IN: &str = "Sign in to both accounts again before merging.";

/// Explicit confirmation that the account represented by the cookie will survive.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirmation {
	confirm: bool,
	#[serde(default, rename = "sourceId", deserialize_with = "source_id")]
	source_id: Option<String>,
}

/// Validates an explicitly supplied source identifier, including its JSON type.
fn source_id<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
	let id = String::deserialize(input)?;
	if !id
		.parse::<ulid::Ulid>()
		.is_ok_and(|ulid| ulid.to_string() == id)
	{
		return Err(serde::de::Error::custom("invalid source account"));
	}
	Ok(Some(id))
}

/// Registers the account merge under the same private origin policy as the Notes settings routes.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	origin: &str,
	google_enabled: bool,
) -> DemoResult {
	for (method, path) in [
		(Method::Get, "/api/account/merge"),
		(Method::Post, "/api/account/merge"),
		(Method::Delete, "/api/account/merge"),
		(Method::Post, "/api/account/merge/source"),
	] {
		let origin = origin.to_owned();
		let services = Arc::clone(&services);
		let limit = if path.ends_with("/source") { 32 * 1024 } else { crate::NOTES_BODY_LIMIT };
		router.route_with_body_limit(method, path, limit, move |request, host| {
			let services = Arc::clone(&services);
			let same_origin = request.headers.get("origin") == Some(&origin);
			let secure = origin.starts_with("https://");
			async move {
				if request.method != Method::Get && !same_origin {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let auth = &services.auth;
				Ok(auth
					.run(async {
						match (request.method, path) {
							(Method::Get, _) => {
								settings(auth, &host, &request, google_enabled).await
							}
							(Method::Delete, _) => {
								super::account_merge_proof::cancel(auth, &host, &request, secure)
									.await
							}
							(_, "/api/account/merge/source") => {
								prove_source(auth, &host, &request, google_enabled, secure).await
							}
							_ => merge(&services, &host, &request, secure).await,
						}
					})
					.await)
			}
		})?;
	}
	Ok(())
}

/// Rechecks the exact pair of proved sessions in the ownership transfer transaction.
async fn merge(
	services: &DemoServices,
	host: &db3_app::App,
	request: &Request,
	secure: bool,
) -> Response {
	let Some(input) = read_body::<Confirmation>(request).filter(|input| input.confirm) else {
		return error(400, "Confirm which account survives.");
	};
	let auth = &services.auth;
	let (destination, destination_token) = match recent_destination(auth, request).await {
		Ok(actor) => actor,
		Err(reply) => return reply,
	};
	let uses_cookie = !request.headers.contains_key("authorization");
	let staged = uses_cookie.then(|| staged_source(host, request)).flatten();
	let Some(source_token) = staged.as_deref().or_else(|| source_bearer(request)) else {
		return error(401, MERGE_SIGN_IN);
	};
	let source = match auth
		.run(auth.authenticate_recent_token(source_token, RECENT_AGE))
		.await
	{
		Ok(Some(user)) => user,
		Ok(None) => return error(401, MERGE_SIGN_IN),
		Err(failure) => return merge_error(failure),
	};
	if (uses_cookie || input.source_id.is_some())
		&& input.source_id.as_deref() != Some(source.id.as_str())
	{
		return error(409, "Verify and confirm the source account again.");
	}
	if source.id == destination.id {
		return error(400, "Choose two different accounts.");
	}

	let options = MergeUsersOptions {
		move_data: Some(Box::new(|connection, from, into| {
			Box::pin(move_notes_data(connection, from, into))
		})),
		sessions: Some(MergeSessions {
			source_token,
			destination_token: &destination_token,
			max_age: RECENT_AGE,
		}),
	};
	if let Err(failure) = auth.merge_users(&source.id, &destination, options).await {
		return merge_error(failure);
	}
	notes_stats::forget(host, &source.id).await;
	notes_stats::forget(host, &destination.id).await;
	let mut reply = response(200, json!({"ok":true}));
	if uses_cookie {
		clear_cookie(&mut reply, secure);
	}
	reply
}

/// Requires a current and recently issued destination cookie.
pub(super) async fn recent_destination(
	auth: &Auth,
	request: &Request,
) -> Result<(Identity, String), Response> {
	let token = session_token(request).ok_or_else(|| error(401, MERGE_SIGN_IN))?;
	let user = auth
		.authenticate_recent_token(&token, RECENT_AGE)
		.await
		.map_err(merge_error)?
		.ok_or_else(|| error(401, MERGE_SIGN_IN))?;
	Ok((user, token))
}

/// Reads a canonical opaque source token without using it as the request's actor.
fn source_bearer(request: &Request) -> Option<&str> {
	let (scheme, token) = request.headers.get("authorization")?.split_once(' ')?;
	(scheme.eq_ignore_ascii_case("bearer")
		&& token.len() == 43
		&& token
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
	.then_some(token)
}

/// Moves Notes rows on the Auth connection and keeps note, inbox, file and run identifiers stable.
async fn move_notes_data(
	connection: &mut MySqlConnection,
	from: &str,
	into: &str,
) -> Result<(), AuthError> {
	let active: Option<String> = sqlx::query_scalar("SELECT CAST(c.id AS CHAR) FROM db3_ai_conversations c
			WHERE c.user_id=? AND (c.active_request IS NOT NULL OR EXISTS (
				SELECT 1 FROM db3_ai_queued_runs r WHERE r.conversation_id=c.id AND r.status IN ('queued','running','provider_finalized')
			)) LIMIT 1 FOR UPDATE").bind(from).fetch_optional(&mut *connection).await?;
	let standalone: Option<String> = sqlx::query_scalar(
		"SELECT CAST(id AS CHAR) FROM db3_ai_requests
			WHERE user_id=? AND status IN ('pending','running') LIMIT 1 FOR UPDATE",
	)
	.bind(from)
	.fetch_optional(&mut *connection)
	.await?;
	let jobs: Option<String> = sqlx::query_scalar("SELECT CAST(id AS CHAR) FROM db3_queue_jobs
			WHERE owner='demo' AND status IN ('pending','running') AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.user'))=?
			LIMIT 1 FOR UPDATE").bind(from).fetch_optional(&mut *connection).await?;
	if active.is_some() || standalone.is_some() || jobs.is_some() {
		return Err(AuthError::MergeBusy);
	}
	sqlx::query("UPDATE demo_notes SET owner=? WHERE owner=?")
		.bind(into)
		.bind(from)
		.execute(&mut *connection)
		.await?;
	sqlx::query("UPDATE notes_workspaces SET owner=? WHERE owner=?")
		.bind(into)
		.bind(from)
		.execute(&mut *connection)
		.await?;
	for table in [
		"db3_ai_conversations",
		"db3_ai_requests",
		"db3_ai_queued_runs",
		"in_app_messages",
		"db3_notification_deliveries",
	] {
		sqlx::query(&format!("UPDATE {table} SET user_id=? WHERE user_id=?"))
			.bind(into)
			.bind(from)
			.execute(&mut *connection)
			.await?;
	}
	sqlx::query("UPDATE db3_notification_preferences AS moving LEFT JOIN db3_notification_preferences AS kept
			ON kept.user_id=? SET moving.user_id=? WHERE moving.user_id=? AND kept.user_id IS NULL")
			.bind(into).bind(into).bind(from).execute(&mut *connection).await?;
	sqlx::query("DELETE FROM db3_notification_preferences WHERE user_id=?")
		.bind(from)
		.execute(&mut *connection)
		.await?;
	super::rooms::merge_studio_grant(connection, from, into).await?;
	// Both accounts can have a default user library. Rehome the source library under a unique key
	// and keep its file paths, even when both libraries contain an item with the same name.
	sqlx::query("UPDATE db3_media_libraries AS moving LEFT JOIN db3_media_libraries AS kept
			ON kept.scope_type='user' AND kept.scope_id=? AND kept.library_key=moving.library_key
			SET moving.scope_id=?,moving.library_key=IF(kept.id IS NULL,moving.library_key,CONCAT('merged-',moving.id))
			WHERE moving.scope_type='user' AND moving.scope_id=?")
			.bind(into).bind(into).bind(from).execute(&mut *connection).await?;
	Ok(())
}

/// Projects failures safely while telling users when finishing work allows a retry.
fn merge_error(failure: AuthError) -> Response {
	match failure {
		AuthError::SessionStale | AuthError::Unauthenticated => error(401, MERGE_SIGN_IN),
		AuthError::MergeBusy => error(
			409,
			"Finish or stop the source account’s active work before merging.",
		),
		_ => error(500, "The account merge could not complete."),
	}
}
