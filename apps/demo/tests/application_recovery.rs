//! Auth recovery through the installed Notes application's ordinary HTTP routes.

use db3_app::auth::TokenOptions;
use db3_app::http::{Method, Request, Response, Router};
use db3_app::queue::{ProcessStatus, Worker, WorkerOptions};
use db3_demo::{DemoApplication, DemoResult};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use super::{
	body, request,
	support::{TestDatabase, TestResult},
};

const ORIGIN: &str = "http://127.0.0.1:3002";
const RESET: &str = "/api/password/reset";
const FORGOT: &str = "/api/password/forgot";

#[derive(Deserialize)]
struct Account {
	name: String,
	email: String,
	password: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scenario {
	owner: Account,
	peer: Account,
	replacement_password: String,
	invalid_password: String,
	unknown_email: String,
	invalid_email: String,
	accepted_request: Value,
	untrusted_origin: String,
	invalid_proof: Value,
}

/// Requests and delivers a proof, then verifies one winning reset and old-session revocation.
#[tokio::test]
async fn shared_password_recovery_revokes_existing_notes_sessions() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let fixture = std::path::PathBuf::from(root).join("fixtures/password-recovery.json");
	let scenario: Scenario = serde_json::from_slice(&std::fs::read(fixture)?)?;
	let database = TestDatabase::new("notes_recovery").await?;
	let directory = std::env::temp_dir().join(format!("db3-demo-recovery-{}", ulid::Ulid::new()));
	let outbox = directory.join("outbox");
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		application = Some(DemoApplication::create_configured(database.database_url(), &directory, None, None, Some(&outbox)).await?);
		let app = application.as_ref().unwrap();
		let router = app.router(ORIGIN)?;
		verify_recovery(app, &router, &outbox, scenario).await
	}).catch_unwind().await;
	let close = match application {
		Some(app) => app.close().await,
		None => Ok(()),
	};
	let cleanup = database.cleanup().await;
	let files = tokio::fs::remove_dir_all(directory).await;
	close?;
	cleanup?;
	if let Err(error) = files {
		if error.kind() != std::io::ErrorKind::NotFound {
			return Err(error.into());
		}
	}
	match result {
		Ok(outcome) => outcome,
		Err(payload) => std::panic::resume_unwind(payload),
	}
}

/// Delivers a private recovery proof through the framework and redeems it through Notes.
async fn verify_recovery(app: &DemoApplication, router: &Router, outbox: &Path, scenario: Scenario) -> TestResult {
	let auth = &app.services.auth;
	let owner = auth.register_with_password(
		&scenario.owner.name, &scenario.owner.email, &scenario.owner.password, TokenOptions::default(),
	).await?;
	auth.register_with_password(
		&scenario.peer.name, &scenario.peer.email, &scenario.peer.password, TokenOptions::default(),
	).await?;
	let first_session = session_cookie(login(app, router, &scenario.owner, &scenario.owner.password).await);
	let second_session = session_cookie(login(app, router, &scenario.owner, &scenario.owner.password).await);
	let peer_session = session_cookie(login(app, router, &scenario.peer, &scenario.peer.password).await);
	let expired = auth.create_password_reset_token(&owner.user).await?;
	sqlx::query("UPDATE password_reset_tokens SET expires_at=CURRENT_TIMESTAMP(3) WHERE user_id=?")
		.bind(&owner.user.id)
		.execute(app.services.database.pool())
		.await?;
	let left = deliver_requested_proof(app, router, outbox, &scenario).await?;
	let right = auth.create_password_reset_token(&owner.user).await?;
	let before = &scenario.replacement_password;
	for payload in [
		json!({"token":expired.token,"password":before}),
		json!({"token":left,"password":before,"email":scenario.peer.email}),
	] {
		let failure = router.dispatch(post(RESET, payload, ORIGIN), Arc::clone(&app.host)).await;
		assert_eq!(failure.status, 400);
		assert_eq!(body(&failure), scenario.invalid_proof);
	}
	let invalid = router.dispatch(post(RESET, json!({"token":left,"password":scenario.invalid_password}), ORIGIN), Arc::clone(&app.host)).await;
	assert_eq!(invalid.status, 400);
	let first = json!({"token":left,"password":before,"email":scenario.owner.email.to_uppercase()});
	let second = json!({"token":right.token,"password":before});
	let foreign = router.dispatch(post(RESET, first.clone(), &scenario.untrusted_origin), Arc::clone(&app.host)).await;
	assert_eq!(foreign.status, 403);
	for cookie in [&first_session, &second_session, &peer_session] {
		assert_eq!(notes_access(app, router, cookie).await, 200);
	}

	let (a, b) = tokio::join!(
		router.dispatch(post(RESET, first.clone(), ORIGIN), Arc::clone(&app.host)),
		router.dispatch(post(RESET, second.clone(), ORIGIN), Arc::clone(&app.host)),
	);
	let mut codes = [a.status, b.status];
	codes.sort_unstable();
	assert_eq!(codes, [200, 400]);
	for response in [a, b] {
		assert!(!response.headers.contains_key("set-cookie"));
		assert_eq!(response.headers["cache-control"], "no-store");
		assert_eq!(body(&response), if response.status == 200 { json!({"ok":true}) } else { scenario.invalid_proof.clone() });
	}
	for payload in [first, second] {
		let failure = router.dispatch(post(RESET, payload, ORIGIN), Arc::clone(&app.host)).await;
		assert_eq!(failure.status, 400);
		assert_eq!(body(&failure), scenario.invalid_proof);
	}
	assert_eq!(notes_access(app, router, &first_session).await, 401);
	assert_eq!(notes_access(app, router, &second_session).await, 401);
	assert_eq!(notes_access(app, router, &peer_session).await, 200);
	assert_eq!(login(app, router, &scenario.owner, &scenario.owner.password).await.status, 401);
	let recovered = session_cookie(login(app, router, &scenario.owner, before).await);
	assert_eq!(notes_access(app, router, &recovered).await, 200);
	Ok(())
}

/// Verifies account-neutral acceptance and the normal named worker's private file delivery.
async fn deliver_requested_proof(app: &DemoApplication, router: &Router, outbox: &Path, scenario: &Scenario) -> DemoResult<String> {
	/// Posts an address without attaching an authenticated session.
	fn submission(email: &str, origin: &str) -> Request {
		post(FORGOT, json!({"email":email}), origin)
	}
	let unknown = &scenario.unknown_email;
	let known = &scenario.owner.email;
	let equivalent = format!("  {}  ", known.to_uppercase());
	let forbidden = router.dispatch(submission(known, &scenario.untrusted_origin), Arc::clone(&app.host)).await;
	assert_eq!(forbidden.status, 403);
	let invalid = router.dispatch(submission(&scenario.invalid_email, ORIGIN), Arc::clone(&app.host)).await;
	assert_eq!(invalid.status, 400);
	let (first, duplicate, missing) = tokio::join!(
		router.dispatch(submission(known, ORIGIN), Arc::clone(&app.host)),
		router.dispatch(submission(&equivalent, ORIGIN), Arc::clone(&app.host)),
		router.dispatch(submission(unknown, ORIGIN), Arc::clone(&app.host)),
	);
	for response in [first, duplicate, missing] {
		assert_eq!(response.status, 202);
		assert_eq!(body(&response), scenario.accepted_request);
		assert!(!response.headers.contains_key("set-cookie"));
		assert_eq!(response.headers["cache-control"], "no-store");
	}
	assert_eq!(std::fs::read_dir(outbox)?.count(), 0);
	let worker = Worker::new(app.services.queue()?, Arc::clone(&app.host), app.runtime.active_apps().job_handlers()?, WorkerOptions {
		queues: vec!["notes-recovery".into()], ..Default::default()
	})?;
	let first = worker.run_once().await?.ok_or("initial recovery delivery missing")?;
	let second = worker.run_once().await?.ok_or("second recovery delivery missing")?;
	assert_eq!(first.status, ProcessStatus::Succeeded);
	assert_eq!(second.status, ProcessStatus::Succeeded);
	assert!(worker.run_once().await?.is_none());
	let queue = app.services.queue()?;
	let mut payloads = Vec::new();
	for id in [&first.job_id, &second.job_id] {
		payloads.push(queue.inspect(id).await?.ok_or("recovery job missing")?.data);
	}
	assert!(payloads.contains(&json!({"email": known})) && payloads.contains(&json!({"email": unknown})));
	let mut files = std::fs::read_dir(outbox)?;
	let message = files.next().ok_or("private recovery file missing")??;
	assert!(files.next().is_none());
	assert_eq!(message.metadata()?.permissions().mode() & 0o777, 0o600);
	let proof: Value = serde_json::from_slice(&std::fs::read(message.path())?)?;
	assert_eq!(proof["to"], *known);
	let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis();
	assert!(proof["expiresAt"].as_u64().is_some_and(|expiry| u128::from(expiry) > now));
	Ok(proof["token"].as_str().ok_or("private recovery token missing")?.to_owned())
}

/// Builds a JSON mutation request with the explicitly selected browser origin.
fn post(path: &str, payload: Value, origin: &str) -> Request {
	let mut request = request(Method::Post, path, None, Some(payload));
	request.headers.insert("origin".into(), origin.into());
	request.headers.insert("host".into(), "127.0.0.1:3002".into());
	request.headers.insert("content-type".into(), "application/json".into());
	request
}

/// Signs in through the installed Notes account action.
async fn login(app: &DemoApplication, router: &Router, account: &Account, password: &str) -> Response {
	router.dispatch(
		post("/demo/session/create", json!({"email":account.email,"password":password}), ORIGIN),
		Arc::clone(&app.host),
	).await
}

/// Extracts the cookie after checking the ordinary sign-in response.
fn session_cookie(response: Response) -> String {
	assert_eq!(response.status, 200, "{}", body(&response));
	response.headers["set-cookie"].split(';').next().unwrap().to_owned()
}

/// Exercises an owner-only app route through the cookie authentication boundary.
async fn notes_access(app: &DemoApplication, router: &Router, cookie: &str) -> u16 {
	router.dispatch(
		request(Method::Get, "/api/notes/stats", Some(cookie), None),
		Arc::clone(&app.host),
	).await.status
}
