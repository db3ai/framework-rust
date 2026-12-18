//! Shared authenticator and one-time sign-in behavior through the real Rust Notes routes.

use super::{
	application_providers::{Claims, Client, Fixture, ORIGIN},
	body,
	support::{TestDatabase, TestResult},
};
use db3_app::auth::{Auth, Identity, TokenOptions, totp_code};
use db3_app::http::{Method, Response};
use db3_app::security::Security;
use db3_demo::DemoApplication;
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const SETTINGS: &str = "/api/account/two-factor";
const COMPLETE: &str = "/api/login/two-factor";
const PASSWORD: &str = "/api/login";

#[derive(Deserialize)]
struct Account {
	name: String,
	email: String,
	password: String,
}

#[derive(Deserialize)]
struct Provider {
	name: String,
	credential: String,
	subject: String,
}

#[derive(Deserialize)]
struct Messages {
	expired: String,
	limited: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
	account: Account,
	provider: Provider,
	replacement_password: String,
	foreign_origin: String,
	wrong_code: String,
	recovery_codes: usize,
	max_failed_attempts: usize,
	messages: Messages,
}

/// Runs the shared sign-in scenario with a private test key and real service stores.
#[tokio::test]
async fn shared_notes_two_factor_requires_one_time_proof() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let path = std::path::PathBuf::from(root).join("fixtures/two-factor-v1.json");
	let fixture: Case = serde_json::from_slice(&std::fs::read(path)?)?;
	let database = TestDatabase::new("notes_two_factor").await?;
	let directory = std::env::temp_dir().join(format!("db3-notes-factor-{}", ulid::Ulid::new()));
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		application = Some(DemoApplication::create(database.database_url(), &directory).await?);
		let app = application.as_ref().unwrap();
		let auth = &app.services.auth;
		auth.set_two_factor_security(Arc::new(Security::from_key(&Security::generate_key()?)?))?;
		auth.register_provider(Arc::new(Fixture {
			name: fixture.provider.name.clone(),
			proofs: BTreeMap::from([(
				fixture.provider.credential.clone(),
				Claims {
					email: fixture.account.email.clone(),
					subject: fixture.provider.subject.clone(),
				},
			)]),
		}))?;
		let issued = auth
			.register_with_password(
				&fixture.account.name,
				&fixture.account.email,
				&fixture.account.password,
				TokenOptions::default(),
			)
			.await?;
		sqlx::query(
			"UPDATE auth_tokens SET created_at=TIMESTAMPADD(MINUTE,-16,CURRENT_TIMESTAMP(3)) WHERE id=?",
		)
		.bind(&issued.session_id)
		.execute(app.services.database.pool())
		.await?;
		let router = app.router(ORIGIN)?;
		let client = Client {
			router: &router,
			host: &app.host,
		};
		verify(
			&client,
			&fixture,
			&format!("db3_demo_session={}", issued.token),
			auth,
			&issued.user,
		)
		.await?;
		let (secret, hashes): (String, String) = sqlx::query_as(
			"SELECT secret, CAST(recovery_codes AS CHAR) FROM auth_two_factor WHERE user_id=?",
		)
		.bind(&issued.user.id)
		.fetch_one(app.services.database.pool())
		.await?;
		let hashes: Vec<String> = serde_json::from_str(&hashes)?;
		assert!(secret.starts_with("security:1:aes-256-gcm:"));
		assert_eq!(hashes.len(), fixture.recovery_codes);
		assert!(hashes.iter().all(|hash| hash.len() == 64));
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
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
		Err(panic) => std::panic::resume_unwind(panic),
	}
}

/// Verifies setup, both first factors, concurrent claims, password recovery and the attempt limit.
async fn verify(
	client: &Client<'_>,
	fixture: &Case,
	stale: &str,
	auth: &Auth,
	account: &Identity,
) -> TestResult {
	let password = json!({"email":fixture.account.email,"password":fixture.account.password});
	let replacement =
		json!({"email":fixture.account.email,"password":fixture.replacement_password});
	let provider = format!("/api/auth/sign-in/{}", fixture.provider.name);
	let external = json!({"credential":fixture.provider.credential});
	let start = format!("{SETTINGS}/start");
	let confirm = format!("{SETTINGS}/confirm");
	let regenerate = format!("{SETTINGS}/recovery-codes");
	let disable = format!("{SETTINGS}/disable");
	client.call(Method::Get, SETTINGS, None, None, 401).await;
	client
		.call(Method::Post, &start, Some(stale), None, 401)
		.await;
	let owner = cookie(
		client
			.call(Method::Post, PASSWORD, None, Some(password.clone()), 200)
			.await,
	);
	assert_eq!(
		client
			.raw(
				Method::Post,
				&start,
				Some(&owner),
				None,
				&fixture.foreign_origin
			)
			.await
			.status,
		403
	);
	client
		.call(
			Method::Post,
			&format!("/api/auth/providers/{}", fixture.provider.name),
			Some(&owner),
			Some(external.clone()),
			200,
		)
		.await;
	let seed = enroll(client, &start, &owner).await;
	assert_eq!(
		body(
			&client
				.call(Method::Get, SETTINGS, Some(&owner), None, 200)
				.await
		),
		json!({"enabled":false,"recoveryCodesLeft":0})
	);
	cookie(
		client
			.call(Method::Post, PASSWORD, None, Some(password.clone()), 200)
			.await,
	);
	client
		.call(
			Method::Post,
			&confirm,
			Some(&owner),
			Some(json!({"code":fixture.wrong_code})),
			400,
		)
		.await;
	let setup = json!({"code":code_at(&seed, 0)});
	let (one, two) = tokio::join!(
		client.raw(
			Method::Post,
			&confirm,
			Some(&owner),
			Some(setup.clone()),
			ORIGIN
		),
		client.raw(Method::Post, &confirm, Some(&owner), Some(setup), ORIGIN)
	);
	let (accepted, _) = race(one, two, 400);
	let initial = recovery_codes(&accepted, fixture.recovery_codes);
	client
		.call(Method::Post, &start, Some(&owner), None, 409)
		.await;
	let first = pending(client, PASSWORD, &password).await;
	let second = pending(client, &provider, &external).await;
	let authenticator = code_at(&seed, 1);
	let (one, two) = tokio::join!(
		client.raw(
			Method::Post,
			COMPLETE,
			None,
			complete(&first, &authenticator),
			ORIGIN
		),
		client.raw(
			Method::Post,
			COMPLETE,
			None,
			complete(&first, &authenticator),
			ORIGIN
		)
	);
	let (accepted, rejected) = race(one, two, 401);
	assert_eq!(body(&rejected)["message"], fixture.messages.expired);
	let current = cookie(accepted);
	client
		.call(Method::Get, "/api/notes/stats", Some(&current), None, 200)
		.await;
	client
		.call(
			Method::Post,
			COMPLETE,
			None,
			complete(&second, &authenticator),
			401,
		)
		.await;
	let third = pending(client, PASSWORD, &password).await;
	let recovery = initial[0].to_uppercase().replace('-', " ");
	let (one, two) = tokio::join!(
		client.raw(
			Method::Post,
			COMPLETE,
			None,
			complete(&second, &recovery),
			ORIGIN
		),
		client.raw(
			Method::Post,
			COMPLETE,
			None,
			complete(&third, &recovery),
			ORIGIN
		)
	);
	race(one, two, 401);
	assert_eq!(
		body(
			&client
				.call(Method::Get, SETTINGS, Some(&current), None, 200)
				.await
		),
		json!({"enabled":true,"recoveryCodesLeft":fixture.recovery_codes-1})
	);
	let rotated = recovery_codes(
		&client
			.call(
				Method::Post,
				&regenerate,
				Some(&current),
				Some(json!({"code":initial[1]})),
				200,
			)
			.await,
		fixture.recovery_codes,
	);
	client
		.call(
			Method::Post,
			&disable,
			Some(&owner),
			Some(json!({"code":initial[2]})),
			400,
		)
		.await;
	let before_unlink = pending(client, &provider, &external).await;
	let provider_path = format!("/api/auth/providers/{}", fixture.provider.name);
	client.call(Method::Delete, &provider_path, Some(&current), None, 200).await;
	let unlinked = client.call(Method::Post, COMPLETE, None, complete(&before_unlink, &rotated[0]), 401).await;
	assert_eq!(body(&unlinked)["message"], fixture.messages.expired);
	client.call(Method::Post, &provider_path, Some(&current), Some(external.clone()), 200).await;
	let before_reset = pending(client, PASSWORD, &password).await;
	let token = auth.create_password_reset_token(account).await?.token;
	client
		.call(
			Method::Post,
			"/api/password/reset",
			None,
			Some(json!({"token":token,"password":fixture.replacement_password})),
			200,
		)
		.await;
	let expired = client
		.call(
			Method::Post,
			COMPLETE,
			None,
			complete(&before_reset, &rotated[0]),
			401,
		)
		.await;
	assert_eq!(body(&expired)["message"], fixture.messages.expired);
	client
		.call(Method::Get, SETTINGS, Some(&current), None, 401)
		.await;
	let after_reset = pending(client, PASSWORD, &replacement).await;
	let authenticated = cookie(
		client
			.call(
				Method::Post,
				COMPLETE,
				None,
				complete(&after_reset, &rotated[0]),
				200,
			)
			.await,
	);
	let before_disable = pending(client, &provider, &external).await;
	client
		.call(
			Method::Post,
			&disable,
			Some(&authenticated),
			Some(json!({"code":rotated[1]})),
			200,
		)
		.await;
	let expired = client
		.call(
			Method::Post,
			COMPLETE,
			None,
			complete(&before_disable, &rotated[2]),
			401,
		)
		.await;
	assert_eq!(body(&expired)["message"], fixture.messages.expired);
	let fresh = cookie(
		client
			.call(Method::Post, PASSWORD, None, Some(replacement.clone()), 200)
			.await,
	);
	let seed = enroll(client, &start, &fresh).await;
	let active = recovery_codes(
		&client
			.call(
				Method::Post,
				&confirm,
				Some(&fresh),
				Some(json!({"code":code_at(&seed, 0)})),
				200,
			)
			.await,
		fixture.recovery_codes,
	);
	let attempt = pending(client, PASSWORD, &replacement).await;
	for _ in 0..fixture.max_failed_attempts {
		client
			.call(
				Method::Post,
				COMPLETE,
				None,
				complete(&attempt, &fixture.wrong_code),
				401,
			)
			.await;
	}
	let retried = pending(client, &provider, &external).await;
	let refused = client
		.call(
			Method::Post,
			COMPLETE,
			None,
			complete(&retried, &active[0]),
			429,
		)
		.await;
	assert_eq!(body(&refused)["message"], fixture.messages.limited);
	Ok(())
}

/// Starts setup and verifies the standard authenticator URI parameters.
async fn enroll(client: &Client<'_>, path: &str, cookie: &str) -> String {
	let result = body(
		&client
			.call(Method::Post, path, Some(cookie), None, 200)
			.await,
	);
	let seed = result["secret"].as_str().unwrap().to_owned();
	let uri = result["uri"].as_str().unwrap();
	assert_eq!(seed.len(), 32);
	assert!(uri.starts_with("otpauth://totp/db3%20Notes%3A"));
	assert!(uri.contains(&format!(
		"?secret={seed}&issuer=db3%20Notes&algorithm=SHA1&digits=6&period=30"
	)));
	seed
}

/// Confirms the first factor yielded only an encrypted continuation.
async fn pending(client: &Client<'_>, path: &str, primary: &Value) -> String {
	let reply = client
		.call(Method::Post, path, None, Some(primary.clone()), 200)
		.await;
	assert!(!reply.headers.contains_key("set-cookie"));
	let challenge = body(&reply)["twoFactor"].as_str().unwrap().to_owned();
	assert!(challenge.starts_with("security:1:aes-256-gcm:"));
	challenge
}

/// Extracts the cookie only after sign-in succeeds.
fn cookie(reply: Response) -> String {
	let header = &reply.headers["set-cookie"];
	assert!(header.contains("HttpOnly"));
	header.split(';').next().unwrap().to_owned()
}

/// Uses the shared RFC-tested code generator against the current or adjacent step.
fn code_at(secret: &str, offset: i64) -> String {
	totp_code(secret, chrono_timestamp() / 30 + offset).unwrap()
}

/// Reads the local Unix clock without adding a demo dependency.
fn chrono_timestamp() -> i64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_secs() as i64
}

/// Conceals credentials from the assertion path and checks only the two wire outcomes.
fn race(one: Response, two: Response, refused: u16) -> (Response, Response) {
	let (success, failure) = if one.status == 200 {
		(one, two)
	} else {
		(two, one)
	};
	assert_eq!((success.status, failure.status), (200, refused));
	assert!(!failure.headers.contains_key("set-cookie"));
	(success, failure)
}

/// Wraps a one-time challenge and the associated authenticator or recovery proof.
fn complete(challenge: &str, code: &str) -> Option<Value> {
	Some(json!({"challenge":challenge,"code":code}))
}

/// Checks the distinct 80-bit recovery code encodings before use.
fn recovery_codes(reply: &Response, expected: usize) -> Vec<String> {
	let codes: Vec<String> = serde_json::from_value(body(reply)["recoveryCodes"].clone()).unwrap();
	assert_eq!(codes.len(), expected);
	assert_eq!(codes.iter().collect::<BTreeSet<_>>().len(), expected);
	assert!(
		codes
			.iter()
			.all(|code| code.len() == 19 && code.matches('-').count() == 3)
	);
	codes
}
