//! The shared provider account-settings case through the installed Rust Notes routes.

use super::{
	body, request,
	support::{TestDatabase, TestResult},
};
use db3_app::App;
use db3_app::auth::{AuthProvider, ProviderFuture, ProviderProfile, TokenOptions};
use db3_app::http::{Method, Response, Router};
use db3_demo::DemoApplication;
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) const ORIGIN: &str = "http://127.0.0.1:3002";
const PROVIDERS: &str = "/api/auth/providers";

#[derive(Deserialize)]
struct Account {
	name: String,
	email: String,
	password: String,
}

#[derive(Clone, Deserialize)]
pub(super) struct Claims {
	pub subject: String,
	pub email: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scenario {
	provider: String,
	owner: Account,
	peer: Account,
	proofs: BTreeMap<String, Claims>,
	new_password: String,
	foreign_origin: String,
	absent_proof: String,
	stale_minutes: i64,
	responses: BTreeMap<String, Value>,
}

pub(super) struct Fixture {
	pub name: String,
	pub proofs: BTreeMap<String, Claims>,
}

impl AuthProvider for Fixture {
	/// Supplies the fixture namespace to the normal provider registry.
	fn provider(&self) -> &str {
		&self.name
	}

	/// Simulates external verification using opaque credentials registered by the test.
	fn verify(&self, input: Value) -> ProviderFuture<'_> {
		Box::pin(async move {
			Ok(input["credential"]
				.as_str()
				.and_then(|value| self.proofs.get(value))
				.map(|claims| ProviderProfile {
					provider: self.name.clone(),
					provider_user_id: claims.subject.clone(),
					email: Some(claims.email.clone()),
					email_verified_at: None,
					name: None,
					avatar_url: None,
					label: None,
					profile: None,
				}))
		})
	}
}

/// Verifies scoped provider settings, concurrent removal and registration against disposable MariaDB.
#[tokio::test]
async fn shared_notes_auth_providers_preserve_the_account() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let fixture = std::path::PathBuf::from(root).join("fixtures/notes-providers.json");
	let scenario: Scenario = serde_json::from_slice(&std::fs::read(fixture)?)?;
	let database = TestDatabase::new("notes_providers").await?;
	let directory = std::env::temp_dir().join(format!("db3-notes-providers-{}", ulid::Ulid::new()));
	let mut application = None;
	let result = std::panic::AssertUnwindSafe(async {
		application = Some(DemoApplication::create(database.database_url(), &directory).await?);
		let app = application.as_ref().unwrap();
		app.services.auth.register_provider(Arc::new(Fixture {
			name: scenario.provider.clone(),
			proofs: scenario.proofs.clone(),
		}))?;
		let auth = &app.services.auth;
		let owner = auth
			.register_with_password(
				&scenario.owner.name,
				&scenario.owner.email,
				&scenario.owner.password,
				TokenOptions::default(),
			)
			.await?;
		let peer = auth
			.register_with_password(
				&scenario.peer.name,
				&scenario.peer.email,
				&scenario.peer.password,
				TokenOptions::default(),
			)
			.await?;
		sqlx::query(
			"UPDATE auth_tokens SET created_at=TIMESTAMPADD(MINUTE,?,CURRENT_TIMESTAMP(3)) WHERE id=?",
		)
		.bind(-scenario.stale_minutes)
		.bind(&owner.session_id)
		.execute(app.services.database.pool())
		.await?;
		let router = app.router(ORIGIN)?;
		let client = Client {
			router: &router,
			host: &app.host,
		};
		verify(
			&client,
			&scenario,
			&format!("db3_demo_session={}", owner.token),
			&format!("db3_demo_session={}", peer.token),
		)
		.await;
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
	let closed = match application {
		Some(app) => app.close().await,
		None => Ok(()),
	};
	let cleanup = database.cleanup().await;
	let files = tokio::fs::remove_dir_all(directory).await;
	closed?;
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

/// Binds fixture requests to the real installed Notes application.
pub(super) struct Client<'a> {
	pub router: &'a Router,
	pub host: &'a Arc<App>,
}

impl Client<'_> {
	/// Uses the selected origin and bearer cookie without logging credential bodies.
	pub(super) async fn raw(
		&self,
		method: Method,
		path: &str,
		cookie: Option<&str>,
		input: Option<Value>,
		origin: &str,
	) -> Response {
		let mut request = request(method, path, cookie, input);
		request.headers.insert("origin".into(), origin.into());
		request
			.headers
			.insert("host".into(), "127.0.0.1:3002".into());
		self.router.dispatch(request, Arc::clone(self.host)).await
	}

	/// Checks a private HTTP response through the trusted Notes origin.
	pub(super) async fn call(
		&self,
		method: Method,
		path: &str,
		cookie: Option<&str>,
		input: Option<Value>,
		status: u16,
	) -> Response {
		let response = self.raw(method, path, cookie, input, ORIGIN).await;
		assert_eq!(response.status, status, "{method:?} {path}");
		assert!(response.headers["cache-control"].contains("no-store"));
		response
	}

	/// Reads settings via an authenticated cookie.
	async fn list(&self, cookie: &str) -> Vec<Value> {
		body(
			&self
				.call(Method::Get, PROVIDERS, Some(cookie), None, 200)
				.await,
		)["providers"]
			.as_array()
			.unwrap()
			.clone()
	}
}

/// Checks behavior with the same actors, opaque credentials and failure envelopes as the other editions.
async fn verify(client: &Client<'_>, scenario: &Scenario, stale: &str, peer: &str) {
	let external = format!("{PROVIDERS}/{}", scenario.provider);
	let sign_in = format!("/api/auth/sign-in/{}", scenario.provider);
	let owner_proof = proof("owner-proof");
	client.call(Method::Get, PROVIDERS, None, None, 401).await;
	let conflict = client
		.call(Method::Post, &sign_in, None, owner_proof.clone(), 409)
		.await;
	assert_eq!(body(&conflict), scenario.responses["conflict"]);
	assert!(!conflict.headers.contains_key("set-cookie"));
	assert_eq!(client.list(stale).await.len(), 1);
	let expired = client
		.call(
			Method::Post,
			&external,
			Some(stale),
			owner_proof.clone(),
			401,
		)
		.await;
	assert_eq!(body(&expired), scenario.responses["stale"]);
	let owner = session(
		client
			.call(
				Method::Post,
				"/demo/session/create",
				None,
				Some(json!({"email":scenario.owner.email,"password":scenario.owner.password})),
				200,
			)
			.await,
	);
	let foreign = client
		.raw(
			Method::Post,
			&external,
			Some(&owner),
			owner_proof.clone(),
			&scenario.foreign_origin,
		)
		.await;
	assert_eq!(foreign.status, 403);
	client
		.call(
			Method::Post,
			&external,
			Some(&owner),
			proof(&scenario.absent_proof),
			401,
		)
		.await;
	let first = body(
		&client
			.call(
				Method::Post,
				&external,
				Some(&owner),
				owner_proof.clone(),
				200,
			)
			.await,
	)["provider"]
		.clone();
	assert!(first["id"].is_string());
	assert_eq!(
		first,
		json!({"id":first["id"],"provider":scenario.provider,"email":scenario.owner.email,"label":format!("{}: {}", scenario.provider, scenario.owner.email),"avatarUrl":null})
	);
	let repeat = client
		.call(
			Method::Post,
			&external,
			Some(&owner),
			owner_proof.clone(),
			200,
		)
		.await;
	assert_eq!(body(&repeat)["provider"], first);
	let cross = client
		.call(
			Method::Post,
			&external,
			Some(peer),
			owner_proof.clone(),
			409,
		)
		.await;
	assert_eq!(body(&cross), scenario.responses["conflict"]);
	let changed = client
		.call(
			Method::Post,
			&external,
			Some(&owner),
			proof("second-subject-proof"),
			409,
		)
		.await;
	assert_eq!(body(&changed), scenario.responses["conflict"]);
	let link_path = format!("{PROVIDERS}/{}", first["id"].as_str().unwrap());
	let missing = client
		.call(Method::Delete, &link_path, Some(peer), None, 404)
		.await;
	assert_eq!(body(&missing), scenario.responses["missing"]);
	client
		.call(
			Method::Post,
			&sign_in,
			None,
			proof("colliding-email-proof"),
			409,
		)
		.await;
	let updated = session(
		client
			.call(Method::Post, &sign_in, None, proof("updated-proof"), 200)
			.await,
	);
	let settings = client.list(&updated).await;
	assert_eq!(settings.len(), 2);
	assert_eq!(settings[0]["id"], first["id"]);
	assert_eq!(settings[0]["email"], scenario.peer.email);
	assert_eq!(settings[1]["provider"], "password");
	assert_eq!(settings[1]["email"], scenario.owner.email);
	client
		.call(Method::Delete, &link_path, Some(&owner), None, 200)
		.await;
	client
		.call(Method::Post, &sign_in, None, owner_proof.clone(), 409)
		.await;
	let restored = body(
		&client
			.call(Method::Post, &external, Some(&owner), owner_proof, 200)
			.await,
	);
	let restored_path = format!(
		"{PROVIDERS}/{}",
		restored["provider"]["id"].as_str().unwrap()
	);
	let password_path = format!("{PROVIDERS}/password");
	let (one, two) = tokio::join!(
		client.raw(Method::Delete, &restored_path, Some(&owner), None, ORIGIN),
		client.raw(Method::Delete, &password_path, Some(&owner), None, ORIGIN)
	);
	let mut codes = [one.status, two.status];
	codes.sort_unstable();
	assert_eq!(codes, [200, 409]);
	assert_eq!(
		body(if one.status == 409 { &one } else { &two }),
		scenario.responses["last"]
	);
	assert_eq!(client.list(&owner).await.len(), 1);
	let (one, two) = tokio::join!(
		client.call(
			Method::Post,
			&sign_in,
			None,
			proof("new-subject-proof"),
			200
		),
		client.call(
			Method::Post,
			&sign_in,
			None,
			proof("new-subject-proof"),
			200
		)
	);
	let incoming = session(one);
	let settings = client.list(&incoming).await;
	assert_eq!(settings.len(), 1);
	assert_eq!(settings, client.list(&session(two)).await);
	let last_path = format!("{PROVIDERS}/{}", settings[0]["id"].as_str().unwrap());
	let last = client
		.call(Method::Delete, &last_path, Some(&incoming), None, 409)
		.await;
	assert_eq!(body(&last), scenario.responses["last"]);
	client
		.call(
			Method::Post,
			&password_path,
			Some(&incoming),
			Some(json!({"password":scenario.new_password})),
			200,
		)
		.await;
	client
		.call(
			Method::Post,
			&password_path,
			Some(&incoming),
			Some(json!({"password":scenario.owner.password})),
			409,
		)
		.await;
	client
		.call(
			Method::Post,
			"/demo/session/create",
			None,
			Some(
				json!({"email":scenario.proofs["new-subject-proof"].email,"password":scenario.new_password}),
			),
			200,
		)
		.await;
}

/// Wraps the opaque provider credential in the Notes request envelope.
fn proof(credential: &str) -> Option<Value> {
	Some(json!({"credential":credential}))
}

/// Extracts the cookie only after a successful provider or password sign-in.
fn session(response: Response) -> String {
	assert_eq!(response.status, 200);
	response.headers["set-cookie"]
		.split(';')
		.next()
		.unwrap()
		.to_owned()
}
