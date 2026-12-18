//! Proof verification and authentication-scope contracts without external provider calls.

use std::sync::{Arc, OnceLock};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rsa::pkcs1v15::SigningKey;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::traits::PublicKeyParts;
use rsa::RsaPrivateKey;
use serde_json::{json, Value};
use sha2::Sha256;

use super::*;

/// Supplies one independently generated RSA signing fixture without external credentials.
fn key() -> &'static RsaPrivateKey {
	static KEY: OnceLock<RsaPrivateKey> = OnceLock::new();
	KEY.get_or_init(|| RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).expect("test RSA key"))
}

/// Exposes only the public JWK needed by the real Google signature verifier.
fn jwks() -> Value {
	let public = key().to_public_key();
	json!({ "keys": [{ "kty":"RSA", "kid":"fixture", "use":"sig", "n":URL_SAFE_NO_PAD.encode(public.n().to_bytes_be()), "e":URL_SAFE_NO_PAD.encode(public.e().to_bytes_be()) }] })
}

/// Signs a compact RS256 fixture using the real RSA algorithm, avoiding fake verification paths.
fn token(payload: &Value) -> String {
	let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"fixture"}"#);
	let payload = URL_SAFE_NO_PAD.encode(payload.to_string());
	let input = format!("{header}.{payload}");
	let signature = SigningKey::<Sha256>::new(key().clone()).sign(input.as_bytes());
	format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

/// Returns claims valid at the current local test clock.
fn claims() -> Value {
	json!({ "iss":"https://accounts.google.com", "aud":"fixture-client", "sub":"provider-subject", "exp":chrono::Utc::now().timestamp()+300, "iat":chrono::Utc::now().timestamp(), "email":"Ada@gmail.com", "email_verified":true, "name":"Ada" })
}

/// Builds a proof-only provider with fixture signing keys and no network access.
fn provider() -> GoogleAuthProvider {
	GoogleAuthProvider::new(GoogleOptions {
		client_ids: vec!["fixture-client".into()],
		static_jwks: Some(jwks()),
		..GoogleOptions::default()
	})
	.unwrap()
}

/// Verifies actual signatures and rejects altered signature, audience, issuer, expiry and CSRF.
#[tokio::test]
async fn verifies_google_proof_before_returning_identity_claims() {
	let provider = provider();
	let signed = token(&claims());
	let profile = provider
		.verify(json!({"credential":signed}))
		.await
		.unwrap()
		.unwrap();
	assert_eq!(profile.provider_user_id, "provider-subject");
	assert_eq!(profile.email.as_deref(), Some("ada@gmail.com"));
	assert!(profile.email_verified_at.is_some());
	assert!(provider
		.verify(json!({"credential":format!("{signed}x")}))
		.await
		.unwrap()
		.is_none());
	assert!(provider
		.verify(json!({"credential":signed,"csrfToken":"a","csrfCookie":"b"}))
		.await
		.unwrap()
		.is_none());
	for (name, value) in [
		("aud", json!("other")),
		("aud", json!(["fixture-client", "other"])),
		("azp", json!("other")),
		("iss", json!("https://attacker.invalid")),
		("exp", json!(chrono::Utc::now().timestamp() - 120)),
	] {
		let mut payload = claims();
		payload[name] = value;
		assert!(provider
			.verify(json!({"credential":token(&payload)}))
			.await
			.unwrap()
			.is_none());
	}
	let mut third_party = claims();
	third_party["email"] = json!("ada@example.com");
	assert!(provider
		.verify(json!({"credential":token(&third_party)}))
		.await
		.unwrap()
		.unwrap()
		.email_verified_at
		.is_none());
}

/// Fetches real HTTP JWKs once and reuses the cached signing set for concurrent proofs.
#[tokio::test]
async fn google_jwks_transport_is_bounded_and_cached() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let body = jwks().to_string();
	let server = tokio::spawn(async move {
		let (mut stream, _) = listener.accept().await.unwrap();
		let mut request = [0_u8; 2048];
		let count = stream.read(&mut request).await.unwrap();
		assert!(count > 0);
		let response=format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nCache-Control: max-age=3600\r\nConnection: close\r\n\r\n{body}",body.len());
		stream.write_all(response.as_bytes()).await.unwrap();
	});
	let provider = GoogleAuthProvider::new(GoogleOptions {
		client_ids: vec!["fixture-client".into()],
		jwks_url: format!("http://{address}/keys"),
		..GoogleOptions::default()
	})
	.unwrap();
	let signed = token(&claims());
	assert!(provider
		.verify(json!({"credential":signed}))
		.await
		.unwrap()
		.is_some());
	server.await.unwrap();
	assert!(provider
		.verify(json!({"credential":signed}))
		.await
		.unwrap()
		.is_some());
}

/// Ensures concurrent async callers and distinct application services cannot share identity state.
#[tokio::test]
async fn user_context_is_isolated_and_never_falls_back_to_global_state() {
	let pool = sqlx::mysql::MySqlPoolOptions::new()
		.connect_lazy("mysql://localhost/unused")
		.unwrap();
	let auth = Auth::new(
		crate::db::Database::from_pool(pool),
		AuthOptions::default(),
		Arc::new(crate::security::ScryptPasswordHash::default()),
	)
	.unwrap();
	let ada = Identity {
		id: "ada".into(),
		name: "Ada".into(),
		email: "ada@example.com".into(),
		email_verified_at: None,
		avatar_url: None,
	};
	let grace = Identity {
		id: "grace".into(),
		name: "Grace".into(),
		email: "grace@example.com".into(),
		email_verified_at: None,
		avatar_url: None,
	};
	let (left, right) = tokio::join!(
		auth.run_with_user(ada, async {
			tokio::task::yield_now().await;
			auth.require_user().unwrap().id
		}),
		auth.run_with_user(grace, async {
			tokio::task::yield_now().await;
			auth.require_user().unwrap().id
		})
	);
	assert_eq!(left, "ada");
	assert_eq!(right, "grace");
	assert!(auth.user().is_none());
}

/// Builds a host-local auth service without connecting to SQL for context-only stream tests.
fn scoped_auth() -> Arc<Auth> {
	let pool = sqlx::mysql::MySqlPoolOptions::new()
		.connect_lazy("mysql://localhost/unused")
		.unwrap();
	Arc::new(
		Auth::new(
			crate::db::Database::from_pool(pool),
			AuthOptions::default(),
			Arc::new(crate::security::ScryptPasswordHash::default()),
		)
		.unwrap(),
	)
}
/// Creates a public identity fixture without any provider/session secret.
fn actor(id: &str) -> Identity {
	Identity {
		id: id.into(),
		name: id.into(),
		email: format!("{id}@example.invalid"),
		email_verified_at: None,
		avatar_url: None,
	}
}

/// Deferred bodies retain Alice even when another polling task currently authenticates Bob.
#[tokio::test]
async fn bound_auth_streams_restore_actor_and_preserve_outer_scope() {
	use futures_util::StreamExt;
	let auth = scoped_auth();
	let owner = auth.clone();
	let mut stream = auth
		.run_with_user(actor("alice"), async move {
			let active = owner.clone();
			owner.bind_stream(futures_util::stream::once(async move {
				tokio::task::yield_now().await;
				active.require_user().unwrap().id
			}))
		})
		.await;
	auth.run_with_user(actor("bob"), async {
		assert_eq!(stream.next().await.unwrap(), "alice");
		assert_eq!(auth.require_user().unwrap().id, "bob");
	})
	.await;
	assert!(auth.user().is_none());
	let first = scoped_auth();
	let second = scoped_auth();
	let active = first.clone();
	let other = second.clone();
	let mut stream = second
		.run_with_user(actor("other-host"), async {
			first.bind_stream(futures_util::stream::once(async move {
				(active.user(), other.user())
			}))
		})
		.await;
	let (first_user, second_user) = stream.next().await.unwrap();
	assert!(first_user.is_none());
	assert!(second_user.is_none());
	assert!(first.user().is_none());
	assert!(second.user().is_none());
}

/// HTTP outer masking never overrides an explicitly captured actor or inherits an unrelated caller.
#[tokio::test]
async fn http_deferred_bodies_mask_ambient_authentication_for_all_hosts() {
	use crate::http::{ByteStream, Method, Request, Router, StreamingRequest, StreamingResponse};
	use futures_util::StreamExt;
	for provided in [false, true] {
		let auth = scoped_auth();
		let app = Arc::new(crate::App::new(crate::AppOptions::default()).unwrap());
		if provided {
			app.provide(auth.clone()).unwrap();
		}
		let mut routes = Router::new();
		let handler_auth = auth.clone();
		routes
			.stream_route(Method::Get, "/explicit", move |_, _| {
				let auth = handler_auth.clone();
				async move {
					let active = auth.clone();
					auth.run_with_user(actor("alice"), async move {
						let current = active.clone();
						let body: ByteStream =
							Box::pin(active.bind_stream(futures_util::stream::once(async move {
								Ok(current.require_user().unwrap().id.into_bytes())
							})));
						Ok(StreamingResponse {
							status: 200,
							headers: Default::default(),
							body,
						})
					})
					.await
				}
			})
			.unwrap();
		let handler_auth = auth.clone();
		routes
			.stream_route(Method::Get, "/bare", move |_, _| {
				let auth = handler_auth.clone();
				async move {
					Ok(StreamingResponse {
						status: 200,
						headers: Default::default(),
						body: Box::pin(futures_util::stream::once(async move {
							Ok(auth
								.user()
								.map_or_else(|| "none".into(), |user| user.id)
								.into_bytes())
						})),
					})
				}
			})
			.unwrap();
		let request = |path: &str| StreamingRequest {
			metadata: Request { remote_address: None,
				method: Method::Get,
				path: path.into(),
				query: None,
				headers: Default::default(),
				body: vec![],
			},
			body: Box::pin(futures_util::stream::empty()),
		};
		let mut explicit = routes
			.dispatch_stream(request("/explicit"), app.clone())
			.await
			.unwrap();
		let mut bare = routes.dispatch_stream(request("/bare"), app).await.unwrap();
		auth.run_with_user(actor("bob"), async {
			assert_eq!(explicit.body.next().await.unwrap().unwrap(), b"alice");
			assert_eq!(bare.body.next().await.unwrap().unwrap(), b"none");
			assert_eq!(auth.require_user().unwrap().id, "bob");
		})
		.await;
	}
}

/// Nested dispatch starts without the caller's actor before either synchronous handler factory runs.
#[tokio::test]
async fn http_setup_never_inherits_callers_auth_for_buffered_or_streamed_routes() {
	use crate::http::{Method, Request, Response, Router, StreamingRequest, StreamingResponse};
	use futures_util::StreamExt;
	for provided in [false, true] {
		let auth = scoped_auth();
		let app = Arc::new(crate::App::new(crate::AppOptions::default()).unwrap());
		if provided {
			app.provide(auth.clone()).unwrap();
		}
		let mut routes = Router::new();
		let factory_auth = auth.clone();
		routes
			.route(Method::Get, "/buffered", move |_, host| {
				assert!(host.request_context().active());
				assert!(factory_auth.user().is_none());
				let auth = factory_auth.clone();
				async move {
					assert!(auth.user().is_none());
					Ok(Response::text(200, "none"))
				}
			})
			.unwrap();
		let factory_auth = auth.clone();
		routes
			.stream_route(Method::Get, "/streamed", move |_, host| {
				assert!(host.request_context().active());
				assert!(factory_auth.user().is_none());
				let auth = factory_auth.clone();
				async move {
					assert!(auth.user().is_none());
					Ok(StreamingResponse {
						status: 200,
						headers: Default::default(),
						body: Box::pin(futures_util::stream::once(async { Ok(b"none".to_vec()) })),
					})
				}
			})
			.unwrap();
		let request = |path: &str| Request { remote_address: None,
			method: Method::Get,
			path: path.into(),
			query: None,
			headers: Default::default(),
			body: vec![],
		};
		auth.run_with_user(actor("bob"), async {
			let response = routes.dispatch(request("/buffered"), app.clone()).await;
			assert_eq!(response.body, b"none");
			assert_eq!(auth.require_user().unwrap().id, "bob");
			let mut response = routes
				.dispatch_stream(
					StreamingRequest {
						metadata: request("/streamed"),
						body: Box::pin(futures_util::stream::empty()),
					},
					app.clone(),
				)
				.await
				.unwrap();
			assert_eq!(response.body.next().await.unwrap().unwrap(), b"none");
			assert_eq!(auth.require_user().unwrap().id, "bob");
		})
		.await;
	}
}
