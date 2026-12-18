//! Proof-only external provider boundary and Google RS256 ID-token verification.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rsa::pkcs1v15::{Signature, VerifyingKey};
use rsa::signature::Verifier;
use rsa::{BigUint, RsaPublicKey};
use serde_json::Value;
use sha2::Sha256;
use tokio::sync::Mutex;

use super::{AuthError, ProviderProfile};

/// Sendable proof-verification future, independent of account/session persistence.
pub type ProviderFuture<'a> =
	Pin<Box<dyn Future<Output = Result<Option<ProviderProfile>, AuthError>> + Send + 'a>>;

/// External sign-in proof verifier; persistence remains owned by Auth.
pub trait AuthProvider: Send + Sync {
	/// Returns the stable registered provider namespace.
	fn provider(&self) -> &str;
	/// Verifies provider-specific input and returns normalized proven claims.
	fn verify(&self, input: Value) -> ProviderFuture<'_>;
}

/// Google ID-token verification configuration; no OAuth client secret is required.
#[derive(Clone)]
pub struct GoogleOptions {
	pub client_ids: Vec<String>,
	pub hosted_domain: Option<String>,
	pub jwks_url: String,
	pub static_jwks: Option<Value>,
	pub clock_skew_seconds: i64,
}

impl Default for GoogleOptions {
	/// Uses Google's official key endpoint and sixty seconds of accepted clock skew.
	fn default() -> Self {
		Self {
			client_ids: vec![],
			hosted_domain: None,
			jwks_url: "https://www.googleapis.com/oauth2/v3/certs".into(),
			static_jwks: None,
			clock_skew_seconds: 60,
		}
	}
}

/// Shared expiry and public-key set; the cache stores no credentials or account data.
type CachedKeys = Arc<Mutex<Option<(Instant, Vec<Value>)>>>;

/// Verified Google Identity Services provider with bounded JWK transport and caching.
#[derive(Clone)]
pub struct GoogleAuthProvider {
	options: GoogleOptions,
	client: reqwest::Client,
	cache: CachedKeys,
}

impl GoogleAuthProvider {
	/// Validates configured audiences and constructs a redirect-free key fetch client.
	pub fn new(mut options: GoogleOptions) -> Result<Self, AuthError> {
		options.client_ids = options
			.client_ids
			.into_iter()
			.map(|id| id.trim().to_owned())
			.filter(|id| !id.is_empty())
			.collect();
		if options.client_ids.is_empty() || !(0..=300).contains(&options.clock_skew_seconds) {
			return Err(AuthError::InvalidInput);
		}
		options.hosted_domain = options
			.hosted_domain
			.map(|domain| domain.trim().to_owned())
			.filter(|domain| !domain.is_empty());
		let url = url::Url::parse(&options.jwks_url).map_err(|_| AuthError::InvalidInput)?;
		let local = url.scheme() == "http"
			&& match url.host() {
				Some(url::Host::Domain(host)) => host == "localhost",
				Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
				Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
				None => false,
			};
		if !(url.scheme() == "https" || local)
			|| !url.has_host()
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| url.query().is_some()
			|| url.fragment().is_some()
		{
			return Err(AuthError::InvalidInput);
		}
		let client = reqwest::Client::builder()
			.redirect(reqwest::redirect::Policy::none())
			.timeout(Duration::from_secs(15))
			.build()
			.map_err(|_| AuthError::ProviderVerification)?;
		Ok(Self {
			options,
			client,
			cache: Arc::new(Mutex::new(None)),
		})
	}

	/// Returns static or cached signing keys without accepting unbounded remote documents.
	async fn keys(&self) -> Result<Vec<Value>, AuthError> {
		if let Some(value) = &self.options.static_jwks {
			return extract_keys(value);
		}
		let mut cache = self.cache.lock().await;
		if let Some((expires, keys)) = &*cache {
			if *expires > Instant::now() {
				return Ok(keys.clone());
			}
		}
		let mut response = self
			.client
			.get(&self.options.jwks_url)
			.send()
			.await
			.map_err(|_| AuthError::ProviderVerification)?;
		if !response.status().is_success() {
			return Err(AuthError::ProviderVerification);
		}
		let lifetime = cache_age(response.headers());
		let mut bytes = Vec::new();
		while let Some(chunk) = response
			.chunk()
			.await
			.map_err(|_| AuthError::ProviderVerification)?
		{
			if bytes.len().saturating_add(chunk.len()) > 1_048_576 {
				return Err(AuthError::ProviderVerification);
			}
			bytes.extend_from_slice(&chunk);
		}
		let value = serde_json::from_slice(&bytes).map_err(|_| AuthError::ProviderVerification)?;
		let keys = extract_keys(&value)?;
		*cache = Some((Instant::now() + Duration::from_secs(lifetime), keys.clone()));
		Ok(keys)
	}

	/// Validates proof framing, claims and RSA signature before exposing any normalized profile.
	async fn verify_input(&self, input: Value) -> Result<Option<ProviderProfile>, AuthError> {
		let body_csrf = input
			.get("g_csrf_token")
			.or_else(|| input.get("csrfToken"))
			.and_then(Value::as_str);
		let cookie_csrf = input.get("csrfCookie").and_then(Value::as_str);
		if (body_csrf.is_some() || cookie_csrf.is_some())
			&& (body_csrf.is_none() || body_csrf != cookie_csrf || body_csrf == Some(""))
		{
			return Ok(None);
		}
		let Some(token) = input
			.get("credential")
			.or_else(|| input.get("idToken"))
			.and_then(Value::as_str)
		else {
			return Ok(None);
		};
		if token.len() > 16_384 {
			return Ok(None);
		}
		let parts: Vec<_> = token.split('.').collect();
		if parts.len() != 3 {
			return Ok(None);
		}
		let Some(header) = decode_part(parts[0]) else {
			return Ok(None);
		};
		let Some(payload) = decode_part(parts[1]) else {
			return Ok(None);
		};
		if header.get("alg").and_then(Value::as_str) != Some("RS256")
			|| header.get("crit").is_some()
		{
			return Ok(None);
		}
		let Some(kid) = header
			.get("kid")
			.and_then(Value::as_str)
			.filter(|kid| !kid.is_empty())
		else {
			return Ok(None);
		};
		let Some(subject) = payload
			.get("sub")
			.and_then(Value::as_str)
			.filter(|subject| !subject.is_empty() && subject.len() <= 255)
		else {
			return Ok(None);
		};
		if !matches!(
			payload.get("iss").and_then(Value::as_str),
			Some("accounts.google.com" | "https://accounts.google.com")
		) {
			return Ok(None);
		}
		let trusts = |claim: &Value| {
			claim
				.as_str()
				.is_some_and(|aud| self.options.client_ids.iter().any(|id| id == aud))
		};
		let accepted = payload.get("aud").is_some_and(|claim| {
			trusts(claim)
				|| claim
					.as_array()
					.is_some_and(|aud| !aud.is_empty() && aud.iter().all(trusts))
		});
		let now = chrono::Utc::now().timestamp();
		let expires = payload.get("exp").and_then(Value::as_i64);
		if !accepted
			|| payload.get("azp").is_some_and(|claim| !trusts(claim))
			|| expires.is_none_or(|expires| {
				expires <= 0 || expires.saturating_add(self.options.clock_skew_seconds) < now
			}) {
			return Ok(None);
		}
		let hosted_domain = optional_string(payload.get("hd"));
		if self
			.options
			.hosted_domain
			.as_ref()
			.is_some_and(|domain| Some(domain) != hosted_domain.as_ref())
		{
			return Ok(None);
		}
		let keys = self.keys().await?;
		let Some(key) = keys
			.iter()
			.find(|key| key.get("kid").and_then(Value::as_str) == Some(kid))
		else {
			return Ok(None);
		};
		if !verify_signature(key, &format!("{}.{}", parts[0], parts[1]), parts[2]) {
			return Ok(None);
		}
		if let Some(expected) = input.get("expectedNonce") {
			if !expected.as_str().is_some_and(|nonce| !nonce.is_empty() && payload.get("nonce").and_then(Value::as_str) == Some(nonce)) {
				return Ok(None);
			}
		}
		let email = optional_string(payload.get("email")).map(|email| email.to_lowercase());
		let email_verified = payload.get("email_verified") == Some(&Value::Bool(true))
			|| payload.get("email_verified").and_then(Value::as_str) == Some("true");
		let authoritative = email_verified
			&& email
				.as_ref()
				.is_some_and(|email| email.ends_with("@gmail.com") || hosted_domain.is_some());
		let issued = payload
			.get("iat")
			.and_then(Value::as_i64)
			.unwrap_or(now)
			.saturating_mul(1000);
		Ok(Some(ProviderProfile {
			provider: "google".into(),
			provider_user_id: subject.into(),
			email: email.clone(),
			email_verified_at: authoritative.then_some(issued),
			name: optional_string(payload.get("name")),
			avatar_url: optional_string(payload.get("picture")),
			label: Some(email.map_or_else(|| "Google".into(), |email| format!("Google: {email}"))),
			profile: Some(
				serde_json::json!({ "emailVerified": email_verified, "hostedDomain": hosted_domain, "givenName": optional_string(payload.get("given_name")), "familyName": optional_string(payload.get("family_name")), "locale": optional_string(payload.get("locale")) }),
			),
		}))
	}
}

impl AuthProvider for GoogleAuthProvider {
	/// Returns Google's stable provider namespace.
	fn provider(&self) -> &str {
		"google"
	}
	/// Performs proof-only ID-token verification without creating users or sessions.
	fn verify(&self, input: Value) -> ProviderFuture<'_> {
		Box::pin(self.verify_input(input))
	}
}

/// Decodes only object-shaped JSON JWT parts, rejecting malformed base64url and JSON.
fn decode_part(part: &str) -> Option<Value> {
	let bytes = URL_SAFE_NO_PAD.decode(part).ok()?;
	let value: Value = serde_json::from_slice(&bytes).ok()?;
	value.is_object().then_some(value)
}

/// Extracts a bounded JWK array from a standards-shaped key response.
fn extract_keys(value: &Value) -> Result<Vec<Value>, AuthError> {
	let keys = value
		.get("keys")
		.and_then(Value::as_array)
		.ok_or(AuthError::ProviderVerification)?;
	if keys.len() > 100 {
		return Err(AuthError::ProviderVerification);
	}
	Ok(keys.clone())
}

/// Verifies a bounded RSA-SHA256 JWK proof; malformed keys and signatures are ordinary failures.
fn verify_signature(key: &Value, input: &str, signature: &str) -> bool {
	if key.get("kty").and_then(Value::as_str) != Some("RSA")
		|| key
			.get("use")
			.and_then(Value::as_str)
			.is_some_and(|usage| usage != "sig")
		|| key
			.get("alg")
			.and_then(Value::as_str)
			.is_some_and(|algorithm| algorithm != "RS256")
		|| key.get("key_ops").is_some_and(|usage| {
			!usage
				.as_array()
				.is_some_and(|ops| ops.len() == 1 && ops[0].as_str() == Some("verify"))
		}) {
		return false;
	}
	let Some(modulus) = key
		.get("n")
		.and_then(Value::as_str)
		.and_then(|value| URL_SAFE_NO_PAD.decode(value).ok())
	else {
		return false;
	};
	if !(256..=1024).contains(&modulus.len()) {
		return false;
	}
	let Some(exponent) = key
		.get("e")
		.and_then(Value::as_str)
		.and_then(|value| URL_SAFE_NO_PAD.decode(value).ok())
	else {
		return false;
	};
	if exponent.len() > 8 {
		return false;
	}
	let Ok(key) = RsaPublicKey::new(
		BigUint::from_bytes_be(&modulus),
		BigUint::from_bytes_be(&exponent),
	) else {
		return false;
	};
	let Ok(signature) = URL_SAFE_NO_PAD.decode(signature) else {
		return false;
	};
	let Ok(signature) = Signature::try_from(signature.as_slice()) else {
		return false;
	};
	VerifyingKey::<Sha256>::new(key)
		.verify(input.as_bytes(), &signature)
		.is_ok()
}

/// Returns the remaining cache life in seconds and honors no-cache responses.
fn cache_age(headers: &reqwest::header::HeaderMap) -> u64 {
	let mut max_age = 3600;
	for line in headers
		.get_all(reqwest::header::CACHE_CONTROL)
		.iter()
		.filter_map(|value| value.to_str().ok())
	{
		for directive in line.split(',') {
			let (name, value) = directive
				.trim()
				.split_once('=')
				.unwrap_or((directive.trim(), ""));
			if name.eq_ignore_ascii_case("no-cache") || name.eq_ignore_ascii_case("no-store") {
				return 0;
			}
			if name.eq_ignore_ascii_case("max-age") {
				if let Ok(seconds) = value.trim_matches('"').parse::<u64>() {
					max_age = seconds.min(86_400);
				}
			}
		}
	}
	let age = headers
		.get(reqwest::header::AGE)
		.and_then(|value| value.to_str().ok())
		.and_then(|value| value.parse::<u64>().ok())
		.unwrap_or(0);
	max_age.saturating_sub(age)
}

/// Trims optional provider text without coercing untrusted nonstring claims.
fn optional_string(input: Option<&Value>) -> Option<String> {
	input
		.and_then(Value::as_str)
		.map(str::trim)
		.filter(|value| !value.is_empty())
		.map(str::to_owned)
}
