//! Bounded server-side Cloudflare Turnstile verification.

use std::net::IpAddr;
use std::sync::LazyLock;
use std::time::Duration;

use serde::Deserialize;
use url::form_urlencoded::Serializer;

pub(super) const MAX_TURNSTILE_TOKEN_BYTES: usize = 2048;
const MAX_RESPONSE_BYTES: usize = 16 * 1024;
const SITEVERIFY: &str = "https://challenges.cloudflare.com/turnstile/v0/siteverify";

static CLIENT: LazyLock<Option<reqwest::Client>> = LazyLock::new(|| {
	reqwest::Client::builder()
		.timeout(Duration::from_secs(5))
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.ok()
});

/// Data sent to the configured challenge verifier for one submitted form.
pub struct TurnstileVerification {
	pub secret: String,
	pub response: String,
	pub remote_ip: Option<IpAddr>,
}

#[derive(Deserialize)]
struct Verification {
	success: bool,
}

/// Approves only an explicit success from the provider's Siteverify endpoint.
pub(super) async fn verify_turnstile(verification: TurnstileVerification) -> bool {
	let Some(client) = CLIENT.as_ref() else {
		return false;
	};
	let encoded = {
		let mut form = Serializer::new(String::new());
		form.append_pair("secret", &verification.secret)
			.append_pair("response", &verification.response);
		if let Some(peer) = verification.remote_ip {
			form.append_pair("remoteip", &peer.to_string());
		}
		form.finish()
	};
	let Ok(mut response) = client
		.post(SITEVERIFY)
		.header("content-type", "application/x-www-form-urlencoded")
		.body(encoded)
		.send()
		.await
	else {
		return false;
	};
	if !response.status().is_success() {
		return false;
	}
	let mut body = Vec::new();
	loop {
		match response.chunk().await {
			Ok(Some(chunk)) if body.len() + chunk.len() <= MAX_RESPONSE_BYTES => {
				body.extend_from_slice(&chunk)
			}
			Ok(None) => break,
			_ => return false,
		}
	}
	serde_json::from_slice::<Verification>(&body).is_ok_and(|verification| verification.success)
}
