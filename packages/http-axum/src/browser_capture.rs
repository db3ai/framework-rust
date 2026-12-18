//! Bounded captures through an explicitly configured loopback Chromium worker.

use crate::browser_proxy::{BrowserProxy, BrowserProxyOptions};
use db3_app::network::{
	BrowserOrigin, GuardedClient, GuardedRequest, NetworkError, NetworkOptions, assert_public_url,
};
use serde_json::json;
use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

const MAXIMUM_BYTES: usize = 2 << 20;
const PNG_HEADER: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR\x00\x00\x02\x80\x00\x00\x01\xe0";

/// A fixed-viewport capture client for a trusted local worker.
pub struct BrowserCapture {
	client: GuardedClient,
	endpoint: String,
	token: String,
	origin: Option<BrowserOrigin>,
	origin_url: Option<String>,
	allow_private: bool,
}

impl BrowserCapture {
	/// Validates the application's private capture worker and optional exact destination origin.
	pub fn new(
		worker: &str,
		token: &str,
		allowed_origin: Option<&str>,
	) -> Result<Self, NetworkError> {
		let endpoint = assert_public_url(worker, true)?;
		let port = endpoint.port().ok_or(NetworkError::InvalidUrl)?;
		if worker != format!("http://127.0.0.1:{port}")
			|| !(32..=256).contains(&token.len())
			|| !token
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
		{
			return Err(NetworkError::InvalidUrl);
		}
		let allow_private = allowed_origin
			.map(|raw| assert_public_url(raw, true))
			.transpose()?
			.is_some_and(|url| matches!(url.host_str(), Some("127.0.0.1" | "[::1]")));
		let origin = allowed_origin
			.map(|raw| BrowserOrigin::new(raw, allow_private))
			.transpose()?;
		let client = GuardedClient::new(NetworkOptions {
			allow_private: true,
			manual_redirects: true,
			timeout: Duration::from_secs(15),
			max_response_bytes: MAXIMUM_BYTES,
			..Default::default()
		})?
		.with_origin(worker)?;
		Ok(Self {
			client,
			endpoint: format!("{worker}/capture"),
			token: token.into(),
			origin,
			origin_url: allowed_origin.map(str::to_owned),
			allow_private,
		})
	}

	/// Captures a PNG within the attachment budget and tears down its per-request browser proxy.
	pub async fn capture(&self, raw: &str, limit: usize) -> Result<Vec<u8>, NetworkError> {
		if raw.len() > 2048 {
			return Err(NetworkError::InvalidUrl);
		}
		let target = assert_public_url(raw, self.allow_private)?;
		if let Some(origin) = &self.origin {
			origin.require(&target)?;
		}
		let denied = Arc::new(AtomicBool::new(false));
		let saw_denial = Arc::clone(&denied);
		let proxy = BrowserProxy::start(BrowserProxyOptions {
			allow_private: self.allow_private,
			allowed_origin: self.origin.clone(),
			idle_timeout: Duration::from_secs(15),
			on_blocked: Some(Arc::new(move |_, _| {
				saw_denial.store(true, Ordering::Relaxed)
			})),
		})
		.await?;
		let payload = serde_json::to_vec(&json!({
			"url": raw, "origin": self.origin_url, "proxy": proxy.settings(),
		}))
		.map_err(|_| NetworkError::Transport)?;
		let mut request = GuardedRequest::get(&self.endpoint);
		request.method = "POST".parse().expect("constant method");
		request.headers.insert(
			"authorization",
			format!("Bearer {}", self.token)
				.parse()
				.map_err(|_| NetworkError::InvalidUrl)?,
		);
		request.headers.insert(
			"content-type",
			"application/json".parse().expect("constant content type"),
		);
		request.body = Some(payload);
		let result = self.client.fetch(request).await;
		proxy.close().await;
		let response = match result {
			Ok(response) if response.status == 200 => response,
			_ if denied.load(Ordering::Relaxed) => return Err(NetworkError::Blocked),
			Ok(response) if response.status == 504 => return Err(NetworkError::Timeout),
			Ok(_) => return Err(NetworkError::Transport),
			Err(failure) => return Err(failure),
		};
		if response.body.len() > limit.min(MAXIMUM_BYTES) {
			return Err(NetworkError::BodyLimit);
		}
		if response
			.headers
			.get("content-type")
			.is_none_or(|value| value.as_bytes() != b"image/png")
			|| !response.body.starts_with(PNG_HEADER)
		{
			return Err(NetworkError::Transport);
		}
		Ok(response.body)
	}
}
