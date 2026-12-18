//! Bounded HTTP providers and asynchronous on-disk mail previews.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use super::*;

/// Removes only this delivery's unpublished temporary file when a caller cancels or the task unwinds.
struct PendingPreview(PathBuf);
impl Drop for PendingPreview {
	/// Cleans a small owned directory entry without touching accepted receipts or other deliveries.
	fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

/// Local plaintext JSON previews for application development.
#[derive(Clone)]
pub struct FileMailTransport {
	directory: PathBuf,
}

impl FileMailTransport {
	/// Configures an application-owned preview directory without creating files eagerly.
	pub fn new(directory: impl Into<PathBuf>) -> Self {
		Self {
			directory: directory.into(),
		}
	}
}

impl MailTransport for FileMailTransport {
	/// Writes one complete preview, preserving explicit retry identity across concurrent deliveries and restarts.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_> {
		Box::pin(async move {
			let mut directory = tokio::fs::DirBuilder::new();
			directory.recursive(true);
			#[cfg(unix)]
			directory.mode(0o700);
			directory.create(&self.directory)
				.await
				.map_err(|_| MailError::Io)?;
			let id = ulid::Ulid::new().to_string();
			let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&message).map_err(|_| MailError::Invalid)?));
			let filename = message.idempotency_key.as_ref().map(|key| format!("key-{}", hex::encode(Sha256::digest(key.as_bytes())))).unwrap_or_else(|| id.clone());
			let path = self.directory.join(format!("{filename}.json"));
			let bytes = serde_json::to_vec_pretty(&json!({ "id": id, "createdAt": chrono::Utc::now().to_rfc3339(), "messageFingerprint": fingerprint, "from": message.from.formatted(), "to": message.to.iter().map(MailAddress::formatted).collect::<Vec<_>>(), "subject": message.subject, "text": message.text, "html": message.html, "headers": message.headers })).map_err(|_| MailError::Io)?;
			// A private temporary file is never a delivery receipt. Only its atomic hard link publishes acceptance.
			let temporary = self.directory.join(format!(".{id}.pending"));
			let _pending = PendingPreview(temporary.clone());
			let mut options = tokio::fs::OpenOptions::new();
			options.create_new(true).write(true);
			#[cfg(unix)]
			options.mode(0o600);
			let mut file = options.open(&temporary)
				.await
				.map_err(|_| MailError::Io)?;
			if file.write_all(&bytes).await.is_err() || file.sync_all().await.is_err() {
				let _ = tokio::fs::remove_file(&temporary).await;
				return Err(MailError::Io);
			}
			drop(file);
			let published = tokio::fs::hard_link(&temporary, &path).await;
			let cleanup = tokio::fs::remove_file(&temporary).await;
			cleanup.map_err(|_| MailError::Io)?;
			let id = match published {
				Ok(()) => id,
				Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
					let metadata = tokio::fs::metadata(&path).await.map_err(|_| MailError::Io)?;
					if metadata.len() > (bytes.len() as u64).saturating_add(1024) { return Err(MailError::Io); }
					let receipt: Value = serde_json::from_slice(&tokio::fs::read(&path).await.map_err(|_| MailError::Io)?).map_err(|_| MailError::Io)?;
					if receipt["messageFingerprint"] != fingerprint { return Err(MailError::Invalid); }
					receipt["id"].as_str().filter(|value| !value.is_empty()).ok_or(MailError::Io)?.to_owned()
				},
				Err(_) => return Err(MailError::Io),
			};
			Ok(MailDelivery {
				id,
				transport: "file".into(),
				accepted: message.to.iter().map(MailAddress::email).collect(),
				rejected: vec![],
				path: Some(path),
			})
		})
	}
}

/// Resend HTTP mail transport with header-based provider idempotency support.
#[derive(Clone)]
pub struct ResendTransport {
	client: reqwest::Client,
	key: String,
	base_url: url::Url,
}

impl ResendTransport {
	/// Validates credentials and endpoint while forbidding HTTP redirects.
	pub fn new(key: impl Into<String>, base_url: &str) -> Result<Self, MailError> {
		let key = key.into();
		if key.is_empty() {
			return Err(MailError::Invalid);
		}
		Ok(Self {
			client: client()?,
			key,
			base_url: endpoint(base_url)?,
		})
	}
}

impl MailTransport for ResendTransport {
	/// Submits one JSON request, forwarding retry identity only as API metadata.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_> {
		Box::pin(async move {
			let mut payload = json!({ "from": message.from.formatted(), "to": message.to.iter().map(MailAddress::formatted).collect::<Vec<_>>(), "subject": message.subject });
			if let Some(text) = &message.text {
				payload["text"] = text.clone().into();
			}
			if let Some(html) = &message.html {
				payload["html"] = html.clone().into();
			}
			if !message.headers.is_empty() {
				payload["headers"] = json!(message.headers);
			}
			let mut request = self
				.client
				.post(
					self.base_url
						.join("emails")
						.map_err(|_| MailError::Invalid)?,
				)
				.bearer_auth(&self.key)
				.json(&payload);
			if let Some(key) = &message.idempotency_key {
				request = request.header("Idempotency-Key", key);
			}
			let response = request.send().await.map_err(|_| MailError::Transport)?;
			accept_response(response, "resend", &message).await
		})
	}
}

/// Mailgun form transport preserving the reference's supported provider fields.
#[derive(Clone)]
pub struct MailgunTransport {
	client: reqwest::Client,
	key: String,
	domain: String,
	base_url: url::Url,
}

impl MailgunTransport {
	/// Validates an explicit Mailgun endpoint, API credential and safe domain path segment.
	pub fn new(
		key: impl Into<String>,
		domain: impl Into<String>,
		base_url: &str,
	) -> Result<Self, MailError> {
		let key = key.into();
		let domain = domain.into();
		if key.is_empty()
			|| domain.is_empty()
			|| !domain
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
		{
			return Err(MailError::Invalid);
		}
		Ok(Self {
			client: client()?,
			key,
			domain,
			base_url: endpoint(base_url)?,
		})
	}
}

impl MailTransport for MailgunTransport {
	/// Posts one form request without claiming provider support for retry identity or custom headers.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_> {
		Box::pin(async move {
			let mut form = vec![
				("from", message.from.formatted()),
				("subject", message.subject.clone()),
			];
			for address in &message.to {
				form.push(("to", address.formatted()));
			}
			if let Some(text) = &message.text {
				form.push(("text", text.clone()));
			}
			if let Some(html) = &message.html {
				form.push(("html", html.clone()));
			}
			let response = self
				.client
				.post(
					self.base_url
						.join(&format!("{}/messages", self.domain))
						.map_err(|_| MailError::Invalid)?,
				)
				.basic_auth("api", Some(&self.key))
				.form(&form)
				.send()
				.await
				.map_err(|_| MailError::Transport)?;
			accept_response(response, "mailgun", &message).await
		})
	}
}

/// Constructs a single-request provider client with a total response deadline.
fn client() -> Result<reqwest::Client, MailError> {
	reqwest::Client::builder()
		.timeout(Duration::from_secs(15))
		.redirect(reqwest::redirect::Policy::none())
		.build()
		.map_err(|_| MailError::Invalid)
}

/// Validates an endpoint and normalizes the trailing slash for relative provider paths.
fn endpoint(input: &str) -> Result<url::Url, MailError> {
	let mut url = url::Url::parse(input).map_err(|_| MailError::Invalid)?;
	if !matches!(url.scheme(), "https" | "http")
		|| !url.username().is_empty()
		|| url.password().is_some()
		|| url.query().is_some()
		|| url.fragment().is_some()
	{
		return Err(MailError::Invalid);
	}
	if !url.path().ends_with('/') {
		url.set_path(&format!("{}/", url.path()));
	}
	Ok(url)
}

/// Reads a bounded provider response and keeps provider refusals structured and safe.
async fn accept_response(
	mut response: reqwest::Response,
	provider: &str,
	message: &ResolvedMailMessage,
) -> Result<MailDelivery, MailError> {
	let status = response.status();
	let retry_at = response
		.headers()
		.get(reqwest::header::RETRY_AFTER)
		.and_then(|value| value.to_str().ok())
		.and_then(retry_time);
	let mut bytes = Vec::new();
	while let Some(chunk) = response.chunk().await.map_err(|_| MailError::Transport)? {
		if bytes.len().saturating_add(chunk.len()) > 1_048_576 {
			return Err(MailError::Transport);
		}
		bytes.extend_from_slice(&chunk);
	}
	let result: Option<Value> = serde_json::from_slice(&bytes).ok();
	if !status.is_success() {
		let code = result
			.as_ref()
			.and_then(|value| value.get("name"))
			.and_then(Value::as_str)
			.filter(|value| {
				!value.is_empty()
					&& value.len() <= 100
					&& value
						.bytes()
						.all(|byte| byte.is_ascii_lowercase() || byte == b'_')
			})
			.map(str::to_owned);
		return Err(MailError::Provider {
			provider: provider.into(),
			status: status.as_u16(),
			code,
			retry_at,
		});
	}
	Ok(MailDelivery {
		id: result
			.as_ref()
			.and_then(|value| value.get("id"))
			.and_then(Value::as_str)
			.unwrap_or("")
			.into(),
		transport: provider.into(),
		accepted: message.to.iter().map(MailAddress::email).collect(),
		rejected: vec![],
		path: None,
	})
}

/// Parses standard Retry-After seconds or HTTP dates while rejecting overflow and past values.
fn retry_time(input: &str) -> Option<i64> {
	let now = chrono::Utc::now().timestamp_millis();
	let parsed = if input.bytes().all(|byte| byte.is_ascii_digit()) && !input.is_empty() {
		now.checked_add(input.parse::<i64>().ok()?.checked_mul(1000)?)?
	} else {
		chrono::DateTime::parse_from_rfc2822(input)
			.ok()?
			.timestamp_millis()
	};
	(parsed > now).then_some(parsed)
}
