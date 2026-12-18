//! Account-owned Web Push subscriptions with encrypted browser delivery.

mod crypto;
mod store;

#[cfg(test)]
#[path = "tests/crypto.rs"]
mod tests;

use base64::{engine::general_purpose, Engine};
use chrono::Utc;
use futures_util::{stream, StreamExt};
use p256::PublicKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::time::Duration;
use url::Url;
use zeroize::Zeroizing;

use crate::db::Database;
use crate::security::Security;

use self::crypto::Vapid;
use self::store::Target;

const DEFAULT_HOSTS: &[&str] = &[
	"fcm.googleapis.com",
	"*.push.services.mozilla.com",
	"*.push.apple.com",
	"*.notify.windows.com",
];

/// Invalid device input or an unavailable Web Push component.
#[derive(Debug)]
pub enum PushError {
	/// The subscription, endpoint or message does not fit the portable contract.
	Invalid,
	/// The application key, contact or HTTP transport could not be configured.
	Configuration,
	/// Key generation, signing or encryption could not complete.
	Crypto,
	/// The database operation failed.
	Database(sqlx::Error),
	/// The provider request failed.
	Transport,
}

impl fmt::Display for PushError {
	/// Returns a public diagnostic without exposing protected subscription data.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str(match self {
			Self::Invalid => "invalid push subscription or message",
			Self::Configuration => "web push requires an application key and contact",
			Self::Crypto => "web push encryption could not complete",
			Self::Database(_) => "web push storage failed",
			Self::Transport => "push provider request failed",
		})
	}
}

impl std::error::Error for PushError {}

impl From<sqlx::Error> for PushError {
	/// Preserves storage errors for trusted application diagnostics.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

/// Application-owned contact and push-service host configuration.
#[derive(Default)]
pub struct Options {
	/// The application's origin, used for the VAPID contact when no subject is provided.
	pub app_origin: String,
	/// Optional URL or mail address used as the VAPID subject.
	pub subject: Option<String>,
	/// Overrides the default provider hosts with exact names and `*.` suffix rules.
	pub hosts: Option<Vec<String>>,
}

/// Subscription submitted by the browser's PushSubscription.toJSON().
#[derive(Deserialize, Serialize)]
pub struct Subscription {
	/// HTTPS capability URL issued by the device's push service.
	pub endpoint: String,
	/// Device encryption keys issued with the subscription.
	pub keys: BrowserKeys,
}

/// Browser key material kept out of public device projections.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BrowserKeys {
	/// Uncompressed P-256 public key encoded as base64url.
	pub p256dh: String,
	/// The browser's per-subscription authentication secret.
	pub auth: String,
}

/// Account-owned device metadata with an ISO timestamp projection.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Device {
	/// Stable device record identity.
	pub id: String,
	/// Optional application-provided browser or device name.
	pub label: Option<String>,
	/// When this device first subscribed.
	pub created_at: String,
	/// When its push provider last accepted a message.
	pub last_used_at: Option<String>,
}

/// Content the browser shows for a push notification.
#[derive(Deserialize, Serialize)]
pub struct Message {
	/// Notification heading.
	pub title: String,
	/// Notification body.
	pub body: String,
	/// Application page opened when the notification is clicked.
	pub href: Option<String>,
	/// Device-side replacement tag for related notifications.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub tag: Option<String>,
}

/// Message lifetime and urgency supplied to the push provider.
#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SendOptions {
	/// Maximum time the provider can keep an undelivered message.
	pub ttl_seconds: Option<i64>,
	/// Delivery urgency as interpreted by the push service.
	pub urgency: Option<String>,
}

/// Owns the application's signing identity, subscription store and HTTPS client.
pub struct Push {
	database: Database,
	vapid: Vapid,
	subject: String,
	hosts: Vec<String>,
	client: reqwest::Client,
}

impl Push {
	/// Configures the stable signing identity and transport for one application.
	pub fn new(
		database: Database,
		security: &Security,
		options: Options,
	) -> Result<Self, PushError> {
		Self::with_transport(database, security, options, reqwest::Client::builder())
	}

	/// Adds an application-owned CA to the push transport's existing trust store.
	pub fn with_root_certificate(
		database: Database,
		security: &Security,
		options: Options,
		pem: &[u8],
	) -> Result<Self, PushError> {
		let certificate =
			reqwest::Certificate::from_pem(pem).map_err(|_| PushError::Configuration)?;
		Self::with_transport(
			database,
			security,
			options,
			reqwest::Client::builder().add_root_certificate(certificate),
		)
	}

	/// Allows application-owned TLS and resolver settings while enforcing the delivery deadline and redirect policy.
	pub fn with_transport(
		database: Database,
		security: &Security,
		options: Options,
		client: reqwest::ClientBuilder,
	) -> Result<Self, PushError> {
		let subject = if let Some(subject) = options.subject.filter(|value| !value.is_empty()) {
			subject
		} else {
			let origin = Url::parse(&options.app_origin).map_err(|_| PushError::Configuration)?;
			if !matches!(origin.scheme(), "http" | "https")
				|| origin.host_str().is_none()
				|| !origin.username().is_empty()
				|| origin.password().is_some()
			{
				return Err(PushError::Configuration);
			}
			origin.origin().ascii_serialization()
		};
		let seed = security
			.derive("push.vapid", 32)
			.map_err(|_| PushError::Configuration)?;
		let vapid = Vapid::from_seed(&seed)?;
		let hosts = options.hosts.unwrap_or_else(|| {
			DEFAULT_HOSTS
				.iter()
				.map(|host| (*host).to_owned())
				.collect()
		});
		let client = client
			.redirect(reqwest::redirect::Policy::none())
			.timeout(Duration::from_secs(10))
			.build()
			.map_err(|_| PushError::Configuration)?;
		Ok(Self {
			database,
			vapid,
			subject,
			hosts,
			client,
		})
	}

	/// Returns the P-256 public key sent to the browser's push manager.
	pub fn public_key(&self) -> &str {
		&self.vapid.public
	}

	/// Attempts up to fifty saved subscriptions and returns the number accepted.
	pub async fn send(
		&self,
		user: &str,
		mut message: Message,
		options: SendOptions,
	) -> Result<usize, PushError> {
		message.title.truncate(prefix(&message.title, 200).len());
		message.body.truncate(prefix(&message.body, 1000).len());
		message.href.get_or_insert_with(|| "/".into());
		message.tag = message.tag.filter(|value| !value.is_empty());
		let payload = serde_json::to_vec(&message).map_err(|_| PushError::Invalid)?;
		if payload.len() > crypto::PAYLOAD_BYTES {
			return Ok(0);
		}
		let targets = self.targets(user).await?;
		let ttl = options
			.ttl_seconds
			.unwrap_or(86400)
			.clamp(0, 2419200)
			.to_string();
		let urgency = options.urgency.as_deref().unwrap_or("normal");
		let tag = message.tag.as_deref();
		let count = stream::iter(targets)
			.map(|target| self.deliver(user, target, &payload, tag, &ttl, urgency))
			.buffer_unordered(8)
			.fold(
				0,
				|total, accepted| async move { total + usize::from(accepted) },
			)
			.await;
		Ok(count)
	}

	/// Rechecks the destination and posts encrypted data without forwarding it on redirects.
	async fn post(
		&self,
		target: &Target,
		payload: &[u8],
		tag: Option<&str>,
		ttl: &str,
		urgency: &str,
	) -> Result<reqwest::StatusCode, PushError> {
		let url = self.endpoint(&target.endpoint)?;
		let (receiver, secret) = parse_keys(&target.keys)?;
		let encrypted = crypto::encrypt(payload, &receiver, &secret)?;
		let authorization = self.vapid.authorization(
			&url.origin().ascii_serialization(),
			&self.subject,
			Utc::now().timestamp(),
		);
		let mut request = self
			.client
			.post(url)
			.header("Authorization", authorization)
			.header("Content-Encoding", "aes128gcm")
			.header("Content-Type", "application/octet-stream")
			.header("TTL", ttl)
			.header("Urgency", urgency)
			.body(encrypted);
		if let Some(tag) = tag {
			let topic = general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(tag.as_bytes()));
			request = request.header("Topic", &topic[..32]);
		}
		request
			.send()
			.await
			.map(|response| response.status())
			.map_err(|_| PushError::Transport)
	}

	/// Applies the same HTTPS endpoint policy when saving or sending to a subscription.
	fn endpoint(&self, value: &str) -> Result<Url, PushError> {
		if value.encode_utf16().count() > 2048 {
			return Err(PushError::Invalid);
		}
		let url = Url::parse(value).map_err(|_| PushError::Invalid)?;
		let host = url.host_str().ok_or(PushError::Invalid)?;
		let allowed = self
			.hosts
			.iter()
			.any(|pattern| match pattern.strip_prefix('*') {
				Some(suffix) if suffix.starts_with('.') => {
					host.len() > suffix.len() && host.ends_with(suffix)
				}
				_ => host == pattern,
			});
		if url.scheme() != "https"
			|| url.port().is_some()
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| !allowed
		{
			return Err(PushError::Invalid);
		}
		Ok(url)
	}
}

/// Parses validated browser device keys, including alternative base64 padding of stored rows.
fn parse_keys(keys: &BrowserKeys) -> Result<(PublicKey, Zeroizing<Vec<u8>>), PushError> {
	if keys.p256dh.len() > 128 || keys.auth.len() > 64 {
		return Err(PushError::Invalid);
	}
	let public = decode_key(&keys.p256dh, 65)?;
	let secret = Zeroizing::new(decode_key(&keys.auth, 16)?);
	let receiver = PublicKey::from_sec1_bytes(&public).map_err(|_| PushError::Invalid)?;
	Ok((receiver, secret))
}

/// Decodes both standard and URL-safe base64 to support stored and browser-supplied keys.
fn decode_key(value: &str, bytes: usize) -> Result<Vec<u8>, PushError> {
	for engine in [
		general_purpose::URL_SAFE_NO_PAD,
		general_purpose::URL_SAFE,
		general_purpose::STANDARD_NO_PAD,
		general_purpose::STANDARD,
	] {
		if let Ok(decoded) = engine.decode(value) {
			if decoded.len() == bytes {
				return Ok(decoded);
			}
		}
	}
	Err(PushError::Invalid)
}

/// Retains complete Unicode characters within a shared UTF-16 length.
fn prefix(value: &str, mut capacity: usize) -> &str {
	for (offset, character) in value.char_indices() {
		if character.len_utf16() > capacity {
			return &value[..offset];
		}
		capacity -= character.len_utf16();
	}
	value
}
