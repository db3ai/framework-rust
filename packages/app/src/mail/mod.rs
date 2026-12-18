//! Provider-neutral immediate mail delivery, explicit retries and local previews.

mod environment;
mod transports;
pub use environment::transport_from_env;
pub use transports::{FileMailTransport, MailgunTransport, ResendTransport};

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

const DEFAULT_SENDER: &str = "Platform <no-reply@platform.local>";

/// Sender/recipient address with an optional human-readable display name.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum MailAddress {
	Address(String),
	Named { email: String, name: Option<String> },
}

impl MailAddress {
	/// Formats an address for the provider while escaping display-name quotes.
	pub fn formatted(&self) -> String {
		match self {
			Self::Address(value) => value.clone(),
			Self::Named {
				email,
				name: Some(name),
			} if !name.is_empty() => format!("\"{}\" <{email}>", name.replace('"', "\\\"")),
			Self::Named { email, .. } => email.clone(),
		}
	}
	/// Extracts recipient acceptance metadata without claiming deliverability validation.
	pub fn email(&self) -> String {
		match self {
			Self::Named { email, .. } => email.clone(),
			Self::Address(value) => value
				.split_once('<')
				.and_then(|(_, tail)| tail.split_once('>'))
				.map_or(value.as_str(), |(email, _)| email)
				.trim()
				.into(),
		}
	}
}

impl From<&str> for MailAddress {
	/// Accepts the reference contract's ordinary string address form.
	fn from(value: &str) -> Self {
		Self::Address(value.into())
	}
}

/// Application-owned mail content; templates and recipient authorization stay in application code.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MailMessage {
	pub to: Vec<MailAddress>,
	pub from: Option<MailAddress>,
	pub subject: String,
	pub text: Option<String>,
	pub html: Option<String>,
	pub headers: BTreeMap<String, String>,
	pub idempotency_key: Option<String>,
}

/// Validated transport input with a resolved sender and recipient list.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedMailMessage {
	pub to: Vec<MailAddress>,
	pub from: MailAddress,
	pub subject: String,
	pub text: Option<String>,
	pub html: Option<String>,
	pub headers: BTreeMap<String, String>,
	pub idempotency_key: Option<String>,
}

/// Provider acceptance or a local preview write, never proof of mailbox delivery.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MailDelivery {
	pub id: String,
	pub transport: String,
	pub accepted: Vec<String>,
	pub rejected: Vec<String>,
	pub path: Option<PathBuf>,
}

/// Stable delivery failure without message content, credentials or raw provider diagnostic bodies.
#[derive(Clone, Debug, PartialEq)]
pub enum MailError {
	Invalid,
	Io,
	Transport,
	Provider {
		provider: String,
		status: u16,
		code: Option<String>,
		retry_at: Option<i64>,
	},
}

impl std::fmt::Display for MailError {
	/// Formats safe operational information while retaining structured retry decisions.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid => formatter.write_str("invalid mail message or configuration"),
			Self::Io => formatter.write_str("mail preview write failed"),
			Self::Transport => formatter.write_str("mail provider request failed"),
			Self::Provider {
				provider, status, ..
			} => write!(formatter, "{provider} refused mail with HTTP {status}"),
		}
	}
}

impl std::error::Error for MailError {}

/// Sendable provider boundary; a transport submits exactly one explicitly requested delivery.
pub type MailFuture<'a> =
	Pin<Box<dyn Future<Output = Result<MailDelivery, MailError>> + Send + 'a>>;

/// Pluggable immediate mail delivery provider.
pub trait MailTransport: Send + Sync {
	/// Submits one normalized message without implicit application retries.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_>;
}

/// Shared application mail service with a default sender and explicit transport.
#[derive(Clone)]
pub struct Mail {
	from: MailAddress,
	transport: Arc<dyn MailTransport>,
}

impl Mail {
	/// Creates a mail service without submitting a message or contacting a provider.
	pub fn new(from: MailAddress, transport: Arc<dyn MailTransport>) -> Self {
		Self { from, transport }
	}
	/// Creates the safe local-preview default used by a development application.
	pub fn file(directory: impl Into<PathBuf>) -> Self {
		Self::new(
			DEFAULT_SENDER.into(),
			Arc::new(FileMailTransport::new(directory)),
		)
	}
	/// Returns the sender for app-owned durable message snapshots.
	pub fn default_sender(&self) -> &MailAddress {
		&self.from
	}
	/// Validates and normalizes content before one immediate provider submission.
	pub async fn send(&self, message: MailMessage) -> Result<MailDelivery, MailError> {
		self.transport.send(self.resolve(message)?).await
	}
	/// Resolves sender defaults without altering the application's rendered content.
	pub fn resolve(&self, message: MailMessage) -> Result<ResolvedMailMessage, MailError> {
		if message.to.is_empty()
			|| message.to.len() > 1000
			|| (!message.text.as_ref().is_some_and(|value| !value.is_empty())
				&& !message.html.as_ref().is_some_and(|value| !value.is_empty()))
			|| message.idempotency_key.as_ref().is_some_and(|key| {
				key.is_empty()
					|| key.len() > 256
					|| !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
			}) {
			return Err(MailError::Invalid);
		}
		let from = message.from.unwrap_or_else(|| self.from.clone());
		if std::iter::once(&from).chain(&message.to).any(|address| {
			address.email().is_empty() || address.formatted().contains(['\r', '\n', '\0'])
		}) || message.subject.contains(['\r', '\n', '\0'])
			|| message.headers.iter().any(|(name, value)| {
				name.is_empty()
					|| !name
						.bytes()
						.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
					|| value.contains(['\r', '\n', '\0'])
			}) {
			return Err(MailError::Invalid);
		}
		Ok(ResolvedMailMessage {
			to: message.to,
			from,
			subject: message.subject,
			text: message.text,
			html: message.html,
			headers: message.headers,
			idempotency_key: message.idempotency_key,
		})
	}
}

#[cfg(test)]
mod tests;
