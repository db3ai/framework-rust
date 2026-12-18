//! Application-owned notification rendering and explicit inbox/mail channel coordination.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

mod durable;
pub use durable::*;
#[cfg(feature = "web-push")]
mod push;
#[cfg(feature = "web-push")]
pub use push::{PushDriver, PushMessage};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::auth::{Auth, Identity};
use crate::in_app::{Acceptance, InApp, InAppError, InAppMessage, Scope, SendOptions};
use crate::mail::{Mail, MailDelivery, MailError, MailMessage};

/// Delivery channels supported by the framework coordinator.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum NotificationChannel {
	InApp,
	Mail,
	/// Application-owned channel name registered with the durable coordinator.
	Custom(&'static str),
}

impl NotificationChannel {
	/// Returns the stable stored channel name.
	pub fn name(self) -> &'static str {
		match self {
			Self::InApp => "inApp",
			Self::Mail => "mail",
			Self::Custom(name) => name,
		}
	}
}

/// Trusted server recipient input; all IDs are resolved before any channel is contacted.
#[derive(Clone)]
pub enum Recipient {
	User(Identity),
	Id(String),
}
impl From<Identity> for Recipient {
	/// Accepts an existing canonical identity without exposing account construction to the browser.
	fn from(user: Identity) -> Self {
		Self::User(user)
	}
}
impl From<String> for Recipient {
	/// Accepts a stable server-supplied identity that will be resolved before delivery.
	fn from(id: String) -> Self {
		Self::Id(id)
	}
}

/// Application-owned channel selection and pure rendering; methods perform no delivery themselves.
pub trait Notification: Send + Sync {
	/// Returns a stable business notification type.
	fn kind(&self) -> &str;
	/// Selects channels for the already resolved canonical recipient.
	fn via(&self, user: &Identity) -> Vec<NotificationChannel>;
	/// Selects an explicit scope; account scope is the safe default.
	fn scope(&self, _user: &Identity) -> Scope {
		Scope::account()
	}
	/// Returns a business occurrence identity used for explicit retries.
	fn key(&self, _user: &Identity) -> Option<String> {
		None
	}
	/// Correlates unread notices with the thing a recipient is opening.
	fn subject(&self, _user: &Identity) -> Option<String> {
		None
	}
	/// Lets an important occurrence reach users who chose important-only delivery.
	fn important(&self, _user: &Identity) -> bool {
		false
	}
	/// Waits this long before a worker checks whether the inbox item remains unread.
	fn hold_until_unread(&self, _channel: NotificationChannel, _user: &Identity) -> Duration {
		Duration::ZERO
	}
	/// Renders durable inbox content when the in-app channel is selected.
	fn to_in_app(&self, _user: &Identity) -> Option<InAppMessage> {
		None
	}
	/// Renders provider-neutral mail when the mail channel is selected.
	fn to_mail(&self, _user: &Identity) -> Option<MailMessage> {
		None
	}
	/// Renders browser push content for the configured durable push driver.
	#[cfg(feature = "web-push")]
	fn to_push(&self, _user: &Identity) -> Option<PushMessage> {
		None
	}
}

/// Accepted channel outcomes for one canonical account.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationDelivery {
	pub user_id: String,
	pub in_app: Option<Acceptance>,
	pub mail: Option<MailDelivery>,
}

/// Safe coordinator failures, preserving accepted channels after a later mail-provider refusal.
#[derive(Debug)]
pub enum NotificationError {
	Invalid,
	RecipientUnavailable,
	InApp(InAppError),
	Mail {
		error: MailError,
		accepted: Vec<NotificationDelivery>,
	},
}
impl std::fmt::Display for NotificationError {
	/// Formats only safe contract/provider explanations without rendered message bodies.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid => formatter.write_str("invalid notification type or selected renderer"),
			Self::RecipientUnavailable => {
				formatter.write_str("notification recipient is unavailable")
			}
			Self::InApp(error) => error.fmt(formatter),
			Self::Mail { error, .. } => error.fmt(formatter),
		}
	}
}
impl std::error::Error for NotificationError {}

/// Framework coordinator using the host's canonical identity, inbox and mail services.
#[derive(Clone)]
pub struct Notifications {
	auth: Arc<Auth>,
	inbox: Arc<InApp>,
	mail: Arc<Mail>,
}
impl Notifications {
	/// Composes already configured services without enabling providers or sending any notification.
	pub fn new(auth: Arc<Auth>, inbox: Arc<InApp>, mail: Arc<Mail>) -> Self {
		Self { auth, inbox, mail }
	}

	/// Resolves a bounded audience first, then accepts selected inbox/mail deliveries in order.
	///
	/// Channels do not share a transaction. Explicit retry keys preserve inbox
	/// acceptance and eligible provider idempotency after a later-channel failure.
	pub async fn send(
		&self,
		recipients: &[Recipient],
		notification: &dyn Notification,
	) -> Result<Vec<NotificationDelivery>, NotificationError> {
		if notification.kind().trim().is_empty() || recipients.len() > 100 {
			return Err(NotificationError::Invalid);
		}
		let users = resolve_users(&self.auth, recipients).await?;
		let mut deliveries = vec![];
		for user in users {
			let channels: HashSet<_> = notification.via(&user).into_iter().collect();
			if channels
				.iter()
				.any(|channel| matches!(channel, NotificationChannel::Custom(_)))
			{
				return Err(NotificationError::Invalid);
			}
			let key = notification.key(&user);
			let in_app = if channels.contains(&NotificationChannel::InApp) {
				Some(
					notification
						.to_in_app(&user)
						.ok_or(NotificationError::Invalid)?,
				)
			} else {
				None
			};
			let mail = if channels.contains(&NotificationChannel::Mail) {
				Some(
					notification
						.to_mail(&user)
						.ok_or(NotificationError::Invalid)?,
				)
			} else {
				None
			};
			let mut delivery = NotificationDelivery {
				user_id: user.id.clone(),
				in_app: None,
				mail: None,
			};
			if let Some(message) = in_app {
				let mut accepted = self
					.inbox
					.send(
						std::slice::from_ref(&user.id),
						message,
						SendOptions {
							scope: notification.scope(&user),
							kind: notification.kind().into(),
							key: key.clone(),
							subject: notification.subject(&user),
						},
					)
					.await
					.map_err(NotificationError::InApp)?;
				delivery.in_app = accepted.pop();
			}
			if let Some(mut message) = mail {
				if message.idempotency_key.is_none() {
					if let Some(key) = &key {
						message.idempotency_key =
							Some(mail_delivery_key(notification.kind(), key, &user.id));
					}
				}
				match self.mail.send(message).await {
					Ok(accepted) => delivery.mail = Some(accepted),
					Err(error) => {
						deliveries.push(delivery);
						return Err(NotificationError::Mail {
							error,
							accepted: deliveries,
						});
					}
				}
			}
			deliveries.push(delivery);
		}
		Ok(deliveries)
	}
}

/// Resolves a complete audience before delivery using the current canonical identity data.
async fn resolve_users(
	auth: &Auth,
	recipients: &[Recipient],
) -> Result<Vec<Identity>, NotificationError> {
	if recipients.len() > 100 {
		return Err(NotificationError::Invalid);
	}
	let mut seen = HashSet::new();
	let mut users = vec![];
	for recipient in recipients {
		let id = match recipient {
			Recipient::Id(id) => id,
			Recipient::User(user) => &user.id,
		};
		if seen.contains(id) {
			continue;
		}
		let user = auth
			.find_user(id)
			.await
			.map_err(|_| NotificationError::RecipientUnavailable)?
			.ok_or(NotificationError::RecipientUnavailable)?;
		if seen.insert(user.id.clone()) {
			users.push(user);
		}
	}
	Ok(users)
}

/// Matches the reference's JSON-envelope hash, avoiding ambiguous delimiter concatenation.
pub fn mail_delivery_key(kind: &str, key: &str, user_id: &str) -> String {
	let envelope = serde_json::json!([kind, key, user_id]).to_string();
	format!(
		"notification/{}",
		hex::encode(Sha256::digest(envelope.as_bytes()))
	)
}

#[cfg(test)]
mod tests;
