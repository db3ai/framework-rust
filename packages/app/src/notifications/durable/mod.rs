//! Durable notification selection, history and delayed channel claims.

mod record;
mod store;
mod worker;

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
	mail_delivery_key, resolve_users, Notification, NotificationChannel, NotificationError,
	Notifications, Recipient,
};
use crate::apps::AppPath;
use crate::auth::Identity;
use crate::in_app::{Acceptance, InAppError, SendOptions};
use crate::mail::{Mail, MailError};
use crate::queue::{Queue, QueueError};

pub use record::{ComposedNotification, RecordedDelivery};
pub use store::NotificationRecord;

/// Versioned local job name to declare in the app's installed job catalogue.
pub const FOLLOW_UP_JOB: &str = "notification-follow-up";
/// Queue served by workers that can access every enabled notification driver.
pub const FOLLOW_UP_QUEUE: &str = "notifications";

/// How a recipient has chosen to receive notices outside their app inbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NotificationLevel {
	Everything,
	Important,
	InApp,
}

/// The accepted inbox item and its optional subject for channel renderers.
pub struct InboxContext {
	pub id: String,
	pub subject: Option<String>,
}

/// Asynchronous channel work from trusted application configuration.
pub type ChannelFuture<'a, T> =
	Pin<Box<dyn Future<Output = Result<T, DurableNotificationError>> + Send + 'a>>;

/// Routing, rendering and delivery for provider-neutral JSON messages.
pub trait ChannelDriver: Send + Sync {
	/// Resolves where to reach the recipient. None omits this channel.
	fn route<'a>(&'a self, user: &'a Identity) -> ChannelFuture<'a, Option<String>>;
	/// Renders channel-owned data without performing delivery.
	fn render(
		&self,
		notification: &dyn Notification,
		user: &Identity,
		item: Option<&InboxContext>,
	) -> Result<Value, DurableNotificationError>;
	/// Submits a message and returns a JSON outcome with an optional string id.
	fn send<'a>(&'a self, address: &'a str, message: Value) -> ChannelFuture<'a, Value>;
	/// Selects the message content retained in the history row.
	fn stored(&self, message: &Value) -> Option<Value> {
		Some(message.clone())
	}
}

/// Default and type-specific channel policy for an application.
#[derive(Default)]
pub struct DurableNotificationOptions {
	pub channels: Option<Vec<NotificationChannel>>,
	pub types: BTreeMap<String, Vec<NotificationChannel>>,
	pub without_content: HashSet<String>,
	pub drivers: BTreeMap<&'static str, Arc<dyn ChannelDriver>>,
}

/// Durable inbox and external channel outcomes for one resolved recipient.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableNotificationDelivery {
	pub user_id: String,
	pub in_app: Option<Acceptance>,
	pub channels: BTreeMap<String, Value>,
}

/// Operational failure while selecting, accepting or delivering a notification.
#[derive(Debug)]
pub enum DurableNotificationError {
	Invalid,
	Recipient(NotificationError),
	InApp(InAppError),
	Database(sqlx::Error),
	Queue(QueueError),
	Mail(MailError),
	Delivery,
}

impl std::fmt::Display for DurableNotificationError {
	/// Reports the failing boundary without including a message body, credential or destination.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid => formatter.write_str("invalid notification or channel"),
			Self::Recipient(error) => error.fmt(formatter),
			Self::InApp(error) => error.fmt(formatter),
			Self::Database(_) => formatter.write_str("notification database operation failed"),
			Self::Queue(_) => formatter.write_str("notification follow-up acceptance failed"),
			Self::Mail(error) => error.fmt(formatter),
			Self::Delivery => formatter.write_str("notification channel delivery failed"),
		}
	}
}

impl std::error::Error for DurableNotificationError {}

impl From<sqlx::Error> for DurableNotificationError {
	/// Retains database diagnostics for trusted callers.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

impl From<QueueError> for DurableNotificationError {
	/// Retains the underlying failure to enqueue a durable follow-up.
	fn from(error: QueueError) -> Self {
		Self::Queue(error)
	}
}

/// Notification facade with history and persistent per-channel follow-up delivery.
pub struct DurableNotifications {
	services: Notifications,
	owner: AppPath,
	options: DurableNotificationOptions,
}

impl DurableNotifications {
	/// Adds durable delivery to the host's existing auth, inbox and mail services.
	pub fn new(
		services: Notifications,
		owner: AppPath,
		mut options: DurableNotificationOptions,
	) -> Result<Self, DurableNotificationError> {
		if options
			.drivers
			.keys()
			.any(|name| *name == "inApp" || !name_valid(name, 40))
		{
			return Err(DurableNotificationError::Invalid);
		}
		options
			.drivers
			.entry("mail")
			.or_insert_with(|| Arc::new(MailDriver(Arc::clone(&services.mail))));
		Ok(Self {
			services,
			owner,
			options,
		})
	}

	/// Completes canonical audience resolution before creating inbox or external channel records.
	pub async fn send(
		&self,
		queue: &Queue,
		recipients: &[Recipient],
		notification: &dyn Notification,
	) -> Result<Vec<DurableNotificationDelivery>, DurableNotificationError> {
		if !name_valid(notification.kind(), 120) {
			return Err(DurableNotificationError::Invalid);
		}
		let users = resolve_users(&self.services.auth, recipients)
			.await
			.map_err(DurableNotificationError::Recipient)?;
		let mut deliveries = Vec::with_capacity(users.len());
		for user in users {
			deliveries.push(self.deliver(queue, &user, notification).await?);
		}
		Ok(deliveries)
	}

	/// Applies configuration, reachability and user preference before creating or delivering records.
	async fn deliver(
		&self,
		queue: &Queue,
		user: &Identity,
		notification: &dyn Notification,
	) -> Result<DurableNotificationDelivery, DurableNotificationError> {
		let kind = notification.kind();
		let mut selected = notification.via(user);
		if let Some(allowed) = self
			.options
			.types
			.get(kind)
			.or(self.options.channels.as_ref())
		{
			selected.retain(|channel| allowed.contains(channel));
		}
		let use_inbox = selected.contains(&NotificationChannel::InApp);
		let mut seen = HashSet::new();
		let mut external = Vec::new();
		for channel in selected {
			let name = channel.name();
			if channel == NotificationChannel::InApp || !seen.insert(name) {
				continue;
			}
			let driver = self
				.options
				.drivers
				.get(name)
				.ok_or(DurableNotificationError::Invalid)?;
			if let Some(address) = driver.route(user).await? {
				if !address.is_empty() && address.encode_utf16().count() <= 320 {
					external.push((channel, address, driver));
				}
			}
		}
		if !external.is_empty() {
			let level = self.level(&user.id).await?;
			if level == NotificationLevel::InApp
				|| level == NotificationLevel::Important && !notification.important(user)
			{
				external.clear();
			}
		}
		let key = notification.key(user);
		if key
			.as_ref()
			.is_some_and(|key| key.is_empty() || key.encode_utf16().count() > 255)
		{
			return Err(DurableNotificationError::Invalid);
		}
		let mut delivery = DurableNotificationDelivery {
			user_id: user.id.clone(),
			in_app: None,
			channels: BTreeMap::new(),
		};
		let mut item = None;
		if use_inbox {
			let subject = notification.subject(user);
			let message = notification
				.to_in_app(user)
				.ok_or(DurableNotificationError::Invalid)?;
			let content = if self.options.without_content.contains(kind) {
				None
			} else {
				Some(
					serde_json::to_value(&message)
						.map_err(|_| DurableNotificationError::Invalid)?,
				)
			};
			let mut accepted = self
				.services
				.inbox
				.send(
					std::slice::from_ref(&user.id),
					message,
					SendOptions {
						scope: notification.scope(user),
						kind: kind.into(),
						key: key.clone(),
						subject: subject.clone(),
					},
				)
				.await
				.map_err(DurableNotificationError::InApp)?;
			let receipt = accepted.pop().ok_or(DurableNotificationError::Invalid)?;
			let entry = store::NewRecord {
				user_id: &user.id,
				kind,
				key: key.as_deref(),
				channel: "inApp",
				address: &user.id,
				content,
				status: "sent",
				in_app_id: Some(&receipt.id),
				reference: Some(&receipt.id),
			};
			store::insert(self.database().pool(), &entry).await?;
			item = Some(InboxContext {
				id: receipt.id.clone(),
				subject,
			});
			delivery.in_app = Some(receipt);
		}
		for (channel, address, driver) in external {
			let message = driver.render(notification, user, item.as_ref())?;
			if message.to_string().len() > 240 * 1024 {
				return Err(DurableNotificationError::Invalid);
			}
			let content = if self.options.without_content.contains(kind) {
				None
			} else {
				driver.stored(&message)
			};
			let entry = store::NewRecord {
				user_id: &user.id,
				kind,
				key: key.as_deref(),
				channel: channel.name(),
				address: &address,
				content,
				status: if item.is_some() { "held" } else { "sending" },
				in_app_id: item.as_ref().map(|item| item.id.as_str()),
				reference: None,
			};
			let outcome = if item.is_some() {
				let delay =
					Duration::from_secs(notification.hold_until_unread(channel, user).as_secs());
				self.hold(queue, &entry, message, delay).await?;
				Value::String("held".into())
			} else {
				self.send_immediate(&entry, driver.as_ref(), message)
					.await?
					.outcome
			};
			delivery.channels.insert(channel.name().into(), outcome);
		}
		Ok(delivery)
	}

	/// Returns the pool shared by the inbox and notification history.
	fn database(&self) -> &crate::db::Database {
		self.services.auth.database()
	}
}

/// Mail driver shared by the immediate and held delivery paths.
struct MailDriver(Arc<Mail>);

impl ChannelDriver for MailDriver {
	/// Uses the canonical account address for eligibility and history attribution.
	fn route<'a>(&'a self, user: &'a Identity) -> ChannelFuture<'a, Option<String>> {
		Box::pin(async move { Ok((!user.email.is_empty()).then(|| user.email.clone())) })
	}

	/// Serializes rendered mail and adds the reference provider retry key when it has one.
	fn render(
		&self,
		notification: &dyn Notification,
		user: &Identity,
		_item: Option<&InboxContext>,
	) -> Result<Value, DurableNotificationError> {
		let mut mail = notification
			.to_mail(user)
			.ok_or(DurableNotificationError::Invalid)?;
		if mail.idempotency_key.is_none() {
			mail.idempotency_key = notification
				.key(user)
				.map(|key| mail_delivery_key(notification.kind(), &key, &user.id));
		}
		serde_json::to_value(mail).map_err(|_| DurableNotificationError::Invalid)
	}

	/// Submits the saved provider-neutral payload using the configured Mail service.
	fn send<'a>(&'a self, _address: &'a str, message: Value) -> ChannelFuture<'a, Value> {
		Box::pin(async move {
			let mail =
				serde_json::from_value(message).map_err(|_| DurableNotificationError::Invalid)?;
			let delivery = self
				.0
				.send(mail)
				.await
				.map_err(DurableNotificationError::Mail)?;
			serde_json::to_value(delivery).map_err(|_| DurableNotificationError::Invalid)
		})
	}
}

/// Checks a portable notification type or driver name before accepting data.
fn name_valid(name: &str, maximum: usize) -> bool {
	!name.is_empty()
		&& name.len() <= maximum
		&& name
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}
