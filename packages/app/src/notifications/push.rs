//! Web Push channel for the durable notification coordinator.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::auth::Identity;
use crate::push::{Message, Push, SendOptions};

use super::{ChannelDriver, ChannelFuture, DurableNotificationError, InboxContext, Notification};

/// A provider-neutral browser message retained by a durable push job.
#[derive(Deserialize, Serialize)]
pub struct PushMessage {
	/// Content to show on the receiving device.
	#[serde(flatten)]
	pub content: Message,
	/// Provider hints such as urgency and maximum storage time.
	#[serde(flatten)]
	pub options: SendOptions,
}

/// Registers an application-owned Push service under the durable `push` channel.
pub struct PushDriver(pub Arc<Push>);

impl ChannelDriver for PushDriver {
	/// Only routes to an account that has enrolled a device.
	fn route<'a>(&'a self, user: &'a Identity) -> ChannelFuture<'a, Option<String>> {
		Box::pin(async move {
			let reachable = self
				.0
				.has_devices(&user.id)
				.await
				.map_err(|_| DurableNotificationError::Delivery)?;
			Ok(reachable.then(|| user.id.clone()))
		})
	}

	/// Applies the inbox subject as the replacement tag when the application leaves it unset.
	fn render(
		&self,
		notification: &dyn Notification,
		user: &Identity,
		item: Option<&InboxContext>,
	) -> Result<Value, DurableNotificationError> {
		let mut message = notification
			.to_push(user)
			.ok_or(DurableNotificationError::Invalid)?;
		if message.content.tag.is_none() {
			message.content.tag =
				item.map(|entry| entry.subject.clone().unwrap_or_else(|| entry.id.clone()));
		}
		serde_json::to_value(message).map_err(|_| DurableNotificationError::Invalid)
	}

	/// Sends through the owner's saved devices and returns their acceptance count.
	fn send<'a>(&'a self, address: &'a str, message: Value) -> ChannelFuture<'a, Value> {
		Box::pin(async move {
			let message: PushMessage =
				serde_json::from_value(message).map_err(|_| DurableNotificationError::Invalid)?;
			let devices = self
				.0
				.send(address, message.content, message.options)
				.await
				.map_err(|_| DurableNotificationError::Delivery)?;
			Ok(json!({"devices": devices}))
		})
	}
}
