//! One-off recorded sends through the same persisted delivery path.

use serde_json::Value;

use super::store::{self, NewRecord};
use super::{
	name_valid, ChannelDriver, DurableNotificationError, DurableNotifications, NotificationError,
};

/// One trusted server-authored message sent on an app-configured channel.
pub struct ComposedNotification {
	pub user_id: String,
	pub kind: String,
	pub key: Option<String>,
	pub channel: String,
	/// An explicit trusted destination, or the canonical account's route when absent.
	pub address: Option<String>,
	pub message: Value,
}

/// The durable history ID and provider acceptance for an immediate send.
#[derive(Debug)]
pub struct RecordedDelivery {
	pub id: String,
	pub outcome: Value,
}

impl DurableNotifications {
	/// Records and submits a one-off message immediately. The application authorizes the send.
	///
	/// This path bypasses notification preferences. An unsuccessful provider attempt remains
	/// visible in the account's delivery history.
	pub async fn send_record(
		&self,
		input: ComposedNotification,
	) -> Result<RecordedDelivery, DurableNotificationError> {
		if !name_valid(&input.kind, 120)
			|| input
				.key
				.as_ref()
				.is_some_and(|key| key.encode_utf16().count() > 255)
		{
			return Err(DurableNotificationError::Invalid);
		}
		let driver = self
			.options
			.drivers
			.get(input.channel.as_str())
			.ok_or(DurableNotificationError::Invalid)?;
		let user = self
			.services
			.auth
			.find_user(&input.user_id)
			.await
			.map_err(|_| {
				DurableNotificationError::Recipient(NotificationError::RecipientUnavailable)
			})?
			.ok_or(DurableNotificationError::Recipient(
				NotificationError::RecipientUnavailable,
			))?;
		let address = match input.address {
			Some(value) => value,
			None => driver
				.route(&user)
				.await?
				.ok_or(DurableNotificationError::Recipient(
					NotificationError::RecipientUnavailable,
				))?,
		};
		if address.is_empty() || address.encode_utf16().count() > 320 {
			return Err(DurableNotificationError::Invalid);
		}
		let content = if self.options.without_content.contains(&input.kind) {
			None
		} else {
			driver.stored(&input.message)
		};
		let entry = NewRecord {
			user_id: &user.id,
			kind: &input.kind,
			key: input.key.as_deref(),
			channel: &input.channel,
			address: &address,
			content,
			status: "sending",
			in_app_id: None,
			reference: None,
		};
		self.send_immediate(&entry, driver.as_ref(), input.message)
			.await
	}

	/// Stores direct-send history before calling the provider using the selected driver.
	pub(super) async fn send_immediate(
		&self,
		entry: &NewRecord<'_>,
		driver: &dyn ChannelDriver,
		message: Value,
	) -> Result<RecordedDelivery, DurableNotificationError> {
		let id = store::insert(self.database().pool(), entry).await?;
		let outcome = self
			.send_to_provider(&id, false, driver, entry.address, message)
			.await?;
		Ok(RecordedDelivery { id, outcome })
	}
}
