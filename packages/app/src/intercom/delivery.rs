//! Recipient resolution and submission for the two supported notification operations.

use serde_json::{json, Value};

use super::message::{render, Message};
use super::{accepted, accepted_json, Acceptance, Error, Metadata, Notifications};

impl Notifications {
	/// Submits a named event for an Intercom Outbound message using the canonical application ID.
	pub async fn send(
		&self,
		user_id: &str,
		event_name: &str,
		metadata: &Metadata,
	) -> Result<(), Error> {
		if !valid_event_name(event_name) {
			return Err(Error::Invalid("Provide a valid Intercom event name."));
		}
		if !valid_metadata(metadata) {
			return Err(Error::Invalid(
				"Intercom event data supports up to twenty text or numeric fields.",
			));
		}
		self.deliver(async {
			self.resolve_contact(user_id).await?;
			let data = json!({ "event_name": event_name, "user_id": user_id,
				"created_at": chrono::Utc::now().timestamp(), "metadata": metadata });
			accepted(self.request("/events", &data).await?, "event submission")?;
			Ok(())
		})
		.await
	}

	/// Submits one direct in-app message and returns the ID of its acceptance record.
	pub async fn send_message(
		&self,
		user_id: &str,
		message: &Message,
	) -> Result<Acceptance, Error> {
		let admin_id = self
			.options
			.admin_id
			.as_deref()
			.filter(|id| !id.is_empty())
			.ok_or(Error::Invalid(
				"Direct Intercom messages require an admin ID.",
			))?;
		let body = render(message)?;
		self.deliver(async {
			let contact = self.resolve_contact(user_id).await?;
			let request = json!({
				"message_type": "inapp", "body": body,
				"from": { "type": "admin", "id": admin_id }, "to": { "type": "user", "id": contact },
				"create_conversation_without_contact_reply": false,
			});
			let receipt: Value = accepted_json(
				self.request("/messages", &request).await?,
				"message submission",
			)
			.await?;
			let id = receipt["id"]
				.as_str()
				.filter(|id| !id.is_empty())
				.ok_or(Error::Invalid(
					"Intercom returned no message acceptance ID.",
				))?;
			Ok(Acceptance { id: id.into() })
		})
		.await
	}

	/// Finds the selected user and reconciles a simultaneous creation with one fresh lookup.
	async fn resolve_contact(&self, user_id: &str) -> Result<String, Error> {
		if self.options.access_token.is_empty() {
			return Err(Error::Invalid(
				"Intercom notification delivery requires an access token.",
			));
		}
		if user_id.is_empty() {
			return Err(Error::Invalid("Intercom requires a persisted recipient."));
		}
		let mut contact = self.find_contact(user_id).await?;
		if contact.is_null() {
			let response = self
				.request(
					"/contacts",
					&json!({ "role": "user", "external_id": user_id }),
				)
				.await?;
			contact = if response.status().as_u16() == 409 {
				drop(response);
				self.find_contact(user_id).await?
			} else {
				accepted_json(response, "contact creation").await?
			};
		}
		let id = contact["id"]
			.as_str()
			.filter(|id| !id.is_empty() && contact["role"].as_str() == Some("user"))
			.ok_or(Error::Invalid(
				"Intercom contact resolution did not produce a user.",
			))?;
		Ok(id.into())
	}

	/// Searches the exact external application ID and rejects ambiguous provider matches.
	async fn find_contact(&self, user_id: &str) -> Result<Value, Error> {
		let query =
			json!({ "query": { "field": "external_id", "operator": "=", "value": user_id } });
		let mut result: Value = accepted_json(
			self.request("/contacts/search", &query).await?,
			"contact lookup",
		)
		.await?;
		let contacts = result
			.get_mut("data")
			.and_then(Value::as_array_mut)
			.filter(|data| data.len() <= 1)
			.ok_or(Error::Invalid(
				"Intercom contact lookup returned an invalid or ambiguous identity.",
			))?;
		Ok(contacts.pop().unwrap_or(Value::Null))
	}
}

/// Checks the provider's lower-case event identifier rules.
fn valid_event_name(name: &str) -> bool {
	let bytes = name.as_bytes();
	(1..=100).contains(&bytes.len())
		&& bytes[0].is_ascii_lowercase()
		&& name.bytes().all(|byte| {
			byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
		})
}

/// Checks the metadata field limits, including text measured in JavaScript UTF-16 code units.
fn valid_metadata(data: &Metadata) -> bool {
	data.len() <= 20
		&& data.iter().all(|(key, value)| {
			(1..=100).contains(&key.len())
				&& key
					.bytes()
					.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
				&& (value.is_number()
					|| value
						.as_str()
						.is_some_and(|text| text.encode_utf16().count() <= 255))
		})
}
