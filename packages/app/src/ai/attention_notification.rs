//! Notification presentation for a committed conversation occurrence.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::auth::Identity;
use crate::in_app::{Action, InAppMessage, Presentation, Scope, Severity};
use crate::mail::{MailAddress, MailMessage};
#[cfg(feature = "web-push")]
use crate::notifications::PushMessage;
use crate::notifications::{Notification, NotificationChannel};

use super::{AttentionEvent, AttentionKind, AttentionSummary, AttentionUrgency};

/// The shared notification type for a conversation occurrence.
pub const ATTENTION_NOTIFICATION_TYPE: &str = "ai.conversation";

/// Correlates unread notices with one authorized conversation.
pub fn conversation_subject(id: &str) -> String {
	format!("{ATTENTION_NOTIFICATION_TYPE}:{id}")
}

/// App-owned destination, channel selection and presentation.
pub struct AttentionTarget {
	pub scope: Scope,
	pub href: String,
	pub mail_url: Option<String>,
	pub push: bool,
	pub name: Option<String>,
	pub title: Option<String>,
	pub icon: Option<String>,
	pub context: Option<BTreeMap<String, String>>,
}

/// Delay before sending an external channel while the inbox item is unread.
pub struct AttentionHolds {
	pub push: Duration,
	pub urgent_push: Duration,
	pub mail: Duration,
	pub urgent_mail: Duration,
}

impl Default for AttentionHolds {
	/// Uses the framework's ordinary and urgent hold times for conversation notices.
	fn default() -> Self {
		Self {
			push: Duration::from_secs(15),
			urgent_push: Duration::from_secs(5),
			mail: Duration::from_secs(600),
			urgent_mail: Duration::from_secs(60),
		}
	}
}

/// Renders an authorized event for the framework notification coordinator.
pub struct ConversationAttentionNotification {
	event: AttentionEvent,
	target: AttentionTarget,
	holds: AttentionHolds,
}

impl ConversationAttentionNotification {
	/// Binds a committed event to the destination selected by the host.
	pub fn new(event: AttentionEvent, target: AttentionTarget) -> Self {
		Self {
			event,
			target,
			holds: AttentionHolds::default(),
		}
	}

	/// Configures the host's explicit unread holds.
	pub fn with_holds(mut self, holds: AttentionHolds) -> Self {
		self.holds = holds;
		self
	}

	/// Formats the assistant name and the saved conversation title.
	fn title(&self) -> String {
		let name = self
			.target
			.name
			.as_deref()
			.map(str::trim)
			.filter(|name| !name.is_empty())
			.unwrap_or("AI");
		let chat = self
			.target
			.title
			.as_deref()
			.map(str::trim)
			.filter(|title| !title.is_empty())
			.unwrap_or("Chat");
		let prefix = self
			.target
			.icon
			.as_deref()
			.filter(|icon| !icon.is_empty())
			.map(|icon| format!("{icon} "))
			.unwrap_or_default();
		limit_text(&format!("{prefix}{name}: {chat}"), 255)
	}

	/// Returns the saved note or the shared default for this occurrence.
	fn body(&self) -> String {
		let AttentionSummary { note, kind, .. } = &self.event.attention.summary;
		if let Some(note) = note
			.as_deref()
			.map(str::trim)
			.filter(|note| !note.is_empty())
		{
			return limit_text(note, 1000);
		}
		match kind {
			AttentionKind::Completed => "Finished. Open the chat to review what it did.",
			AttentionKind::Input => "Needs your input to carry on.",
			AttentionKind::Approval => "Waiting for your approval.",
			AttentionKind::Failed => "Stopped with an error.",
			AttentionKind::Blocked => "Is blocked and needs you.",
		}
		.into()
	}
}

impl Notification for ConversationAttentionNotification {
	/// Identifies the notification in inbox and delivery records.
	fn kind(&self) -> &str {
		ATTENTION_NOTIFICATION_TYPE
	}

	/// Selects the host's enabled channels for this recipient.
	fn via(&self, _user: &Identity) -> Vec<NotificationChannel> {
		let mut channels = vec![NotificationChannel::InApp];
		if self.target.mail_url.is_some() {
			channels.push(NotificationChannel::Mail);
		}
		#[cfg(feature = "web-push")]
		if self.target.push {
			channels.push(NotificationChannel::Custom("push"));
		}
		channels
	}

	/// Keeps the notice within the authorized application scope.
	fn scope(&self, _user: &Identity) -> Scope {
		self.target.scope.clone()
	}

	/// Uses the stable occurrence ID to deduplicate recipient delivery.
	fn key(&self, _user: &Identity) -> Option<String> {
		Some(self.event.attention.summary.id.clone())
	}

	/// Lets opening the conversation acknowledge its own inbox notices.
	fn subject(&self, _user: &Identity) -> Option<String> {
		Some(conversation_subject(&self.event.conversation_id))
	}

	/// Applies the user's important-only preference to events that need a response.
	fn important(&self, _user: &Identity) -> bool {
		let summary = &self.event.attention.summary;
		summary.urgency == AttentionUrgency::Urgent || summary.kind != AttentionKind::Completed
	}

	/// Uses a shorter unread hold for an explicitly urgent occurrence.
	fn hold_until_unread(&self, channel: NotificationChannel, _user: &Identity) -> Duration {
		let urgent = self.event.attention.summary.urgency == AttentionUrgency::Urgent;
		match (channel, urgent) {
			(NotificationChannel::Custom("push"), false) => self.holds.push,
			(NotificationChannel::Custom("push"), true) => self.holds.urgent_push,
			(NotificationChannel::Mail, false) => self.holds.mail,
			(NotificationChannel::Mail, true) => self.holds.urgent_mail,
			_ => Duration::ZERO,
		}
	}

	/// Renders a private inbox item with a link to the current conversation.
	fn to_in_app(&self, user: &Identity) -> Option<InAppMessage> {
		Some(InAppMessage {
			title: self.title(),
			body: self.body(),
			severity: if self.event.attention.summary.kind == AttentionKind::Failed {
				Severity::Error
			} else if self.important(user) {
				Severity::Warning
			} else {
				Severity::Success
			},
			presentation: Presentation::Inbox,
			action: Some(Action {
				label: "Open chat".into(),
				href: self.target.href.clone(),
			}),
			context: self.target.context.clone(),
			..Default::default()
		})
	}

	/// Renders a plain-text message with the application's canonical URL.
	fn to_mail(&self, user: &Identity) -> Option<MailMessage> {
		Some(MailMessage {
			to: vec![MailAddress::Address(user.email.clone())],
			subject: self.title(),
			text: Some(format!(
				"{}\n\nOpen the chat: {}",
				self.body(),
				self.target.mail_url.as_deref()?
			)),
			..Default::default()
		})
	}

	/// Uses a stable conversation tag and the occurrence's delivery urgency.
	#[cfg(feature = "web-push")]
	fn to_push(&self, _user: &Identity) -> Option<PushMessage> {
		let urgency = if self.event.attention.summary.urgency == AttentionUrgency::Urgent {
			"high"
		} else {
			"normal"
		};
		Some(PushMessage {
			content: crate::push::Message {
				title: self.title(),
				body: self.body(),
				href: Some(self.target.href.clone()),
				tag: Some(conversation_subject(&self.event.conversation_id)),
			},
			options: crate::push::SendOptions {
				urgency: Some(urgency.into()),
				..Default::default()
			},
		})
	}
}

/// Limits the recipient-facing string without splitting a Unicode character.
fn limit_text(value: &str, limit: usize) -> String {
	let mut remaining = limit;
	for (index, character) in value.char_indices() {
		if let Some(length) = remaining.checked_sub(character.len_utf16()) {
			remaining = length;
		} else {
			return value[..index].into();
		}
	}
	value.into()
}
