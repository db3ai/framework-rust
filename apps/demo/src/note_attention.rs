//! Notes delivery for the framework's saved conversation attention.

use std::sync::{Arc, Weak};

use db3_app::ai::{
	AiError, AiFuture, AttentionDelivery, AttentionEvent, AttentionTarget, ErrorKind,
};
use db3_app::in_app::Scope;
use db3_app::notifications::Recipient;

use super::{
	conversations::NOTE_ASSISTANT, note_notifications, note_routes, DemoApplication, DemoResult,
	DemoServices,
};

/// Uses the current app services without creating a cycle with the conversation store.
struct NotesAttention {
	services: Weak<DemoServices>,
	origin: Option<url::Url>,
}

impl DemoApplication {
	/// Enables Notes inbox attention and any configured external notification channels.
	pub fn enable_agent_attention(&self, origin: Option<url::Url>) -> DemoResult {
		let store = self
			.services
			.ai
			.store()
			.ok_or("Notes attention requires its saved conversation store")?;
		store.set_attention_delivery(Arc::new(NotesAttention {
			services: Arc::downgrade(&self.services),
			origin,
		}))?;
		Ok(())
	}
}

impl AttentionDelivery for NotesAttention {
	/// Resolves the current note owner before handing off to ordinary notification delivery.
	fn deliver(&self, event: AttentionEvent) -> AiFuture<'_, ()> {
		Box::pin(async move {
			let Some(services) = self.services.upgrade() else {
				return Ok(());
			};
			let (Some(owner), Some(note)) = (event.user.as_ref(), event.scope.as_ref()) else {
				return Ok(());
			};
			if event.agent != NOTE_ASSISTANT || !event.attention.recipients.contains(owner) {
				return Ok(());
			}
			if note_routes::find(&services, owner, note)
				.await
				.map_err(delivery_error)?
				.is_none()
			{
				return Ok(());
			}
			let href = format!(
				"/notes/assistant.html?note={note}&conversation={}",
				event.conversation_id
			);
			let mail_url = self
				.origin
				.as_ref()
				.map(|origin| origin.join(&href).map(|url| url.to_string()))
				.transpose()
				.map_err(delivery_error)?;
			let target = AttentionTarget {
				scope: Scope::named("note", note),
				href,
				mail_url,
				push: true,
				name: Some("Notes assistant".into()),
				title: event.title.clone(),
				icon: event.icon.clone(),
				context: Some([("app".into(), "notes".into())].into()),
			};
			let recipient = Recipient::Id(owner.clone());
			note_notifications::deliver_attention(&services, event, recipient, target)
				.await
				.map_err(delivery_error)
		})
	}
}

/// Preserves the public AI lifecycle when the optional notification cannot be delivered.
fn delivery_error(_failure: impl std::fmt::Display) -> AiError {
	AiError::new(
		ErrorKind::Persistence,
		"Could not deliver Notes conversation attention.",
	)
}
