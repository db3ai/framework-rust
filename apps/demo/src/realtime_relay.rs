//! Private publication for Notes previews and AI execution across web and worker roles.

use super::{DemoApplication, DemoResult, DemoServices};
use db3_app::ai::{ConversationUpdate, ConversationUpdateEvent, ConversationView};
use db3_app::apps::RuntimeSession;
use db3_app::queue::Cancellation;
use db3_app::websocket::{RemotePublisher, SocketOptions, WebSockets};
use db3_app::App;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

pub(super) const PUBLISH_PATH: &str = "/_internal/realtime/publish";
pub(super) const QUEUE_PATH: &str = "/_internal/realtime/queue";

/// Runtime-only service credentials and the dedicated worker's unmounted WebSocket service.
pub(super) struct NotesRealtimeRelay {
	pub token: String,
	pub publisher: Option<Arc<WebSockets>>,
	pub queue_shutdown: Cancellation,
}

impl DemoApplication {
	/// Sets up private publication before building the router or starting a preview worker.
	pub fn configure_realtime_relay(&self, token: &str, target: Option<&str>) -> DemoResult {
		if !(32..=256).contains(&token.len())
			|| !token
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
		{
			return Err(
				"the Notes realtime relay requires a 32 to 256 character URL-safe service token"
					.into(),
			);
		}
		let publisher = target
			.map(|url| {
				WebSockets::new(
					Arc::clone(&self.services.auth),
					SocketOptions {
						remote_publish: Some(RemotePublisher {
							url: url.into(),
							token: token.into(),
							timeout: Duration::from_secs(5),
						}),
						..SocketOptions::default()
					},
				)
			})
			.transpose()?;
		if let Some(target) = target {
			configure_queue_sender(&self.runtime, target, token)?;
		}
		self.services
			.realtime_relay
			.set(NotesRealtimeRelay {
				token: token.into(),
				publisher,
				queue_shutdown: Cancellation::new(),
			})
			.map_err(|_| "the Notes realtime relay is already configured")?;
		Ok(())
	}
}

/// Attaches the queue sender to a short-lived CLI producer that has a relay target.
pub(super) fn configure_queue_producer(runtime: &RuntimeSession) -> DemoResult {
	let target = std::env::var("DB3_NOTES_REALTIME_URL").unwrap_or_default();
	if !target.trim().is_empty() {
		let token = std::env::var("DB3_NOTES_REALTIME_TOKEN").unwrap_or_default();
		configure_queue_sender(runtime, target.trim(), token.trim())?;
	}
	Ok(())
}

/// Reuses the authenticated Notes relay origin and selects its dedicated data-free endpoint.
fn configure_queue_sender(runtime: &RuntimeSession, target: &str, token: &str) -> DemoResult {
	let url = url::Url::parse(target).map_err(|_| "the Notes realtime relay URL is invalid")?;
	if url.query().is_some()
		|| url.fragment().is_some()
		|| !url.username().is_empty()
		|| url.password().is_some()
	{
		return Err("the Notes realtime relay URL is invalid".into());
	}
	let queue = url
		.join("queue")
		.map_err(|_| "the Notes queue relay URL is invalid")?;
	runtime
		.queue_wakeups()
		.configure_remote(queue.as_str(), token, || {
			eprintln!("Notes queue notification was unavailable. The delivery is retained.");
		})?;
	Ok(())
}

/// Relays ordered, bounded conversation updates through the configured host transport.
pub(super) fn publish_conversation_updates(
	host: &App,
	services: &Arc<DemoServices>,
	mut updates: broadcast::Receiver<ConversationUpdate>,
) -> DemoResult {
	let services = Arc::downgrade(services);
	let task = tokio::spawn(async move {
		loop {
			let update = match updates.recv().await {
				Ok(update) => update,
				Err(broadcast::error::RecvError::Lagged(_)) => continue,
				Err(broadcast::error::RecvError::Closed) => break,
			};
			let Some(services) = services.upgrade() else {
				break;
			};
			let publisher = services
				.realtime_relay
				.get()
				.and_then(|relay| relay.publisher.as_ref())
				.or_else(|| services.sockets.get());
			if let Some(publisher) = publisher {
				publish_conversation(publisher, update).await;
			}
		}
	});
	host.on_close(move || async move {
		task.abort();
		let _ = task.await;
		Ok(())
	})?;
	Ok(())
}

/// Projects the same saved-state events to both views and text to the transcript view only.
async fn publish_conversation(publisher: &Arc<WebSockets>, mut update: ConversationUpdate) {
	for (suffix, view) in [
		("conversation", ConversationView::Conversation),
		("status", ConversationView::Status),
	] {
		if view == ConversationView::Status
			&& matches!(&update.event, ConversationUpdateEvent::TextDelta { .. })
		{
			break;
		}
		update.view = view;
		let channel = format!("ai:conversation:{}:{suffix}", update.conversation_id);
		if let Ok(value) = serde_json::to_value(&update) {
			let _ = tokio::time::timeout(
				Duration::from_secs(1),
				publisher.publish(&channel, "updates", value),
			)
			.await;
		}
	}
}
