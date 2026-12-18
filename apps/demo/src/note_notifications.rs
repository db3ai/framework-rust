//! Opt-in Notes notification delivery using a private development outbox.

use std::sync::Arc;

use db3_app::ai::{ATTENTION_NOTIFICATION_TYPE, AttentionEvent, AttentionTarget, ConversationAttentionNotification};
use db3_app::apps::{AppPath, JobDefinition};
use db3_app::auth::Identity;
use db3_app::http::{Method, Request, Response, Router};
use db3_app::in_app::{InAppError, InAppMessage, Presentation, Scope};
use db3_app::mail::{Mail, MailAddress, MailMessage};
use db3_app::notifications::{
	ComposedNotification, DurableNotificationError, DurableNotificationOptions,
	DurableNotifications, Notification, NotificationChannel, NotificationLevel, Notifications,
	Recipient, FOLLOW_UP_JOB,
};
use db3_app::queue::JobOutcome;
#[cfg(feature = "web-push")]
use db3_app::{
	notifications::{PushDriver, PushMessage},
	push::Push,
};
use serde::Deserialize;
use serde_json::json;

use super::provider_routes::{error, response};
use super::{note_routes, DemoResult, DemoServices};

const KIND: &str = "notes.review-follow-up";
const TITLE: &str = "Review your note";
const BODY: &str = "Open Notes to review the saved note.";

/// Channels and their durable worker configured before admitting any work.
pub(super) struct ConfiguredDelivery {
	service: DurableNotifications,
	mail: bool,
	#[cfg(feature = "web-push")]
	browser: Option<Arc<Push>>,
}

/// Enables the selected transports before admitting notifications or serving routes.
pub(super) fn configure(
	services: &DemoServices,
	sender: Option<Mail>,
	#[cfg(feature = "web-push")] browser: Option<Arc<Push>>,
) -> DemoResult {
	let mail = sender.is_some();
	let services_for_delivery = if let Some(sender) = sender {
		Notifications::new(
			services.auth.clone(),
			services.inbox.clone(),
			Arc::new(sender),
		)
	} else {
		services.notifications.as_ref().clone()
	};
	let mut options = DurableNotificationOptions {
		without_content: [KIND.to_owned(), ATTENTION_NOTIFICATION_TYPE.to_owned()].into(),
		..Default::default()
	};
	let mut channels = vec![NotificationChannel::InApp];
	if mail {
		channels.push(NotificationChannel::Mail);
	}
	#[cfg(feature = "web-push")]
	if let Some(push) = &browser {
		channels.push(NotificationChannel::Custom("push"));
		options
			.drivers
			.insert("push", Arc::new(PushDriver(push.clone())));
	}
	options.channels = Some(channels);
	let service = DurableNotifications::new(services_for_delivery, AppPath::new("demo")?, options)?;
	services
		.notification_delivery
		.set(ConfiguredDelivery {
			service,
			mail,
			#[cfg(feature = "web-push")]
			browser,
		})
		.map_err(|_| "Notes notification transport is already configured".into())
}

/// Sends committed conversation attention through the same configured inbox and follow-up worker.
pub(super) async fn deliver_attention(
	services: &DemoServices,
	event: AttentionEvent,
	recipient: Recipient,
	mut target: AttentionTarget,
) -> DemoResult {
	if let Some(configured) = services.notification_delivery.get() {
		let queue = services.queue()?;
		let notification = ConversationAttentionNotification::new(event, target);
		configured.service.send(&queue, &[recipient], &notification).await?;
	} else {
		target.mail_url = None;
		target.push = false;
		let notification = ConversationAttentionNotification::new(event, target);
		services.notifications.send(&[recipient], &notification).await?;
	}
	Ok(())
}

/// Retrieves the app-owned push service for its account settings.
#[cfg(feature = "web-push")]
pub(super) fn web_push(services: &DemoServices) -> Option<Arc<Push>> {
	services.notification_delivery.get()?.browser.clone()
}

/// Registers the release-owned handler and uses the file transport configured for its role.
pub(super) fn job(services: Arc<DemoServices>) -> JobDefinition {
	JobDefinition::new(FOLLOW_UP_JOB, 1).handle(move |context| {
		let services = services.clone();
		async move {
			match services.notification_delivery.get() {
				Some(configured) => configured.service.handle_job(context).await,
				None => JobOutcome::Retry("the Notes notification transport is unavailable".into()),
			}
		}
	})
}

/// Fixed demo input. The authenticated session supplies the only recipient.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReviewNotification {
	note_id: String,
	#[serde(default)]
	important: bool,
}

impl Notification for ReviewNotification {
	/// Identifies this notification class in the delivery history.
	fn kind(&self) -> &str {
		KIND
	}
	/// Pairs the inbox item with the configured unread-gated channels.
	fn via(&self, _user: &Identity) -> Vec<NotificationChannel> {
		vec![
			NotificationChannel::InApp,
			NotificationChannel::Mail,
			#[cfg(feature = "web-push")]
			NotificationChannel::Custom("push"),
		]
	}
	/// Applies current ownership of the selected saved note.
	fn scope(&self, _user: &Identity) -> Scope {
		Scope::named("note", &self.note_id)
	}
	/// Deduplicates one occurrence per note for the current reader.
	fn key(&self, _user: &Identity) -> Option<String> {
		Some(self.note_id.clone())
	}
	/// Lets opening the note mark every matching notice read.
	fn subject(&self, _user: &Identity) -> Option<String> {
		Some(format!("note:{}", self.note_id))
	}
	/// Lets this occurrence reach a recipient who selected important-only delivery.
	fn important(&self, _user: &Identity) -> bool {
		self.important
	}
	/// Stores the fixed copy in the scoped inbox.
	fn to_in_app(&self, _user: &Identity) -> Option<InAppMessage> {
		Some(InAppMessage {
			title: TITLE.into(),
			body: BODY.into(),
			presentation: Presentation::Inbox,
			context: Some([("app".into(), "notes".into())].into()),
			..InAppMessage::default()
		})
	}
	/// Renders mail addressed to the canonical account.
	fn to_mail(&self, user: &Identity) -> Option<MailMessage> {
		Some(review_mail(user.email.clone()))
	}
	/// Provides fixed browser copy and uses the accepted inbox subject as the device tag.
	#[cfg(feature = "web-push")]
	fn to_push(&self, _user: &Identity) -> Option<PushMessage> {
		Some(PushMessage {
			content: db3_app::push::Message {
				title: TITLE.into(),
				body: BODY.into(),
				href: Some("/".into()),
				tag: None,
			},
			options: Default::default(),
		})
	}
}

/// The signed-in user's requested global notification preference.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preference {
	level: NotificationLevel,
}

/// A one-off review request whose destination comes from the current account.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DirectReview {
	note_id: String,
}

/// One of the narrow operations exposed by the configured development demo.
#[derive(Clone, Copy)]
enum Action {
	History,
	Preference,
	Publish,
	Direct,
}

/// Mounts the demo with session and exact-origin checks on the application's existing router.
pub(super) fn mount(router: &mut Router, services: &Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path, action) in [
		(Method::Get, "/api/notifications", Action::History),
		(
			Method::Put,
			"/api/notifications/preference",
			Action::Preference,
		),
		(Method::Post, "/api/notifications/demo", Action::Publish),
		(Method::Post, "/api/notifications/direct", Action::Direct),
	] {
		if matches!(action, Action::Direct)
			&& !services
				.notification_delivery
				.get()
				.is_some_and(|configured| configured.mail)
		{
			continue;
		}
		let services = services.clone();
		let origin = origin.to_owned();
		router.route(method, path, move |request, _| {
			let services = services.clone();
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let user = match services.viewer(&request).await {
					Ok(Some(user)) => user,
					Ok(None) => return Ok(error(401, "Please sign in.")),
					Err(_) => return Ok(error(500, "Notifications are unavailable.")),
				};
				Ok(handle(&services, user, action, request)
					.await
					.unwrap_or_else(deny))
			}
		})?;
	}
	Ok(())
}

/// Runs the selected operation and projects recipient-safe status fields.
async fn handle(
	services: &DemoServices,
	user: Identity,
	action: Action,
	request: Request,
) -> Result<Response, DurableNotificationError> {
	let service = services
		.notification_delivery
		.get()
		.map(|configured| &configured.service)
		.ok_or(DurableNotificationError::Invalid)?;
	match action {
		Action::History => {
			let level = service.level(&user.id).await?;
			let records: Vec<_> = service
				.history(&user.id, KIND, 100)
				.await?
				.into_iter()
				.map(|record| {
					json!({
						"id":record.id, "channel":record.channel, "status":record.status,
						"inAppId":record.in_app_id, "reference":record.reference,
					})
				})
				.collect();
			Ok(response(200, json!({"level":level,"records":records})))
		}
		Action::Preference => {
			let input: Preference = serde_json::from_slice(&request.body)
				.map_err(|_| DurableNotificationError::Invalid)?;
			let level = service.set_level(&user.id, input.level).await?;
			Ok(response(200, json!({"level":level})))
		}
		Action::Publish => {
			let input: ReviewNotification = serde_json::from_slice(&request.body)
				.map_err(|_| DurableNotificationError::Invalid)?;
			validate_note_id(&input.note_id)?;
			let queue = services
				.queue()
				.map_err(|_| DurableNotificationError::Delivery)?;
			let mut receipts = service
				.send(&queue, &[Recipient::Id(user.id)], &input)
				.await?;
			let receipt = receipts.pop().ok_or(DurableNotificationError::Invalid)?;
			Ok(response(202, json!(receipt)))
		}
		Action::Direct => {
			let input: DirectReview = serde_json::from_slice(&request.body)
				.map_err(|_| DurableNotificationError::Invalid)?;
			validate_note_id(&input.note_id)?;
			if note_routes::find(services, &user.id, &input.note_id)
				.await
				.map_err(|_| DurableNotificationError::Delivery)?
				.is_none()
			{
				return Err(DurableNotificationError::InApp(InAppError::Forbidden));
			}
			let mut message = review_mail(user.email);
			message.idempotency_key = Some(format!("notes/direct/{}", input.note_id));
			let receipt = service
				.send_record(ComposedNotification {
					user_id: user.id,
					kind: KIND.into(),
					key: Some(format!("direct:{}", input.note_id)),
					channel: "mail".into(),
					address: None,
					message: serde_json::to_value(message)
						.map_err(|_| DurableNotificationError::Invalid)?,
				})
				.await?;
			Ok(response(
				201,
				json!({
					"id": receipt.id, "reference": receipt.outcome.get("id"), "status": "sent",
				}),
			))
		}
	}
}

/// Validates the canonical ULID used by the note scope and the application retry key.
fn validate_note_id(value: &str) -> Result<(), DurableNotificationError> {
	if value.len() == 26 && ulid::Ulid::from_string(value).is_ok_and(|id| id.to_string() == value) {
		Ok(())
	} else {
		Err(DurableNotificationError::Invalid)
	}
}

/// Renders the fixed review copy shared by scheduled and direct notifications.
fn review_mail(recipient: String) -> MailMessage {
	MailMessage {
		to: vec![MailAddress::Address(recipient)],
		subject: TITLE.into(),
		text: Some(BODY.into()),
		..Default::default()
	}
}

/// Maps caller errors while keeping storage and driver diagnostics private.
fn deny(failure: DurableNotificationError) -> Response {
	match failure {
		DurableNotificationError::Invalid
		| DurableNotificationError::InApp(InAppError::Invalid) => {
			error(400, "Invalid notification input.")
		}
		DurableNotificationError::InApp(InAppError::Forbidden) => {
			error(403, "Notification scope is unavailable.")
		}
		DurableNotificationError::InApp(InAppError::Conflict) => {
			error(409, "This notification key already has different content.")
		}
		DurableNotificationError::Mail(_) => error(502, "Notification delivery failed."),
		_ => error(500, "Notifications are unavailable."),
	}
}
