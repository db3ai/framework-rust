//! Actual identity/inbox persistence with simulated external mail delivery only.

#[path = "../../testing/mod.rs"]
mod support;

use db3_app::apps::{AppDefinition, AppManager, AppManifest, AppPath, Apps};
use db3_app::auth::{Auth, AuthOptions, Identity, TokenOptions};
use db3_app::db::{migrations::MigrationPolicy, Database};
use db3_app::in_app::{AcceptanceStatus, InApp, InAppMessage, InAppOptions};
use db3_app::mail::{
	Mail, MailAddress, MailDelivery, MailError, MailFuture, MailMessage, MailTransport,
	ResolvedMailMessage,
};
use db3_app::notifications::*;
use db3_app::queue::{Queue, Worker, WorkerOptions};
use db3_app::security::{ScryptOptions, ScryptPasswordHash};
use db3_app::{App, AppOptions};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use support::{with_database, TestResult};

/// Configures real fixture identities and keeps password derivation inexpensive for a disposable database.
fn fixture_auth(database: Database) -> Arc<Auth> {
	let options = ScryptOptions {
		cost: 1024,
		block_size: 1,
		..Default::default()
	};
	let passwords = Arc::new(ScryptPasswordHash::new(options).unwrap());
	Arc::new(Auth::new(database, AuthOptions::default(), passwords).unwrap())
}

/// Captures provider-normalized requests while simulating the permitted external delivery boundary.
#[derive(Default)]
struct RecordingMail {
	fail: AtomicBool,
	requests: Mutex<Vec<ResolvedMailMessage>>,
}
impl MailTransport for RecordingMail {
	/// Returns provider acceptance or one configured refusal without contacting real recipients.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_> {
		Box::pin(async move {
			self.requests.lock().unwrap().push(message.clone());
			if self.fail.load(Ordering::SeqCst) {
				return Err(MailError::Transport);
			}
			Ok(MailDelivery {
				id: "accepted".into(),
				transport: "fixture".into(),
				accepted: message.to.iter().map(MailAddress::email).collect(),
				rejected: vec![],
				path: None,
			})
		})
	}
}

/// Renders pure business data for both delivery channels.
struct ReportReady;
impl Notification for ReportReady {
	/// Uses a stable application-owned notification type.
	fn kind(&self) -> &str {
		"report.ready"
	}
	/// Exercises channel deduplication as well as the ordinary selected channels.
	fn via(&self, _: &Identity) -> Vec<NotificationChannel> {
		vec![
			NotificationChannel::InApp,
			NotificationChannel::Mail,
			NotificationChannel::Mail,
		]
	}
	/// Identifies the same business occurrence across retry attempts.
	fn key(&self, _: &Identity) -> Option<String> {
		Some("report:1".into())
	}
	/// Supplies durable inbox content without performing side effects.
	fn to_in_app(&self, _: &Identity) -> Option<InAppMessage> {
		Some(InAppMessage {
			title: "Ready".into(),
			body: "Report ready".into(),
			..InAppMessage::default()
		})
	}
	/// Renders provider-neutral mail addressed to the canonical resolved user.
	fn to_mail(&self, user: &Identity) -> Option<MailMessage> {
		Some(MailMessage {
			to: vec![MailAddress::Address(user.email.clone())],
			subject: "Ready".into(),
			text: Some("Report ready".into()),
			..MailMessage::default()
		})
	}
}

/// Pre-resolves recipients and preserves accepted inbox outcomes across retryable provider failure.
#[tokio::test]
async fn resolves_audience_before_delivery_and_preserves_channel_retry_identity() -> TestResult {
	with_database("notifications", |database| async move {
		let auth = fixture_auth(database.clone());
		auth.install_schema().await?;
		let user = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?
			.user;
		let inbox = Arc::new(InApp::new(auth.clone(), InAppOptions::default()));
		inbox.install_schema().await?;
		let transport = Arc::new(RecordingMail::default());
		let mail = Arc::new(Mail::new(
			"sender@example.invalid".into(),
			transport.clone(),
		));
		let notifications = Notifications::new(auth.clone(), inbox, mail);
		assert!(matches!(
			notifications
				.send(
					&[
						Recipient::User(user.clone()),
						Recipient::Id("missing".into())
					],
					&ReportReady
				)
				.await,
			Err(NotificationError::RecipientUnavailable)
		));
		assert!(transport.requests.lock().unwrap().is_empty());
		let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM in_app_messages")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(count, 0);
		transport.fail.store(true, Ordering::SeqCst);
		let error = notifications
			.send(&[Recipient::User(user.clone())], &ReportReady)
			.await
			.unwrap_err();
		match error {
			NotificationError::Mail { accepted, .. } => assert_eq!(
				accepted[0].in_app.as_ref().unwrap().status,
				AcceptanceStatus::Created
			),
			_ => panic!("expected mail failure after inbox acceptance"),
		}
		transport.fail.store(false, Ordering::SeqCst);
		let accepted = notifications
			.send(
				&[
					Recipient::User(user.clone()),
					Recipient::Id(user.id.clone()),
				],
				&ReportReady,
			)
			.await?;
		assert_eq!(accepted.len(), 1);
		assert_eq!(
			accepted[0].in_app.as_ref().unwrap().status,
			AcceptanceStatus::Existing
		);
		assert!(accepted[0].mail.is_some());
		let requests = transport.requests.lock().unwrap();
		assert_eq!(requests.len(), 2);
		assert_eq!(requests[0].idempotency_key, requests[1].idempotency_key);
		assert_eq!(
			requests[0].idempotency_key.as_deref(),
			Some(mail_delivery_key("report.ready", "report:1", &user.id).as_str())
		);
		Ok(())
	})
	.await
}

/// A provider refusal returns the row to held and a retried occurrence uses the same inbox and provider IDs.
#[tokio::test]
async fn retries_held_delivery_with_the_same_receipt() -> TestResult {
	with_database("notify_retry", |database| async move {
		let auth = fixture_auth(database.clone());
		auth.install_schema().await?;
		let user = auth
			.register_with_password(
				"Ada",
				"ada@example.test",
				"correct password one",
				TokenOptions::default(),
			)
			.await?
			.user;
		let inbox = Arc::new(InApp::new(auth.clone(), InAppOptions::default()));
		inbox.install_schema().await?;
		DurableNotifications::install_schema(&database).await?;
		let transport = Arc::new(RecordingMail::default());
		transport.fail.store(true, Ordering::SeqCst);
		let mail = Arc::new(Mail::new("sender@example.test".into(), transport.clone()));
		let notifications = Arc::new(DurableNotifications::new(
			Notifications::new(auth, inbox, mail),
			AppPath::new("reviews")?,
			DurableNotificationOptions::default(),
		)?);
		let mut app = AppDefinition::new(AppManifest::new("reviews", "Reviews", "1.0.0")?);
		app.jobs.push(notifications.job());
		let manager = AppManager::new(database.clone(), Apps::new(vec![app])?);
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		manager
			.install("reviews", MigrationPolicy::default())
			.await?;
		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(runtime.clone())?;
		let host = Arc::new(App::new(AppOptions::default())?);
		let worker = Worker::new(
			queue.clone(),
			host.clone(),
			runtime.active_apps().job_handlers()?,
			WorkerOptions {
				queues: vec![FOLLOW_UP_QUEUE.into()],
				concurrency: 1,
				..Default::default()
			},
		)?;
		let recipients = [
			Recipient::Id(user.id.clone()),
			Recipient::User(user.clone()),
		];
		let receipts = notifications
			.send(&queue, &recipients, &ReportReady)
			.await?;
		assert_eq!(receipts.len(), 1);
		assert_eq!(receipts[0].channels["mail"], "held");
		assert!(worker.run_once().await?.is_some());
		let refused = notifications.history(&user.id, "report.ready", 10).await?;
		assert_eq!(refused.len(), 2);
		assert!(refused.iter().any(|record| record.channel == "mail"
			&& record.status == "held"
			&& record.error.is_some()));

		transport.fail.store(false, Ordering::SeqCst);
		let retry = notifications
			.send(&queue, &recipients, &ReportReady)
			.await?;
		assert_eq!(
			retry[0].in_app.as_ref().unwrap().id,
			receipts[0].in_app.as_ref().unwrap().id
		);
		assert!(worker.run_once().await?.is_some());
		notifications
			.send(&queue, &recipients, &ReportReady)
			.await?;
		assert!(worker.run_once().await?.is_some());
		let settled = notifications.history(&user.id, "report.ready", 10).await?;
		assert_eq!(settled.len(), 2);
		assert!(settled.iter().any(|record| record.channel == "mail"
			&& record.status == "sent"
			&& record.reference.as_deref() == Some("accepted")));
		{
			let requests = transport.requests.lock().unwrap();
			assert_eq!(requests.len(), 2);
			assert_eq!(requests[0].idempotency_key, requests[1].idempotency_key);
		}
		runtime.close().await?;
		host.close()
			.await
			.map_err(|error| std::io::Error::other(format!("{error:?}")))?;
		Ok(())
	})
	.await
}
