//! Durable inbox concurrency, transaction rollback and authorization contracts.

#[path = "../../testing/mod.rs"]
mod support;

use db3_app::auth::{Auth, AuthOptions, TokenOptions};
use db3_app::in_app::*;
use db3_app::security::{ScryptOptions, ScryptPasswordHash};
use std::sync::{Arc, Mutex};
use support::{with_database, TestResult};

/// Configures the real auth service with inexpensive actual scrypt derivation for fixtures.
fn auth(database: db3_app::db::Database) -> Arc<Auth> {
	Arc::new(
		Auth::new(
			database,
			AuthOptions::default(),
			Arc::new(
				ScryptPasswordHash::new(ScryptOptions {
					cost: 1024,
					block_size: 1,
					..ScryptOptions::default()
				})
				.unwrap(),
			),
		)
		.unwrap(),
	)
}
/// Creates trusted message content with independent banner metadata.
fn message() -> InAppMessage {
	InAppMessage {
		title: " Report ready ".into(),
		body: " Your report is ready. ".into(),
		presentation: Presentation::Banner,
		..InAppMessage::default()
	}
}
/// Supplies stable retry identity within the account scope.
fn options() -> SendOptions {
	SendOptions {
		scope: Scope::account(),
		kind: "report.ready".into(),
		key: Some("report:1".into()),
		subject: None,
	}
}

/// Tracks post-commit changes without contacting any real browser or messaging provider.
struct Changes(Mutex<Vec<String>>);
impl InboxChanged for Changes {
	/// Records the invalidated account identity only after accepted SQL commits.
	fn changed(&self, user_id: String) -> ChangedFuture<'_> {
		Box::pin(async move {
			self.0.lock().unwrap().push(user_id);
			Ok(())
		})
	}
}

/// Serializes concurrent retries, rejects changed content and rolls back complete conflicting batches.
#[tokio::test]
async fn deduplicates_atomic_batches_and_emits_only_committed_changes() -> TestResult {
	with_database("inapp_accept", |database| async move {
		let auth = auth(database.clone());
		auth.install_schema().await?;
		let ada = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?
			.user;
		let grace = auth
			.register_with_password(
				"Grace",
				"grace@example.com",
				"correct password two",
				TokenOptions::default(),
			)
			.await?
			.user;
		let changes = Arc::new(Changes(Mutex::new(vec![])));
		let inbox = InApp::new(
			auth.clone(),
			InAppOptions {
				changed: Some(changes.clone()),
				..InAppOptions::default()
			},
		);
		inbox.install_schema().await?;
		let ids = vec![ada.id.clone(), ada.id.clone()];
		let (left, right) = tokio::join!(
			inbox.send(&ids, message(), options()),
			inbox.send(&ids, message(), options())
		);
		let left = left?;
		let right = right?;
		assert_eq!(left[0].id, right[0].id);
		assert_ne!(left[0].status, right[0].status);
		assert_eq!(changes.0.lock().unwrap().len(), 1);
		assert!(inbox.is_unread(&left[0].id).await?);
		let mut different = message();
		different.body = "Changed content".into();
		// Catch the conflict in a caller transaction and still commit the caller's work.
		let mut caught_conflict = database.pool().begin().await?;
		assert!(matches!(
			inbox
				.send_in_transaction(
					&mut caught_conflict,
					&[grace.id.clone(), ada.id.clone()],
					different,
					options()
				)
				.await,
			Err(InAppError::Conflict)
		));
		caught_conflict.commit().await?;
		let (grace_count,): (i64,) =
			sqlx::query_as("SELECT COUNT(*) FROM in_app_messages WHERE user_id=?")
				.bind(&grace.id)
				.fetch_one(database.pool())
				.await?;
		assert_eq!(grace_count, 0);
		let mut transaction = database.pool().begin().await?;
		let pending = inbox
			.send_in_transaction(
				&mut transaction,
				std::slice::from_ref(&grace.id),
				message(),
				options(),
			)
			.await?;
		transaction.rollback().await?;
		drop(pending);
		assert_eq!(changes.0.lock().unwrap().len(), 1);
		let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM in_app_messages")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(count, 1);
		Ok(())
	})
	.await
}

/// Keeps read, dismissal and archive state independent and isolates authenticated accounts.
#[tokio::test]
async fn inbox_state_and_pagination_are_owned_and_independent() -> TestResult {
	with_database("inapp_state", |database| async move {
		let auth = auth(database.clone());
		auth.install_schema().await?;
		let ada = auth
			.register_with_password(
				"Ada",
				"ada@example.com",
				"correct password one",
				TokenOptions::default(),
			)
			.await?
			.user;
		let grace = auth
			.register_with_password(
				"Grace",
				"grace@example.com",
				"correct password two",
				TokenOptions::default(),
			)
			.await?
			.user;
		let inbox = InApp::new(auth.clone(), InAppOptions::default());
		inbox.install_schema().await?;
		assert!(matches!(
			inbox.inbox(InboxQuery::default()).await,
			Err(InAppError::Unauthenticated)
		));
		let first = inbox
			.send(std::slice::from_ref(&ada.id), message(), options())
			.await?[0]
			.id
			.clone();
		let mut second_options = options();
		second_options.key = Some("report:2".into());
		let second = inbox
			.send(std::slice::from_ref(&ada.id), message(), second_options)
			.await?[0]
			.id
			.clone();
		auth.run_with_user(ada.clone(), async {
			let page = inbox
				.inbox(InboxQuery {
					limit: 1,
					..InboxQuery::default()
				})
				.await?;
			assert_eq!(page.items.len(), 1);
			assert_eq!(page.unread_count, 2);
			assert!(page.next_before.is_some());
			inbox
				.update(&first, Transition::Dismiss, Scope::account())
				.await?;
			assert_eq!(
				inbox
					.inbox(InboxQuery {
						banners: true,
						..InboxQuery::default()
					})
					.await?
					.items
					.len(),
				1
			);
			assert_eq!(inbox.inbox(InboxQuery::default()).await?.unread_count, 2);
			inbox
				.update(&first, Transition::Read, Scope::account())
				.await?;
			assert!(!inbox.is_unread(&first).await?);
			assert_eq!(inbox.inbox(InboxQuery::default()).await?.unread_count, 1);
			inbox
				.update(&first, Transition::Unread, Scope::account())
				.await?;
			inbox
				.update(&second, Transition::Archive, Scope::account())
				.await?;
			let page = inbox.inbox(InboxQuery::default()).await?;
			assert_eq!(page.items.len(), 1);
			assert_eq!(page.unread_count, 1);
			Ok::<_, InAppError>(())
		})
		.await?;
		auth.run_with_user(grace, async {
			assert!(inbox.inbox(InboxQuery::default()).await?.items.is_empty());
			assert!(matches!(
				inbox
					.update(&first, Transition::Read, Scope::account())
					.await,
				Err(InAppError::NotFound)
			));
			Ok::<_, InAppError>(())
		})
		.await?;
		assert!(matches!(
			inbox
				.send(
					std::slice::from_ref(&ada.id),
					message(),
					SendOptions {
						scope: Scope::named("organization", "org"),
						..options()
					}
				)
				.await,
			Err(InAppError::Forbidden)
		));
		let mut dangerous = message();
		dangerous.action = Some(Action {
			label: "Open".into(),
			href: "javascript:alert(1)".into(),
		});
		assert!(matches!(
			inbox
				.send(std::slice::from_ref(&ada.id), dangerous, options())
				.await,
			Err(InAppError::Invalid)
		));
		Ok(())
	})
	.await
}

/// Adds subject support to an existing inbox while preserving its stored content and retry identity.
#[tokio::test]
async fn upgrades_existing_inbox_and_keeps_retry_identity() -> TestResult {
	with_database("inapp_upgrade", |database| async move {
		let auth = auth(database.clone());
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
		let inbox = InApp::new(auth.clone(), InAppOptions::default());
		inbox.install_schema().await?;
		let recipients = std::slice::from_ref(&user.id);
		let original = inbox.send(recipients, message(), options()).await?;
		sqlx::query(
			"ALTER TABLE in_app_messages DROP INDEX in_app_recipient_subject, DROP COLUMN subject",
		)
		.execute(database.pool())
		.await?;
		inbox.install_schema().await?;
		inbox.install_schema().await?;
		let repeat = inbox.send(recipients, message(), options()).await?;
		assert_eq!(repeat[0].status, AcceptanceStatus::Existing);
		assert_eq!(repeat[0].id, original[0].id);
		let mut next = options();
		next.key = Some("report:2".into());
		next.subject = Some("report:2".into());
		let new = inbox.send(recipients, message(), next).await?;
		auth.run_with_user(user, async {
			let page = inbox.inbox(InboxQuery::default()).await?;
			let preserved = page
				.items
				.iter()
				.find(|item| item.id == original[0].id)
				.unwrap();
			assert_eq!(preserved.subject, None);
			assert_eq!(preserved.message.title, "Report ready");
			assert_eq!(inbox.read_subject("report:2", Scope::account()).await?, 1);
			assert!(!inbox.is_unread(&new[0].id).await?);
			assert!(inbox.is_unread(&original[0].id).await?);
			Ok::<_, InAppError>(())
		})
		.await?;
		Ok(())
	})
	.await
}
