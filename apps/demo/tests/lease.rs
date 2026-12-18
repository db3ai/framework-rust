//! Actual demo note transitions reject replaced and lock-delayed expired queue attempts.

#[path = "../../../packages/app/src/testing/mod.rs"]
mod support;

use super::{DemoApplication, DemoResult, DemoServices};
use db3_app::apps::AppPath;
use db3_app::db::{Database, Value};
use db3_app::queue::{ClaimedJob, DispatchRequest};
use futures_util::FutureExt;
use serde_json::json;
use sqlx::Row;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use support::{TestDatabase, TestResult};

/// Creates a real model-backed note without dispatching unrelated work or notifications.
async fn note(services: &DemoServices, owner: &str, title: &str) -> DemoResult<String> {
	let mut record = services.model.create(&services.database);
	record
		.set("owner", Value::Text(owner.into()))?
		.set("title", Value::Text(title.into()))?
		.set("body", Value::Text("Actual note body".into()))?
		.save()
		.await?;
	Ok(record.to_json()["id"]
		.as_str()
		.ok_or("note identity missing")?
		.into())
}

/// Dispatches and claims the registered demo job on an isolated named queue.
async fn delivery(
	services: &DemoServices,
	id: &str,
	owner: &str,
	name: &str,
	lease: Duration,
) -> DemoResult<ClaimedJob> {
	let queue = services.queue()?;
	let mut request = DispatchRequest::new(
		AppPath::new("demo")?,
		"demo.summarize",
		1,
		json!({"id":id,"user":owner}),
	);
	request.queue = name.into();
	let accepted = queue.dispatch(request).await?;
	let claimed = queue
		.claim(&[name.into()], lease)
		.await?
		.ok_or("job was not claimed")?;
	assert_eq!(claimed.record.id, accepted);
	Ok(claimed)
}

/// Observes the transition's actual queue lock rather than assuming task scheduling from elapsed time.
async fn wait_for_queue_lock(database: &Database, id: &str) -> TestResult {
	tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			let mut probe = database.pool().begin().await?;
			let result = sqlx::query("SELECT id FROM db3_queue_jobs WHERE id=? FOR UPDATE NOWAIT")
				.bind(id)
				.fetch_one(&mut *probe)
				.await;
			probe.rollback().await?;
			match result {
				Err(error)
					if matches!(
						error
							.as_database_error()
							.and_then(
								|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
							)
							.map(sqlx::mysql::MySqlDatabaseError::number),
						Some(1205 | 3572)
					) =>
				{
					return Ok(())
				}
				Err(error) => {
					return Err::<(), Box<dyn std::error::Error + Send + Sync>>(error.into())
				}
				Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
			}
		}
	})
	.await??;
	Ok(())
}

/// Waits against the database clock while the transition remains blocked by the owned note lock.
async fn wait_for_expiry(database: &Database, id: &str) -> TestResult {
	tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let expired: i64 = sqlx::query_scalar("SELECT lease_until_ms<=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED) FROM db3_queue_jobs WHERE id=?")
				.bind(id).fetch_one(database.pool()).await?;
			if expired != 0 { return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(()); }
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	}).await??;
	Ok(())
}

/// Reads committed status and summary without depending on row decoding through a private model field.
async fn snapshot(services: &DemoServices, id: &str) -> DemoResult<(String, Option<String>)> {
	let row = sqlx::query("SELECT status,summary FROM demo_notes WHERE id=?")
		.bind(id)
		.fetch_one(services.database.pool())
		.await?;
	Ok((row.try_get("status")?, row.try_get("summary")?))
}

/// Old tokens cannot regress ready notes, and a lease expiring during lock wait cannot mutate a note.
#[tokio::test]
async fn note_transitions_fence_replaced_and_lock_delayed_attempts() -> TestResult {
	let fixture = TestDatabase::new("demo_note_lease").await?;
	let directory = std::env::temp_dir().join(format!("db3-demo-lease-test-{}", ulid::Ulid::new()));
	let mut application = None;
	let mut blocked: Option<tokio::task::JoinHandle<DemoResult<bool>>> = None;
	let result = AssertUnwindSafe(async {
		let running = Arc::new(DemoApplication::create(fixture.database_url(), &directory).await?);
		application = Some(Arc::clone(&running));
		let services = &running.services;
		let owner = services.auth.find_by_email("demo@example.test").await?.ok_or("demo account missing")?.id;
		let queue = services.queue()?;
		let id = note(services, &owner, "Replacement result").await?;
		let old = delivery(services, &id, &owner, "lease_replaced", Duration::from_secs(30)).await?;
		assert!(services.transition_note(&old, &id, &owner, None).await?);
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&old.record.id).execute(services.database.pool()).await?;
		let replacement = queue.claim(&["lease_replaced".into()], Duration::from_secs(30)).await?.ok_or("expired job was not reclaimed")?;
		assert_ne!(replacement.lease_token, old.lease_token);
		assert!(services.transition_note(&replacement, &id, &owner, None).await?);
		assert!(services.transition_note(&replacement, &id, &owner, Some("replacement summary")).await?);
		assert!(services.transition_note(&old, &id, &owner, None).await.is_err(), "an old start must not reset ready to running");
		assert!(services.transition_note(&old, &id, &owner, Some("stale summary")).await.is_err(), "an old completion must not replace the current result");
		assert!(!services.transition_note(&replacement, &id, &owner, None).await?, "a valid repeated delivery leaves ready immutable");
		assert_eq!(snapshot(services, &id).await?, ("ready".into(), Some("replacement summary".into())));
		assert!(queue.complete(&replacement).await?);

		let waiting_id = note(services, &owner, "Blocked until expiry").await?;
		let mut note_lock = services.database.pool().begin().await?;
		sqlx::query("SELECT id FROM demo_notes WHERE id=? FOR UPDATE")
			.bind(&waiting_id).fetch_one(&mut *note_lock).await?;
		let waiting = delivery(services, &waiting_id, &owner, "lease_lock_wait", Duration::from_secs(3)).await?;
		let task_services = Arc::clone(services);
		let task_delivery = waiting.clone();
		let task_id = waiting_id.clone();
		let task_owner = owner.clone();
		blocked = Some(tokio::spawn(async move {
			task_services.transition_note(&task_delivery, &task_id, &task_owner, None).await
		}));
		wait_for_queue_lock(&services.database, &waiting.record.id).await?;
		let live: i64 = sqlx::query_scalar("SELECT lease_until_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED) FROM db3_queue_jobs WHERE id=?")
			.bind(&waiting.record.id).fetch_one(services.database.pool()).await?;
		assert_eq!(live, 1, "the attempt must acquire its queue lock while the lease is still live");
		assert!(!blocked.as_ref().unwrap().is_finished());
		wait_for_expiry(&services.database, &waiting.record.id).await?;
		assert!(!blocked.as_ref().unwrap().is_finished(), "the owned note lock must still block the transition");
		note_lock.rollback().await?;
		let outcome = tokio::time::timeout(Duration::from_secs(5), blocked.as_mut().unwrap()).await??;
		blocked.take();
		assert!(outcome.is_err(), "fresh database time must reject expiry after both locks are acquired");
		assert_eq!(snapshot(services, &waiting_id).await?, ("saved".into(), None));
		let recovery = queue.claim(&["lease_lock_wait".into()], Duration::from_secs(30)).await?.ok_or("lock-delayed job was not reclaimable")?;
		assert_ne!(recovery.lease_token, waiting.lease_token);
		assert!(services.transition_note(&recovery, &waiting_id, &owner, None).await?);
		assert!(services.transition_note(&recovery, &waiting_id, &owner, Some("recovered summary")).await?);
		assert!(queue.complete(&recovery).await?);
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	}).catch_unwind().await;

	if let Some(task) = blocked.take() {
		task.abort();
		let _ = task.await;
	}
	let close = if let Some(application) = application.take() {
		application.close().await
	} else {
		Ok(())
	};
	let cleanup = fixture.cleanup().await;
	let files = tokio::fs::remove_dir_all(directory).await;
	cleanup?;
	close?;
	if let Err(error) = files {
		if error.kind() != std::io::ErrorKind::NotFound {
			return Err(error.into());
		}
	}
	match result {
		Ok(result) => result,
		Err(panic) => std::panic::resume_unwind(panic),
	}
}
