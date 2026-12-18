//! Shared acceptance case for replaying a retained Notes job failure.

use std::path::PathBuf;
use std::time::Duration;

use db3_app::apps::AppPath;
use db3_app::queue::{JobStatus, Queue, RetryOptions};
use serde::Deserialize;
use serde_json::Value;

use super::{request, setup, with_database};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayFixture {
	source_queue: String,
	retry_queue: String,
	job: String,
	data: Value,
	source_attempts: u32,
	retry_attempts: u32,
	first_attempt: u32,
	delay_seconds: u64,
	failure: String,
}

/// Replays ordinary failure, refusing active, wrong-owner and uncommittable deliveries.
#[tokio::test]
async fn shared_queue_replay() {
	let root = std::env::var_os("DB3_CONTRACTS_DIR")
		.map(PathBuf::from)
		.unwrap_or_else(|| {
			PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts")
		});
	let raw = std::fs::read(root.join("fixtures/queue-replay.json")).unwrap();
	let fixture: ReplayFixture = serde_json::from_slice(&raw).unwrap();
	with_database("queue_replay", |database| async move {
		let (_manager, queue) = setup(database.clone()).await.unwrap();
		let pool = database.pool();
		let mut source = request(fixture.data.clone());
		source.job = fixture.job.clone();
		source.queue = fixture.source_queue.clone();
		source.max_attempts = fixture.source_attempts;
		source.idempotency_key = Some("original".into());
		let id = queue.dispatch(source.clone()).await.unwrap();
		let queues = [fixture.source_queue.clone()];
		let lease = queue.claim(&queues, Duration::from_secs(10)).await.unwrap().unwrap();
		assert_eq!(lease.record.id, id);
		let owner = source.owner.clone();
		assert!(queue.retry_failed(&owner, &id, RetryOptions::default()).await.is_err());
		assert!(queue.failed_job(&owner, &id).await.unwrap().is_none());
		assert!(queue.fail(&lease, &fixture.failure).await.unwrap());
		sqlx::query("ALTER TABLE db3_queue_jobs DROP COLUMN retry_of")
			.execute(pool)
			.await
			.unwrap();
		Queue::expand_retry_schema(&database).await.unwrap();
		let other = AppPath::new("other").unwrap();
		assert!(queue.retry_failed(&other, &id, RetryOptions::default()).await.is_err());
		assert!(queue.failed_job(&other, &id).await.unwrap().is_none());
		let recent = queue.failed_jobs(1).await.unwrap();
		assert_eq!(recent.len(), 1);
		assert_eq!(recent[0].record.id, id);
		assert_eq!(recent[0].record.data, fixture.data);
		assert_eq!(recent[0].record.last_error.as_deref(), Some(fixture.failure.as_str()));

		// A database rejection of the lineage also rolls back the new delivery.
		sqlx::query("CREATE TRIGGER reject_replay BEFORE UPDATE ON db3_queue_jobs FOR EACH ROW
			BEGIN IF NEW.retry_of IS NOT NULL THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject replay lineage'; END IF; END")
			.execute(pool).await.unwrap();
		assert!(queue.retry_failed(&owner, &id, RetryOptions::default()).await.is_err());
		assert!(queue.claim(&queues, Duration::from_secs(10)).await.unwrap().is_none());
		sqlx::query("DROP TRIGGER reject_replay").execute(pool).await.unwrap();

		let delayed = queue.retry_failed(&owner, &id, RetryOptions {
			queue: Some(fixture.retry_queue.clone()),
			max_attempts: Some(fixture.retry_attempts),
			delay: Duration::from_secs(fixture.delay_seconds),
			..Default::default()
		}).await.unwrap();
		let pending = queue.inspect(&delayed).await.unwrap().unwrap();
		assert_eq!(pending.retry_of.as_deref(), Some(id.as_str()));
		assert_eq!(pending.queue, fixture.retry_queue);
		assert_eq!(pending.job, fixture.job);
		assert_eq!(pending.payload_version, source.payload_version);
		assert_eq!(pending.data, fixture.data);
		assert_eq!(pending.attempts, 0);
		assert_eq!(pending.max_attempts, fixture.retry_attempts);
		assert!(queue.claim(&[fixture.retry_queue], Duration::from_secs(10)).await.unwrap().is_none());

		let immediate = queue.retry_failed(&owner, &id, RetryOptions::default()).await.unwrap();
		assert_ne!(immediate, id);
		assert_ne!(immediate, delayed);
		assert_ne!(delayed, id);
		let replacement = queue.claim(&queues, Duration::from_secs(10)).await.unwrap().unwrap();
		assert_eq!(replacement.record.id, immediate);
		assert_eq!(replacement.record.retry_of.as_deref(), Some(id.as_str()));
		assert_eq!(replacement.record.data, fixture.data);
		assert_eq!(replacement.record.attempts, fixture.first_attempt);
		assert_eq!(replacement.record.max_attempts, fixture.source_attempts);
		assert!(queue.complete(&replacement).await.unwrap());
		let failed = queue.inspect(&id).await.unwrap().unwrap();
		assert_eq!(failed.status, JobStatus::Failed);
		assert_eq!(failed.attempts, fixture.source_attempts);
		assert_eq!(failed.retry_of, None);
		assert_eq!(failed.last_error.as_deref(), Some(fixture.failure.as_str()));
		let retained = queue.failed_job(&owner, &id).await.unwrap().unwrap();
		assert_eq!(retained.failed_at, recent[0].failed_at);
		assert_eq!(queue.dispatch(source).await.unwrap(), id);
		queue.runtime().close().await.unwrap();
	}).await;
}
