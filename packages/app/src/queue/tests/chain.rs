//! Durable chain ordering, app ownership and replay through the normal MariaDB queue.

use std::time::Duration;

use db3_app::apps::{AppDefinition, AppManager, AppManifest, AppPath, Apps, JobDefinition};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::queue::{ChainStep, DispatchRequest, JobStatus, Queue, QueueError, RetryOptions};
use serde_json::json;

use super::support::{with_database, TestResult};

/// A failed promotion rolls back completion. Failed steps retain their tail for a lawful replay.
#[tokio::test]
async fn chain_settles_and_releases_one_successor_in_the_same_transaction() -> TestResult {
	with_database("queue_chain", |database| async move {
		let source = AppPath::new("source")?;
		let reviewer = AppPath::new("review")?;
		let mut root = AppDefinition::new(AppManifest::new("source", "Source", "1.0.0")?);
		root.jobs.extend([JobDefinition::new("prepare", 1), JobDefinition::new("publish", 1)]);
		let mut review = AppDefinition::new(AppManifest::new("review", "Review", "1.0.0")?);
		review.jobs.push(JobDefinition::new("check", 2));
		let manager = AppManager::new(database.clone(), Apps::new(vec![root, review])?);
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		for owner in [&source, &reviewer] {
			manager.install(owner.as_str(), MigrationPolicy::default()).await?;
		}
		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(runtime.clone())?;
		let mut first = DispatchRequest::new(source.clone(), "source.prepare", 1, json!({ "job": "unrelated.action" }));
		first.idempotency_key = Some("chain".into());
		first.max_attempts = 2;
		first.retry_delay = Duration::ZERO;
		let tail = vec![
			ChainStep::new(&reviewer, "review.check", 2, json!({"state":"ready"})),
			ChainStep::new(&source, "source.publish", 1, json!({})),
		];
		let head = queue.chain(first.clone(), tail.clone()).await?;
		assert_eq!(queue.chain(first.clone(), tail.clone()).await?, head);
		let mut changed = tail;
		changed[1].data = json!({"revised":true});
		assert!(matches!(queue.chain(first, changed).await, Err(QueueError::IdempotencyConflict)));
		runtime.close().await?;
		let removal = manager.uninstall(reviewer.as_str()).await;
		assert!(removal.is_err_and(|error| error.to_string().contains("chained job")));

		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(runtime.clone())?;
		let lanes = ["default".into()];
		let lease = Duration::from_secs(60);
		let first = queue.claim(&lanes, lease).await?.ok_or("missing chain head")?;
		assert_eq!(first.record.id, head);
		sqlx::query("CREATE TRIGGER reject_chain BEFORE INSERT ON db3_queue_jobs FOR EACH ROW
			BEGIN IF NEW.job='review.check' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject successor'; END IF; END")
			.execute(database.executor()).await?;
		assert!(queue.complete(&first).await.is_err());
		assert_eq!(queue.inspect(&head).await?.ok_or("lost original lease")?.status, JobStatus::Running);
		assert!(queue.claim(&lanes, lease).await?.is_none());
		sqlx::query("DROP TRIGGER reject_chain").execute(database.executor()).await?;
		assert!(queue.complete(&first).await?);
		assert!(!queue.complete(&first).await?);

		let second = queue.claim(&lanes, lease).await?.ok_or("missing first successor")?;
		assert_eq!(second.record.job, "review.check");
		assert_eq!(second.record.payload_version, 2);
		assert_eq!(second.record.max_attempts, 2);
		assert_eq!(second.retry_delay, Duration::ZERO);
		assert!(queue.fail(&second, "review failed").await?);
		assert!(queue.claim(&lanes, lease).await?.is_none());
		let replay = queue.retry_failed(&reviewer, &second.record.id, RetryOptions::default()).await?;
		let replacement = queue.claim(&lanes, lease).await?.ok_or("missing replay")?;
		assert_eq!(replacement.record.id, replay);
		assert_eq!(replacement.record.retry_of.as_deref(), Some(second.record.id.as_str()));
		assert_eq!(replacement.record.attempts, 1);
		assert!(queue.complete(&replacement).await?);
		let third = queue.claim(&lanes, lease).await?.ok_or("missing last step")?;
		assert_eq!(third.record.job, "source.publish");
		assert!(queue.complete(&third).await?);
		assert!(queue.claim(&lanes, lease).await?.is_none());
		runtime.close().await?;
		Ok(())
	}).await
}
