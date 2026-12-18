//! Portable retry policies exercised through the MariaDB queue and its real worker.

use std::path::PathBuf;
use std::time::Duration;

use db3_app::apps::AppPath;
use db3_app::queue::{
	JobOutcome, JobStatus, ProcessStatus, Queue, QueueError, RetryBackoff, RetryOptions,
	WorkerOptions,
};
use serde::Deserialize;
use serde_json::json;

use super::{request, setup, with_database, worker, TestResult};

#[derive(Deserialize)]
struct Fixture {
	version: u32,
	cases: Vec<BackoffCase>,
	deadline: DeadlineCase,
}

#[derive(Deserialize)]
struct BackoffCase {
	name: String,
	policy: RetryBackoff,
	delays: Vec<[u64; 2]>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeadlineCase {
	policy: RetryBackoff,
	source_window_seconds: u64,
	replacement_window_seconds: u64,
	first_delay_seconds: u64,
	max_attempts: u32,
}

/// Checks accepted, retried, deferred, failed and replayed deliveries in disposable MariaDB.
#[tokio::test]
async fn shared_durable_retry_policy() -> TestResult {
	let fixture: Fixture = serde_json::from_slice(&std::fs::read(
		PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?)
			.join("fixtures/queue-retry-policy-v1.json"),
	)?)?;
	assert_eq!(fixture.version, 1);
	with_database("queue_backoff", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		for example in fixture.cases {
			let mut dispatch = request(json!({}));
			dispatch.backoff = Some(example.policy);
			dispatch.max_attempts = example.delays.len() as u32 + 1;
			dispatch.queue = example.name.clone();
			// A visible acceptance must include its retry policy when the caller commits the domain transaction.
			let mut transaction = queue.database().pool().begin().await.unwrap();
			let id = queue
				.dispatch_in_transaction(&mut transaction, dispatch)
				.await
				.unwrap();
			transaction.commit().await.unwrap();
			let runner = worker(
				queue.clone(),
				|_| async { JobOutcome::Retry("retry policy fixture failed".into()) },
				WorkerOptions {
					queues: vec![example.name],
					..Default::default()
				},
			);
			for (index, bounds) in example.delays.into_iter().enumerate() {
				assert_eq!(
					runner.run_once().await.unwrap().unwrap().status,
					ProcessStatus::Retried
				);
				let stored = queue.inspect(&id).await.unwrap().unwrap();
				assert_eq!(stored.backoff, Some(example.policy));
				assert_eq!(stored.attempts, index as u32 + 1);
				assert_retry_delay(&queue, &id, bounds).await;
				sqlx::query("UPDATE db3_queue_jobs SET available_at_ms=0 WHERE id=?")
					.bind(&id)
					.execute(queue.database().pool())
					.await
					.unwrap();
			}
			assert_eq!(
				runner.run_once().await.unwrap().unwrap().status,
				ProcessStatus::Failed
			);
		}
		verify_deadline(&queue, fixture.deadline).await;
		queue.runtime().close().await.unwrap();
	})
	.await;
	Ok(())
}

/// Preserves a retry's eligible time when domain bookkeeping crosses the scheduling cutoff.
#[tokio::test]
async fn planned_retry_keeps_its_due_time_through_bookkeeping() {
	with_database("retry_due", |database| async move {
		let (_manager, queue) = setup(database.clone()).await.unwrap();
		let mut dispatch = request(json!({}));
		dispatch.backoff = Some(RetryBackoff {
			initial_seconds: 10.0,
			max_seconds: 10.0,
			..RetryBackoff::default()
		});
		dispatch.retry_for = Duration::from_secs(14);
		let id = queue.dispatch(dispatch).await.unwrap();
		let runner = worker(queue.clone(), move |context| {
			let database = database.clone();
			async move {
				assert_eq!(context.delivery.next_retry_delay(database.pool()).await.unwrap(), Some(Duration::from_secs(10)));
				tokio::time::sleep(Duration::from_secs(6)).await;
				JobOutcome::Retry("domain failure has been recorded".into())
			}
		}, WorkerOptions::default());
		assert_eq!(runner.run_once().await.unwrap().unwrap().status, ProcessStatus::Retried);
		let preserved: bool = sqlx::query_scalar("SELECT available_at_ms DIV 1000 <= retry_until_seconds
			AND updated_at_ms DIV 1000 + 10 > retry_until_seconds FROM db3_queue_jobs WHERE id=? AND status='pending'")
			.bind(id).fetch_one(queue.database().pool()).await.unwrap();
		assert!(preserved);
		queue.runtime().close().await.unwrap();
	}).await;
}

/// Proves acceptance deduplication, deferral and replay use their distinct deadlines.
async fn verify_deadline(queue: &Queue, fixture: DeadlineCase) {
	let mut dispatch = request(json!({}));
	dispatch.backoff = Some(fixture.policy);
	dispatch.retry_for = Duration::from_secs(fixture.source_window_seconds);
	dispatch.max_attempts = fixture.max_attempts;
	dispatch.idempotency_key = Some("deadline-fixture".into());
	let id = queue.dispatch(dispatch.clone()).await.unwrap();
	let original = queue.inspect(&id).await.unwrap().unwrap();
	assert!(original.retry_until.is_some());
	assert_eq!(queue.dispatch(dispatch.clone()).await.unwrap(), id);
	dispatch.retry_for += Duration::from_secs(1);
	assert!(matches!(
		queue.dispatch(dispatch).await,
		Err(QueueError::IdempotencyConflict)
	));

	let deferrer = worker(
		queue.clone(),
		|_| async {
			JobOutcome::Defer {
				delay: Duration::ZERO,
				reason: "application requested a deferral".into(),
			}
		},
		WorkerOptions::default(),
	);
	assert_eq!(
		deferrer.run_once().await.unwrap().unwrap().status,
		ProcessStatus::Deferred
	);
	let deferred = queue.inspect(&id).await.unwrap().unwrap();
	assert_eq!(deferred.attempts, 0);
	assert_eq!(deferred.retry_until, original.retry_until);
	let runner = worker(
		queue.clone(),
		|_| async { JobOutcome::Retry("a retry would miss the deadline".into()) },
		WorkerOptions::default(),
	);
	assert_eq!(
		runner.run_once().await.unwrap().unwrap().status,
		ProcessStatus::Failed
	);
	let failed = queue.inspect(&id).await.unwrap().unwrap();
	assert_eq!((failed.status, failed.attempts), (JobStatus::Failed, 1));

	let owner = AppPath::new("jobs").unwrap();
	let replacement = queue
		.retry_failed(
			&owner,
			&id,
			RetryOptions {
				queue: Some("replacement".into()),
				retry_for: Duration::from_secs(fixture.replacement_window_seconds),
				..Default::default()
			},
		)
		.await
		.unwrap();
	let fresh = queue.inspect(&replacement).await.unwrap().unwrap();
	assert_eq!(fresh.backoff, Some(fixture.policy));
	assert_eq!(fresh.retry_of.as_deref(), Some(id.as_str()));
	assert!(fresh.retry_until > failed.retry_until);
	let resumed = worker(
		queue.clone(),
		|_| async { JobOutcome::Retry("retry the replacement".into()) },
		WorkerOptions {
			queues: vec!["replacement".into()],
			..Default::default()
		},
	);
	let before: u64 =
		sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)")
			.fetch_one(queue.database().pool())
			.await
			.unwrap();
	assert_eq!(
		resumed.run_once().await.unwrap().unwrap().status,
		ProcessStatus::Retried
	);
	let (after, available, deadline): (u64, u64, u64) = sqlx::query_as(
		"SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED),available_at_ms,retry_until_seconds
		FROM db3_queue_jobs WHERE id=? AND status='pending'",
	).bind(&replacement).fetch_one(queue.database().pool()).await.unwrap();
	let expected = fixture.first_delay_seconds * 1000;
	assert!((before + expected..=after + expected).contains(&available));
	assert!(available / 1000 <= deadline);

	let permanent = queue
		.retry_failed(&owner, &id, RetryOptions::default())
		.await
		.unwrap();
	let no_window = queue.inspect(&permanent).await.unwrap().unwrap();
	assert_eq!(no_window.retry_until, None);
	assert_eq!(no_window.backoff, Some(fixture.policy));
	let terminal = worker(
		queue.clone(),
		|_| async { JobOutcome::Fail("permanently invalid".into()) },
		WorkerOptions::default(),
	);
	assert_eq!(
		terminal.run_once().await.unwrap().unwrap().status,
		ProcessStatus::Failed
	);
	assert_eq!(
		queue.inspect(&permanent).await.unwrap().unwrap().attempts,
		1
	);
}

/// Uses the two timestamps from the same fenced update to check the persisted delay.
async fn assert_retry_delay(queue: &Queue, id: &str, [minimum, maximum]: [u64; 2]) {
	let delay: u64 = sqlx::query_scalar(
		"SELECT available_at_ms-updated_at_ms FROM db3_queue_jobs WHERE id=? AND status='pending'",
	)
	.bind(id)
	.fetch_one(queue.database().pool())
	.await
	.unwrap();
	assert!(
		(minimum * 1000..=maximum * 1000).contains(&delay),
		"unexpected retry delay of {delay}ms for {id}"
	);
}
