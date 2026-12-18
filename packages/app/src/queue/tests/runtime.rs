//! Real MariaDB delivery, fencing, async concurrency and shutdown behavior.

#[path = "../../testing/mod.rs"]
mod support;
#[path = "batch.rs"]
mod batch;
#[path = "chain.rs"]
mod chain;
#[path="heartbeat.rs"]
mod heartbeat;
#[path = "replay.rs"]
mod replay;
#[path = "retention.rs"]
mod retention;
#[path = "recorded_lifecycle.rs"]
mod recorded_lifecycle;
#[path = "retry_timing.rs"]
mod retry_timing;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use db3_app::apps::{AppDefinition, AppManager, AppManifest, AppPath, Apps, JobDefinition};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::db::Database;
use db3_app::queue::{
	Cancellation, DispatchRequest, HandlerRegistry, JobOutcome, JobStatus, ProcessStatus, Queue,
	Worker, WorkerOptions, WorkerPool,
};
use db3_app::{App, AppOptions};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;
use tokio::sync::{Barrier, Notify};

use support::{with_database, TestDatabase, TestResult};

/// Declares a backend-only app with one versioned job and no app schema side effects.
fn catalogue() -> Apps {
	let mut app = AppDefinition::new(AppManifest::new("jobs", "Jobs", "1.0.0").unwrap());
	app.jobs.push(JobDefinition::new("perform", 1));
	Apps::new(vec![app]).unwrap()
}

/// Installs the fixture once and creates an admitted queue sharing its pool.
async fn setup(
	database: Database,
) -> Result<(AppManager, Queue), Box<dyn std::error::Error + Send + Sync>> {
	let manager = AppManager::new(database.clone(), catalogue());
	manager.initialize().await?;
	Queue::initialize(&database).await?;
	manager.install("jobs", MigrationPolicy::default()).await?;
	let queue = Queue::new(manager.start_runtime().await?)?;
	Ok((manager, queue))
}

/// Creates a low-delay request while keeping its durable identity explicit.
fn request(data: serde_json::Value) -> DispatchRequest {
	let mut request = DispatchRequest::new(AppPath::new("jobs").unwrap(), "jobs.perform", 1, data);
	request.retry_delay = Duration::ZERO;
	request
}

/// Builds a test worker with one exact application handler and a shared host.
fn worker<F, Fut>(queue: Queue, handler: F, options: WorkerOptions) -> Worker
where
	F: Fn(db3_app::queue::JobContext) -> Fut + Send + Sync + 'static,
	Fut: std::future::Future<Output = JobOutcome> + Send + 'static,
{
	let mut handlers = HandlerRegistry::new();
	handlers.register("jobs.perform", 1, handler).unwrap();
	Worker::new(
		queue,
		Arc::new(App::new(AppOptions::default()).unwrap()),
		handlers,
		options,
	)
	.unwrap()
}

/// Polls a durable condition with a bounded test deadline rather than assuming scheduling speed.
async fn wait_for_status(queue: &Queue, id: &str, status: JobStatus) {
	let result = tokio::time::timeout(Duration::from_secs(5), async {
		loop {
			if queue.inspect(id).await.unwrap().unwrap().status == status {
				return;
			}
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await;
	if result.is_err() {
		let observed = queue.inspect(id).await.unwrap().unwrap();
		panic!(
			"delivery {id} should reach {status:?}; observed {:?} after {} attempts",
			observed.status, observed.attempts
		);
	}
}

/// A push-only pool wakes on database-clock deadlines for both delayed work and expired leases.
#[tokio::test]
async fn push_worker_recovers_stored_deadlines_with_wildcard_exclusions() {
	with_database("push_deadlines", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let reserved = queue.dispatch(request(json!({}))).await.unwrap();
		let lease = queue.claim(&["default".into()], Duration::from_millis(600)).await.unwrap().unwrap();
		assert_eq!(lease.record.id, reserved);
		let mut later = request(json!({}));
		later.delay = Duration::from_millis(950);
		later.queue = "repair".into();
		let delayed = queue.dispatch(later).await.unwrap();
		let mut other = request(json!({}));
		other.queue = "excluded".into();
		let excluded = queue.dispatch(other).await.unwrap();
		let runner = worker(
			queue.clone(), |_| async { JobOutcome::Success },
			WorkerOptions { poll_interval: Duration::from_secs(60), concurrency: 1, ..Default::default() },
		).with_pool(WorkerPool { all: true, exclude: vec!["excluded".into()], ..Default::default() }).unwrap()
			.with_push_wakeups();
		let stop = Cancellation::new();
		let signal = stop.clone();
		let task = tokio::spawn(async move { runner.run(signal).await });
		wait_for_status(&queue, &reserved, JobStatus::Succeeded).await;
		wait_for_status(&queue, &delayed, JobStatus::Succeeded).await;
		assert_eq!(queue.inspect(&reserved).await.unwrap().unwrap().attempts, 2);
		assert_eq!(queue.inspect(&delayed).await.unwrap().unwrap().attempts, 1);
		assert_eq!(queue.inspect(&excluded).await.unwrap().unwrap().attempts, 0);
		assert!(!queue.complete(&lease).await.unwrap());
		stop.cancel();
		assert_eq!(task.await.unwrap().unwrap().succeeded, 2);
		queue.runtime().close().await.unwrap();
	}).await;
}

/// A staggered pool fills both slots before either handler finishes and reports their shutdown.
#[tokio::test]
async fn worker_presence_tracks_concurrent_slots_and_shutdown() {
	with_database("queue_presence", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let first = queue.dispatch(request(json!({"private":"not an observation"}))).await.unwrap();
		let second = queue.dispatch(request(json!({"private":"also omitted"}))).await.unwrap();
		let barrier = Arc::new(Barrier::new(3));
		let release = Cancellation::new();
		let test_barrier = Arc::clone(&barrier);
		let test_release = release.clone();
		let rejected = second.clone();
		let runner = worker(queue.clone(), move |context| {
			let barrier = Arc::clone(&test_barrier);
			let release = test_release.clone();
			let fails = context.delivery.record.id == rejected;
			async move {
				barrier.wait().await;
				release.cancelled().await;
				if fails { JobOutcome::Fail("private failure".into()) } else { JobOutcome::Success }
			}
		}, WorkerOptions { concurrency:2, heartbeat_interval:Duration::from_millis(30), lease_duration:Duration::from_secs(2), poll_interval:Duration::from_millis(10), ..Default::default() })
			.with_pool(WorkerPool {
				all: true,
				exclude: vec!["skipped".into()],
				concurrency: 2,
				interval: Some(Duration::from_millis(300)),
				stagger: true,
				..Default::default()
			}).unwrap()
			.with_max_jobs_per_tick(1)
			.with_name("verification pool");
		let stop = Cancellation::new();let signal = stop.clone();
		let task = tokio::spawn(async move { runner.run(signal).await });
		tokio::time::timeout(Duration::from_secs(5),barrier.wait()).await.unwrap();
		let records = tokio::time::timeout(Duration::from_secs(5),async {
			loop {
				let records=queue.worker_records(Duration::from_secs(90)).await.unwrap();
				if records.len()==1&&records[0].active_jobs.len()==2 {break records;}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		}).await.unwrap();
		assert_eq!(records[0].status,"busy");assert_eq!(records[0].pid,std::process::id());assert_eq!(records[0].concurrency,2);
		assert_eq!(records[0].name, "verification pool");
		assert_eq!(records[0].queues, ["*"]);
		assert_eq!(records[0].exclude_queues, ["skipped"]);
		assert_eq!(records[0].last_job_at_ms, None);
		assert!(records[0].active_jobs.iter().any(|job|job.id==first));assert!(records[0].active_jobs.iter().any(|job|job.id==second));
		assert!(!serde_json::to_string(&records).unwrap().contains("private"));
		stop.cancel();
		tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				let records = queue.worker_records(Duration::from_secs(90)).await.unwrap();
				if records[0].status == "stopping" {
					assert_eq!(records[0].active_jobs.len(), 2);
					break;
				}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		}).await.unwrap();
		release.cancel();
		let report = task.await.unwrap().unwrap();
		assert_eq!((report.succeeded, report.failed), (1, 1));
		let records = queue.worker_records(Duration::from_secs(90)).await.unwrap();
		assert_eq!(records[0].status, "stopped");
		assert!(records[0].active_jobs.is_empty());
		assert_eq!((records[0].processed, records[0].failed), (1, 1));
		assert!(records[0].last_job_at_ms.is_some());
		sqlx::query("UPDATE db3_queue_workers SET status='busy',heartbeat_at_ms=CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)-100000").execute(queue.database().pool()).await.unwrap();
		assert_eq!(queue.worker_records(Duration::from_secs(90)).await.unwrap()[0].status,"offline");
		assert_eq!(queue.inspect(&first).await.unwrap().unwrap().status,JobStatus::Succeeded,"observational state cannot alter a delivery");
		queue.runtime().close().await.unwrap();
	}).await;
}

/// A failed observation write cannot block the separately fenced queue and delivery paths.
#[tokio::test]
async fn worker_runs_when_the_observation_table_is_unavailable() {
	with_database("queue_no_report", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		sqlx::query("RENAME TABLE db3_queue_workers TO unpublished_worker_observations")
			.execute(queue.database().pool()).await.unwrap();
		let delivery = queue.dispatch(request(json!({}))).await.unwrap();
		let runner = worker(queue.clone(), |_| async { JobOutcome::Success }, WorkerOptions::default());
		let stop = Cancellation::new();
		let signal = stop.clone();
		let task = tokio::spawn(async move { runner.run(signal).await });
		wait_for_status(&queue, &delivery, JobStatus::Succeeded).await;
		stop.cancel();
		let report = tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
		assert_eq!(report.succeeded, 1);
		queue.runtime().close().await.unwrap();
	}).await;
}

/// Dedupe survives success and rejects a changed payload instead of silently replacing work.
#[tokio::test]
async fn durable_acceptance_and_terminal_idempotency_are_distinct() {
	with_database("queue_dedupe", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let mut input = request(json!({"value": 7, "label": "café · 東京"}));
		input.idempotency_key = Some("import:batch1".into());
		input.backoff = Some(db3_app::queue::RetryBackoff::default());
		let id = queue.dispatch(input.clone()).await.unwrap();
		// This digest came from the earlier lexically ordered version-one request format.
		let fingerprint: String = sqlx::query_scalar(
			"SELECT CAST(request_fingerprint AS CHAR) FROM db3_queue_jobs WHERE id=?",
		)
		.bind(&id)
		.fetch_one(queue.database().pool())
		.await
		.unwrap();
		assert_eq!(fingerprint, "62535d69c77e34a08cf46c1f5173b7bf3aefe88f81694f30cea15cd2db4e491c");
		let mut reordered = input.clone();
		reordered.data = json!({"label": "café · 東京", "value": 7});
		assert_eq!(queue.dispatch(reordered).await.unwrap(), id);
		let mut changed_policy = input.clone();
		changed_policy.fail_on_expired_final_attempt = true;
		assert!(matches!(
			queue.dispatch(changed_policy).await,
			Err(db3_app::queue::QueueError::IdempotencyConflict)
		));
		assert_eq!(
			queue.inspect(&id).await.unwrap().unwrap().status,
			JobStatus::Pending
		);
		assert_eq!(queue.inspect(&id).await.unwrap().unwrap().data, input.data);
		let delivery = queue
			.claim(&["default".into()], Duration::from_secs(3))
			.await
			.unwrap()
			.unwrap();
		assert!(queue.complete(&delivery).await.unwrap());
		assert_eq!(queue.dispatch(input.clone()).await.unwrap(), id);
		assert!(queue
			.claim(&["default".into()], Duration::from_secs(3))
			.await
			.unwrap()
			.is_none());
		input.data = json!({"value": 8});
		assert!(matches!(
			queue.dispatch(input).await,
			Err(db3_app::queue::QueueError::IdempotencyConflict)
		));
		queue.runtime().close().await.unwrap();
	})
	.await;
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpiryContract {
	max_attempts: u32,
	attempts_before_expiry: u32,
	cases: Vec<ExpiryCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpiryCase {
	handler: String,
	replacement_attempts: Vec<u32>,
	final_status: String,
}

/// Exercises the same final-lease recovery outcomes as the pinned TypeScript queue.
#[tokio::test]
async fn shared_expired_final_reservation() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let file = std::path::PathBuf::from(root).join("fixtures/queue-expiry.json");
	let contract: ExpiryContract = serde_json::from_slice(&std::fs::read(file)?)?;
	with_database("queue_expiry", |database| async move {
		let (_manager, queue) = setup(database.clone()).await?;
		for example in contract.cases {
			let name = format!("expiry-{}", example.handler);
			let mut input = request(json!({}));
			input.queue.clone_from(&name);
			input.max_attempts = contract.max_attempts;
			let id = queue.dispatch(input).await?;
			let original = queue.claim(&[name.clone()], Duration::from_secs(30)).await?.unwrap();
			assert_eq!(original.record.id, id);
			assert_eq!(original.record.attempts, contract.attempts_before_expiry);
			sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
				.bind(&id)
				.execute(database.pool())
				.await?;

			let attempts = Arc::new(Mutex::new(Vec::new()));
			let observed = Arc::clone(&attempts);
			let handler = example.handler.clone();
			let replacing = queue.clone();
			let worker = worker(
				queue.clone(),
				move |context| {
					let replacing = replacing.clone();
					let original = original.clone();
					let observed = Arc::clone(&observed);
					let handler = handler.clone();
					async move {
						assert!(!replacing.complete(&original).await.unwrap());
						let mut attempts = observed.lock().unwrap();
						attempts.push(context.delivery.record.attempts);
						match handler.as_str() {
							"failure" => JobOutcome::Retry("The replacement handler failed.".into()),
							"defer" if attempts.len() == 1 => JobOutcome::Defer {
								delay: Duration::ZERO,
								reason: "Intentional deferral.".into(),
							},
							_ => JobOutcome::Success,
						}
					}
				},
				WorkerOptions { queues: vec![name], ..WorkerOptions::default() },
			);
			if example.handler == "defer" {
				assert_eq!(worker.run_once().await?.unwrap().status, ProcessStatus::Deferred);
				assert_eq!(queue.inspect(&id).await?.unwrap().attempts, contract.attempts_before_expiry);
			}
			let (processed, persisted) = match example.final_status.as_str() {
				"failed" => (ProcessStatus::Failed, JobStatus::Failed),
				"succeeded" => (ProcessStatus::Succeeded, JobStatus::Succeeded),
				value => panic!("unsupported contract state {value}"),
			};
			assert_eq!(worker.run_once().await?.unwrap().status, processed);
			assert_eq!(queue.inspect(&id).await?.unwrap().status, persisted);
			assert_eq!(*attempts.lock().unwrap(), example.replacement_attempts);
			assert!(worker.run_once().await?.is_none());
		}
		queue.runtime().close().await?;
		Ok(())
	}).await
}

/// Preserves idempotency and final-expiry handling for an admitted pre-upgrade row.
#[tokio::test]
async fn legacy_policy_keeps_accepted_work() -> TestResult {
	with_database("queue_legacy", |database| async move {
		let (_manager, queue) = setup(database.clone()).await?;
		let mut input = request(json!({}));
		input.max_attempts = 1;
		input.idempotency_key = Some("legacy-key".into());
		let id = queue.dispatch(input.clone()).await?;
		sqlx::query("UPDATE db3_queue_jobs SET fail_on_expired_final_attempt=NULL WHERE id=?")
			.bind(&id)
			.execute(database.pool())
			.await?;
		assert_eq!(queue.dispatch(input).await?, id);
		let first = queue.claim(&["default".into()], Duration::from_secs(30)).await?.unwrap();
		assert!(first.record.fail_on_expired_final_attempt);
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&id)
			.execute(database.pool())
			.await?;
		let calls = Arc::new(AtomicUsize::new(0));
		let observed = Arc::clone(&calls);
		let worker = worker(queue.clone(), move |_| {
			observed.fetch_add(1, Ordering::SeqCst);
			async { JobOutcome::Success }
		}, WorkerOptions::default());
		assert_eq!(worker.run_once().await?.unwrap().status, ProcessStatus::Failed);
		assert_eq!(queue.inspect(&id).await?.unwrap().status, JobStatus::Failed);
		assert_eq!(calls.load(Ordering::SeqCst), 0);
		queue.runtime().close().await?;
		Ok(())
	}).await
}

/// Independent pools compete once, and a stale worker cannot alter a replacement lease.
#[tokio::test]
async fn competing_pools_and_expired_attempts_are_fenced() -> TestResult {
	let fixture = TestDatabase::new("queue_claim").await?;
	let result = std::panic::AssertUnwindSafe(async {
		let (_manager, first) = setup(fixture.database()).await?;
		let other_database = Database::connect(fixture.database_url(), 4).await?;
		let second_manager = AppManager::new(other_database.clone(), catalogue());
		let second = Queue::new(second_manager.start_runtime().await?)?;
		let id = first.dispatch(request(json!({}))).await?;
		let queues = ["default".into()];
		let (left, right) = tokio::join!(
			first.claim(&queues, Duration::from_secs(3)),
			second.claim(&queues, Duration::from_secs(3))
		);
		let claimed: Vec<_> = [left?, right?].into_iter().flatten().collect();
		assert_eq!(claimed.len(), 1);
		let old = &claimed[0];
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&id)
			.execute(first.database().pool())
			.await?;
		let new = second
			.claim(&["default".into()], Duration::from_secs(3))
			.await?
			.unwrap();
		assert_ne!(new.lease_token, old.lease_token);
		assert_eq!(new.record.attempts, 2);
		assert!(!first.complete(old).await?);
		assert!(!first.renew(old, Duration::from_secs(3)).await?);
		assert!(!first.release(old, Duration::ZERO, true, "stale").await?);
		assert!(!first.fail(old, "stale").await?);
		assert!(second.complete(&new).await?);
		first.runtime().close().await?;
		second.runtime().close().await?;
		other_database.close().await;
		Ok(())
	})
	.catch_unwind()
	.await;
	fixture.cleanup().await?;
	match result {
		Ok(result) => result,
		Err(panic) => std::panic::resume_unwind(panic),
	}
}

/// Application deferrals preserve retry budget; ordinary failures consume it and then terminate.
#[tokio::test]
async fn retry_defer_failure_and_panic_follow_explicit_outcomes() {
	with_database("queue_retry", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let count = Arc::new(AtomicUsize::new(0));
		let calls = Arc::clone(&count);
		let worker = worker(
			queue.clone(),
			move |_| {
				let attempt = calls.fetch_add(1, Ordering::SeqCst);
				async move {
					match attempt {
						0 => JobOutcome::Defer {
							delay: Duration::ZERO,
							reason: "provider rate limit".into(),
						},
						_ => JobOutcome::Retry("transient provider failure".into()),
					}
				}
			},
			WorkerOptions::default(),
		);
		let mut input = request(json!({}));
		input.max_attempts = 2;
		let id = queue.dispatch(input).await.unwrap();
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Deferred
		);
		assert_eq!(queue.inspect(&id).await.unwrap().unwrap().attempts, 0);
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Retried
		);
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Failed
		);
		assert_eq!(count.load(Ordering::SeqCst), 3);
		assert!(worker.run_once().await.unwrap().is_none());
		let panic_worker = self::worker(
			queue.clone(),
			|_| async {
				panic!("private application panic");
			},
			WorkerOptions::default(),
		);
		let panic_id = queue
			.dispatch(request(json!({"panic": true})))
			.await
			.unwrap();
		assert_eq!(
			panic_worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Failed
		);
		assert_eq!(
			queue
				.inspect(&panic_id)
				.await
				.unwrap()
				.unwrap()
				.last_error
				.as_deref(),
			Some("job handler panicked")
		);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Sleeping handlers overlap up to the configured limit and a free slot refills before a slow peer ends.
#[tokio::test]
async fn async_slots_refill_without_a_batch_barrier() {
	with_database("queue_async", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let running = Arc::new(AtomicUsize::new(0));
		let maximum = Arc::new(AtomicUsize::new(0));
		let started = Arc::new(AtomicUsize::new(0));
		let first_pair = Arc::new(Barrier::new(2));
		let release_slow = Arc::new(Notify::new());
		let count = Arc::clone(&running);
		let peak = Arc::clone(&maximum);
		let starts = Arc::clone(&started);
		let barrier = Arc::clone(&first_pair);
		let release = Arc::clone(&release_slow);
		let worker = worker(
			queue.clone(),
			move |context| {
				let count = Arc::clone(&count);
				let peak = Arc::clone(&peak);
				let starts = Arc::clone(&starts);
				let barrier = Arc::clone(&barrier);
				let release = Arc::clone(&release);
				async move {
					let active = count.fetch_add(1, Ordering::SeqCst) + 1;
					peak.fetch_max(active, Ordering::SeqCst);
					let ordinal = starts.fetch_add(1, Ordering::SeqCst);
					if ordinal < 2 {
						barrier.wait().await;
					}
					if context.delivery.record.data["slow"] == true {
						release.notified().await;
					}
					count.fetch_sub(1, Ordering::SeqCst);
					JobOutcome::Success
				}
			},
			WorkerOptions {
				concurrency: 2,
				poll_interval: Duration::from_millis(5),
				..Default::default()
			},
		);
		let slow = queue
			.dispatch(request(json!({"slow": true})))
			.await
			.unwrap();
		let fast = queue
			.dispatch(request(json!({"slow": false})))
			.await
			.unwrap();
		let third = queue
			.dispatch(request(json!({"slow": false})))
			.await
			.unwrap();
		// Random ULIDs within the same database millisecond need not preserve
		// insertion order. Fix the ready order that this refill scenario requires.
		sqlx::query("UPDATE db3_queue_jobs SET available_at_ms=CASE id WHEN ? THEN 0 WHEN ? THEN 1 WHEN ? THEN 2 END")
			.bind(&slow)
			.bind(&fast)
			.bind(&third)
			.execute(queue.database().pool())
			.await
			.unwrap();
		let stop = Cancellation::new();
		let running_worker = tokio::spawn({
			let stop = stop.clone();
			async move { worker.run(stop).await }
		});
		wait_for_status(&queue, &third, JobStatus::Succeeded).await;
		assert_eq!(
			queue.inspect(&slow).await.unwrap().unwrap().status,
			JobStatus::Running
		);
		assert_eq!(maximum.load(Ordering::SeqCst), 2);
		assert_eq!(started.load(Ordering::SeqCst), 3);
		release_slow.notify_one();
		wait_for_status(&queue, &slow, JobStatus::Succeeded).await;
		stop.cancel();
		let report = running_worker.await.unwrap().unwrap();
		assert_eq!(report.succeeded, 3);
		assert_eq!(running.load(Ordering::SeqCst), 0);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Renewal preserves a live attempt across its original lease deadline while another worker polls.
#[tokio::test]
async fn heartbeat_protects_waiting_io_from_another_worker() {
	with_database("queue_renew", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let started = Arc::new(Notify::new());
		let notify = Arc::clone(&started);
		let worker = worker(
			queue.clone(),
			move |_| {
				let notify = Arc::clone(&notify);
				async move {
					notify.notify_one();
					tokio::time::sleep(Duration::from_millis(2500)).await;
					JobOutcome::Success
				}
			},
			WorkerOptions {
				lease_duration: Duration::from_secs(1),
				heartbeat_interval: Duration::from_millis(200),
				..Default::default()
			},
		);
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		let task = tokio::spawn(async move { worker.run_once().await });
		started.notified().await;
		tokio::time::sleep(Duration::from_millis(1500)).await;
		assert!(queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.is_none());
		assert_eq!(
			task.await.unwrap().unwrap().unwrap().status,
			ProcessStatus::Succeeded
		);
		assert_eq!(queue.inspect(&id).await.unwrap().unwrap().attempts, 1);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Stop prevents extra claims, permits orderly completion, and hard cancellation drops futures without detaching.
#[tokio::test]
async fn stop_drains_and_force_drop_returns_recoverable_work() {
	with_database("queue_stop", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let started = Arc::new(Notify::new());
		let completed = Arc::new(AtomicUsize::new(0));
		let notify = Arc::clone(&started);
		let completion = Arc::clone(&completed);
		let worker = worker(
			queue.clone(),
			move |_| {
				let notify = Arc::clone(&notify);
				let completion = Arc::clone(&completion);
				async move {
					notify.notify_one();
					tokio::time::sleep(Duration::from_millis(60)).await;
					completion.fetch_add(1, Ordering::SeqCst);
					JobOutcome::Success
				}
			},
			WorkerOptions {
				concurrency: 1,
				..Default::default()
			},
		);
		queue
			.dispatch(request(json!({"first": true})))
			.await
			.unwrap();
		let second = queue
			.dispatch(request(json!({"second": true})))
			.await
			.unwrap();
		let stop = Cancellation::new();
		let task = tokio::spawn({
			let stop = stop.clone();
			async move { worker.run(stop).await }
		});
		started.notified().await;
		stop.cancel();
		let report = task.await.unwrap().unwrap();
		assert_eq!(report.succeeded, 1);
		assert_eq!(completed.load(Ordering::SeqCst), 1);
		assert_eq!(
			queue.inspect(&second).await.unwrap().unwrap().status,
			JobStatus::Pending
		);
		let dropped = Arc::new(AtomicUsize::new(0));
		let drop_counter = Arc::clone(&dropped);
		let started_again = Arc::new(Notify::new());
		let notification = Arc::clone(&started_again);
		let hard_worker = self::worker(
			queue.clone(),
			move |_| {
				let counter = Arc::clone(&drop_counter);
				let notification = Arc::clone(&notification);
				async move {
					let _sentinel = DropCounter(counter);
					notification.notify_one();
					std::future::pending::<()>().await;
					JobOutcome::Success
				}
			},
			WorkerOptions {
				concurrency: 1,
				drain_timeout: Duration::from_millis(30),
				cancellation_grace: Duration::from_millis(30),
				..Default::default()
			},
		);
		let stop = Cancellation::new();
		let task = tokio::spawn({
			let stop = stop.clone();
			async move { hard_worker.run(stop).await }
		});
		started_again.notified().await;
		stop.cancel();
		let report = tokio::time::timeout(Duration::from_secs(2), task)
			.await
			.unwrap()
			.unwrap()
			.unwrap();
		assert_eq!(report.aborted, 1);
		assert_eq!(dropped.load(Ordering::SeqCst), 1);
		let released = queue.inspect(&second).await.unwrap().unwrap();
		assert_eq!(released.status, JobStatus::Pending);
		assert_eq!(released.attempts, 1);
		let recovery = queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.unwrap();
		assert!(queue.complete(&recovery).await.unwrap());
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// A graceful stop observes a database claim already executing before releasing runtime admission.
#[tokio::test]
async fn stop_waits_for_a_claim_already_executing_in_mariadb() {
	with_database("queue_claim_stop", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		let mut gate = queue.database().pool().acquire().await.unwrap();
		let acquired: i64 = sqlx::query_scalar("SELECT GET_LOCK(CONCAT(DATABASE(),':c'),0)")
			.fetch_one(&mut *gate).await.unwrap();
		assert_eq!(acquired, 1);
		sqlx::query("CREATE TRIGGER hold_claim BEFORE UPDATE ON db3_queue_jobs FOR EACH ROW BEGIN
			IF OLD.status='pending' AND NEW.status='running' THEN
				IF GET_LOCK(CONCAT(DATABASE(),':c'),8)=1 THEN
					DO RELEASE_LOCK(CONCAT(DATABASE(),':c'));
				ELSE SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='claim gate timed out';
				END IF;
			END IF;
		END").execute(queue.database().pool()).await.unwrap();
		let worker = worker(
			queue.clone(),
			|_| async { JobOutcome::Success },
			WorkerOptions::default(),
		);
		let stop = Cancellation::new();
		let mut task = tokio::spawn({
			let stop = stop.clone();
			async move { worker.run(stop).await }
		});
		// The reservation already selected its row when the trigger reaches the gate.
		let started = tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				let waiting: i64 = sqlx::query_scalar(
					"SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB=DATABASE() AND LOWER(STATE)='user lock'",
				)
				.fetch_one(queue.database().pool())
				.await
				.unwrap();
				if waiting > 0 {
					break;
				}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		}).await;
		stop.cancel();
		let early = tokio::time::timeout(Duration::from_millis(100), &mut task).await;
		let released: i64 = sqlx::query_scalar("SELECT RELEASE_LOCK(CONCAT(DATABASE(),':c'))")
			.fetch_one(&mut *gate).await.unwrap();
		assert_eq!(released, 1);
		started.unwrap();
		assert!(early.is_err(), "shutdown must observe the accepted claim");
		let report = tokio::time::timeout(Duration::from_secs(5), task)
			.await
			.unwrap()
			.unwrap()
			.unwrap();
		assert_eq!(report.claimed, 1);
		assert_eq!(report.succeeded, 1);
		assert_eq!(queue.inspect(&id).await.unwrap().unwrap().status, JobStatus::Succeeded);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Counts dropped async execution state to prove hard shutdown does not detach the handler.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
	/// Records the handler future's destruction regardless of how it ended.
	fn drop(&mut self) {
		self.0.fetch_add(1, Ordering::SeqCst);
	}
}

/// Installed metadata and executable handlers must agree before consuming any durable work.
#[tokio::test]
async fn version_mismatch_fails_without_executing_a_wrong_handler() {
	with_database("queue_version", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		sqlx::query("UPDATE db3_queue_jobs SET payload_version=2 WHERE id=?")
			.bind(&id)
			.execute(queue.database().pool())
			.await
			.unwrap();
		let called = Arc::new(AtomicUsize::new(0));
		let count = Arc::clone(&called);
		let worker = worker(
			queue.clone(),
			move |_| {
				let count = Arc::clone(&count);
				async move {
					count.fetch_add(1, Ordering::SeqCst);
					JobOutcome::Success
				}
			},
			WorkerOptions::default(),
		);
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Failed
		);
		assert_eq!(called.load(Ordering::SeqCst), 0);
		assert_eq!(
			queue.inspect(&id).await.unwrap().unwrap().status,
			JobStatus::Failed
		);
		assert!(Worker::new(
			queue.clone(),
			Arc::new(App::new(AppOptions::default()).unwrap()),
			HandlerRegistry::new(),
			WorkerOptions::default()
		)
		.is_err());
		let count: i64 =
			sqlx::query("SELECT COUNT(*) AS count FROM db3_queue_jobs WHERE status='failed'")
				.fetch_one(queue.database().pool())
				.await
				.unwrap()
				.try_get("count")
				.unwrap();
		assert_eq!(count, 1);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// A replaced token cancels the polled handler and cannot commit its late result.
#[tokio::test]
async fn lease_loss_drops_live_handler_before_outcome_commit() {
	with_database("queue_lost", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let started = Arc::new(Notify::new());
		let notify = Arc::clone(&started);
		let dropped = Arc::new(AtomicUsize::new(0));
		let counter = Arc::clone(&dropped);
		let worker = worker(
			queue.clone(),
			move |_| {
				let notify = Arc::clone(&notify);
				let counter = Arc::clone(&counter);
				async move {
					let _sentinel = DropCounter(counter);
					notify.notify_one();
					std::future::pending::<()>().await;
					JobOutcome::Success
				}
			},
			WorkerOptions {
				lease_duration: Duration::from_secs(2),
				heartbeat_interval: Duration::from_millis(200),
				..Default::default()
			},
		);
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		let task = tokio::spawn(async move { worker.run_once().await });
		started.notified().await;
		let replacement = ulid::Ulid::new().to_string();
		sqlx::query("UPDATE db3_queue_jobs SET lease_token=? WHERE id=?")
			.bind(&replacement)
			.bind(&id)
			.execute(queue.database().pool())
			.await
			.unwrap();
		let result = tokio::time::timeout(Duration::from_secs(2), task)
			.await
			.unwrap()
			.unwrap()
			.unwrap()
			.unwrap();
		assert_eq!(result.status, ProcessStatus::LeaseLost);
		assert_eq!(dropped.load(Ordering::SeqCst), 1);
		assert_eq!(
			queue.inspect(&id).await.unwrap().unwrap().status,
			JobStatus::Running
		);
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&id)
			.execute(queue.database().pool())
			.await
			.unwrap();
		let recovery = queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.unwrap();
		assert!(queue.complete(&recovery).await.unwrap());
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Synchronous closures use a separately bounded lane while async jobs share one host.
#[tokio::test]
async fn blocking_lane_has_an_independent_bound_and_is_drained() {
	with_database("queue_blocking", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let active = Arc::new(AtomicUsize::new(0));
		let maximum = Arc::new(AtomicUsize::new(0));
		let count = Arc::clone(&active);
		let peak = Arc::clone(&maximum);
		let worker = worker(
			queue.clone(),
			move |context| {
				let count = Arc::clone(&count);
				let peak = Arc::clone(&peak);
				async move {
					context
						.blocking
						.run(move || {
							let running = count.fetch_add(1, Ordering::SeqCst) + 1;
							peak.fetch_max(running, Ordering::SeqCst);
							std::thread::sleep(Duration::from_millis(40));
							count.fetch_sub(1, Ordering::SeqCst);
						})
						.await
						.unwrap();
					JobOutcome::Success
				}
			},
			WorkerOptions {
				concurrency: 3,
				blocking_concurrency: 1,
				poll_interval: Duration::from_millis(5),
				..Default::default()
			},
		);
		let mut ids = Vec::new();
		for number in 0..3 {
			ids.push(
				queue
					.dispatch(request(json!({"number":number})))
					.await
					.unwrap(),
			);
		}
		let stop = Cancellation::new();
		let task = tokio::spawn({
			let stop = stop.clone();
			async move { worker.run(stop).await }
		});
		for id in &ids {
			wait_for_status(&queue, id, JobStatus::Succeeded).await;
		}
		stop.cancel();
		assert_eq!(task.await.unwrap().unwrap().succeeded, 3);
		assert_eq!(maximum.load(Ordering::SeqCst), 1);
		assert_eq!(active.load(Ordering::SeqCst), 0);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// A handler deadline does not requeue beside a native closure that is known to still be running.
#[tokio::test]
async fn timeout_renews_until_started_native_work_finishes() {
	with_database("queue_native", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let started = Arc::new(Notify::new());
		let notify = Arc::clone(&started);
		let finished = Arc::new(AtomicUsize::new(0));
		let completion = Arc::clone(&finished);
		let worker = worker(
			queue.clone(),
			move |context| {
				let notify = Arc::clone(&notify);
				let completion = Arc::clone(&completion);
				async move {
					context
						.blocking
						.run(move || {
							notify.notify_one();
							std::thread::sleep(Duration::from_millis(2500));
							completion.fetch_add(1, Ordering::SeqCst);
						})
						.await
						.unwrap();
					JobOutcome::Success
				}
			},
			WorkerOptions {
				lease_duration: Duration::from_secs(1),
				heartbeat_interval: Duration::from_millis(200),
				job_timeout: Some(Duration::from_millis(30)),
				..Default::default()
			},
		);
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		let task = tokio::spawn(async move { worker.run_once().await });
		started.notified().await;
		tokio::time::sleep(Duration::from_millis(1500)).await;
		assert!(queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.is_none());
		assert_eq!(
			task.await.unwrap().unwrap().unwrap().status,
			ProcessStatus::Retried
		);
		assert_eq!(finished.load(Ordering::SeqCst), 1);
		assert_eq!(
			queue.inspect(&id).await.unwrap().unwrap().status,
			JobStatus::Pending
		);
		let next = queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.unwrap();
		assert!(queue.complete(&next).await.unwrap());
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Cooperative cancellation and hard grace keep renewing known native work before returning the job.
#[tokio::test]
async fn shutdown_does_not_overlap_a_cancelled_handlers_native_work() {
	with_database("queue_nat_stop", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let started = Arc::new(Notify::new());
		let notify = Arc::clone(&started);
		let finished = Arc::new(AtomicUsize::new(0));
		let completion = Arc::clone(&finished);
		let worker = worker(
			queue.clone(),
			move |context| {
				let notify = Arc::clone(&notify);
				let completion = Arc::clone(&completion);
				async move {
					tokio::select! {
						_ = context.cancellation.cancelled() => JobOutcome::Cancelled,
						result = context.blocking.run(move || {
							notify.notify_one();
							std::thread::sleep(Duration::from_millis(2500));
							completion.fetch_add(1, Ordering::SeqCst);
						}) => { result.unwrap(); JobOutcome::Success }
					}
				}
			},
			WorkerOptions {
				concurrency: 1,
				lease_duration: Duration::from_secs(1),
				heartbeat_interval: Duration::from_millis(200),
				drain_timeout: Duration::from_millis(20),
				cancellation_grace: Duration::from_millis(20),
				..Default::default()
			},
		);
		let id = queue.dispatch(request(json!({}))).await.unwrap();
		let stop = Cancellation::new();
		let task = tokio::spawn({
			let stop = stop.clone();
			async move { worker.run(stop).await }
		});
		started.notified().await;
		stop.cancel();
		tokio::time::sleep(Duration::from_millis(1500)).await;
		assert!(queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.is_none());
		let report = task.await.unwrap().unwrap();
		assert_eq!(report.cancelled, 1);
		assert_eq!(report.aborted, 0);
		assert_eq!(finished.load(Ordering::SeqCst), 1);
		let record = queue.inspect(&id).await.unwrap().unwrap();
		assert_eq!(record.status, JobStatus::Pending);
		assert_eq!(record.attempts, 0);
		let next = queue
			.claim(&["default".into()], Duration::from_secs(1))
			.await
			.unwrap()
			.unwrap();
		assert!(queue.complete(&next).await.unwrap());
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Releases a native wait when the async handler that owns a resource is destroyed.
struct ReleaseNativeOnDrop(Option<std::sync::mpsc::Sender<()>>);

impl Drop for ReleaseNativeOnDrop {
	/// Signals resource release without waiting or panicking during future destruction.
	fn drop(&mut self) {
		if let Some(sender) = self.0.take() {
			let _ = sender.send(());
		}
	}
}

/// Timeout drops async-owned resources before waiting for native work that may need those resources.
#[tokio::test]
async fn timeout_releases_handler_resources_before_native_drain() {
	with_database("queue_drop", |database| async move {
		let (_manager, queue) = setup(database).await.unwrap();
		let released = Arc::new(AtomicUsize::new(0));
		let observed = Arc::clone(&released);
		let worker = worker(
			queue.clone(),
			move |context| {
				let observed = Arc::clone(&observed);
				async move {
					let (sender, receiver) = std::sync::mpsc::channel();
					let _resource = ReleaseNativeOnDrop(Some(sender));
					context
						.blocking
						.run(move || {
							if receiver.recv_timeout(Duration::from_secs(1)).is_ok() {
								observed.fetch_add(1, Ordering::SeqCst);
							}
						})
						.await
						.unwrap();
					JobOutcome::Success
				}
			},
			WorkerOptions {
				job_timeout: Some(Duration::from_millis(30)),
				lease_duration: Duration::from_secs(1),
				heartbeat_interval: Duration::from_millis(200),
				..Default::default()
			},
		);
		queue.dispatch(request(json!({}))).await.unwrap();
		assert_eq!(
			worker.run_once().await.unwrap().unwrap().status,
			ProcessStatus::Retried
		);
		assert_eq!(released.load(Ordering::SeqCst), 1);
		queue.runtime().close().await.unwrap();
	})
	.await;
}

/// Caller-owned writes and queue acceptance commit together using a single queue-pool connection.
#[tokio::test]
async fn domain_transaction_enqueues_atomically_without_a_second_pool_connection() -> TestResult {
	with_database("queue_domain_tx", |observer| async move {
		let pool = sqlx::mysql::MySqlPoolOptions::new().max_connections(1)
			.connect_with(observer.pool().connect_options().as_ref().clone()).await?;
		let database = Database::from_pool(pool);
		let (_manager, queue) = setup(database.clone()).await?;
		sqlx::query("CREATE TABLE domain_intents(id VARCHAR(26) PRIMARY KEY, job_id CHAR(26) NULL)")
			.execute(database.pool()).await?;
		let operation = queue.runtime().enter()?;
		let mut input = request(json!({"website":"atomic · 東京"}));
		input.idempotency_key = Some("domain-operation".into());
		// The domain intent and its delivery must remain invisible together until their owner commits.
		let mut transaction = database.pool().begin().await?;
		sqlx::query("INSERT INTO domain_intents(id) VALUES('rolled_back')").execute(&mut *transaction).await?;
		let discarded = tokio::time::timeout(Duration::from_secs(3), queue.dispatch_in_transaction(&mut transaction, input.clone())).await??;
		let visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs WHERE id=?")
			.bind(&discarded).fetch_one(observer.pool()).await?;
		assert_eq!(visible, 0);
		transaction.rollback().await?;
		assert!(queue.inspect(&discarded).await?.is_none());
		// The exact receipt is stored on the domain row before one outer commit publishes both rows.
		let mut transaction = database.pool().begin().await?;
		let accepted = queue.dispatch_in_transaction(&mut transaction, input.clone()).await?;
		sqlx::query("INSERT INTO domain_intents(id,job_id) VALUES('committed',?)")
			.bind(&accepted).execute(&mut *transaction).await?;
		transaction.commit().await?;
		assert_eq!(queue.inspect(&accepted).await?.unwrap().data, input.data);
		assert_eq!(queue.dispatch(input.clone()).await?, accepted);
		let mut transaction = database.pool().begin().await?;
		assert_eq!(queue.dispatch_in_transaction(&mut transaction, input.clone()).await?, accepted);
		input.data = json!({"website":"changed"});
		assert!(matches!(queue.dispatch_in_transaction(&mut transaction, input).await, Err(db3_app::queue::QueueError::IdempotencyConflict)));
		transaction.rollback().await?;
		let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM domain_intents").fetch_one(observer.pool()).await?;
		assert_eq!(rows, 1);
		drop(operation);
		queue.runtime().close().await?;
		database.close().await;
		Ok(())
	}).await
}

/// A transaction selecting another schema fails before any queue rows can be written.
#[tokio::test]
async fn transaction_enqueue_rejects_another_selected_database() -> TestResult {
	with_database("queue_tx_owner", |database| async move {
		let (_manager, queue) = setup(database).await?;
		let nested_queue = queue.clone();
		with_database("queue_tx_other", |other| async move {
			let mut transaction = other.pool().begin().await?;
			let result = nested_queue.dispatch_in_transaction(&mut transaction, request(json!({}))).await;
			assert!(matches!(result, Err(db3_app::queue::QueueError::Definition(_))));
			transaction.rollback().await?;
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		}).await?;
		queue.runtime().close().await?;
		Ok(())
	}).await
}

/// Field-aware savepoints compose domain writes and queue receipts on one connection through commit or rollback.
#[tokio::test]
async fn scoped_enqueue_preserves_savepoint_ownership_and_outer_atomicity() -> TestResult {
	with_database("queue_scoped_tx", |observer| async move {
		let pool = sqlx::mysql::MySqlPoolOptions::new().max_connections(1).connect_with(observer.pool().connect_options().as_ref().clone()).await?;
		let database = Database::from_pool(pool);
		let (_manager, queue) = setup(database.clone()).await?;
		let permit = queue.runtime().enter()?;
		let transaction = database.begin().await?;
		let parent = transaction.scope();
		let nested = parent.begin().await?;
		assert!(matches!(queue.dispatch_in_scope(&parent, request(json!({}))).await, Err(db3_app::queue::QueueError::Definition(_))));
		let mut input = request(json!({"publication":"exact confirmed revision"}));
		input.idempotency_key = Some("publication:revision:page-crawl".into());
		let rolled_back = tokio::time::timeout(Duration::from_secs(3), queue.dispatch_in_scope(&nested.scope(), input.clone())).await??;
		nested.rollback().await?;
		assert!(parent.fetch_optional(sqlx::query("SELECT id FROM db3_queue_jobs WHERE id=?").bind(&rolled_back)).await?.is_none());
		let nested = parent.begin().await?;
		let accepted = queue.dispatch_in_scope(&nested.scope(), input.clone()).await?;
		assert_eq!(queue.dispatch_in_scope(&nested.scope(), input.clone()).await?, accepted);
		nested.commit().await?;
		let visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs WHERE id=?").bind(&accepted).fetch_one(observer.pool()).await?;
		assert_eq!(visible, 0, "A committed savepoint still waits for its outer domain commit.");
		transaction.commit().await?;
		assert_eq!(queue.inspect(&accepted).await?.unwrap().data, input.data);
		assert!(matches!(queue.dispatch_in_scope(&parent, input).await, Err(db3_app::queue::QueueError::Definition(_))));
		drop(permit); queue.runtime().close().await?; database.close().await;
		Ok(())
	}).await
}
