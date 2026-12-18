//! Recorded worker lifecycle through the installed catalogue and real MariaDB.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use db3_app::queue::{
	current_job_run, initialize_job_run_history, JobOutcome, JobRunExecution, JobRunProgress,
	JobStatus, NewJobRun, ProcessStatus, Queue, QueueError, RetryOptions, WorkerOptions,
};
use futures_util::future::try_join_all;
use serde::Deserialize;
use serde_json::json;

use super::support::{with_database, TestResult};
use super::{request, setup, worker};

const JOB: &str = "jobs.perform";
const TENANT: &str = "tenant";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Lifecycle {
	version: u32,
	checkpoints_per_attempt: usize,
	cases: Vec<LifecycleCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LifecycleCase {
	mode: String,
	max_tries: u32,
	statuses: Vec<String>,
	attempts: Vec<String>,
	completed: i32,
	events: usize,
}

/// Normal dispatch preserves the receipt, saved input, and caller-owned SQL boundary.
#[tokio::test]
async fn named_recorded_dispatch_keeps_original_acceptance() -> TestResult {
	use db3_app::apps::{AppDefinition, AppManager, AppManifest, Apps, JobDefinition};
	use db3_app::db::migrations::MigrationPolicy;

	with_database("named_job_run", |database| async move {
		let mut app = AppDefinition::new(AppManifest::new("jobs", "Jobs", "1.0.0")?);
		app.jobs.push(JobDefinition::new("perform", 1).recorded(|data| {
			let tenant = data["tenant"].as_str().unwrap_or_default();
			Ok(NewJobRun::new(JOB, tenant, data.clone()))
		}));
		let manager = AppManager::new(database.clone(), Apps::new(vec![app])?);
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		initialize_job_run_history(&database).await?;
		manager.install("jobs", MigrationPolicy::default()).await?;
		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(Arc::clone(&runtime))?;
		let mut submission = request(json!({"tenant": TENANT, "note": "first"}));
		submission.idempotency_key = Some("note-summary".into());
		let (first, second) = tokio::join!(queue.dispatch(submission.clone()), queue.dispatch(submission.clone()));
		let id = first?;
		assert_eq!(second?, id);
		submission.data["note"] = json!("changed");
		assert!(matches!(queue.dispatch(submission).await, Err(QueueError::IdempotencyConflict)));
		let accepted = queue.inspect(&id).await?.ok_or("recorded delivery missing")?;
		let reference = accepted.data;
		assert_eq!(reference.as_object().map(|value| value.len()), Some(2));
		assert_eq!(reference["deliveryKey"], id);
		let run = reference["runId"].as_str().ok_or("recorded run missing")?;
		assert_eq!(queue.find_job_run(TENANT, run).await?.input["note"], "first");

		let mut connection = database.pool().acquire().await?;
		sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *connection).await?;
		let mut transaction = sqlx::Connection::begin(&mut *connection).await?;
		let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(&mut *transaction).await?;
		assert_eq!(before, 1);
		let mut repeated = request(json!({"tenant": TENANT}));
		repeated.idempotency_key = Some("visible-after-snapshot".into());
		let committed = queue.dispatch(repeated.clone()).await?;
		match queue.dispatch_in_transaction(&mut transaction, repeated.clone()).await {
			Ok(receipt) => assert_eq!(receipt, committed),
			Err(QueueError::Database(error)) if error.as_database_error()
				.and_then(|error| error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
				.is_some_and(|error| error.number() == 1020) =>
			{
				// A snapshot conflict requires a retry of the enclosing application transaction.
				transaction.rollback().await?;
				transaction = sqlx::Connection::begin(&mut *connection).await?;
				assert_eq!(queue.dispatch_in_transaction(&mut transaction, repeated).await?, committed);
			}
			Err(error) => return Err(error.into()),
		}
		assert!(queue.dispatch_in_transaction(&mut transaction, request(json!({"note":"missing tenant"}))).await.is_err());
		let accepted = queue.dispatch_in_transaction(&mut transaction, request(json!({"tenant": TENANT}))).await?;
		transaction.commit().await?;
		drop(connection);
		assert!(queue.inspect(&accepted).await?.is_some());
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.executor()).await?;
		assert_eq!(count, 3);

		let mut transaction = database.pool().begin().await?;
		let rolled_back = queue.dispatch_in_transaction(&mut transaction, request(json!({"tenant": TENANT}))).await?;
		transaction.rollback().await?;
		assert!(queue.inspect(&rolled_back).await?.is_none());
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_runs WHERE delivery_key=?")
			.bind(rolled_back).fetch_one(database.executor()).await?;
		assert_eq!(count, 0);
		runtime.close().await?;
		Ok(())
	}).await
}

/// Exercises the same lifecycle on Redis with the run and its evidence stored in MariaDB.
#[cfg(feature = "redis-queue")]
#[tokio::test]
async fn shared_recorded_redis_lifecycle() -> TestResult {
	use db3_app::queue::redis_backend::{
		Envelope, Outcome, RedisQueueDriver, RedisQueueOptions, RedisWorker, Selection, Snapshot,
		WorkerOptions as RedisWorkerOptions,
	};
	use futures_util::FutureExt;
	use std::panic::{resume_unwind, AssertUnwindSafe};

	let (Ok(endpoint), Some(root)) = (
		std::env::var("DB3_TEST_REDIS_URL"),
		std::env::var_os("DB3_CONTRACTS_DIR"),
	) else {
		return Ok(());
	};
	let url = url::Url::parse(&endpoint)?;
	if url.scheme() != "redis"
		|| !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
	{
		return Err("use disposable Redis on loopback for recorded jobs".into());
	}
	let prefix = format!("db3:recorded-redis:{}", ulid::Ulid::new());
	let driver = Arc::new(
		RedisQueueDriver::connect(&endpoint, &prefix, RedisQueueOptions::default()).await?,
	);
	let path = PathBuf::from(root).join("fixtures/job-run-lifecycle-v1.json");
	let fixture: Lifecycle = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	let broker = Arc::clone(&driver);
	let result = AssertUnwindSafe(with_database("recorded_redis", |database| async move {
		initialize_job_run_history(&database).await?;
		let (_manager, queue) = setup(database).await?;
		for example in fixture.cases {
			let id = queue.create_job_run(NewJobRun::new(JOB, TENANT, json!({"mode": example.mode}))).await?;
			let envelope = Envelope::new(JOB, json!({}), example.max_tries)?;
			let mut options = envelope.value().clone();
			options["backoff"] = json!({ "strategy": "linear", "initialSeconds": 0, "maxSeconds": 0, "jitter": false });
			let delivery = broker.push_recorded(&queue, TENANT, &id, "runs", Envelope::from_json(options)?, Duration::ZERO, None).await?;
			let Some(Snapshot::Queued(pending)) = broker.inspect(&delivery).await? else {
				return Err("recorded Redis delivery missing".into());
			};
			let reference = &pending.value()["data"];
			assert_eq!(reference["runId"], id);
			assert_eq!(reference.as_object().map(|value| value.len()), Some(2));
			assert!(reference["deliveryKey"].as_str().is_some_and(|value| !value.is_empty()));
			let mut worker = RedisWorker::new(Arc::clone(&broker), RedisWorkerOptions {
				selection: Selection { names: vec!["runs".into()], ..Default::default() },
				..Default::default()
			})?;
			let increment = fixture.checkpoints_per_attempt;
			let store = queue.clone();
			worker.register_recorded(JOB, queue.clone(), move |_| {
				let store = store.clone();
				async move {
					let execution = current_job_run().unwrap();
					let run = execution.run().await.unwrap();
					try_join_all((0..increment).map(|_| execution.checkpoint(checkpoint))).await.unwrap();
					match run.input["mode"].as_str().unwrap() {
						"retry" if run.attempt_count == 1 => return Outcome::Retry("temporary failure".into()),
						"defer" if run.attempt_count == 1 => return Outcome::Deferred(Duration::ZERO),
						"terminal" => return Outcome::Failed("provider balance exhausted".into()),
						"blocked" => return execution.block_broker("operator review required"),
						"cancel" => {
							store.request_job_run_cancellation(TENANT, &run.id).await.unwrap();
							assert!(matches!(execution.assert_active().await, Err(QueueError::JobRunCancelled)));
							return Outcome::Success(None);
						}
						_ => {}
					}
					execution.log("info", "Work saved", json!({})).await.unwrap();
					Outcome::Success(None)
				}
			})?;
			let stop = db3_app::queue::Cancellation::new();
			for expected in example.statuses {
				assert!(worker.run_once(&stop).await?.is_some());
				assert_eq!(queue.find_job_run(TENANT, &id).await?.status, expected);
			}
			broker.push("runs", &pending, Duration::ZERO, None).await?;
			assert_eq!(worker.run_once(&stop).await?.map(|result| result.status), Some(ProcessStatus::Succeeded));
			let saved = queue.find_job_run(TENANT, &id).await?;
			assert_eq!(saved.progress.state, json!({ "saved": example.completed }));
			assert_eq!(statuses(&queue, &id).await?, example.attempts);
			assert_eq!(queue.job_run_events(TENANT, &id, "").await?.len(), example.events);
			assert!(broker.failed_jobs(10).await?.is_empty());
		}
		let failed_id = queue.create_job_run(NewJobRun::new(JOB, TENANT, json!({}))).await?;
		assert!(broker.push_recorded(&queue, TENANT, &failed_id, " invalid lane", Envelope::new(JOB, json!({}), 1)?, Duration::ZERO, None).await.is_err());
		let failed = queue.find_job_run(TENANT, &failed_id).await?;
		assert_eq!(failed.status, "failed");
		assert!(failed.error.is_some() && failed.attempt_count == 0);
		queue.runtime().close().await?;
		Ok(())
	})).catch_unwind().await;
	driver.close().await;
	let mut raw = redis::Client::open(endpoint)?
		.get_multiplexed_async_connection()
		.await?;
	let keys: Vec<String> = redis::cmd("KEYS")
		.arg(format!("{prefix}:*"))
		.query_async(&mut raw)
		.await?;
	if !keys.is_empty() {
		let _: u64 = redis::cmd("UNLINK").arg(keys).query_async(&mut raw).await?;
	}
	match result {
		Ok(result) => result,
		Err(panic) => resume_unwind(panic),
	}
}

/// Proves the shared TypeScript and Go lifecycle with the standard Rust worker.
#[tokio::test]
async fn shared_recorded_job_run_lifecycle() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let path = PathBuf::from(root).join("fixtures/job-run-lifecycle-v1.json");
	let fixture: Lifecycle = serde_json::from_slice(&std::fs::read(path)?)?;
	assert_eq!(fixture.version, 1);
	with_database("recorded_jobs", |database| async move {
		initialize_job_run_history(&database).await?;
		let (_manager, queue) = setup(database).await?;
		let increment = fixture.checkpoints_per_attempt;
		for example in fixture.cases {
			let (id, delivery) =
				launch(&queue, &example.mode, &example.mode, example.max_tries).await?;
			let envelope = queue.inspect(&delivery).await?.unwrap();
			assert_eq!(
				envelope.data,
				json!({ "runId": id, "deliveryKey": delivery })
			);
			assert_eq!(queue.find_job_run(TENANT, &id).await?.status, "waiting");
			assert!(matches!(
				queue.enqueue_job_run(TENANT, &id, request(json!({}))).await,
				Err(QueueError::JobRunDispatched)
			));
			let handler_queue = queue.clone();
			let runner = worker(
				queue.clone(),
				move |_| {
					let handler_queue = handler_queue.clone();
					async move {
						let execution = current_job_run().unwrap();
						let run = execution.run().await.unwrap();
						try_join_all((0..increment).map(|_| execution.checkpoint(checkpoint)))
							.await
							.unwrap();
						match run.input["mode"].as_str().unwrap() {
							"retry" if run.attempt_count == 1 => {
								return JobOutcome::Retry("temporary failure".into())
							}
							"defer" if run.attempt_count == 1 => {
								return JobOutcome::Defer {
									delay: Duration::ZERO,
									reason: "provider unavailable".into(),
								}
							}
							"terminal" => {
								return JobOutcome::Fail("provider balance exhausted".into())
							}
							"blocked" => return execution.block("operator review required"),
							"cancel" => {
								handler_queue
									.request_job_run_cancellation(TENANT, &run.id)
									.await
									.unwrap();
								assert!(matches!(
									execution.assert_active().await,
									Err(QueueError::JobRunCancelled)
								));
								return JobOutcome::Success;
							}
							_ => {}
						}
						execution
							.log("info", "Work saved", json!({}))
							.await
							.unwrap();
						JobOutcome::Success
					}
				},
				WorkerOptions {
					queues: vec![example.mode.clone()],
					..Default::default()
				},
			);
			for (index, expected) in example.statuses.iter().enumerate() {
				assert!(runner.run_once().await?.is_some());
				let run = queue.find_job_run(TENANT, &id).await?;
				assert_eq!(
					&run.status,
					expected,
					"case {} attempt {}",
					example.mode,
					index + 1
				);
				assert_eq!(run.progress.completed, ((index + 1) * increment) as i32);
			}
			let run = queue.find_job_run(TENANT, &id).await?;
			assert_eq!(run.progress.state, json!({ "saved": example.completed }));
			assert_eq!(run.input, json!({ "mode": example.mode }));
			assert_eq!(statuses(&queue, &id).await?, example.attempts);
			assert_eq!(
				queue.job_run_events(TENANT, &id, "").await?.len(),
				example.events
			);
			assert!(matches!(
				queue.find_job_run("Tenant", &id).await,
				Err(QueueError::JobRunNotFound)
			));
			assert!(queue.job_run_events("Tenant", &id, "").await?.is_empty());
			assert!(queue.job_run_attempts("Tenant", &id, 0).await?.is_empty());
			if example.mode == "terminal" {
				assert!(queue
					.retry_failed(&envelope.owner, &delivery, RetryOptions::default())
					.await
					.is_err());
			}
		}
		let id = queue
			.create_job_run(NewJobRun::new(JOB, TENANT, json!({})))
			.await?;
		let mut invalid = request(json!({}));
		invalid.max_attempts = 0;
		assert!(queue.enqueue_job_run(TENANT, &id, invalid).await.is_err());
		let failed = queue.find_job_run(TENANT, &id).await?;
		assert_eq!(failed.status, "failed");
		assert!(failed.delivery_key.is_none() && failed.error.is_some());
		assert!(current_job_run().is_none());
		queue.runtime().close().await?;
		Ok(())
	})
	.await
}

/// Forces a rejected settlement, then proves recovery resumes the checkpoint and refuses stale writes.
#[tokio::test]
async fn recorded_job_run_recovers_a_rejected_settlement() -> TestResult {
	with_database("recorded_retry", |database| async move {
		initialize_job_run_history(&database).await?;
		let (_manager, queue) = setup(database.clone()).await?;
		let old = Arc::new(Mutex::new(None::<JobRunExecution>));
		let saved = old.clone();
		let runner = worker(queue.clone(), move |_| {
			let saved = saved.clone();
			async move {
				let execution = current_job_run().unwrap();
				saved.lock().unwrap().get_or_insert_with(|| execution.clone());
				execution.checkpoint(checkpoint).await.unwrap();
				JobOutcome::Success
			}
		}, WorkerOptions::default());
		let (id, delivery) = launch(&queue, "default", "complete", 2).await?;
		sqlx::query("CREATE TRIGGER deny_run_completion BEFORE UPDATE ON job_runs FOR EACH ROW
			BEGIN IF NEW.status='completed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject run settlement'; END IF; END")
			.execute(database.executor()).await?;
		assert!(runner.run_once().await.is_err());
		assert_eq!(queue.inspect(&delivery).await?.unwrap().status, JobStatus::Running);
		let run = queue.find_job_run(TENANT, &id).await?;
		assert_eq!(run.status, "running");
		assert_eq!(run.progress.completed, 1);
		assert_eq!(statuses(&queue, &id).await?, ["running"]);
		sqlx::query("DROP TRIGGER deny_run_completion").execute(database.executor()).await?;
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&delivery).execute(database.executor()).await?;
		assert_eq!(runner.run_once().await?.unwrap().status, ProcessStatus::Succeeded);
		let stale = old.lock().unwrap().take().unwrap();
		assert!(matches!(stale.checkpoint(checkpoint).await, Err(QueueError::JobRunLeaseLost)));
		let run = queue.find_job_run(TENANT, &id).await?;
		assert_eq!(run.status, "completed");
		assert_eq!(run.progress.completed, 2);
		assert_eq!(statuses(&queue, &id).await?, ["interrupted", "completed"]);
		queue.runtime().close().await?;
		Ok(())
	}).await
}

/// Proves only the active execution supplies parent context and that its cancellation stops the child.
#[tokio::test]
async fn recorded_job_run_cancels_its_queued_child() -> TestResult {
	with_database("recorded_child", |database| async move {
		initialize_job_run_history(&database).await?;
		let (_manager, queue) = setup(database).await?;
		let child = Arc::new(Mutex::new(None::<String>));
		let saved = child.clone();
		let producer = queue.clone();
		let parent_runner = worker(
			queue.clone(),
			move |_| {
				let (producer, saved) = (producer.clone(), saved.clone());
				async move {
					let parent = current_job_run().unwrap();
					let (child_id, _) = launch(&producer, "children", "complete", 1).await.unwrap();
					*saved.lock().unwrap() = Some(child_id);
					producer
						.request_job_run_cancellation(TENANT, parent.id())
						.await
						.unwrap();
					JobOutcome::Success
				}
			},
			WorkerOptions::default(),
		);
		let (id, _) = launch(&queue, "default", "complete", 1).await?;
		assert_eq!(
			parent_runner.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		assert!(current_job_run().is_none());
		let child_id = child.lock().unwrap().take().unwrap();
		let children = worker(
			queue.clone(),
			|_| async { panic!("cancelled child ran application code") },
			WorkerOptions {
				queues: vec!["children".into()],
				..Default::default()
			},
		);
		assert_eq!(
			children.run_once().await?.unwrap().status,
			ProcessStatus::Succeeded
		);
		let child = queue.find_job_run(TENANT, &child_id).await?;
		assert_eq!(child.parent_run_id.as_deref(), Some(id.as_str()));
		assert_eq!(child.status, "cancelled");
		assert_eq!(child.progress.completed, 0);
		queue.runtime().close().await?;
		Ok(())
	})
	.await
}

/// Advances one counted unit using only the current checkpoint.
fn checkpoint(progress: &mut JobRunProgress) {
	progress.completed += 1;
	progress.state = json!({ "saved": progress.completed });
}

/// Accepts an installed job and returns its run and delivery identities.
async fn launch(
	queue: &Queue,
	lane: &str,
	mode: &str,
	tries: u32,
) -> Result<(String, String), QueueError> {
	let id = queue
		.create_job_run(NewJobRun::new(JOB, TENANT, json!({ "mode": mode })))
		.await?;
	let mut dispatch = request(json!({}));
	dispatch.queue = lane.into();
	dispatch.max_attempts = tries;
	dispatch.fail_on_expired_final_attempt = true;
	let delivery = queue.enqueue_job_run(TENANT, &id, dispatch).await?;
	Ok((id, delivery))
}

/// Reads the durable attempt outcomes in sequence through the tenant-scoped API.
async fn statuses(queue: &Queue, id: &str) -> Result<Vec<String>, QueueError> {
	Ok(queue
		.job_run_attempts(TENANT, id, 0)
		.await?
		.into_iter()
		.map(|attempt| attempt.status)
		.collect())
}
