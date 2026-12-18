//! Actual MariaDB scheduler coverage, restart, replica and dispatch-recovery tests.

#[path = "../../testing/mod.rs"]
mod support;
#[path = "operations.rs"]
mod operations;
#[path = "recorded.rs"]
mod recorded;

use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{
	AppDefinition, AppManager, AppManifest, Apps, JobDefinition, RuntimeSession, ScheduleDefinition,
};
use db3_app::db::Database;
use db3_app::queue::{Cancellation, HandlerRegistry, JobOutcome, JobStatus, ProcessStatus, Queue, Worker, WorkerOptions};
use db3_app::scheduler::{
	OccurrenceStatus, QueuedScheduler, ScheduleBinding, Scheduler, SchedulerError, SchedulerOptions,
};
use db3_app::{App, AppOptions};
use serde_json::json;

use support::with_database;

/// Ensures an assertion failure cannot leave a scheduler task running in its fixture.
struct AbortTask<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortTask<T> {
	/// Cancels an owned test task if the test exits before it settles naturally.
	fn drop(&mut self) {
		self.0.abort();
	}
}

/// Defines a real installed feature with one or two reusable interval schedules.
fn applications(two_schedules: bool) -> Apps {
	let mut app = AppDefinition::new(AppManifest::new("reports", "Reports", "1.0.0").unwrap());
	app.jobs.push(JobDefinition::new("refresh", 1));
	app.schedules
		.push(ScheduleDefinition::new("hourly", "refresh", 1, 10));
	if two_schedules {
		app.schedules
			.push(ScheduleDefinition::new("summary", "refresh", 1, 10));
	}
	Apps::new(vec![app]).unwrap()
}

/// Initializes metadata offline, installs the app and admits its first real runtime.
async fn prepare(
	database: Database,
	two_schedules: bool,
) -> (AppManager, Arc<RuntimeSession>, Arc<Queue>) {
	let manager = AppManager::new(database.clone(), applications(two_schedules));
	manager.initialize().await.unwrap();
	Queue::initialize(&database).await.unwrap();
	Scheduler::initialize(&database).await.unwrap();
	manager
		.install("reports", Default::default())
		.await
		.unwrap();
	let runtime = manager.start_runtime().await.unwrap();
	let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
	(manager, runtime, queue)
}

/// Creates complete payload bindings and a small explicit occurrence budget.
fn scheduler(runtime: Arc<RuntimeSession>, queue: Arc<Queue>, budget: usize) -> Scheduler {
	let bindings = runtime
		.active_apps()
		.schedules()
		.into_iter()
		.map(|schedule| ScheduleBinding::new(schedule.name, json!({"report": "weekly"})))
		.collect();
	Scheduler::new(
		runtime,
		queue,
		bindings,
		SchedulerOptions {
			max_occurrences_per_tick: budget,
			..Default::default()
		},
	)
	.unwrap()
}

/// Binds the app-declared payload and queue to the delayed-worker scheduling policy.
fn queued_scheduler(runtime: &Arc<RuntimeSession>, queue: &Arc<Queue>) -> QueuedScheduler {
	let bindings = runtime.active_apps().schedule_bindings();
	QueuedScheduler::new(Arc::clone(runtime), Arc::clone(queue), bindings).unwrap()
}

/// Proves the shared scheduled delivery through independent admissions and a replacement worker.
#[tokio::test]
#[ignore = "requires MariaDB and the shared editions contract bundle"]
async fn shared_queued_scheduler_delivery() {
	let path = std::path::PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").unwrap());
	let fixture: serde_json::Value = serde_json::from_slice(
		&std::fs::read(path.join("fixtures/scheduler-v1.json")).unwrap(),
	).unwrap();
	let delivery = &fixture["delivery"];
	let schedule_name = delivery["name"].as_str().unwrap().to_owned();
	let (owner, local_schedule) = schedule_name.split_once('.').unwrap();
	let (_, local_job) = delivery["job"].as_str().unwrap().rsplit_once('.').unwrap();
	let job_name = format!("{owner}.{local_job}");
	let version = u32::try_from(delivery["version"].as_u64().unwrap()).unwrap();
	let queue_name = delivery["queue"].as_str().unwrap().to_owned();
	let payload = delivery["payload"].clone();
	let timestamp = |key: &str| {
		chrono::DateTime::parse_from_rfc3339(delivery[key].as_str().unwrap()).unwrap().timestamp()
	};
	let (seed, due, manual_at) = (timestamp("lateSeed"), timestamp("lateDue"), timestamp("manualAt"));

	let mut app = AppDefinition::new(AppManifest::new(owner, "Notes", "1.0.0").unwrap());
	app.jobs.push(JobDefinition::new(local_job, version));
	app.schedules.push(
		ScheduleDefinition::every_minutes(local_schedule, local_job, version, 1).unwrap()
			.with_data(payload.clone()).on_queue(queue_name.clone()),
	);
	let apps = Apps::new(vec![app]).unwrap();
	with_database("schedule_job", |database| async move {
		let manager = AppManager::new(database.clone(), apps);
		manager.initialize().await.unwrap();
		Queue::initialize(&database).await.unwrap();
		Scheduler::initialize(&database).await.unwrap();
		manager.install("notes", Default::default()).await.unwrap();
		let source = manager.start_runtime().await.unwrap();
		let peer = manager.start_runtime().await.unwrap();
		let source_service = queued_scheduler(&source, &Arc::new(Queue::new(Arc::clone(&source)).unwrap()));
		let peer_service = queued_scheduler(&peer, &Arc::new(Queue::new(Arc::clone(&peer)).unwrap()));
		let (left, right) = tokio::join!(source_service.keep_at(seed), peer_service.keep_at(seed));
		let (left, right) = (left.unwrap(), right.unwrap());
		assert_eq!((left.len(), right.len(), left[0].due_at), (1, 1, due));
		assert_eq!(left[0].job_id, right[0].job_id);
		let late = left[0].job_id.clone().unwrap();
		source.close().await.unwrap();
		peer.close().await.unwrap();
		drop((source_service, peer_service));

		let runtime = manager.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let scheduler = Arc::new(queued_scheduler(&runtime, &queue));
		let mut handlers = HandlerRegistry::new();
		let observed = Arc::clone(&scheduler);
		let observed_name = schedule_name.clone();
		let observed_late = late.clone();
		handlers.register(job_name, version, move |job| {
			let observed = Arc::clone(&observed);
			let observed_name = observed_name.clone();
			let observed_late = observed_late.clone();
			let expected_payload = payload.clone();
			async move {
				assert_eq!(job.delivery.record.data, expected_payload);
				if job.delivery.record.id == observed_late {
					let history = observed.occurrences(&observed_name, 10).await.unwrap();
					assert_eq!(history.len(), 2);
					assert_eq!(history[1].job_id.as_deref(), Some(observed_late.as_str()));
					assert!(history[0].due_at > history[1].due_at + 60);
				}
				JobOutcome::Success
			}
		}).unwrap();
		let worker = scheduler.bind_worker(Worker::new(
			(*queue).clone(),
			Arc::new(App::new(AppOptions::default()).unwrap()),
			handlers,
			WorkerOptions { queues: vec![queue_name], ..Default::default() },
		).unwrap());

		// A refused acknowledgement leaves neither the next occurrence nor its queue job.
		sqlx::query("CREATE TRIGGER refuse_schedule_ack BEFORE UPDATE ON db3_schedule_occurrences
			FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture acknowledgement failure'")
			.execute(database.pool()).await.unwrap();
		let deferred = worker.run_once().await.unwrap().unwrap();
		assert_eq!((deferred.job_id, deferred.status), (late.clone(), ProcessStatus::Deferred));
		let stored = queue.inspect(&late).await.unwrap().unwrap();
		assert_eq!((stored.status, stored.attempts), (JobStatus::Pending, 0));
		let deferred = scheduler.history(Some("deferred"), 1).await.unwrap();
		assert_eq!(deferred[0].job_id.as_deref(), Some(late.as_str()));
		assert_eq!(deferred[0].attempts, 0);
		assert_eq!(scheduler.occurrences(&schedule_name, 10).await.unwrap().len(), 1);
		let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.pool()).await.unwrap();
		assert_eq!(jobs, 1);
		sqlx::query("DROP TRIGGER refuse_schedule_ack").execute(database.pool()).await.unwrap();
		sqlx::query("UPDATE db3_queue_jobs SET available_at_ms=0 WHERE id=?")
			.bind(&late).execute(database.pool()).await.unwrap();

		let completed = worker.run_once().await.unwrap().unwrap();
		assert_eq!((completed.job_id, completed.status), (late.clone(), ProcessStatus::Succeeded));
		let history = scheduler.occurrences(&schedule_name, 10).await.unwrap();
		assert_eq!(history.len(), 2);
		let next = &history[0];
		let next_id = next.job_id.as_deref().unwrap();
		let now: i64 = sqlx::query_scalar("SELECT UNIX_TIMESTAMP()")
			.fetch_one(database.pool()).await.unwrap();
		assert!((now / 60 * 60..=now / 60 * 60 + 60).contains(&next.due_at));
		assert_eq!(queue.inspect(next_id).await.unwrap().unwrap().status, JobStatus::Pending);

		sqlx::query("DELETE FROM db3_queue_jobs WHERE id=?")
			.bind(next_id).execute(database.pool()).await.unwrap();
		let repaired = scheduler.keep_at(next.due_at - 1).await.unwrap();
		assert_eq!(repaired[0].due_at, next.due_at);
		assert_ne!(repaired[0].job_id, next.job_id);
		let first = scheduler.run_now_at(&schedule_name, manual_at).await.unwrap();
		let second = scheduler.run_now_at(&schedule_name, manual_at).await.unwrap();
		assert_eq!((first.due_at, second.due_at), (manual_at, manual_at + 1));
		assert_ne!(first.job_id, second.job_id);
		for _ in 0..2 {
			assert_eq!(worker.run_once().await.unwrap().unwrap().status, ProcessStatus::Succeeded);
		}
		for receipt in [first, second] {
			let job = queue.inspect(receipt.job_id.as_deref().unwrap()).await.unwrap().unwrap();
			assert_eq!((job.status, job.attempts), (JobStatus::Succeeded, 1));
		}
		assert_eq!(scheduler.occurrences(&schedule_name, 10).await.unwrap().len(), 4);
		runtime.close().await.unwrap();
	}).await;
}

/// A long idle-poll ceiling must not delay the next actual scheduled boundary.
#[tokio::test]
async fn run_wakes_at_next_occurrence_before_idle_poll_ceiling() {
	with_database("schedule_wakeup",|database|async move {
		let mut app=AppDefinition::new(AppManifest::new("reports","Reports","1.0.0").unwrap());app.jobs.push(JobDefinition::new("refresh",1));app.schedules.push(ScheduleDefinition::new("hourly","refresh",1,1));
		let manager=AppManager::new(database.clone(),Apps::new(vec![app]).unwrap());manager.initialize().await.unwrap();Queue::initialize(&database).await.unwrap();Scheduler::initialize(&database).await.unwrap();manager.install("reports",Default::default()).await.unwrap();
		let runtime=manager.start_runtime().await.unwrap();let queue=Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let scheduler=Scheduler::new(Arc::clone(&runtime),queue,vec![ScheduleBinding::new("reports.hourly",json!({}))],SchedulerOptions{poll_interval:Duration::from_secs(60),..Default::default()}).unwrap();
		let cancellation=Cancellation::new();let signal=cancellation.clone();let mut task=AbortTask(tokio::spawn(async move{scheduler.run(signal).await}));
		tokio::time::timeout(Duration::from_secs(4),async {loop {let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_schedule_occurrences WHERE status='enqueued'").fetch_one(database.pool()).await.unwrap();if count>=2 {break;}tokio::time::sleep(Duration::from_millis(20)).await;}}).await.expect("next boundary must dispatch without waiting60seconds");
		cancellation.cancel();(&mut task.0).await.unwrap().unwrap();runtime.close().await.unwrap();
	}).await;
}

/// Daily coverage starts at the current minute, then catches up distinct UTC occurrences across DST.
#[tokio::test]
async fn calendar_occurrences_survive_restart_and_dst_fold() {
	with_database("schedule_daily", |database| async move {
		let mut app=AppDefinition::new(AppManifest::new("reports","Reports","1.0.0").unwrap());
		app.jobs.push(JobDefinition::new("refresh",1));
		app.schedules.push(ScheduleDefinition::daily_at("daily","refresh",1,"01:30","Europe/London").unwrap());
		let manager=AppManager::new(database.clone(),Apps::new(vec![app]).unwrap());
		manager.initialize().await.unwrap(); Queue::initialize(&database).await.unwrap(); Scheduler::initialize(&database).await.unwrap();
		manager.install("reports",Default::default()).await.unwrap();
		let runtime=manager.start_runtime().await.unwrap();
		let queue=Arc::new(Queue::new(runtime.clone()).unwrap());
		let service=scheduler(runtime.clone(),queue.clone(),10);
		let before=chrono::DateTime::parse_from_rfc3339("2026-10-24T23:45:00Z").unwrap().timestamp();
		assert_eq!(service.tick_at(before).await.unwrap().enqueued,0);
		let after=chrono::DateTime::parse_from_rfc3339("2026-10-25T02:00:00Z").unwrap().timestamp();
		assert_eq!(service.tick_at(after).await.unwrap().enqueued,2);
		assert_eq!(service.occurrences("reports.daily",10).await.unwrap().len(),2);
		runtime.close().await.unwrap();
		let runtime=manager.start_runtime().await.unwrap();
		let service=scheduler(runtime.clone(),Arc::new(Queue::new(runtime.clone()).unwrap()),10);
		assert_eq!(service.tick_at(after).await.unwrap().enqueued,0);
		let next_day=chrono::DateTime::parse_from_rfc3339("2026-10-26T01:30:00Z").unwrap().timestamp();
		assert_eq!(service.tick_at(next_day).await.unwrap().enqueued,1);
		runtime.close().await.unwrap();
	}).await;
}

/// A restart catches up from retained coverage in bounded chunks without resetting history.
#[tokio::test]
async fn restart_catches_up_bounded_intervals_without_moving_backwards() {
	with_database("schedule_restart", |database| async move {
		let (manager, runtime, queue) = prepare(database.clone(), false).await;
		let first = scheduler(Arc::clone(&runtime), queue, 2);
		assert_eq!(first.tick_at(103).await.unwrap().enqueued, 1);
		let first_id = first.occurrences("reports.hourly", 10).await.unwrap()[0]
			.job_id
			.clone();
		let dispatched: (String, String, u32) =
			sqlx::query_as("SELECT CAST(owner AS CHAR CHARACTER SET utf8mb4), CAST(job AS CHAR CHARACTER SET utf8mb4), payload_version FROM db3_queue_jobs")
				.fetch_one(database.pool())
				.await
				.unwrap();
		assert_eq!(dispatched, ("reports".into(), "reports.refresh".into(), 1));
		runtime.close().await.unwrap();
		drop(first);
		let next_runtime = manager.start_runtime().await.unwrap();
		let next = scheduler(
			Arc::clone(&next_runtime),
			Arc::new(Queue::new(Arc::clone(&next_runtime)).unwrap()),
			2,
		);
		let first_batch = next.tick_at(145).await.unwrap();
		assert_eq!(first_batch.enqueued, 2);
		assert!(first_batch.has_backlog);
		let last_batch = next.tick_at(145).await.unwrap();
		assert_eq!(last_batch.enqueued, 2);
		assert!(!last_batch.has_backlog);
		assert_eq!(next.tick_at(130).await.unwrap().enqueued, 0);
		let history = next.occurrences("reports.hourly", 10).await.unwrap();
		assert_eq!(
			history.iter().map(|item| item.due_at).collect::<Vec<_>>(),
			vec![140, 130, 120, 110, 100]
		);
		assert_eq!(history.last().unwrap().job_id, first_id);
		assert!(history
			.iter()
			.all(|item| item.status == OccurrenceStatus::Enqueued));
		let checkpoint: i64 = sqlx::query_scalar(
			"SELECT checkpoint FROM db3_schedule_definitions WHERE name='reports.hourly'",
		)
		.fetch_one(database.pool())
		.await
		.unwrap();
		assert_eq!(checkpoint, 145);
		next_runtime.close().await.unwrap();
	})
	.await;
}

/// Independent admitted schedulers may overlap coverage but accept only one job per occurrence.
#[tokio::test]
async fn competing_scheduler_replicas_deduplicate_the_same_coverage() {
	with_database("schedule_replica", |database| async move {
		let (manager, runtime, queue) = prepare(database.clone(), false).await;
		let first = scheduler(Arc::clone(&runtime), queue, 100);
		first.tick_at(100).await.unwrap();
		let other_runtime = manager.start_runtime().await.unwrap();
		let other = scheduler(
			Arc::clone(&other_runtime),
			Arc::new(Queue::new(Arc::clone(&other_runtime)).unwrap()),
			100,
		);
		let (left, right) = tokio::join!(first.tick_at(140), other.tick_at(130));
		left.unwrap();
		right.unwrap();
		let occurrences: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_schedule_occurrences")
			.fetch_one(database.pool())
			.await
			.unwrap();
		let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!((occurrences, jobs), (5, 5));
		let checkpoint: i64 = sqlx::query_scalar("SELECT checkpoint FROM db3_schedule_definitions")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!(checkpoint, 140);
		runtime.close().await.unwrap();
		other_runtime.close().await.unwrap();
	})
	.await;
}

/// An actual database failure after queue acceptance recovers that same accepted job.
#[tokio::test]
async fn acknowledgement_failure_recovers_the_same_durable_job() {
	with_database("schedule_recover", |database| async move {
		let (manager, runtime, queue) = prepare(database.clone(), false).await;
		// This fixture failure leaves the exact crash window: accepted queue row,
		// pending occurrence and unchanged checkpoint, using real framework code.
		sqlx::query("CREATE TRIGGER refuse_schedule_ack BEFORE UPDATE ON db3_schedule_occurrences FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture acknowledgement failure'")
			.execute(database.pool()).await.unwrap();
		let first = scheduler(Arc::clone(&runtime), queue, 10);
		assert!(first.tick_at(100).await.is_err());
		let accepted: String = sqlx::query_scalar("SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) FROM db3_queue_jobs")
			.fetch_one(database.pool()).await.unwrap();
		let history = first.occurrences("reports.hourly", 10).await.unwrap();
		assert_eq!(history[0].status, OccurrenceStatus::Pending);
		assert_eq!(history[0].job_id, None);
		runtime.close().await.unwrap();
		assert!(manager.uninstall("reports").await.is_err());
		sqlx::query("DROP TRIGGER refuse_schedule_ack").execute(database.pool()).await.unwrap();
		let recovered_runtime = manager.start_runtime().await.unwrap();
		let recovered = scheduler(Arc::clone(&recovered_runtime), Arc::new(Queue::new(Arc::clone(&recovered_runtime)).unwrap()), 10);
		assert_eq!(recovered.tick_at(100).await.unwrap().enqueued, 1);
		assert_eq!(recovered.occurrences("reports.hourly", 10).await.unwrap()[0].job_id, Some(accepted));
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.pool()).await.unwrap();
		assert_eq!(count, 1);
		recovered_runtime.close().await.unwrap();
	}).await;
}

/// Changed payload or queue policy cannot reinterpret old checkpoints and occurrence keys.
#[tokio::test]
async fn persisted_binding_changes_fail_before_dispatch() {
	with_database("schedule_config", |database| async move {
		let (_, runtime, queue) = prepare(database.clone(), false).await;
		let initial = scheduler(Arc::clone(&runtime), Arc::clone(&queue), 10);
		initial.tick_at(100).await.unwrap();
		let mut changed = ScheduleBinding::new("reports.hourly", json!({"report": "different"}));
		let altered = Scheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			vec![changed.clone()],
			Default::default(),
		)
		.unwrap();
		assert!(matches!(
			altered.tick_at(110).await,
			Err(SchedulerError::DefinitionChanged(_))
		));
		changed.data = json!({"report": "weekly"});
		changed.queue = "other".into();
		let altered_queue = Scheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			vec![changed],
			Default::default(),
		)
		.unwrap();
		assert!(matches!(
			altered_queue.tick_at(110).await,
			Err(SchedulerError::DefinitionChanged(_))
		));
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!(count, 1);
		runtime.close().await.unwrap();
	})
	.await;
}

/// A small global work budget rotates across schedules instead of starving later names.
#[tokio::test]
async fn bounded_ticks_are_fair_and_cancelled_loops_do_not_start_work() {
	with_database("schedule_budget", |database| async move {
		let (_, runtime, queue) = prepare(database.clone(), true).await;
		let scheduler = scheduler(Arc::clone(&runtime), queue, 1);
		let cancellation = Cancellation::new();
		cancellation.cancel();
		scheduler.run(cancellation).await.unwrap();
		let first = scheduler.tick_at(100).await.unwrap();
		assert_eq!(first.enqueued, 1);
		assert!(first.has_backlog);
		let second = scheduler.tick_at(100).await.unwrap();
		assert_eq!(second.enqueued, 1);
		assert!(!second.has_backlog);
		for name in ["reports.hourly", "reports.summary"] {
			assert_eq!(scheduler.occurrences(name, 10).await.unwrap().len(), 1);
		}
		runtime.close().await.unwrap();
		assert!(scheduler.tick_at(110).await.is_err());
	})
	.await;
}

/// Invalid/incomplete bindings and mismatched runtime snapshots fail before persistence.
#[tokio::test]
async fn bindings_require_complete_compatible_runtime_declarations() {
	with_database("schedule_inputs", |database| async move {
		let (manager, runtime, queue) = prepare(database, false).await;
		assert!(Scheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			vec![],
			Default::default()
		)
		.is_err());
		assert!(Scheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			vec![ScheduleBinding::new("missing.hourly", json!(null))],
			Default::default()
		)
		.is_err());
		let other = manager.start_runtime().await.unwrap();
		assert!(Scheduler::new(
			Arc::clone(&other),
			queue,
			vec![ScheduleBinding::new("reports.hourly", json!(null))],
			Default::default()
		)
		.is_err());
		runtime.close().await.unwrap();
		other.close().await.unwrap();
	})
	.await;
}

/// Graceful cancellation lets an in-flight database acceptance finish and records its outcome.
#[tokio::test]
async fn cancellation_drains_the_current_tick_before_returning() {
	with_database("schedule_drain", |database| async move {
		let (_, runtime, queue) = prepare(database.clone(), false).await;
		// Delay the real durable dispatch so cancellation arrives inside its SQL call.
		sqlx::query("CREATE TRIGGER delay_schedule_job BEFORE INSERT ON db3_queue_jobs FOR EACH ROW DO SLEEP(0.3)")
			.execute(database.pool()).await.unwrap();
		let scheduler = Arc::new(scheduler(Arc::clone(&runtime), queue, 10));
		let cancellation = Cancellation::new();
		let running = Arc::clone(&scheduler);
		let signal = cancellation.clone();
		let mut task = AbortTask(tokio::spawn(async move { running.run(signal).await }));
		let mut observed_pending = false;
		for _ in 0..100 {
			let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_schedule_occurrences WHERE status='pending'")
				.fetch_one(database.pool()).await.unwrap();
			if pending > 0 {
				observed_pending = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
		assert!(observed_pending, "test must observe the real in-flight occurrence");
		cancellation.cancel();
		tokio::time::timeout(Duration::from_secs(3), &mut task.0).await
			.expect("graceful tick should settle").unwrap().unwrap();
		let history = scheduler.occurrences("reports.hourly", 10).await.unwrap();
		assert_eq!(history.len(), 1);
		assert_eq!(history[0].status, OccurrenceStatus::Enqueued);
		assert!(history[0].job_id.is_some());
		runtime.close().await.unwrap();
	}).await;
}
