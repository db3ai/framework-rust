//! Offline app transitions through real queue and scheduler storage.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{
	AppDefinition, AppManager, AppManifest, AppPath, Apps, InstallationState, JobDefinition,
	ScheduleDefinition,
};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::db::Database;
use db3_app::queue::{DispatchRequest, JobStatus, Queue};
use db3_app::scheduler::{QueuedScheduler, Scheduler, SchedulerOptions};
use serde_json::json;

use super::support::with_database;

/// Installs a real app catalogue with its framework-owned scheduling metadata.
async fn install(database: &Database, owner: &str, definition: AppDefinition) -> AppManager {
	let manager = AppManager::new(database.clone(), Apps::new(vec![definition]).unwrap());
	manager.initialize().await.unwrap();
	Queue::initialize(database).await.unwrap();
	Scheduler::initialize(database).await.unwrap();
	manager
		.install(owner, MigrationPolicy::default())
		.await
		.unwrap();
	manager
}

/// Reads a queue ID from its durable receipt without starting an app runtime.
async fn receipts(database: &Database, owner: &str, schedule: &str) -> Vec<String> {
	sqlx::query_scalar(
		"SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) FROM db3_schedule_occurrences
		WHERE owner=? AND name=? AND job_id IS NOT NULL ORDER BY due_at",
	)
	.bind(owner)
	.bind(schedule)
	.fetch_all(database.pool())
	.await
	.unwrap()
}

/// Claims an ordinary job through the queue and records its durable completion.
async fn drain(queue: &Queue, id: &str) {
	let delivery = queue
		.claim(&["ordinary".into()], Duration::from_secs(60))
		.await
		.unwrap()
		.unwrap();
	assert_eq!(delivery.record.id, id);
	assert!(queue.complete(&delivery).await.unwrap());
}

/// Checks app removal and refused changes against the common scheduler fixture.
#[tokio::test]
#[ignore = "requires the shared editions fixture and disposable MariaDB"]
async fn shared_scheduled_app_change() {
	let fixture = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").unwrap())
		.join("fixtures/scheduler-v1.json");
	let data: serde_json::Value = serde_json::from_slice(&std::fs::read(fixture).unwrap()).unwrap();
	let expected = &data["maintenance"];
	let owner = expected["owner"].as_str().unwrap().to_owned();
	let schedule = expected["schedule"].as_str().unwrap().to_owned();
	let job = expected["job"].as_str().unwrap().to_owned();
	let refused = usize::try_from(expected["waitingWhenRefused"].as_u64().unwrap()).unwrap();
	let removed = usize::try_from(expected["waitingAfterRemoval"].as_u64().unwrap()).unwrap();
	with_database("app_queue_retire", |database| async move {
		let mut definition =
			AppDefinition::new(AppManifest::new(&owner, "Review", "1.0.0").unwrap());
		let (_, local_job) = job.split_once('.').unwrap();
		let (_, local_schedule) = schedule.split_once('.').unwrap();
		definition.jobs.push(JobDefinition::new(local_job, 1));
		definition
			.schedules
			.push(ScheduleDefinition::hourly(local_schedule, local_job, 1));
		let manager = install(&database, &owner, definition).await;
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let scheduler = QueuedScheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			runtime.active_apps().schedule_bindings(),
		)
		.unwrap();
		let seed = chrono::Utc::now().timestamp() + 7_200;
		let scheduled = scheduler
			.keep_at(seed)
			.await
			.unwrap()
			.pop()
			.unwrap()
			.job_id
			.unwrap();
		let mut ordinary = DispatchRequest::new(AppPath::new(&owner).unwrap(), job, 1, json!({}));
		ordinary.queue = "ordinary".into();
		let ordinary = queue.dispatch(ordinary).await.unwrap();
		assert!(
			manager.uninstall(&owner).await.is_err(),
			"live runtime must still block maintenance"
		);
		runtime.close().await.unwrap();
		assert!(manager
			.uninstall(&owner)
			.await
			.unwrap_err()
			.to_string()
			.contains("outstanding work"));
		assert_eq!(
			receipts(&database, &owner, &schedule).await,
			vec![scheduled.clone(); refused]
		);
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Queue::new(Arc::clone(&runtime)).unwrap();
		assert_eq!(
			queue.inspect(&scheduled).await.unwrap().unwrap().status,
			JobStatus::Pending
		);
		drain(&queue, &ordinary).await;
		runtime.close().await.unwrap();

		// Earlier queue builds used the same receipt IDs without a deferred marker column.
		sqlx::query("ALTER TABLE db3_queue_jobs DROP COLUMN deferred")
			.execute(database.pool())
			.await
			.unwrap();
		sqlx::query(
			"CREATE TRIGGER reject_removal BEFORE UPDATE ON db3_apps FOR EACH ROW
			SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects state change'",
		)
		.execute(database.pool())
		.await
		.unwrap();
		assert!(manager.uninstall(&owner).await.is_err());
		assert_eq!(
			receipts(&database, &owner, &schedule).await,
			vec![scheduled.clone()]
		);
		assert_eq!(
			manager.status().await.unwrap()[0].state,
			InstallationState::Enabled
		);
		let old_job: Option<String> = sqlx::query_scalar(
			"SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) FROM db3_queue_jobs WHERE id=?",
		)
		.bind(&scheduled)
		.fetch_optional(database.pool())
		.await
		.unwrap();
		assert_eq!(old_job.as_deref(), Some(scheduled.as_str()));
		sqlx::query("DROP TRIGGER reject_removal")
			.execute(database.pool())
			.await
			.unwrap();
		manager.uninstall(&owner).await.unwrap();
		assert_eq!(
			manager.status().await.unwrap()[0].state,
			InstallationState::Uninstalled
		);
		assert_eq!(receipts(&database, &owner, &schedule).await.len(), removed);
		let remaining: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM db3_queue_jobs WHERE id=? OR (id=? AND status='succeeded')",
		)
		.bind(&scheduled)
		.bind(&ordinary)
		.fetch_one(database.pool())
		.await
		.unwrap();
		assert_eq!(
			remaining, 1,
			"remove the waiting delivery and retain the completed job"
		);

		manager
			.install(&owner, MigrationPolicy::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		let scheduler = QueuedScheduler::new(
			Arc::clone(&runtime),
			Arc::new(Queue::new(Arc::clone(&runtime)).unwrap()),
			runtime.active_apps().schedule_bindings(),
		)
		.unwrap();
		let replacement = scheduler.keep_at(seed).await.unwrap().pop().unwrap();
		assert_ne!(replacement.job_id.as_deref(), Some(scheduled.as_str()));
		runtime.close().await.unwrap();
	})
	.await;
}

/// Keeps compatible work across installation and retires only the old delayed payload contract.
#[tokio::test]
async fn offline_upgrade_keeps_exact_job_contracts() {
	with_database("app_queue_format", |database| async move {
		let mut v1 = AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0").unwrap());
		v1.jobs.extend([
			JobDefinition::new("review", 1),
			JobDefinition::new("refresh", 1),
		]);
		v1.schedules.extend([
			ScheduleDefinition::hourly("summary", "review", 1),
			ScheduleDefinition::hourly("old-refresh", "refresh", 1),
		]);
		let before = install(&database, "notes", v1).await;
		let runtime = before.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let scheduler = QueuedScheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			runtime.active_apps().schedule_bindings(),
		)
		.unwrap();
		let seed = chrono::Utc::now().timestamp() + 7_200;
		scheduler.keep_at(seed).await.unwrap();
		let kept = receipts(&database, "notes", "notes.summary").await[0].clone();
		let retired = receipts(&database, "notes", "notes.old-refresh").await[0].clone();
		let owner = AppPath::new("notes").unwrap();
		let mut request = DispatchRequest::new(owner.clone(), "notes.refresh", 1, json!({}));
		request.queue = "ordinary".into();
		let pending = queue.dispatch(request).await.unwrap();
		let unchanged = queue
			.dispatch(DispatchRequest::new(owner, "notes.review", 1, json!({})))
			.await
			.unwrap();
		runtime.close().await.unwrap();

		let mut v2 = AppDefinition::new(AppManifest::new("notes", "Notes", "2.0.0").unwrap());
		v2.jobs.extend([
			JobDefinition::new("review", 1),
			JobDefinition::new("refresh", 2),
		]);
		v2.schedules.extend([
			ScheduleDefinition::hourly("summary", "review", 1),
			ScheduleDefinition::hourly("new-refresh", "refresh", 2),
		]);
		let upgrade = AppManager::new(database.clone(), Apps::new(vec![v2]).unwrap());
		assert!(upgrade
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap_err()
			.to_string()
			.contains("outstanding work"));
		assert_eq!(
			receipts(&database, "notes", "notes.old-refresh").await,
			[retired.clone()]
		);
		let runtime = before.start_runtime().await.unwrap();
		drain(&Queue::new(Arc::clone(&runtime)).unwrap(), &pending).await;
		runtime.close().await.unwrap();

		upgrade
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		assert!(receipts(&database, "notes", "notes.old-refresh")
			.await
			.is_empty());
		assert_eq!(
			receipts(&database, "notes", "notes.summary").await,
			[kept.clone()]
		);
		let runtime = upgrade.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		assert!(queue.inspect(&retired).await.unwrap().is_none());
		assert_eq!(
			queue.inspect(&unchanged).await.unwrap().unwrap().status,
			JobStatus::Pending
		);
		let scheduler = QueuedScheduler::new(
			Arc::clone(&runtime),
			Arc::clone(&queue),
			runtime.active_apps().schedule_bindings(),
		)
		.unwrap();
		let replacements = scheduler.keep_at(seed).await.unwrap();
		let refresh = replacements
			.iter()
			.find(|row| row.schedule == "notes.new-refresh")
			.unwrap();
		assert_eq!(
			queue
				.inspect(refresh.job_id.as_ref().unwrap())
				.await
				.unwrap()
				.unwrap()
				.payload_version,
			2
		);
		assert!(replacements
			.iter()
			.any(|row| row.job_id.as_deref() == Some(kept.as_str())));
		runtime.close().await.unwrap();
	})
	.await;
}

/// A recorded catch-up job must drain even when it has yet to acquire a lease.
#[tokio::test]
async fn uninstall_preserves_catch_up_delivery() {
	with_database("app_catch_up", |database| async move {
		let mut definition =
			AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0").unwrap());
		definition.jobs.push(JobDefinition::new("review", 1));
		definition
			.schedules
			.push(ScheduleDefinition::hourly("summary", "review", 1));
		let manager = install(&database, "notes", definition).await;
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let scheduler = Scheduler::new(
			Arc::clone(&runtime),
			queue,
			runtime.active_apps().schedule_bindings(),
			SchedulerOptions::default(),
		)
		.unwrap();
		scheduler.tick_at(1_700_000_000).await.unwrap();
		let before = receipts(&database, "notes", "notes.summary").await;
		assert_eq!(before.len(), 1);
		runtime.close().await.unwrap();
		assert!(manager
			.uninstall("notes")
			.await
			.unwrap_err()
			.to_string()
			.contains("outstanding work"));
		assert_eq!(receipts(&database, "notes", "notes.summary").await, before);
	})
	.await;
}
