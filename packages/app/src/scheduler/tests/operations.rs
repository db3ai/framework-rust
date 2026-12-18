//! CLI, durable lifecycle and atomic waiting-run cancellation over MariaDB.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{
	AppDefinition, AppManager, AppManifest, AppPath, Apps, JobDefinition, ScheduleDefinition,
};
use db3_app::cli::{Cli, CliResult, CommandRegistry};
use db3_app::queue::{
	DispatchRequest, HandlerRegistry, JobOutcome, ProcessStatus, Queue, Worker, WorkerOptions,
};
use db3_app::scheduler::{
	create_scheduler_commands, create_scheduler_commands_for, QueuedScheduler, Scheduler,
};
use db3_app::{App, AppOptions};
use serde::Deserialize;
use serde_json::json;

use super::support::with_database;

/// Shared inputs and expectations for scheduler operators.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operations {
	schedule: String,
	job: String,
	keep_schedule: String,
	keep_job: String,
	prefix: String,
	nonmatching_prefix: String,
	timing: String,
	queue: String,
	error: String,
	unknown_status: String,
	history_limit: u32,
}

/// Decodes the operations section of the same bundle used by the other editions.
fn fixture() -> Operations {
	let root = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").unwrap());
	let data: serde_json::Value =
		serde_json::from_slice(&std::fs::read(root.join("fixtures/scheduler-v1.json")).unwrap())
			.unwrap();
	serde_json::from_value(data["operations"].clone()).unwrap()
}

/// Invokes the native CLI runner with the actual scheduler command registry.
async fn command(cli: &Cli, arguments: &[&str]) -> CliResult {
	cli.run(
		&arguments
			.iter()
			.map(|value| value.to_string())
			.collect::<Vec<_>>(),
	)
	.await
}

/// Reads the terminal-neutral lines that the CLI retains in its output.
fn lines(result: CliResult) -> Vec<String> {
	assert_eq!(result.exit_code, 0, "{:?}", result.errors);
	serde_json::from_str(&result.output[0]).unwrap()
}

/// Exercises the shared CLI fixture, retry diagnostics, active lease and cancellation rollback.
#[tokio::test]
#[ignore = "requires MariaDB and the shared editions contract bundle"]
async fn shared_scheduler_operations() {
	let fixture = fixture();
	let JobNames { owner, app } = declarations(&fixture);
	with_database("schedule_ops", |database| async move {
		let manager = AppManager::new(database.clone(), Apps::new(vec![app]).unwrap());
		manager.initialize().await.unwrap();
		Queue::initialize(&database).await.unwrap();
		Scheduler::initialize(&database).await.unwrap();
		manager
			.install(owner.as_str(), Default::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let mut bindings = runtime.active_apps().schedule_bindings();
		for binding in &mut bindings {
			binding.retry_delay = Duration::from_secs(60);
		}
		let scheduler = Arc::new(
			QueuedScheduler::new(Arc::clone(&runtime), Arc::clone(&queue), bindings).unwrap(),
		);
		let mut registry = CommandRegistry::new();
		for definition in create_scheduler_commands(Arc::clone(&scheduler)).unwrap() {
			registry.register(definition).unwrap();
		}
		let cli = Cli::new(registry);
		assert_eq!(
			lines(command(&cli, &["scheduler:list"]).await),
			[
				format!(
					"{}\t{}\t{}",
					fixture.keep_schedule, fixture.timing, fixture.keep_job
				),
				format!("{}\t{}\t{}", fixture.schedule, fixture.timing, fixture.job),
			]
		);
		assert!(scheduler.history(None, 25).await.unwrap().is_empty());
		for args in [
			vec!["scheduler:history", "--status", &fixture.unknown_status],
			vec!["scheduler:history", "--limit", "201"],
			vec!["scheduler:run", "notes.missing"],
		] {
			assert_ne!(command(&cli, &args).await.exit_code, 0, "{args:?}");
		}
		let output = lines(command(&cli, &["scheduler:run", &fixture.schedule]).await);
		let first = scheduler
			.history(Some("queued"), 25)
			.await
			.unwrap()
			.pop()
			.unwrap();
		assert!(output[0].contains(&first.id));
		let handler_error = format!("{}\nsecond line", fixture.error);
		let mut handlers = HandlerRegistry::new();
		handlers
			.register(fixture.job.clone(), 1, move |_| {
				let reason = handler_error.clone();
				async move { JobOutcome::Retry(reason) }
			})
			.unwrap();
		handlers
			.register(fixture.keep_job.clone(), 1, |_| async {
				JobOutcome::Success
			})
			.unwrap();
		let worker = scheduler.bind_worker(
			Worker::new(
				(*queue).clone(),
				Arc::new(App::new(AppOptions::default()).unwrap()),
				handlers,
				WorkerOptions {
					queues: vec![fixture.queue.clone()],
					..Default::default()
				},
			)
			.unwrap(),
		);
		let retry = worker.run_once().await.unwrap().unwrap();
		assert_eq!(retry.status, ProcessStatus::Retried);
		assert_eq!(Some(retry.job_id.as_str()), first.job_id.as_deref());
		let limit = fixture.history_limit.to_string();
		let history = lines(
			command(
				&cli,
				&["scheduler:history", "--limit", &limit, "--status=retrying"],
			)
			.await,
		);
		let columns: Vec<_> = history[0].split('\t').collect();
		assert_eq!(
			&columns[1..],
			[
				fixture.schedule.as_str(),
				"retrying",
				first.job_id.as_deref().unwrap(),
				"1",
				fixture.error.as_str(),
			]
		);
		scheduler.keep().await.unwrap();
		let pending = scheduler.run_now(&fixture.schedule).await.unwrap();
		let held = queue
			.claim(
				std::slice::from_ref(&fixture.queue),
				Duration::from_secs(60),
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(Some(held.record.id.as_str()), pending.job_id.as_deref());
		let mut request = DispatchRequest::new(owner, &fixture.job, 1, json!({}));
		request.queue = fixture.queue.clone();
		let ordinary = queue.dispatch(request).await.unwrap();
		assert_eq!(
			scheduler
				.cancel_waiting(&fixture.nonmatching_prefix, &[])
				.await
				.unwrap(),
			0
		);
		sqlx::query(
			"CREATE TRIGGER refuse_schedule_delete BEFORE DELETE ON db3_schedule_occurrences
			FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refused cancellation'",
		)
		.execute(database.pool())
		.await
		.unwrap();
		assert!(scheduler
			.cancel_waiting(&fixture.prefix, &[&fixture.keep_job])
			.await
			.is_err());
		assert_eq!(
			scheduler.history(Some("queued"), 25).await.unwrap().len(),
			2
		);
		sqlx::query("DROP TRIGGER refuse_schedule_delete")
			.execute(database.pool())
			.await
			.unwrap();
		assert_eq!(
			scheduler
				.cancel_waiting(&fixture.prefix, &[&fixture.keep_job])
				.await
				.unwrap(),
			1
		);
		let queued = scheduler.history(Some("queued"), 25).await.unwrap();
		assert_eq!(
			(queued.len(), queued[0].name.as_str()),
			(1, fixture.keep_schedule.as_str())
		);
		assert_eq!(
			scheduler.history(Some("running"), 25).await.unwrap().len(),
			1
		);
		assert_eq!(
			scheduler.history(Some("retrying"), 25).await.unwrap().len(),
			1
		);
		assert!(queue.inspect(&ordinary).await.unwrap().is_some());
		let restored = scheduler.queue_next_runs(&fixture.job).await.unwrap();
		assert_eq!(
			(restored.len(), restored[0].schedule.as_str()),
			(1, fixture.schedule.as_str())
		);
		runtime.close().await.unwrap();
	})
	.await;
}

/// Shares one console across both policies and preserves recurring coverage at colliding manual times.
#[tokio::test]
#[ignore = "requires MariaDB and the shared editions contract bundle"]
async fn catch_up_manual_delivery_preserves_recurring_slots() {
	let fixture = fixture();
	let JobNames { owner, mut app } = declarations(&fixture);
	let (_, local_schedule) = fixture.schedule.split_once('.').unwrap();
	let (_, local_job) = fixture.job.split_once('.').unwrap();
	app.schedules[0] =
		ScheduleDefinition::new(local_schedule, local_job, 1, 1).on_queue(&fixture.queue);
	with_database("schedule_manual", |database| async move {
		let manager = AppManager::new(database.clone(), Apps::new(vec![app]).unwrap());
		manager.initialize().await.unwrap();
		Queue::initialize(&database).await.unwrap();
		Scheduler::initialize(&database).await.unwrap();
		manager
			.install(owner.as_str(), Default::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		let queue = Arc::new(Queue::new(Arc::clone(&runtime)).unwrap());
		let (catch_up, delayed): (Vec<_>, Vec<_>) = runtime
			.active_apps()
			.schedule_bindings()
			.into_iter()
			.partition(|binding| binding.schedule == fixture.schedule);
		let scheduler = Arc::new(
			Scheduler::for_bindings(
				Arc::clone(&runtime),
				Arc::clone(&queue),
				catch_up,
				Default::default(),
			)
			.unwrap(),
		);
		let delayed =
			Arc::new(QueuedScheduler::for_bindings(Arc::clone(&runtime), queue, delayed).unwrap());
		let mut registry = CommandRegistry::new();
		for definition in
			create_scheduler_commands_for(Arc::clone(&scheduler), Some(delayed)).unwrap()
		{
			registry.register(definition).unwrap();
		}
		let cli = Cli::new(registry);
		let listing = lines(command(&cli, &["scheduler:list"]).await);
		assert_eq!(listing.len(), 2);
		assert!(listing[0].starts_with(&format!("{}\t", fixture.keep_schedule)));
		assert!(listing[1].starts_with(&format!("{}\t", fixture.schedule)));

		let first = 1_700_000_000;
		assert_eq!(scheduler.tick_at(first).await.unwrap().enqueued, 1);
		let (left, right) = tokio::join!(
			scheduler.run_now_at(&fixture.schedule, first + 1),
			scheduler.run_now_at(&fixture.schedule, first + 1)
		);
		let (left, right) = (left.unwrap(), right.unwrap());
		assert_ne!(left.id, right.id);
		assert_ne!(left.job_id, right.job_id);
		assert_eq!(scheduler.tick_at(first + 2).await.unwrap().enqueued, 2);
		let runs = scheduler.occurrences(&fixture.schedule, 25).await.unwrap();
		assert_eq!(
			runs.iter().map(|run| run.due_at).collect::<Vec<_>>(),
			[first + 2, first + 2, first + 1, first + 1, first,]
		);
		assert_eq!(runs.iter().filter(|run| run.id.len() == 64).count(), 3);
		let jobs: std::collections::BTreeSet<_> = runs
			.iter()
			.map(|run| run.job_id.as_deref().unwrap())
			.collect();
		assert_eq!(jobs.len(), 5);

		for name in [&fixture.schedule, &fixture.keep_schedule] {
			assert!(lines(command(&cli, &["scheduler:run", name]).await)[0]
				.starts_with(&format!("[scheduler] Queued {name} (")));
		}
		let history = scheduler.history(None, 25).await.unwrap();
		assert_eq!(
			history
				.iter()
				.filter(|run| run.name == fixture.schedule)
				.count(),
			6
		);
		assert_eq!(
			history
				.iter()
				.filter(|run| run.name == fixture.keep_schedule)
				.count(),
			1
		);
		runtime.close().await.unwrap();
	})
	.await;
}

/// Catalogue and owner used by both the operator and worker sides of the fixture.
struct JobNames {
	owner: AppPath,
	app: AppDefinition,
}

/// Registers the fixture's qualified command and queue names as two owned app jobs.
fn declarations(fixture: &Operations) -> JobNames {
	let (owner, job) = fixture.job.split_once('.').unwrap();
	let (_, keep_job) = fixture.keep_job.split_once('.').unwrap();
	let (_, schedule) = fixture.schedule.split_once('.').unwrap();
	let (_, keep_schedule) = fixture.keep_schedule.split_once('.').unwrap();
	let mut app = AppDefinition::new(AppManifest::new(owner, "Notes", "1.0.0").unwrap());
	app.jobs
		.extend([JobDefinition::new(job, 1), JobDefinition::new(keep_job, 1)]);
	app.schedules.extend([
		ScheduleDefinition::hourly(schedule, job, 1).on_queue(&fixture.queue),
		ScheduleDefinition::hourly(keep_schedule, keep_job, 1).on_queue(&fixture.queue),
	]);
	JobNames {
		owner: AppPath::new(owner).unwrap(),
		app,
	}
}
