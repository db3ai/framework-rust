//! Recorded jobs accepted by a real scheduled occurrence.

use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{AppDefinition, AppManager, AppManifest, Apps, JobDefinition, ScheduleDefinition};
use db3_app::queue::{
	current_job_run, initialize_job_run_history, HandlerRegistry, JobOutcome,
	NewJobRun, ProcessStatus, Queue, QueueError, Worker, WorkerOptions,
};
use db3_app::scheduler::Scheduler;
use db3_app::{App, AppOptions};
use serde::Deserialize;
use serde_json::Value;

use super::queued_scheduler;
use super::support::{with_database, TestResult};

#[derive(Deserialize)]
struct Fixture {
	owner: String,
	schedule: String,
	job: String,
	queue: String,
	tenant: String,
	trigger: String,
	input: Value,
	result: Value,
}

/// An admitted schedule retains completed and unstarted runs across execution, cancellation and retirement.
#[tokio::test]
async fn recorded_schedule_uses_the_admitted_queue() -> TestResult {
	let file = std::env::var_os("DB3_CONTRACTS_DIR")
		.map(std::path::PathBuf::from)
		.unwrap_or_else(|| std::path::PathBuf::from("../../contracts"))
		.join("fixtures/scheduler-v1.json");
	let definitions: Value = serde_json::from_slice(&std::fs::read(file)?)?;
	let fixture: Fixture = serde_json::from_value(definitions["recorded"].clone())?;
	with_database("recorded_sched", |database| async move {
		let local_job = fixture.job.split_once('.').ok_or("fixture job has no owner")?.1;
		let local_schedule = fixture.schedule.split_once('.').ok_or("fixture schedule has no owner")?.1;
		let mut definition = AppDefinition::new(AppManifest::new(&fixture.owner, "Notes", "1.0.0")?);
		let (job, tenant, trigger) = (fixture.job.clone(), fixture.tenant.clone(), fixture.trigger.clone());
		definition.jobs.push(JobDefinition::new(local_job, 1).recorded(move |input| {
			let mut run = NewJobRun::new(&job, &tenant, input.clone());
			run.trigger = trigger.clone();
			Ok(run)
		}));
		definition.schedules.push(
			ScheduleDefinition::hourly(local_schedule, local_job, 1)
				.with_data(fixture.input.clone()).on_queue(fixture.queue.clone()),
		);
		let manager = AppManager::new(database.clone(), Apps::new(vec![definition])?);
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		Scheduler::initialize(&database).await?;
		initialize_job_run_history(&database).await?;
		manager.install(&fixture.owner, Default::default()).await?;
		let runtime = manager.start_runtime().await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let schedule = Arc::new(queued_scheduler(&runtime, &queue));
		let occurrence = schedule.run_now(&fixture.schedule).await?;
		let delivery_id = occurrence.job_id.ok_or("missing scheduled receipt")?;
		let delivery = queue.inspect(&delivery_id).await?.ok_or("missing scheduled delivery")?;
		let run_id = delivery.run_id.ok_or("the schedule did not save a run")?;
		let run = queue.find_job_run(&fixture.tenant, &run_id).await?;
		assert_eq!(run.status, "waiting");
		assert_eq!(run.trigger, fixture.trigger);
		assert_eq!(run.input, fixture.input);

		let result = fixture.result.clone();
		let mut handlers = HandlerRegistry::new();
		handlers.register(&fixture.job, 1, move |_| {
			let result = result.clone();
			async move {
				let run = current_job_run().expect("scheduled handler is missing its run");
				run.checkpoint(|progress| progress.result = Some(result)).await.unwrap();
				JobOutcome::Success
			}
		})?;
		let worker = schedule.bind_worker(Worker::new(
			(*queue).clone(),
			Arc::new(App::new(AppOptions::default())?),
			handlers,
			WorkerOptions { queues: vec![fixture.queue], lease_duration: Duration::from_secs(60), ..Default::default() },
		)?);
		let finished = worker.run_once().await?.ok_or("scheduled run was not claimed")?;
		assert_eq!(finished.status, ProcessStatus::Succeeded);
		let run = queue.find_job_run(&fixture.tenant, &run_id).await?;
		assert_eq!(run.status, "completed");
		assert_eq!(run.progress.result, Some(fixture.result));
		assert!(matches!(queue.find_job_run("other-workspace", &run_id).await, Err(QueueError::JobRunNotFound)));
		let rows = schedule.history(Some("succeeded"), 1).await?;
		assert_eq!(rows[0].job_id, Some(delivery_id));
		assert_eq!(rows[0].attempts, 1);

		let waiting = schedule.history(Some("queued"), 10).await?;
		assert_eq!(waiting.len(), 1);
		let successor = waiting[0].job_id.as_deref().ok_or("missing successor receipt")?;
		let delivery = queue.inspect(successor).await?.ok_or("missing successor delivery")?;
		let cancelled = delivery.run_id.ok_or("missing retained successor")?;
		assert_eq!(schedule.cancel_waiting(&fixture.job, &[]).await?, 1);
		let removed = queue.find_job_run(&fixture.tenant, &cancelled).await?;
		assert_eq!(removed.status, "cancelled");
		assert_eq!(removed.attempt_count, 0);
		assert!(removed.completed_at_ms.is_some());
		assert_eq!(removed.input, fixture.input);
		assert!(schedule.history(Some("queued"), 10).await?.is_empty());

		schedule.keep().await?;
		let retiring = schedule.history(Some("queued"), 10).await?;
		assert_eq!(retiring.len(), 1);
		let receipt = retiring[0].job_id.as_deref().ok_or("missing retirement receipt")?;
		let delivery = queue.inspect(receipt).await?.ok_or("missing retirement delivery")?;
		let retired = delivery.run_id.ok_or("missing retained retirement")?;
		runtime.close().await?;
		manager.uninstall(&fixture.owner).await?;
		let (state, attempts, ended): (String, i32, i32) = sqlx::query_as(
			"SELECT status,attempt_count,completed_at IS NOT NULL FROM job_runs WHERE id=?",
		).bind(retired).fetch_one(database.executor()).await?;
		assert_eq!((state.as_str(), attempts, ended), ("cancelled", 0, 1));
		let state: String = sqlx::query_scalar("SELECT status FROM job_runs WHERE id=?")
			.bind(run_id).fetch_one(database.executor()).await?;
		assert_eq!(state, "completed");
		Ok(())
	}).await
}
