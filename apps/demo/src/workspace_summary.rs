//! Hourly aggregate over the Notes model for the trusted operator log.

use std::sync::Arc;

use db3_app::apps::{AppPath, JobDefinition, RuntimeSession};
use db3_app::db::{Database, Model};
use db3_app::queue::{current_job_run, ChainStep, DispatchRequest, JobOutcome, NewJobRun, Queue, QueueError};
use db3_app::scheduler::QueuedScheduler;
use db3_app::App;
use serde_json::{json, Value};

use crate::{DemoResult, DemoServices};

pub(super) const NAME: &str = "demo.workspace-summary";
pub(super) const LOCAL_NAME: &str = "workspace-summary";
pub(super) const JOB: &str = "refresh-workspace-summary";
const SUMMARY_KIND: &str = "demo.refresh-workspace-summary";
const SUMMARY_CHAIN_QUEUE: &str = "notes-summary-chain";
const SUMMARY_BATCH_QUEUE: &str = "notes-summary-batch";
pub(super) const RECORDED_JOB: &str = "record-workspace-summary";
pub(super) const RECORDED_KIND: &str = "demo.record-workspace-summary";
pub(super) const QUEUE: &str = "notes-scheduled";

/// Declares the trusted Notes workspace and saved input for ordinary summary submissions.
pub(super) fn recorded_job() -> JobDefinition {
	JobDefinition::new(RECORDED_JOB, 1).recorded(|data| {
		if data["tenantId"].as_str() != Some("notes-workspace") {
			return Err(QueueError::Definition("a recorded Notes summary requires the Notes workspace".into()));
		}
		let input = data.get("input").cloned().unwrap_or_else(|| json!({}));
		Ok(NewJobRun::new(RECORDED_KIND, "notes-workspace", input))
	})
}

/// Registers the same versioned job for worker claims from scheduled and manual runs.
pub(super) fn job(name: &'static str, services: Arc<DemoServices>) -> JobDefinition {
	let definition = if name == RECORDED_JOB { recorded_job() } else { JobDefinition::new(name, 1) };
	definition.handle(move |context| {
		let services = Arc::clone(&services);
		async move {
			let database = match context.app.db().await {
				Ok(database) => database,
				Err(error) => return JobOutcome::Retry(error.to_string()),
			};
			match count(&services.model, database.as_ref()).await {
				Ok(count) => {
					if let Err(error) = verify_expected(&context.delivery.record.data, count) {
						return JobOutcome::Fail(error);
					}
					println!("Notes workspace summary: {count} saved notes");
					JobOutcome::Success
				}
				Err(error) => JobOutcome::Retry(error.to_string()),
			}
		}
	})
}

/// Applies the operator's optional count check before allowing a summary chain to progress.
fn verify_expected(data: &Value, count: i64) -> Result<(), String> {
	let Some(expected) = data.get("expectedCount").filter(|value| !value.is_null()) else {
		return Ok(());
	};
	let expected = expected.as_i64().ok_or("Invalid workspace summary input.")?;
	if count != expected {
		return Err(format!("Expected {expected} saved notes. Found {count}."));
	}
	Ok(())
}

/// Counts the Notes model and stores the same evidence under either recorded transport.
async fn count(model: &Arc<Model>, database: &Database) -> DemoResult<i64> {
	let note_count = model.query(database).count().await?;
	if let Some(run) = current_job_run() {
		run.checkpoint(|progress| {
			progress.completed = 1;
			progress.total = Some(1);
			progress.result = Some(json!({ "noteCount": note_count }));
		}).await?;
		run.log("info", "Counted saved notes", json!({ "noteCount": note_count })).await?;
	}
	Ok(note_count)
}

/// Registers the installed Notes count on a Redis worker with the same SQL history.
#[cfg(feature = "redis-queue")]
pub(super) fn register_redis(worker: &mut db3_app::queue::redis_backend::RedisWorker, queue: Queue, model: Arc<Model>) -> DemoResult {
	use db3_app::queue::redis_backend::Outcome;
	let database = queue.database().clone();
	let ordinary_database = database.clone();
	let ordinary_model = Arc::clone(&model);
	worker.register(SUMMARY_KIND, move |job| {
		let database = ordinary_database.clone();
		let model = Arc::clone(&ordinary_model);
		async move {
			match count(&model, &database).await {
				Ok(count) => {
					if let Err(error) = verify_expected(&job.payload().value()["data"], count) {
						return Outcome::Failed(error);
					}
					println!("Notes workspace summary: {count} saved notes");
					Outcome::Success(None)
				}
				Err(error) => Outcome::Retry(error.to_string()),
			}
		}
	})?;
	worker.register_recorded(RECORDED_KIND, queue, move |_| {
		let (database, model) = (database.clone(), Arc::clone(&model));
		async move {
			match count(&model, &database).await {
				Ok(count) => {
					println!("Notes workspace summary: {count} saved notes");
					Outcome::Success(None)
				}
				Err(error) => Outcome::Retry(error.to_string()),
			}
		}
	})?;
	Ok(())
}

/// Queues an expected-count check followed by a separate publication on the selected transport.
pub(super) async fn chain(app: &App, expected: u64) -> DemoResult<Value> {
	let queue = app.provided::<Queue>().ok_or("Notes summary requires the installed queue catalogue")?;
	let data = json!({ "expectedCount": expected });
	#[cfg(feature = "redis-queue")]
	if let Some(driver) = app.provided::<db3_app::queue::redis_backend::RedisQueueDriver>() {
		use db3_app::queue::redis_backend::Envelope;
		let mut head = Envelope::new(SUMMARY_KIND, data, 1)?.value().clone();
		head["chained"] = json!([{ "job": SUMMARY_KIND, "data": {} }]);
		let delivery = driver.push(SUMMARY_CHAIN_QUEUE, &Envelope::from_json(head)?, std::time::Duration::ZERO, None).await?;
		return Ok(json!({ "deliveryId": delivery }));
	}
	let owner = AppPath::new("demo")?;
	let tail = vec![ChainStep::new(&owner, SUMMARY_KIND, 1, json!({}))];
	let mut request = DispatchRequest::new(owner, SUMMARY_KIND, 1, data);
	request.queue = SUMMARY_CHAIN_QUEUE.into();
	request.max_attempts = 1;
	let delivery = queue.chain(request, tail).await?;
	Ok(json!({ "deliveryId": delivery }))
}

/// Publishes the same check and summary as two independent deliveries on the selected transport.
pub(super) async fn batch(app: &App, expected: u64) -> DemoResult<Value> {
	let queue = app.provided::<Queue>().ok_or("Notes summary requires the installed queue catalogue")?;
	let inputs = [json!({ "expectedCount": expected }), json!({})];
	#[cfg(feature = "redis-queue")]
	if let Some(driver) = app.provided::<db3_app::queue::redis_backend::RedisQueueDriver>() {
		use db3_app::queue::redis_backend::{BatchRequest, Envelope};
		let requests = inputs.into_iter().map(|data| {
			Ok(BatchRequest {
				queue: SUMMARY_BATCH_QUEUE.into(),
				envelope: Envelope::new(SUMMARY_KIND, data, 1)?,
				delay: std::time::Duration::ZERO,
				created_at: None,
			})
		}).collect::<Result<Vec<_>, QueueError>>()?;
		let deliveries = driver.push_batch(requests, Some(&queue)).await?;
		return Ok(json!({ "deliveryIds": deliveries }));
	}
	let owner = AppPath::new("demo")?;
	let requests = inputs.into_iter().map(|data| {
		let mut request = DispatchRequest::new(owner.clone(), SUMMARY_KIND, 1, data);
		request.queue = SUMMARY_BATCH_QUEUE.into();
		request.max_attempts = 1;
		request
	}).collect();
	let deliveries = queue.batch(requests).await?;
	Ok(json!({ "deliveryIds": deliveries }))
}

/// Queues a recorded workspace aggregate on the configured transport.
pub(super) async fn record(app: &App) -> DemoResult<Value> {
	let queue = app.provided::<Queue>().ok_or("Notes summary requires the MariaDB run store")?;
	let kind = RECORDED_KIND;
	let tenant = "notes-workspace";
	let run = queue.create_job_run(NewJobRun::new(kind, tenant, json!({}))).await?;
	#[cfg(feature = "redis-queue")]
	if let Some(driver) = app.provided::<db3_app::queue::redis_backend::RedisQueueDriver>() {
		let envelope = db3_app::queue::redis_backend::Envelope::new(kind, json!({}), 3)?;
		let delivery = driver.push_recorded(&queue, tenant, &run, QUEUE, envelope, std::time::Duration::ZERO, None).await?;
		return Ok(json!({ "runId": run, "deliveryId": delivery }));
	}
	let mut request = DispatchRequest::new(AppPath::new("demo")?, kind, 1, json!({}));
	request.queue = QUEUE.into();
	let delivery = queue.enqueue_job_run(tenant, &run, request).await?;
	Ok(json!({ "runId": run, "deliveryId": delivery }))
}

/// Selects the queued summary and leaves the existing heartbeat on catch-up scheduling.
pub(super) fn scheduler(runtime: &Arc<RuntimeSession>) -> DemoResult<Arc<QueuedScheduler>> {
	let queue = Arc::new(Queue::new(Arc::clone(runtime))?);
	let mut bindings = runtime.active_apps().schedule_bindings();
	bindings.retain(|binding| binding.schedule == NAME);
	Ok(Arc::new(QueuedScheduler::for_bindings(
		Arc::clone(runtime),
		queue,
		bindings,
	)?))
}
