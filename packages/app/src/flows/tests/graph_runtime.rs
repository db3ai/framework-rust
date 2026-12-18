//! Portable Notes graph executed by the actual MariaDB and worker services.

mod graph_forms;
mod graph_schedules;
mod graph_webhooks;
#[path = "../../testing/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use db3_app::apps::{
	AppDefinition, AppManager, AppManifest, AppPath, Apps, JobDefinition, RuntimeSession,
};
use db3_app::db::{migrations::MigrationPolicy, Database};
use db3_app::flows::graph::{
	DurableGraph, FileGraphDefinitionStore, GraphBlock, GraphBlockResult, GraphCompiler,
	GraphDefinition, GraphDefinitionWriteOptions, GraphLogLevel, GraphQueueOptions, GraphReplay,
	GraphRunError, GraphRunQuery, GraphStep, GraphStepContext, StepStatus, StoredGraphDefinition,
};
use db3_app::flows::{FlowError, Values};
use db3_app::queue::{HandlerRegistry, ProcessStatus, Queue, Worker, WorkerOptions};
use db3_app::{App, AppOptions};
use serde::Deserialize;
use serde_json::{json, Value};
use support::{with_database, TestResult};
use tokio::sync::Semaphore;

#[derive(Deserialize)]
struct Fixture {
	blocks: Vec<GraphBlock>,
	runs: Vec<Case>,
	replay: ReplayCase,
}

#[derive(Deserialize)]
struct ReplayCase {
	input: Values,
	replacement: Values,
	label: String,
	original: String,
	latest: String,
	replaced: String,
}

#[derive(Deserialize)]
struct Case {
	name: String,
	input: Values,
	output: Values,
	skipped: Vec<String>,
}

/// Child-flow cases read by each edition's durable test.
#[derive(Deserialize)]
struct ChildFixture {
	definitions: Vec<GraphDefinition>,
	invalid: ChildInvalidCase,
	runs: Vec<ChildCase>,
}

#[derive(Deserialize)]
struct ChildInvalidCase {
	definition: GraphDefinition,
	issues: Vec<String>,
}

#[derive(Deserialize)]
struct ChildCase {
	flow: String,
	input: Values,
	status: String,
	output: Option<Values>,
	steps: BTreeMap<String, ChildStepCase>,
}

#[derive(Deserialize)]
struct ChildStepCase {
	status: StepStatus,
	exit: Option<String>,
	#[serde(default)]
	detached: bool,
	child: Option<ChildRunCase>,
}

#[derive(Deserialize)]
struct ChildRunCase {
	status: String,
	output: Option<Values>,
}

/// Locates the contracts supplied by the shared runner.
fn fixture_dir() -> PathBuf {
	PathBuf::from(std::env::var("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"))
		.join("fixtures")
}

/// Loads the exact app source and outcome vectors consumed by Go and TypeScript.
fn fixture() -> (GraphDefinition, Fixture) {
	let fixtures = fixture_dir();
	let source = std::fs::read(fixtures.join("note-intake.flow.json")).expect("read Notes flow");
	let cases = std::fs::read(fixtures.join("flow-graph-v2.json")).expect("read Notes cases");
	(
		serde_json::from_slice(&source).expect("parse Notes flow"),
		serde_json::from_slice(&cases).expect("parse Notes cases"),
	)
}

/// Owns the temporary source directory for an isolated workflow test.
struct FlowTestDirectory(PathBuf);

impl FlowTestDirectory {
	/// Creates a unique path without touching the shared authored fixture.
	fn new() -> std::io::Result<Self> {
		let path = std::env::temp_dir().join(format!("db3-workflow-history-{}", ulid::Ulid::new()));
		std::fs::create_dir(&path)?;
		Ok(Self(path))
	}
}

impl Drop for FlowTestDirectory {
	/// Removes the owned source, including when a test assertion fails.
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

/// Gate used only by the concurrent join test to control the simulated provider.
struct Gate {
	started: tokio::sync::Notify,
	release: Semaphore,
	joins: AtomicUsize,
	step: Mutex<Option<GraphStepContext>>,
}

/// Registers the same apps and queue admission path used by compiled Rust hosts.
async fn runtime(
	database: &Database,
) -> Result<Arc<RuntimeSession>, Box<dyn std::error::Error + Send + Sync>> {
	runtime_with_schedules(database, false).await
}

/// Installs the schedule start declaration only for tests that host that job.
async fn runtime_with_schedules(
	database: &Database,
	schedules: bool,
) -> Result<Arc<RuntimeSession>, Box<dyn std::error::Error + Send + Sync>> {
	let mut app = AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0")?);
	app.jobs.push(JobDefinition::new("graph", 1));
	if schedules {
		app.jobs.push(JobDefinition::new("graph_start", 1));
	}
	let manager = AppManager::new(database.clone(), Apps::new(vec![app])?);
	manager.initialize().await?;
	Queue::initialize(database).await?;
	DurableGraph::install(database).await?;
	manager.install("notes", MigrationPolicy::default()).await?;
	Ok(manager.start_runtime().await?)
}

/// Creates installed block callbacks, with deterministic replies for the provider boundary.
fn compiler(
	blocks: Vec<GraphBlock>,
	gate: Option<Arc<Gate>>,
) -> Result<GraphCompiler, db3_app::flows::graph::GraphDefinitionError> {
	GraphCompiler::new(blocks.into_iter().map(|block| {
		let name = block.r#type.clone();
		let gate = gate.clone();
		block.with_context_runner(move |mut input, _, context| {
			let name = name.clone();
			let gate = gate.clone();
			async move {
				let output = match name.as_str() {
					"notes.normalise" => Values::from([(
						"body".into(),
						json!(input["body"].as_str().unwrap().trim()),
					)]),
					"notes.summary" => {
						if let Some(gate) = &gate {
							context
								.log(GraphLogLevel::Info, "Summary started.", None)
								.await?;
							gate.step.lock().unwrap().replace(context);
							gate.started.notify_one();
							let _permit = gate
								.release
								.acquire()
								.await
								.map_err(|_| GraphRunError::Failed)?;
						}
						let body = input["body"].as_str().unwrap();
						if body == "provider unavailable" {
							return Err(GraphRunError::Step("Provider unavailable.".into()));
						}
						Values::from([("summary".into(), json!(format!("Summary of {body}")))])
					}
					"notes.record" => {
						let label = input.remove("label").unwrap();
						if let Some(gate) = &gate {
							if label
								.as_str()
								.is_some_and(|label| label.starts_with("stored "))
							{
								gate.joins.fetch_add(1, Ordering::SeqCst);
							}
						}
						Values::from([("saved".into(), label)])
					}
					_ => return Err(GraphRunError::Failed),
				};
				Ok(GraphBlockResult { exit: None, output })
			}
		})
	}))
}

/// Attaches one queue handler and a reusable bounded worker to the test service.
fn worker(
	queue: Arc<Queue>,
	host: &Arc<App>,
	compiler: GraphCompiler,
	queue_name: &str,
	max_attempts: u32,
) -> Result<(Arc<DurableGraph>, Worker), Box<dyn std::error::Error + Send + Sync>> {
	let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
	options.queue = queue_name.into();
	options.max_attempts = max_attempts;
	options.retry_delay = Duration::ZERO;
	let service = Arc::new(DurableGraph::new(Arc::clone(&queue), compiler, options)?);
	let worker = register_worker(&service, queue, host, queue_name)?;
	Ok((service, worker))
}

/// Registers an already configured service with the real leased worker.
fn register_worker(
	service: &Arc<DurableGraph>,
	queue: Arc<Queue>,
	host: &Arc<App>,
	queue_name: &str,
) -> Result<Worker, Box<dyn std::error::Error + Send + Sync>> {
	let mut handlers = HandlerRegistry::new();
	service.register_handler(&mut handlers)?;
	let worker = Worker::new(
		(*queue).clone(),
		Arc::clone(host),
		handlers,
		WorkerOptions {
			queues: vec![queue_name.into()],
			..Default::default()
		},
	)?;
	Ok(worker)
}

/// Drains the fixture through the normal leased worker entry point.
async fn run_ready(worker: &Worker, flows: &DurableGraph) -> TestResult {
	for _ in 0..32 {
		if worker.run_once().await?.is_none() && !flows.recover_exhausted().await? {
			return Ok(());
		}
	}
	Err("graph remained open after the bounded number of deliveries".into())
}

/// Runs the identical note intake outcomes, including final-attempt error routing.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn shared_durable_notes_graph() -> TestResult {
	with_database("graph_notes", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let host = Arc::new(App::new(AppOptions::default())?);
		let (definition, fixture) = fixture();
		let directory = FlowTestDirectory::new()?;
		let store = FileGraphDefinitionStore::new(&directory.0);
		let authored =
			serde_json::from_slice(&std::fs::read(fixture_dir().join("note-intake.flow.json"))?)?;
		let stored = store.write(authored, GraphDefinitionWriteOptions::default())?;
		let (flows, worker) = worker(
			Arc::clone(&queue),
			&host,
			compiler(fixture.blocks, None)?,
			"graph-notes",
			2,
		)?;
		for case in fixture.runs {
			let id = flows.start_stored(&stored, case.input.clone()).await?;
			let accepted = flows.read(&id).await?;
			assert_eq!(accepted.status, "queued", "{}", case.name);
			assert_eq!(accepted.revision, stored.revision);
			run_ready(&worker, &flows).await?;
			let run = flows.read(&id).await?;
			assert_eq!(run.status, "completed", "{}", case.name);
			let output = run.output.expect("completed run output");
			assert_eq!(output, case.output, "{}", case.name);
			verify_captured_history(
				&flows,
				&id,
				&stored,
				&case.input,
				!output["review"].is_null(),
			)
			.await?;
			let skipped: Vec<_> = run
				.steps
				.iter()
				.filter(|(_, step)| step.result.status == StepStatus::Skipped)
				.map(|(name, _)| name.clone())
				.collect();
			assert_eq!(skipped, case.skipped, "{}", case.name);
			if !output["review"].is_null() {
				let summary = &run.steps["summarise"];
				assert_eq!(summary.attempt, 2);
				assert_eq!(summary.result.exit.as_deref(), Some("error"));
			}
		}
		verify_replay(&flows, &worker, &store, &stored, definition, fixture.replay).await?;
		runtime.close().await?;
		host.close().await?;
		Ok(())
	})
	.await
}

/// Matches event order, step links and durable page results after the real worker settles.
async fn verify_captured_history(
	flows: &DurableGraph,
	id: &str,
	source: &StoredGraphDefinition,
	input: &Values,
	retried: bool,
) -> TestResult {
	let details = flows.run_details(id).await?;
	assert_eq!(details.run.definition_snapshot, source.definition);
	assert_eq!(details.run.definition_revision, source.revision);
	assert_eq!(details.run.status, "completed");
	assert!(details.run.started_at.is_some() && details.run.completed_at.is_some());
	for (index, step) in details.steps.iter().enumerate() {
		assert_eq!((step.sequence as usize, step.run.as_str()), (index, id));
		if step.block_id == "normalise" {
			assert_eq!(step.input.as_ref().unwrap()["body"], input["body"]);
			assert!(step.queue_job_id.is_some() && step.completed_at.is_some());
		}
	}
	assert!(details.events.len() >= 5);
	assert_eq!(details.events.first().unwrap().r#type, "run.created");
	assert_eq!(details.events.last().unwrap().r#type, "run.completed");
	for (index, event) in details.events.iter().enumerate() {
		assert_eq!((event.sequence as usize, event.run.as_str()), (index, id));
		if let Some(step) = &event.step_run {
			assert!(details.steps.iter().any(|record| record.id == *step));
		}
	}
	assert_eq!(
		details
			.events
			.iter()
			.filter(|event| event.r#type == "step.retrying")
			.count(),
		usize::from(retried)
	);
	let page = flows
		.find_runs(
			&source.graph.id,
			&GraphRunQuery {
				search: Some(id.to_lowercase()),
				status: Some("completed".into()),
				per_page: 1,
				..Default::default()
			},
		)
		.await?;
	assert_eq!(page.total, 1);
	assert_eq!(page.runs[0].id, id);
	Ok(())
}

/// Observes waiting, routing and lineage through the real worker and SQL service.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn shared_child_workflows() -> TestResult {
	with_database("graph_calls", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let host = Arc::new(App::new(AppOptions::default())?);
		let (_, blocks) = fixture();
		let fixture: ChildFixture = serde_json::from_slice(&std::fs::read(
			fixture_dir().join("notes-child-flows.json"),
		)?)?;
		let definitions: BTreeMap<_, _> = fixture
			.definitions
			.into_iter()
			.map(|definition| (definition.name.clone(), definition))
			.collect();
		let catalogue = definitions.clone();
		let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
		options.queue = "graph-calls".into();
		options.max_attempts = 2;
		options.retry_delay = Duration::ZERO;
		let flows = Arc::new(
			DurableGraph::new(Arc::clone(&queue), compiler(blocks.blocks, None)?, options)?
				.with_flow_resolver(move |name| {
					let definition = catalogue.get(&name).cloned();
					async move { definition.ok_or(FlowError::Missing) }
				}),
		);
		let worker = register_worker(&flows, queue, &host, "graph-calls")?;
		for definition in definitions.values() {
			flows.check_definition(definition.clone()).await?;
		}
		let failure = flows
			.check_definition(fixture.invalid.definition)
			.await
			.expect_err("invalid calls must report source issues");
		let mut paths: Vec<_> = failure.issues.into_iter().map(|issue| issue.path).collect();
		paths.sort();
		assert_eq!(paths, fixture.invalid.issues);
		for expected in fixture.runs {
			let id = flows
				.start(definitions[&expected.flow].clone(), expected.input)
				.await?;
			observe_child_admission(&flows, &worker, &id, &expected.steps).await?;
			run_child_jobs(&worker, &flows).await?;
			let run = flows.read(&id).await?;
			assert_eq!(run.status, expected.status, "{}", expected.flow);
			assert_eq!(run.output, expected.output, "{}", expected.flow);
			for (name, expected) in expected.steps {
				let step = &run.steps[&name];
				assert_eq!(step.result.status, expected.status, "{name}");
				assert_eq!(step.result.exit, expected.exit, "{name}");
				let Some(wanted) = expected.child else {
					continue;
				};
				let (child_id, parent_id, parent_step) = if expected.detached {
					(
						step.result.output.as_ref().unwrap()["runId"]
							.as_str()
							.unwrap(),
						None,
						None,
					)
				} else {
					(
						step.nested_run_id.as_deref().unwrap(),
						Some(id.as_str()),
						Some(name.as_str()),
					)
				};
				let child = flows.read(child_id).await?;
				assert_eq!(child.status, wanted.status, "{name}");
				assert_eq!(child.output, wanted.output, "{name}");
				assert_eq!(child.parent_run_id.as_deref(), parent_id, "{name}");
				assert_eq!(child.parent_step.as_deref(), parent_step, "{name}");
			}
		}
		runtime.close().await?;
		host.close().await?;
		Ok(())
	})
	.await
}

/// Lets workers on the same queue advance child and parent runs concurrently.
async fn run_child_jobs(worker: &Worker, flows: &DurableGraph) -> TestResult {
	for _ in 0..32 {
		let (left, right) = tokio::try_join!(worker.run_once(), worker.run_once())?;
		if left.is_none() && right.is_none() && !flows.recover_exhausted().await? {
			return Ok(());
		}
	}
	Err("child flows remained open after the bounded number of deliveries".into())
}

/// Observes awaited and detached admission before draining the remaining jobs.
async fn observe_child_admission(
	flows: &DurableGraph,
	worker: &Worker,
	id: &str,
	steps: &BTreeMap<String, ChildStepCase>,
) -> TestResult {
	let detached = steps
		.iter()
		.find(|(_, step)| step.detached)
		.map(|(name, _)| name);
	let mut waited = false;
	let mut detached_started = detached.is_none();
	for _ in 0..8 {
		assert!(worker.run_once().await?.is_some());
		let run = flows.read(id).await?;
		waited |= run
			.steps
			.values()
			.any(|step| step.result.status == StepStatus::Waiting && step.nested_run_id.is_some());
		if let Some(name) = detached.filter(|_| !detached_started) {
			let step = &run.steps[name];
			if step.result.status == StepStatus::Completed {
				let child_id = step.result.output.as_ref().unwrap()["runId"]
					.as_str()
					.unwrap();
				assert_eq!(flows.read(child_id).await?.status, "queued");
				detached_started = true;
			}
		}
		if waited && detached_started {
			return Ok(());
		}
	}
	Err("expected both forms of child admission within eight deliveries".into())
}

/// Compares the stored snapshot, the app's latest source and a replacement input.
async fn verify_replay(
	flows: &DurableGraph,
	worker: &Worker,
	store: &FileGraphDefinitionStore,
	original: &StoredGraphDefinition,
	mut definition: GraphDefinition,
	expected: ReplayCase,
) -> TestResult {
	let first_id = flows.start_stored(original, expected.input).await?;
	run_ready(worker, flows).await?;
	let first = flows.read(&first_id).await?;
	assert_eq!(first.status, "completed");
	definition.steps.get_mut("archive").unwrap().config =
		Values::from([("label".into(), json!(expected.label))]);
	let latest = store.write(
		serde_json::to_value(&definition)?,
		GraphDefinitionWriteOptions {
			expected_revision: Some(original.revision.clone()),
			..Default::default()
		},
	)?;
	for (selection, input, mode, output) in [
		(GraphReplay::Original, None, "original", expected.original),
		(
			GraphReplay::Latest(&definition),
			None,
			"latest",
			expected.latest,
		),
		(
			GraphReplay::Latest(&definition),
			Some(expected.replacement),
			"latest",
			expected.replaced,
		),
	] {
		let uses_file = mode == "latest" && input.is_none();
		let id = if uses_file {
			flows.replay_stored(&first_id, &latest, input).await?
		} else {
			flows.replay(&first_id, selection, input).await?
		};
		assert_ne!(id, first_id);
		run_ready(worker, flows).await?;
		let run = flows.read(&id).await?;
		assert_eq!(run.status, "completed");
		assert_eq!(run.replay_of.as_deref(), Some(first_id.as_str()));
		assert_eq!(run.replay_definition.as_deref(), Some(mode));
		assert_eq!(run.revision == first.revision, mode == "original");
		assert_eq!(run.output.unwrap()["saved"], output);
		let detail = flows.run_details(&id).await?;
		assert_eq!(detail.events[1].r#type, "run.replayed");
		if uses_file {
			assert_eq!(detail.run.definition_revision, latest.revision);
		}
	}
	Ok(())
}

/// Proves the join waits when both incoming branches were admitted but one is still running.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn join_awaits_both_lease_outcomes() -> TestResult {
	with_database("graph_join", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let host = Arc::new(App::new(AppOptions::default())?);
		let (mut definition, fixture) = fixture();
		definition.steps.insert(
			"index".into(),
			GraphStep {
				r#type: "notes.record".into(),
				title: None,
				config: Values::from([("label".into(), json!("prepare index"))]),
				flow: None,
				attach: Values::new(),
			},
		);
		definition.edges.extend([
			vec!["route.summary".into(), "index".into()],
			vec!["index".into(), "archive".into()],
		]);
		let gate = Arc::new(Gate {
			started: tokio::sync::Notify::new(),
			release: Semaphore::new(0),
			joins: AtomicUsize::new(0),
			step: Mutex::new(None),
		});
		let (flows, worker) = worker(
			queue,
			&host,
			compiler(fixture.blocks, Some(Arc::clone(&gate)))?,
			"graph-join",
			2,
		)?;
		let id = flows
			.start(
				definition,
				Values::from([
					("visibility".into(), json!("summary")),
					("body".into(), json!("wait for both")),
				]),
			)
			.await?;
		for _ in 0..2 {
			assert_eq!(
				worker.run_once().await?.unwrap().status,
				ProcessStatus::Succeeded
			);
		}
		let worker = Arc::new(worker);
		let mut tasks = tokio::task::JoinSet::new();
		for _ in 0..2 {
			let worker = Arc::clone(&worker);
			tasks.spawn(async move { worker.run_once().await });
		}
		tokio::time::timeout(Duration::from_secs(5), gate.started.notified()).await?;
		assert_eq!(
			tokio::time::timeout(Duration::from_secs(5), tasks.join_next())
				.await?
				.unwrap()??
				.unwrap()
				.status,
			ProcessStatus::Succeeded
		);
		let observed = flows.read(&id).await?;
		assert_eq!(observed.steps["index"].result.status, StepStatus::Completed);
		assert_eq!(observed.steps["archive"].result.status, StepStatus::Pending);
		gate.release.add_permits(1);
		assert_eq!(
			tokio::time::timeout(Duration::from_secs(5), tasks.join_next())
				.await?
				.unwrap()??
				.unwrap()
				.status,
			ProcessStatus::Succeeded
		);
		run_ready(&worker, &flows).await?;
		assert_eq!(flows.read(&id).await?.status, "completed");
		assert_eq!(gate.joins.load(Ordering::SeqCst), 1);
		let step = gate.step.lock().unwrap().take().unwrap();
		assert!(step
			.log(GraphLogLevel::Warning, "Stale worker.", None)
			.await
			.is_err());
		let detail = flows.run_details(&id).await?;
		let logs: Vec<_> = detail
			.events
			.iter()
			.filter(|event| event.r#type == "step.log")
			.collect();
		assert_eq!(logs.len(), 1);
		assert_eq!(logs[0].message, "Summary started.");
		assert_eq!(logs[0].level.as_deref(), Some("info"));
		runtime.close().await?;
		host.close().await?;
		Ok(())
	})
	.await
}

/// Recovers an abandoned final claim through the real queue and error branch.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn expired_final_delivery_routes_recovery() -> TestResult {
	with_database("graph_expiry", |database| async move {
		let runtime = runtime(&database).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let host = Arc::new(App::new(AppOptions::default())?);
		let (definition, fixture) = fixture();
		let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
		options.queue = "graph-expiry".into();
		options.max_attempts = 1;
		options.fail_on_expired_final_attempt = true;
		let flows = Arc::new(DurableGraph::new(
			Arc::clone(&queue),
			compiler(fixture.blocks, None)?,
			options,
		)?);
		let worker = register_worker(&flows, Arc::clone(&queue), &host, "graph-expiry")?;
		let id = flows
			.start(
				definition,
				Values::from([
					("visibility".into(), json!("summary")),
					("body".into(), json!("recover")),
				]),
			)
			.await?;
		for _ in 0..2 {
			assert_eq!(
				worker.run_once().await?.unwrap().status,
				ProcessStatus::Succeeded
			);
		}
		let lost = queue
			.claim(&["graph-expiry".into()], Duration::from_secs(30))
			.await?
			.expect("summary claim");
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&lost.record.id)
			.execute(database.pool())
			.await?;
		assert_eq!(
			worker.run_once().await?.unwrap().status,
			ProcessStatus::Failed
		);
		assert!(flows.recover_exhausted().await?);
		run_ready(&worker, &flows).await?;
		let run = flows.read(&id).await?;
		assert_eq!(run.status, "completed");
		assert_eq!(run.steps["summarise"].attempt, 1);
		assert_eq!(
			run.output.unwrap().get("review"),
			Some(&Value::String("review: The final attempt expired.".into()))
		);
		assert!(!queue.complete(&lost).await?);
		runtime.close().await?;
		host.close().await?;
		Ok(())
	})
	.await
}
