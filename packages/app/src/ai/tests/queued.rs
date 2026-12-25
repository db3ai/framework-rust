//! Real queue/MariaDB admission, FIFO, tool continuation and paid-output recovery.

#[path = "../../testing/mod.rs"]
mod support;

use db3_app::ai::*;
use db3_app::apps::{AppDefinition, AppManager, AppManifest, AppPath, Apps};
use db3_app::db::migrations::MigrationPolicy;
use db3_app::db::{ActiveRecord, Database, Field as DbField, Model as RecordModel, Value as FieldValue};
use db3_app::queue::{JobStatus, ProcessStatus, Queue, Worker, WorkerOptions};
use db3_app::{App, AppOptions};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{with_database, TestResult};
use tokio::sync::{Notify, Semaphore};

/// Scripted external provider recording exactly which queued inputs reached each model turn.
struct Model {
	calls: AtomicUsize,
	inputs: Mutex<Vec<Vec<InputItem>>>,
	entered: Notify,
	release: Semaphore,
	wait_first: bool,
	tools: bool,
	fail_after_tool: AtomicBool,
	hosted: AtomicBool,
}
impl Model {
	/// Creates deterministic external-provider policy for one isolated integration fixture.
	fn new(wait_first: bool, tools: bool, fail_after_tool: bool) -> Self {
		Self {
			calls: AtomicUsize::new(0),
			inputs: Mutex::new(vec![]),
			entered: Notify::new(),
			release: Semaphore::new(0),
			wait_first,
			tools,
			fail_after_tool: AtomicBool::new(fail_after_tool),
			hosted: AtomicBool::new(false),
		}
	}
}
impl Provider for Model {
	/// Identifies the synthetic connection without live credentials.
	fn id(&self) -> &str {
		"fixture"
	}
	/// Uses a synthetic test-owned model name.
	fn model(&self) -> &str {
		"fixture-model"
	}
	/// Simulates external model/tool decisions while retaining actual agent and queue execution.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			let call = self.calls.fetch_add(1, Ordering::SeqCst);
			self.inputs.lock().unwrap().push(request.input.clone());
			if self.wait_first && call == 0 {
				self.entered.notify_one();
				self.release.acquire().await.unwrap().forget();
			}
			let result = request
				.input
				.iter()
				.any(|item| matches!(item, InputItem::ToolResult { .. }));
			if self.tools && result && self.fail_after_tool.swap(false, Ordering::SeqCst) {
				return Err(AiError::new(
					ErrorKind::Unavailable,
					"synthetic temporary outage",
				));
			}
			let user = request
				.input
				.iter()
				.rev()
				.find_map(|item| match item {
					InputItem::Message { role, content } if role == "user" => {
						Some(content.as_str())
					}
					_ => None,
				})
				.unwrap_or("");
			Ok(ProviderResponse {
				hosted_calls: if self.hosted.load(Ordering::SeqCst) {
					vec![HostedToolCall::WebSearch {
						id: "retained-web-search".into(),
						status: HostedToolStatus::Completed,
						action: json!({"type":"search","queries":["neutral research"]}),
					}]
				} else {
					vec![]
				},
				file_citations: vec![],
				citations: if self.hosted.load(Ordering::SeqCst) {
					vec![UrlCitation {
						url: "https://example.test/evidence".into(),
						title: "Actual evidence".into(),
						start_index: 0,
						end_index: 4,
					}]
				} else {
					vec![]
				},
				text: if self.tools && !result {
					String::new()
				} else {
					format!("done:{user}")
				},
				tool_calls: if self.tools && !result {
					vec![ToolCall {
						id: "durable-tool-one".into(),
						name: "checkpoint".into(),
						arguments: json!({"value":"saved"}),
					}]
				} else {
					vec![]
				},
				model: "fixture-model".into(),
				usage: TokenUsage {
					input_tokens: Some(5),
					output_tokens: Some(2),
					total_tokens: Some(7),
					..TokenUsage::default()
				},
				provider_response_id: None,
			})
		})
	}
}
/// Actual application tool fixture whose effects are counted independently of model attempts.
struct CounterTool(Arc<AtomicUsize>);
impl Tool for CounterTool {
	/// Exposes a valid strict tool contract to the synthetic model.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "checkpoint".into(),
			description: "save a result".into(),
			parameters: json!({"type":"object","properties":{"value":{"type":"string"}},"required":["value"],"additionalProperties":false}),
		}
	}
	/// Performs one counted application effect and returns its saved representation.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			self.0.fetch_add(1, Ordering::SeqCst);
			Ok(arguments)
		})
	}
}
/// One complete installed app and worker using the ordinary runtime/queue contracts.
struct Harness {
	store: Arc<AiStore>,
	service: QueuedAgents,
	queue: Queue,
	worker: Arc<Worker>,
	host: Arc<App>,
}
impl Harness {
	/// Installs explicit AI/queue tables and the app-owned handler before starting runtime admission.
	async fn new(
		database: Database,
		model: Arc<Model>,
		tool: Option<Arc<dyn Tool>>,
		hooks: Option<Arc<dyn QueuedRunHooks>>,
	) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
		Self::start(database, model, tool, hooks, true).await
	}

	/// Reconstructs execution from the installed app when starting a replacement worker.
	async fn start(
		database: Database,
		model: Arc<Model>,
		tool: Option<Arc<dyn Tool>>,
		hooks: Option<Arc<dyn QueuedRunHooks>>,
		install: bool,
	) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
		Self::start_with_registry(database, model, tool, hooks, install, |_, _| Ok(())).await
	}

	/// Installs the same optional constructor registration before each process admits work.
	async fn start_with_registry(
		database: Database,
		model: Arc<Model>,
		tool: Option<Arc<dyn Tool>>,
		hooks: Option<Arc<dyn QueuedRunHooks>>,
		install: bool,
		configure: impl FnOnce(&mut QueuedAgentRegistry, Arc<Agent>) -> Result<(), AiError>,
	) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
		let hosted = model.hosted.load(Ordering::SeqCst);
		let store = Arc::new(AiStore::new(database.clone()));
		if install {
			store.install().await?;
		}
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![model],
			store: Some(store.clone()),
			..AiOptions::default()
		})?);
		let mut agent = Agent::new(
			ai,
			"help",
			"Help",
			tool.into_iter().collect(),
			AgentOptions::default(),
		)?;
		if hosted {
			agent = agent.with_hosted_tools(vec![HostedTool::WebSearch {
				search_context_size: SearchContextSize::Medium,
				max_calls: 2,
			}])?;
		}
		let agent = Arc::new(agent);
		let mut registry = QueuedAgentRegistry::new(store.clone());
		if let Some(hooks) = hooks {
			registry = registry.with_hooks(hooks);
		}
		registry.register(Arc::clone(&agent))?;
		configure(&mut registry, agent)?;
		let registry = Arc::new(registry);
		let mut app = AppDefinition::new(AppManifest::new("aiapp", "AI app", "1.0.0")?);
		app.jobs.push(registry.job_definition("agent_run"));
		let manager = AppManager::new(database.clone(), Apps::new(vec![app])?);
		if install {
			manager.initialize().await?;
			Queue::initialize(&database).await?;
			manager.install("aiapp", MigrationPolicy::default()).await?;
		}
		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(runtime.clone())?;
		let host = Arc::new(App::new(AppOptions::default())?);
		let worker = Arc::new(Worker::new(
			queue.clone(),
			host.clone(),
			runtime.active_apps().job_handlers()?,
			WorkerOptions::default(),
		)?);
		let service = QueuedAgents::new(
			queue.clone(),
			registry,
			AppPath::new("aiapp")?,
			"aiapp.agent_run",
		);
		Ok(Self {
			store,
			service,
			queue,
			worker,
			host,
		})
	}
	/// Waits for one delayed ordinary queue delivery under a bounded test deadline.
	async fn process(&self) -> ProcessStatus {
		tokio::time::timeout(Duration::from_secs(5), async {
			loop {
				if let Some(result) = self.worker.run_once().await.unwrap() {
					return result.status;
				}
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("queue attempt must become available")
	}
	/// Drains runtime and host resources before the shared fixture removes its schema.
	async fn close(self) {
		self.queue.runtime().close().await.unwrap();
		self.host.close().await.unwrap();
	}
}

struct ConstructorFixture {
	user: String,
	style: String,
	note: Arc<ActiveRecord>,
	agent: Option<Arc<Agent>>,
}

impl Serializable for ConstructorFixture {
	/// Exports a live record reference and the request's chosen style for the worker.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(RuntimeValue::Object([
			("user".into(), json!(self.user).into()),
			("style".into(), json!(self.style).into()),
			("note".into(), RuntimeValue::Record(Arc::clone(&self.note))),
		].into()))
	}
}

impl QueuedAgentState for ConstructorFixture {
	/// Applies the restored style and current record only after checking the admitted actor.
	fn resolve<'a>(&'a self, run: &'a QueuedRun) -> AiFuture<'a, Arc<Agent>> {
		Box::pin(async move {
			if self.user != run.user {
				return Err(AiError::new(ErrorKind::Ownership, "Constructor actor mismatch."));
			}
			let Some(FieldValue::Text(title)) = self.note.get("title").ok().flatten() else {
				return Err(AiError::new(ErrorKind::Configuration, "Constructor note is unavailable."));
			};
			if self.style != "brief" || title != "Current source" {
				return Err(AiError::new(ErrorKind::Configuration, "Restored constructor values are incorrect."));
			}
			Ok(Arc::clone(self.agent.as_ref().expect("registered worker agent")))
		})
	}
}

/// Binds the same fixture constructor and model in the producer and replacement worker.
fn configure_constructor(
	registry: &mut QueuedAgentRegistry, agent: Arc<Agent>, note: Arc<RecordModel>,
) -> Result<(), AiError> {
	registry.register_constructor_model("fixture.note", note)?;
	registry.register_constructor::<ConstructorFixture>("help", move |state| {
		let invalid = || SerializationError::new("invalid_value", "$.state");
		let Some(RuntimeValue::Json(Value::String(user))) = state.get("user") else { return Err(invalid()) };
		let Some(RuntimeValue::Json(Value::String(style))) = state.get("style") else { return Err(invalid()) };
		let Some(RuntimeValue::Record(note)) = state.get("note") else { return Err(invalid()) };
		Ok(ConstructorFixture {
			user: user.clone(), style: style.clone(), note: Arc::clone(note), agent: Some(Arc::clone(&agent)),
		})
	})
}

/// Tests pre-admission validation, immutable registered state, legacy replay and a fresh model lookup.
#[tokio::test]
async fn registered_constructor_restores_current_model_in_replacement_worker() -> TestResult {
	use db3_app::db::fields::{StringField, UlidField};
	with_database("queued_state", |database| async move {
		let provider = Arc::new(Model::new(false, false, false));
		sqlx::query("CREATE TABLE constructor_notes(id CHAR(26) PRIMARY KEY,title VARCHAR(80) NOT NULL)")
			.execute(database.pool()).await?;
		let model = RecordModel::new("constructor_notes", "id", vec![
			DbField::new("id", UlidField::default()),
			DbField::new("title", StringField::new(80)).required(),
		])?;
		let producer = Harness::start_with_registry(database.clone(), Arc::clone(&provider), None, None, true,
			|registry, agent| configure_constructor(registry, agent, Arc::clone(&model))).await?;
		let context = actor();
		let mut record = model.create(&database);
		record.set("title", FieldValue::Text("Earlier source".into()))?;
		let uncommitted = ConstructorFixture {
			user: context.user.clone().unwrap(), style: "brief".into(), note: Arc::new(record), agent: None,
		};
		assert_eq!(producer.service.submit_registered("help", &uncommitted, "first", &[], context.clone(), Some("unsaved"))
			.await.unwrap_err().kind, ErrorKind::Configuration);
		let requests: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_ai_queued_runs")
			.fetch_one(database.pool()).await?;
		assert_eq!(requests, 0);
		let mut record = Arc::try_unwrap(uncommitted.note).ok().unwrap();
		record.save().await?;
		let mut instance = ConstructorFixture {
			user: context.user.clone().unwrap(), style: "brief".into(), note: Arc::new(record), agent: None,
		};
		let accepted = producer.service.submit_registered("help", &instance, "first", &[], context.clone(), Some("registered")).await?;
		instance.style = "changed".into();
		assert_eq!(producer.service.submit_registered("help", &instance, "first", &[], context.clone(), Some("registered"))
			.await.unwrap_err().kind, ErrorKind::Conflict);
		instance.style = "brief".into();
		let legacy = producer.service.submit("help", "legacy", context.clone(), Some("legacy")).await?;
		let replay = producer.service.submit_registered("help", &instance, "legacy", &[], context.clone(), Some("legacy")).await?;
		assert_eq!(legacy.job_id, replay.job_id);
		instance.user = "other-owner".into();
		let different = producer.service.submit_registered("help", &instance, "different", &[], context.clone(), None).await?;
		producer.close().await;
		sqlx::query("UPDATE constructor_notes SET title='Current source'").execute(database.pool()).await?;
		let worker = Harness::start_with_registry(database, Arc::clone(&provider), None, None, false,
			|registry, agent| configure_constructor(registry, agent, model)).await?;
		for _ in 0..3 {
			worker.process().await;
		}
		assert_eq!(worker.store.queued(&accepted.request_id, &context).await?.status, "completed");
		assert_eq!(worker.store.queued(&legacy.request_id, &context).await?.status, "completed");
		assert_eq!(worker.store.queued(&different.request_id, &context).await?.status, "failed");
		assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
		worker.close().await;
		Ok(())
	}).await
}

/// Recovers an abandoned last attempt after restart, preserving unread steering and FIFO delivery.
#[tokio::test]
async fn expired_worker_releases_followers_and_preserves_unread_steering() -> TestResult {
	with_database("ai_expiry", |database| async move {
		let original_model = Arc::new(Model::new(true, false, false));
		let original = Harness::new(database.clone(), original_model.clone(), None, None).await?;
		let first = original.service.submit("help", "Abandoned question", actor(), None).await?;
		// Legacy deliveries retain the native final-expiry recovery policy.
		sqlx::query("UPDATE db3_queue_jobs SET max_attempts=1,fail_on_expired_final_attempt=NULL WHERE id=?")
			.bind(&first.job_id)
			.execute(database.pool())
			.await?;
		let mut attempt = Box::pin(original.worker.run_once());
		tokio::time::timeout(Duration::from_secs(4), async {
			tokio::select! {
				_ = original_model.entered.notified() => {}
				outcome = &mut attempt => panic!("final attempt ended before the provider gate: {outcome:?}"),
			}
		}).await?;
		let context = CallContext { conversation_id: Some(first.conversation_id.clone()), ..actor() };
		let follower = original.service.submit("help", "Already queued", context.clone(), None).await?;
		let steering = original.service.steer("help", "Unread guidance", context.clone(), "guidance").await?;
		assert_eq!(steering.request_id.as_deref(), Some(first.request_id.as_str()));
		drop(attempt);
		original.close().await;
		assert_eq!(original_model.calls.load(Ordering::SeqCst), 1);
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0,available_at_ms=0 WHERE id=?")
			.bind(&first.job_id)
			.execute(database.pool())
			.await?;

		let model = Arc::new(Model::new(false, false, false));
		let worker = Harness::start(database.clone(), model.clone(), None, None, false).await?;
		sqlx::query("CREATE TRIGGER reject_ai_handoff BEFORE UPDATE ON db3_ai_steering
			FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='synthetic handoff failure'")
			.execute(database.pool())
			.await?;
		let deferred = worker.worker.run_once().await;
		sqlx::query("DROP TRIGGER reject_ai_handoff").execute(database.pool()).await?;
		assert_eq!(deferred?.unwrap().status, ProcessStatus::Deferred);
		let job = worker.queue.inspect(&first.job_id).await?.unwrap();
		assert_eq!(job.status, JobStatus::Pending);
		assert_eq!(job.attempts, job.max_attempts);
		assert_eq!(worker.store.queued(&first.request_id, &context).await?.status, "running");
		let run_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_ai_queued_runs WHERE conversation_id=?")
			.bind(&first.conversation_id).fetch_one(database.pool()).await?;
		assert_eq!(run_count, 2, "a failed handoff leaked a queued follow-up");
		assert_eq!(model.calls.load(Ordering::SeqCst), 0);

		sqlx::query("UPDATE db3_queue_jobs SET available_at_ms=0 WHERE id=?")
			.bind(&first.job_id)
			.execute(database.pool())
			.await?;
		// A lost queue acknowledgement after the AI transaction committed can repeat recovery.
		sqlx::query("CREATE TRIGGER reject_ai_recovery_ack BEFORE UPDATE ON db3_queue_jobs FOR EACH ROW
			BEGIN
				IF NEW.status='failed' THEN
					SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='synthetic acknowledgement failure';
				END IF;
			END")
			.execute(database.pool())
			.await?;
		let unacknowledged = worker.worker.run_once().await;
		sqlx::query("DROP TRIGGER reject_ai_recovery_ack").execute(database.pool()).await?;
		assert!(unacknowledged.is_err());
		assert_eq!(worker.store.queued(&first.request_id, &context).await?.status, "failed");
		let staged: String = sqlx::query_scalar("SELECT followup_id FROM db3_ai_steering WHERE run_id=?")
			.bind(&first.request_id).fetch_one(database.pool()).await?;
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&first.job_id)
			.execute(database.pool())
			.await?;
		let recovered = worker.worker.run_once().await?.unwrap();
		assert_eq!(recovered.job_id, first.job_id);
		assert_eq!(recovered.status, ProcessStatus::Failed);
		let failed = worker.store.queued(&first.request_id, &context).await?;
		assert_eq!(failed.status, "failed");
		assert_eq!(failed.error.and_then(|error| error.code).as_deref(), Some("worker_expired"));
		assert!(worker.store.conversation(&first.conversation_id, &context).await?.active_request.is_none());
		let followup = worker.worker.run_once().await?.unwrap();
		assert_eq!(followup.job_id, follower.job_id);
		assert_eq!(followup.status, ProcessStatus::Succeeded);
		assert_eq!(worker.worker.run_once().await?.unwrap().status, ProcessStatus::Succeeded);
		assert_eq!(worker.store.queued(&staged, &context).await?.status, "completed");
		assert!(worker.worker.run_once().await?.is_none());
		{
			let inputs = model.inputs.lock().unwrap();
			assert_eq!(inputs.len(), 2);
			assert!(matches!(inputs[0].last(), Some(InputItem::Message {role, content}) if role=="user" && content=="Already queued"));
			assert!(matches!(inputs[1].last(), Some(InputItem::Message {role, content}) if role=="user" && content=="Unread guidance"));
			assert!(inputs[1].iter().any(|item| matches!(item, InputItem::Message {role, content} if role=="assistant" && content=="done:Already queued")));
		}
		let history = worker.store.messages(&first.conversation_id, &context, None, 100).await?;
		assert_eq!(history.iter().filter(|message| matches!(&message.item, InputItem::Message {role,content} if role=="user" && content=="Unread guidance")).count(), 1);
		worker.close().await;
		Ok(())
	}).await
}

/// Rejects a model response once the database clock expires its writer's queue lease.
#[tokio::test]
async fn expired_queue_lease_fences_late_canonical_output() -> TestResult {
	with_database("ai_late_writer", |database| async move {
		let model = Arc::new(Model::new(true, false, false));
		let harness = Harness::new(database.clone(), model.clone(), None, None).await?;
		let first = harness.service.submit("help", "Delayed answer", actor(), None).await?;
		sqlx::query("UPDATE db3_queue_jobs SET max_attempts=1,fail_on_expired_final_attempt=TRUE WHERE id=?")
			.bind(&first.job_id).execute(database.pool()).await?;
		let mut attempt = Box::pin(harness.worker.run_once());
		tokio::time::timeout(Duration::from_secs(4), async {
			tokio::select! {
				_ = model.entered.notified() => {}
				outcome = &mut attempt => panic!("attempt ended before the model started: {outcome:?}"),
			}
		}).await?;
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
			.bind(&first.job_id).execute(database.pool()).await?;
		model.release.add_permits(1);
		let result = tokio::time::timeout(Duration::from_secs(4), attempt).await??.unwrap();
		assert_eq!(result.status, ProcessStatus::LeaseLost);
		// The conversation generation has not yet changed, so this specifically exercises the delivery fence.
		assert_eq!(harness.store.queued(&first.request_id, &actor()).await?.status, "running");
		assert!(harness.store.conversation(&first.conversation_id, &actor()).await?.context.is_none());
		let history = harness.store.messages(&first.conversation_id, &actor(), None, 100).await?;
		assert_eq!(history.len(), 1);
		assert_eq!(harness.worker.run_once().await?.unwrap().status, ProcessStatus::Failed);
		assert_eq!(model.calls.load(Ordering::SeqCst), 1);
		harness.close().await;
		Ok(())
	}).await
}

/// Holds the application settlement phase after durable provider finalization.
struct UnfinishedSettlement {
	entered: Notify,
	calls: AtomicUsize,
}

impl QueuedRunHooks for UnfinishedSettlement {
	/// Leaves the first settlement unconfirmed so the replacement must resume it.
	fn settle<'a>(&'a self, _run: &'a QueuedRun, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
				self.entered.notify_one();
				std::future::pending().await
			} else {
				Ok(())
			}
		})
	}
}

/// Preserves finalized output under either expiry policy without calling the provider again.
#[tokio::test]
async fn expired_settlement_keeps_the_finalized_result() -> TestResult {
	for fail_on_expiry in [false, true] {
		let verified: TestResult = with_database("ai_settle_exp", |database| async move {
			let model = Arc::new(Model::new(false, false, false));
			let settlement = Arc::new(UnfinishedSettlement {
				entered: Notify::new(),
				calls: AtomicUsize::new(0),
			});
			let harness = Harness::new(database.clone(), model.clone(), None, Some(settlement.clone())).await?;
			let first = harness.service.submit("help", "Retained answer", actor(), None).await?;
			sqlx::query("UPDATE db3_queue_jobs SET max_attempts=1,fail_on_expired_final_attempt=? WHERE id=?")
				.bind(fail_on_expiry)
				.bind(&first.job_id)
				.execute(database.pool())
				.await?;
			let mut attempt = Box::pin(harness.worker.run_once());
			tokio::time::timeout(Duration::from_secs(4), async {
				tokio::select! {
					_ = settlement.entered.notified() => {}
					outcome = &mut attempt => panic!("attempt ended before settlement started: {outcome:?}"),
				}
			}).await?;
			drop(attempt);
			sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?")
				.bind(&first.job_id)
				.execute(database.pool())
				.await?;
			let (delivery, run_status, settles) = if fail_on_expiry {
				(ProcessStatus::Failed, "blocked", 1)
			} else {
				(ProcessStatus::Succeeded, "completed", 2)
			};
			assert_eq!(harness.worker.run_once().await?.unwrap().status, delivery);
			let run = harness.store.queued(&first.request_id, &actor()).await?;
			assert_eq!(run.status, run_status);
			assert!(run.provider_finalized);
			assert_eq!(run.result.unwrap().text, "done:Retained answer");
			assert_eq!(model.calls.load(Ordering::SeqCst), 1);
			assert_eq!(settlement.calls.load(Ordering::SeqCst), settles);
			harness.close().await;
			Ok(())
		}).await;
		verified?;
	}
	Ok(())
}
/// Constructs trusted actor/scope context independently of submitted payload data.
fn actor() -> CallContext {
	CallContext {
		user: Some("alice".into()),
		scope: Some("team".into()),
		..CallContext::default()
	}
}

/// Duplicate admission reuses confirmed opaque driver identity, including after completion.
#[tokio::test]
async fn durable_admission_reuses_receipts_and_rejects_changed_input() -> TestResult {
	with_database("ai_dedupe", |database| async move {
		let model = Arc::new(Model::new(false, false, false));
		let harness = Harness::new(database, model.clone(), None, None).await?;
		let first = harness
			.service
			.submit("help", "first", actor(), Some("intent-one"))
			.await?;
		let duplicate = harness
			.service
			.submit("help", "first", actor(), Some("intent-one"))
			.await?;
		assert_eq!(first.job_id, duplicate.job_id);
		assert_eq!(first.request_id, duplicate.request_id);
		assert_eq!(
			harness
				.service
				.submit("help", "different", actor(), Some("intent-one"))
				.await
				.unwrap_err()
				.kind,
			ErrorKind::Conflict
		);
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(
			harness
				.service
				.submit("help", "first", actor(), Some("intent-one"))
				.await?
				.job_id,
			first.job_id
		);
		assert_eq!(model.calls.load(Ordering::SeqCst), 1);
		harness.close().await;
		Ok(())
	})
	.await
}

/// Redispatch recovers both sides of a crash between durable admission, queue acceptance and receipt.
#[tokio::test]
async fn admission_recovers_missing_dispatch_and_acknowledgement() -> TestResult {
	with_database("ai_receipt_fix", |database| async move {
		let model = Arc::new(Model::new(false, false, false));
		let harness = Harness::new(database.clone(), model.clone(), None, None).await?;
		for (key, remove_job) in [("before-acceptance", true), ("before-ack", false)] {
			let first = harness
				.service
				.submit("help", key, actor(), Some(key))
				.await?;
			sqlx::query("UPDATE db3_ai_queued_runs SET job_id=NULL WHERE id=?")
				.bind(&first.request_id)
				.execute(database.pool())
				.await?;
			if remove_job {
				sqlx::query("DELETE FROM db3_queue_jobs WHERE id=?")
					.bind(&first.job_id)
					.execute(database.pool())
					.await?;
			}
			let recovered = harness
				.service
				.submit("help", key, actor(), Some(key))
				.await?;
			assert_eq!(first.request_id, recovered.request_id);
			assert_eq!(first.conversation_id, recovered.conversation_id);
			if !remove_job {
				assert_eq!(first.job_id, recovered.job_id);
			}
			let accepted: i64 =
				sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs WHERE dedupe_key=?")
					.bind(format!("ai:{}", first.request_id))
					.fetch_one(database.pool())
					.await?;
			assert_eq!(accepted, 1);
			assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		}
		assert_eq!(model.calls.load(Ordering::SeqCst), 2);
		harness.close().await;
		Ok(())
	})
	.await
}

/// An application-owned child dependency persists its checkpoint outside the occupied worker slot.
struct DeferredTool {
	executions: AtomicUsize,
	ready: AtomicBool,
	fences: Mutex<Vec<u64>>,
}
impl DeferredTool {
	/// Records the trusted lease and requests bounded rescheduling while child work is outstanding.
	fn waiting(&self, context: &ToolContext) -> AiError {
		self.fences
			.lock()
			.unwrap()
			.push(context.call.writer_fence.expect("runtime writer fence"));
		let mut error = AiError::new(ErrorKind::Waiting, "child work is pending");
		error.code = Some("dependency_pending".into());
		error.retry_after_ms = Some(1);
		error
	}
}
impl Tool for DeferredTool {
	/// Shares the model fixture's actual strict tool declaration.
	fn definition(&self) -> ToolDefinition {
		CounterTool(Arc::new(AtomicUsize::new(0))).definition()
	}
	/// Starts the child once and yields before a result can be checkpointed.
	fn execute<'a>(&'a self, _arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			self.executions.fetch_add(1, Ordering::SeqCst);
			Err(self.waiting(&context))
		})
	}
	/// Resolves the durable child without repeating the original tool's effects.
	fn recover<'a>(
		&'a self,
		_arguments: Value,
		context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move {
			if !self.ready.load(Ordering::SeqCst) {
				return Err(self.waiting(&context));
			}
			self.fences
				.lock()
				.unwrap()
				.push(context.call.writer_fence.expect("runtime writer fence"));
			Ok(Some(json!({"child":"completed"})))
		})
	}
}

/// Waiting dependencies spend no attempts, retain the tool call, and replace caller-provided fences.
#[tokio::test]
async fn deferred_tools_release_worker_and_recover_under_fresh_writer_fences() -> TestResult {
	with_database("ai_child_wait", |database| async move {
		let model=Arc::new(Model::new(false,true,false));
		let tool=Arc::new(DeferredTool {executions:AtomicUsize::new(0),ready:AtomicBool::new(false),fences:Mutex::new(vec![])});
		let harness=Harness::new(database,model.clone(),Some(tool.clone()),None).await?;
		let mut context=actor(); context.writer_fence=Some(u64::MAX);
		let receipt=harness.service.submit("help","start child",context,None).await?;
		for _ in 0..2 {
			assert_eq!(harness.process().await,ProcessStatus::Deferred);
			assert_eq!(harness.queue.inspect(&receipt.job_id).await?.unwrap().attempts,0);
			assert_eq!(harness.store.queued(&receipt.request_id,&actor()).await?.status,"queued");
			let logical:(Option<String>,String,Option<String>)=sqlx::query_as("SELECT conversation.active_request,conversation.status,run.writer_token FROM db3_ai_conversations conversation JOIN db3_ai_queued_runs run ON run.conversation_id=conversation.id WHERE run.id=?").bind(&receipt.request_id).fetch_one(harness.queue.runtime().database().pool()).await?;
			assert_eq!(logical.0.as_deref(),Some(receipt.request_id.as_str()),"a yielding turn must remain provable to independently leased children");
			assert_eq!(logical.1,"waiting");assert!(logical.2.is_none(),"the parent releases its execution authority while children run");
			assert!(!harness.store.messages(&receipt.conversation_id,&actor(),None,100).await?.iter().any(|message|matches!(message.item,InputItem::ToolResult{..})));
		}
		tool.ready.store(true,Ordering::SeqCst);
		assert_eq!(harness.process().await,ProcessStatus::Succeeded);
		assert_eq!(tool.executions.load(Ordering::SeqCst),1);
		assert_eq!(model.calls.load(Ordering::SeqCst),2);
		let fences=tool.fences.lock().unwrap().clone();
		assert_eq!(fences.len(),3);
		assert!(fences.windows(2).all(|pair|pair[0]<pair[1]));
		assert!(!fences.contains(&u64::MAX));
		harness.close().await;
		Ok(())
	}).await
}

/// A followup joins FIFO without entering an earlier model's prompt, and defer spends no attempt.
#[tokio::test]
async fn followups_wait_and_never_leak_into_current_turn() -> TestResult {
	with_database("ai_fifo", |database| async move {
		let model = Arc::new(Model::new(true, false, false));
		let harness = Harness::new(database, model.clone(), None, None).await?;
		let first = harness
			.service
			.submit("help", "first", actor(), None)
			.await?;
		let worker = harness.worker.clone();
		let running = tokio::spawn(async move { worker.run_once().await.unwrap().unwrap() });
		model.entered.notified().await;
		let mut context = actor();
		context.conversation_id = Some(first.conversation_id.clone());
		let next = harness
			.service
			.submit("help", "second", context, None)
			.await?;
		assert_eq!(
			harness.worker.run_once().await?.unwrap().status,
			ProcessStatus::Deferred
		);
		assert_eq!(
			harness.queue.inspect(&next.job_id).await?.unwrap().attempts,
			0
		);
		model.release.add_permits(1);
		assert_eq!(running.await?.status, ProcessStatus::Succeeded);
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		{
			let inputs = model.inputs.lock().unwrap();
			assert!(!inputs[0]
				.iter()
				.any(|item| matches!(item,InputItem::Message{content,..}if content=="second")));
			assert!(inputs[1].iter().any(
				|item| matches!(item,InputItem::Message{role,content}|InputItem::AttributedMessage{role,content,..}if role=="assistant"&&content=="done:first")
			));
			assert!(
				matches!(inputs[1].last(),Some(InputItem::Message{content,..})if content=="second")
			);
		}
		harness.close().await;
		Ok(())
	})
	.await
}

/// A failed model turn restores saved steering and tool output without repeating external effects.
#[tokio::test]
async fn queued_retry_restores_completed_tools_without_reexecution() -> TestResult {
	with_database("ai_tools", |database| async move {
		let model = Arc::new(Model::new(true, true, true));
		let executions = Arc::new(AtomicUsize::new(0));
		let harness = Harness::new(
			database,
			model.clone(),
			Some(Arc::new(CounterTool(executions.clone()))),
			None,
		)
		.await?;
		let receipt = harness
			.service
			.submit("help", "research", actor(), None)
			.await?;
		let context = CallContext { conversation_id: Some(receipt.conversation_id.clone()), ..actor() };
		let (failed, steered) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(harness.process(), async {
				model.entered.notified().await;
				let steered = harness.service.steer("help", "Use the saved evidence.", context, "evidence").await;
				model.release.add_permits(1);
				steered
			})
		}).await?;
		assert_eq!(failed, ProcessStatus::Retried);
		assert_eq!(steered?.request_id.as_deref(), Some(receipt.request_id.as_str()));
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(executions.load(Ordering::SeqCst), 1);
		assert_eq!(model.calls.load(Ordering::SeqCst), 3);
		{
			let inputs = model.inputs.lock().unwrap();
			for attempt in &inputs[1..] {
				let saved = attempt.iter().position(|item| matches!(item, InputItem::ToolResult { .. }));
				assert_eq!(saved.map(|index| index + 2), Some(attempt.len()));
				assert!(matches!(attempt.last(), Some(InputItem::Message{role,content}) if role=="user" && content=="Use the saved evidence."));
			}
		}
		let saved = harness.store.queued(&receipt.request_id, &actor()).await?;
		assert_eq!(saved.status, "completed");
		assert!(saved.provider_finalized);
		assert_eq!(
			harness
				.store
				.messages(&receipt.conversation_id, &actor(), None, 100)
				.await?
				.iter()
				.filter(|message| matches!(message.item, InputItem::ToolResult { .. }))
				.count(),
			1
		);
		harness.close().await;
		Ok(())
	})
	.await
}
/// App-owned idempotent billing fixture fails once after receiving an already finalized provider result.
struct Settlement(Arc<AtomicUsize>);
impl QueuedRunHooks for Settlement {
	/// Requires the current claimed generation before both initial execution and settlement-only recovery.
	fn before<'a>(&'a self, run: &'a QueuedRun) -> AiFuture<'a, ()> {
		Box::pin(async move {
			assert!(run.writer_fence.is_some());
			assert!(serde_json::to_value(run)
				.unwrap()
				.get("writer_fence")
				.is_none());
			Ok(())
		})
	}
	/// Counts settlement attempts independently of provider calls.
	fn settle<'a>(&'a self, run: &'a QueuedRun, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			assert!(run.provider_finalized);
			assert!(run.writer_fence.is_some());
			if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
				Err(AiError::new(
					ErrorKind::Persistence,
					"ledger temporarily unavailable",
				))
			} else {
				Ok(())
			}
		})
	}
}
/// Usage settlement retries load durable finalized output without another model execution.
#[tokio::test]
async fn settlement_only_retry_preserves_paid_output() -> TestResult {
	with_database("ai_settlement", |database| async move {
		let model = Arc::new(Model::new(false, false, false));
		let settlements = Arc::new(AtomicUsize::new(0));
		let harness = Harness::new(
			database,
			model.clone(),
			None,
			Some(Arc::new(Settlement(settlements.clone()))),
		)
		.await?;
		let receipt = harness
			.service
			.submit("help", "paid", actor(), None)
			.await?;
		assert_eq!(harness.process().await, ProcessStatus::Retried);
		let pending = harness.store.queued(&receipt.request_id, &actor()).await?;
		assert_eq!(pending.status, "provider_finalized");
		assert!(
			pending.writer_fence.is_none(),
			"inspection cannot obtain a current writer capability"
		);
		let mut supplied = serde_json::to_value(&pending)?;
		supplied["writer_fence"] = serde_json::json!(999999);
		assert!(
			serde_json::from_value::<QueuedRun>(supplied)?
				.writer_fence
				.is_none(),
			"caller data cannot select a writer generation"
		);
		assert_eq!(pending.result.unwrap().text, "done:paid");
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(model.calls.load(Ordering::SeqCst), 1);
		assert_eq!(settlements.load(Ordering::SeqCst), 2);
		assert_eq!(
			harness
				.store
				.queued(&receipt.request_id, &actor())
				.await?
				.status,
			"completed"
		);
		harness.close().await;
		Ok(())
	})
	.await
}

/// A crash after the paid audit restores hosted evidence and citations once with real provider-request chronology.
#[tokio::test]
async fn finalized_audit_recovery_preserves_hosted_history_once_and_real_timestamps() -> TestResult
{
	with_database("ai_hosted", |database| async move {
		let observer = database.clone();
		let model = Arc::new(Model::new(false, false, false));
		model.hosted.store(true, Ordering::SeqCst);
		let settlements = Arc::new(AtomicUsize::new(0));
		let harness = Harness::new(
			database,
			model.clone(),
			None,
			Some(Arc::new(Settlement(settlements.clone()))),
		)
		.await?;
		let receipt = harness
			.service
			.submit("help", "paid search", actor(), None)
			.await?;
		assert_eq!(harness.process().await, ProcessStatus::Retried);
		let history = harness
			.store
			.messages(&receipt.conversation_id, &actor(), None, 100)
			.await?;
		let assistant = history
			.iter()
			.find(|message| matches!(message.item, InputItem::AttributedMessage { .. }))
			.unwrap();
		// Reproduce interruption between retained provider evidence and the final root checkpoint.
		let mut transaction = observer.pool().begin().await?;
		sqlx::query("DELETE FROM db3_ai_run_items WHERE run_id=? AND message_id=?")
			.bind(&receipt.request_id)
			.bind(&assistant.id)
			.execute(&mut *transaction)
			.await?;
		sqlx::query("DELETE FROM db3_ai_messages WHERE id=?")
			.bind(&assistant.id)
			.execute(&mut *transaction)
			.await?;
		sqlx::query("UPDATE db3_ai_queued_runs SET status='queued',result=NULL WHERE id=?")
			.bind(&receipt.request_id)
			.execute(&mut *transaction)
			.await?;
		transaction.commit().await?;
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(model.calls.load(Ordering::SeqCst), 1);
		assert_eq!(settlements.load(Ordering::SeqCst), 2);
		let run = harness.store.queued(&receipt.request_id, &actor()).await?;
		let provider_time = run
			.result
			.unwrap()
			.request_id
			.parse::<ulid::Ulid>()?
			.timestamp_ms();
		let history = harness
			.store
			.messages(&receipt.conversation_id, &actor(), None, 100)
			.await?;
		assert_eq!(
			history
				.iter()
				.filter(|message| matches!(message.item, InputItem::HostedToolCall { .. }))
				.count(),
			1
		);
		assert_eq!(
			history
				.iter()
				.filter(|message| matches!(message.item, InputItem::AttributedMessage { .. }))
				.count(),
			1
		);
		for message in history.iter().filter(|message| {
			matches!(
				message.item,
				InputItem::HostedToolCall { .. } | InputItem::AttributedMessage { .. }
			)
		}) {
			assert_eq!(
				message.id.parse::<ulid::Ulid>()?.timestamp_ms(),
				provider_time
			);
			if let InputItem::AttributedMessage {
				content, citations, ..
			} = &message.item
			{
				assert_eq!(content, "done:paid search");
				assert_eq!(citations.len(), 1);
				assert_eq!(citations[0].url, "https://example.test/evidence");
			}
		}
		harness.close().await;
		Ok(())
	})
	.await
}
/// Product completion policy rejects incomplete output while retaining paid evidence for recovery.
struct RejectCompletion;
impl QueuedRunHooks for RejectCompletion {
	/// Rejects a missing required effect rather than manufacturing a successful product result.
	fn settle<'a>(&'a self, _run: &'a QueuedRun, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async {
			Err(AiError::new(
				ErrorKind::InvalidOutput,
				"A required product output was not saved.",
			))
		})
	}
}

/// Terminal product validation never spins through settlement retries or replays a paid provider call.
#[tokio::test]
async fn invalid_product_completion_blocks_finalized_output_without_replay() -> TestResult {
	with_database("ai_product_fail", |database| async move {
		let model = Arc::new(Model::new(false, false, false));
		let harness = Harness::new(
			database,
			model.clone(),
			None,
			Some(Arc::new(RejectCompletion)),
		)
		.await?;
		let receipt = harness
			.service
			.submit(
				"help",
				"produce required output",
				actor(),
				Some("required-output"),
			)
			.await?;
		assert_eq!(harness.process().await, ProcessStatus::Failed);
		let run = harness.store.queued(&receipt.request_id, &actor()).await?;
		assert_eq!(run.status, "blocked");
		assert!(run.provider_finalized);
		assert!(run.result.is_some());
		assert_eq!(run.error.unwrap().kind, ErrorKind::InvalidOutput);
		let again = harness
			.service
			.submit(
				"help",
				"produce required output",
				actor(),
				Some("required-output"),
			)
			.await?;
		assert_eq!(again.job_id, receipt.job_id);
		assert_eq!(model.calls.load(Ordering::SeqCst), 1);
		harness.close().await;
		Ok(())
	})
	.await
}

/// Stop cancels queued followups so an idle worker cannot restart cancelled conversation work.
#[tokio::test]
async fn stopping_conversation_cancels_pending_followups() -> TestResult {
	with_database("ai_queue_stop", |database| async move {
		let model = Arc::new(Model::new(false, false, false));
		let harness = Harness::new(database, model.clone(), None, None).await?;
		let first = harness
			.service
			.submit("help", "first", actor(), None)
			.await?;
		let mut context = actor();
		context.conversation_id = Some(first.conversation_id.clone());
		let second = harness
			.service
			.submit("help", "second", context, None)
			.await?;
		harness.store.stop(&first.conversation_id, &actor()).await?;
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(model.calls.load(Ordering::SeqCst), 0);
		assert_eq!(
			harness
				.store
				.queued(&first.request_id, &actor())
				.await?
				.status,
			"cancelled"
		);
		assert_eq!(
			harness
				.store
				.queued(&second.request_id, &actor())
				.await?
				.status,
			"cancelled"
		);
		harness.close().await;
		Ok(())
	})
	.await
}

/// A real attempt observer records whether unread steering was handed off before termination.
#[derive(Default, Clone)]
struct HandoffObserver(Arc<Mutex<Vec<String>>>);

impl QueuedRunHooks for HandoffObserver {
	/// Installs an observer local to the worker that admitted this attempt.
	fn open<'a>(
		&'a self,
		_: &'a QueuedRun,
		_: &'a mut Arc<Agent>,
		_: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn QueuedAttemptScope>>> {
		Box::pin(async move { Ok(Some(Arc::new(self.clone()) as Arc<dyn QueuedAttemptScope>)) })
	}
}

impl QueuedAttemptScope for HandoffObserver {
	/// Records committed follow-ups separately from inline guidance.
	fn followups<'a>(&'a self, messages: &'a [TakenSteering]) -> AiFuture<'a, ()> {
		Box::pin(async move {
			for message in messages {
				self.0.lock().unwrap().push(message.idempotency_key.clone());
			}
			Ok(())
		})
	}

	/// A stopped writer reports the durable reason after handing off unread input.
	fn observe<'a>(&'a self, event: QueuedAgentEvent<'a>) -> AiFuture<'a, ()> {
		Box::pin(async move {
			if let QueuedAgentEvent::Failed(error) = event {
				self.0
					.lock()
					.unwrap()
					.push(error.code.clone().unwrap_or_default());
			}
			Ok(())
		})
	}
}

/// An unread message replaces only its active writer. Duplicate and unauthorized calls have no effect.
#[tokio::test]
async fn interrupt_hands_unread_input_to_the_worker_once() -> TestResult {
	with_database("ai_interrupt", |database| async move {
		let model = Arc::new(Model::new(true, false, false));
		let observer=Arc::new(HandoffObserver::default());
		let harness = Harness::new(database.clone(), model.clone(), None, Some(observer.clone())).await?;
		let first = harness.service.submit("help", "Original", actor(), None).await?;
		let context = CallContext { conversation_id: Some(first.conversation_id.clone()), ..actor() };
		let id = &first.conversation_id;
		assert!(!harness.store.interrupt(id, &context).await?.interrupted);
		let mut running = Box::pin(harness.worker.run_once());
		tokio::select! {
			_ = model.entered.notified() => {}
			result = &mut running => panic!("unexpected early finish {result:?}"),
			_ = tokio::time::sleep(Duration::from_secs(5)) => panic!("provider never started"),
		}
		assert!(!harness.store.interrupt(id, &context).await?.interrupted);
		harness.service.steer("help", "New direction", context.clone(), "change").await?;
		let other = CallContext { user: Some("bob".into()), ..context.clone() };
		assert_eq!(harness.store.interrupt(id, &other).await.unwrap_err().kind, ErrorKind::Ownership);
		let wrong_scope = CallContext { scope: Some("other".into()), ..context.clone() };
		assert_eq!(harness.store.interrupt(id, &wrong_scope).await.unwrap_err().kind, ErrorKind::Ownership);
		// Simulate a failed dispatch acknowledgement after the successor has been written.
		sqlx::query("CREATE TRIGGER reject_handoff BEFORE UPDATE ON db3_ai_steering FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='handoff rejected'").execute(database.pool()).await?;
		assert!(harness.store.interrupt(id,&context).await.is_err());
		sqlx::query("DROP TRIGGER reject_handoff").execute(database.pool()).await?;
		assert_eq!(harness.store.queued(&first.request_id,&context).await?.status,"running");
		let remaining:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_ai_queued_runs").fetch_one(database.pool()).await?;
		assert_eq!(remaining,1);
		let (a,b) = tokio::join!(harness.store.interrupt(id,&context),harness.store.interrupt(id,&context));
		assert_ne!(a?.interrupted,b?.interrupted);
		assert_eq!(tokio::time::timeout(Duration::from_secs(3),running).await??.unwrap().status, ProcessStatus::Succeeded);
		assert_eq!(*observer.0.lock().unwrap(),["change",AGENT_INTERRUPTED_CODE]);
		let closed = harness.store.queued(&first.request_id,&context).await?;
		assert_eq!(closed.status,"cancelled");
		assert_eq!(closed.error.unwrap().code.as_deref(),Some(AGENT_INTERRUPTED_CODE));
		let followup:String = sqlx::query_scalar("SELECT followup_id FROM db3_ai_steering WHERE run_id=?")
			.bind(&first.request_id).fetch_one(database.pool()).await?;
		assert_eq!(harness.process().await,ProcessStatus::Succeeded);
		assert_eq!(harness.store.queued(&followup,&context).await?.status,"completed");
		assert_eq!(model.calls.load(Ordering::SeqCst),2);
		assert!(!harness.store.interrupt(id,&context).await?.interrupted);
		let history=harness.store.messages(id,&context,None,100).await?;
		assert_eq!(history.iter().filter(|m|matches!(&m.item,InputItem::Message{role,content} if role=="user" && content=="New direction")).count(),1);
		harness.close().await;
		Ok(())
	}).await
}

/// A second agent can finish on the same worker while its sibling waits on a model.
/// No wake-up or interruption of one conversation may terminate the whole pool.
#[tokio::test]
async fn two_slots_isolate_interruption_and_drain_the_successor() -> TestResult {
	with_database("ai_two_slots", |database| async move {
		let model = Arc::new(Model::new(true, false, false));
		let harness = Harness::new(database, model.clone(), None, None).await?;
		let first = harness
			.service
			.submit("help", "Original", actor(), None)
			.await?;
		let stop = db3_app::queue::Cancellation::new();
		let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
		let worker = Worker::new(
			harness.queue.clone(),
			harness.host.clone(),
			harness.queue.runtime().active_apps().job_handlers()?,
			WorkerOptions {
				concurrency: 2,
				..Default::default()
			},
		)?
		.with_attempt_observer(move |_, status| {
			let _ = tx.send(status);
		});
		let drive = async {
			model.entered.notified().await;
			let other = harness
				.service
				.submit("help", "Independent", actor(), None)
				.await?;
			assert_eq!(rx.recv().await, Some(ProcessStatus::Succeeded));
			assert_eq!(
				harness
					.store
					.queued(&other.request_id, &actor())
					.await?
					.status,
				"completed"
			);
			assert_eq!(
				harness
					.store
					.queued(&first.request_id, &actor())
					.await?
					.status,
				"running"
			);
			let context = CallContext {
				conversation_id: Some(first.conversation_id.clone()),
				..actor()
			};
			harness
				.service
				.steer("help", "Followup", context.clone(), "next")
				.await?;
			assert!(
				harness
					.store
					.interrupt(&first.conversation_id, &context)
					.await?
					.interrupted
			);
			for _ in 0..2 {
				assert_eq!(rx.recv().await, Some(ProcessStatus::Succeeded));
			}
			stop.cancel();
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		};
		let (report, ()) = tokio::time::timeout(Duration::from_secs(15), async {
			tokio::try_join!(
				async {
					Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
						worker.run(stop.clone()).await?,
					)
				},
				drive
			)
		})
		.await??;
		assert_eq!(
			(report.succeeded, report.cancelled, report.aborted),
			(3, 0, 0)
		);
		assert_eq!(model.calls.load(Ordering::SeqCst), 3);
		harness.close().await;
		Ok(())
	})
	.await
}

/// Two stores share only SQL, so an interrupted direct writer cannot rely on a local wakeup.
/// A successor may finish before the original provider's late reply arrives.
#[tokio::test]
async fn direct_late_reply_cannot_overwrite_a_different_hosts_successor() -> TestResult {
	with_database("ai_direct_swap", |database| async move {
		let model = Arc::new(Model::new(true, false, false));
		let harness = Harness::new(database.clone(), model.clone(), None, None).await?;
		let isolated = Arc::new(AiStore::new(database.clone()));
		let service = Ai::new(AiOptions {
			providers: vec![model.clone()],
			store: Some(isolated),
			..Default::default()
		})?;
		let agent = Agent::new(
			Arc::new(service),
			"help",
			"Help",
			vec![],
			AgentOptions::default(),
		)?;
		let mut running = Box::pin(agent.run("Original", actor()));
		tokio::select! {
			_ = model.entered.notified() => {}
			result = &mut running => panic!("unexpected early finish {result:?}"),
			_ = tokio::time::sleep(Duration::from_secs(8)) => panic!("provider never started"),
		}
		let id: String = sqlx::query_scalar("SELECT id FROM db3_ai_conversations")
			.fetch_one(database.pool())
			.await?;
		let context = CallContext {
			conversation_id: Some(id.clone()),
			..actor()
		};
		for (message, key) in [("First", "one"), ("Second", "two")] {
			assert!(
				harness
					.service
					.steer("help", message, context.clone(), key)
					.await?
					.accepted
			);
		}
		let receipt = harness.store.interrupt(&id, &context).await?;
		assert!(receipt.interrupted);
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		assert_eq!(harness.process().await, ProcessStatus::Succeeded);
		model.release.add_permits(1);
		let error = tokio::time::timeout(Duration::from_secs(8), running)
			.await?
			.unwrap_err();
		assert_eq!(error.code.as_deref(), Some(AGENT_INTERRUPTED_CODE));
		assert_eq!(error.request_id, receipt.request_id);
		let history = harness.store.messages(&id, &context, None, 100).await?;
		let prompts: Vec<_> = history
			.iter()
			.filter_map(|m| match &m.item {
				InputItem::Message { role, content } if role == "user" => Some(content.as_str()),
				_ => None,
			})
			.collect();
		assert_eq!(prompts, ["Original", "First", "Second"]);
		assert_eq!(
			history
				.iter()
				.filter(|m| matches!(&m.item,InputItem::Message{role,..} if role=="assistant"))
				.count(),
			2
		);
		assert_eq!(model.calls.load(Ordering::SeqCst), 3);
		harness.close().await;
		Ok(())
	})
	.await
}
