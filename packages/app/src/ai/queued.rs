//! Queue-backed admission, FIFO conversation ownership and retry-safe tool/model continuation.

use super::store::{
	authorize, conversation_row, guard_queue_delivery, now_ms, persistence, serialization, RunLease,
};
use super::steering::SteeringRoute;
use super::agent_credit_budget::AGENT_CREDIT_BUDGET;
use super::compaction::{CompletedRun, ModelHistory};
use super::queued_constructor::{invalid_state, QueuedAgentState, QueuedConstructors};
use super::*;
use crate::apps::{AppPath, JobDefinition};
use crate::queue::{ClaimedJob, DispatchRequest, JobContext, JobOutcome, Queue};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, Transaction};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

/// Accepted durable identity; dispatch acceptance is separate from agent completion.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueuedRunReceipt {
	pub job_id: String,
	pub conversation_id: String,
	pub request_id: String,
}
/// Private admission state used by application policy and idempotent settlement hooks.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueuedRun {
	pub id: String,
	pub conversation_id: String,
	pub user: String,
	pub scope: Option<String>,
	pub agent: String,
	pub input: String,
	pub status: String,
	pub job_id: Option<String>,
	pub provider_finalized: bool,
	pub result: Option<AgentResult>,
	pub error: Option<AiError>,
	/// Trusted actual writer generation available only while this worker owns a claimed run.
	/// Inspection/deserialization leaves it absent; caller data can never select another writer.
	#[serde(skip)]
	pub writer_fence: Option<u64>,
	/// Trusted attempt number supplied only to the worker that owns the delivery.
	#[serde(skip)]
	pub attempt: Option<u32>,
	#[serde(skip)]
	constructor_state: Option<String>,
	pub(crate) sequence: u64,
	pub(crate) message_id: String,
}
/// Application-owned queued-run lifecycle policies; calls must tolerate same-root retries.
pub trait QueuedRunHooks: Send + Sync {
	/// Refreshes authorized app context before model execution or settlement-only recovery.
	fn before<'a>(&'a self, _run: &'a QueuedRun) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}
	/// Opens app resources for this claim and optionally binds them to a local agent copy.
	fn open<'a>(
		&'a self,
		_run: &'a QueuedRun,
		_agent: &'a mut Arc<Agent>,
		_context: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn QueuedAttemptScope>>> {
		Box::pin(async { Ok(None) })
	}
	/// Settles an explicitly finalized provider result idempotently using the stable root ID.
	fn settle<'a>(&'a self, _run: &'a QueuedRun, _result: &'a AgentResult) -> AiFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}
}
/// Registry shared by API and worker bootstrap for legacy and constructor-backed runs.
pub struct QueuedAgentRegistry {
	store: Arc<AiStore>,
	agents: BTreeMap<String, Arc<Agent>>,
	constructors: QueuedConstructors,
	hooks: Option<Arc<dyn QueuedRunHooks>>,
	credits: Option<Arc<AgentCredits>>,
}
impl QueuedAgentRegistry {
	/// Creates an empty boot-time registry over the same durable store used by its agents.
	pub fn new(store: Arc<AiStore>) -> Self {
		Self {
			store,
			agents: BTreeMap::new(),
			constructors: QueuedConstructors::default(),
			hooks: None,
			credits: None,
		}
	}
	/// Configures app-owned same-root preparation and usage-settlement hooks.
	pub fn with_hooks(mut self, hooks: Arc<dyn QueuedRunHooks>) -> Self {
		self.hooks = Some(hooks);
		self
	}
	/// Enables prepaid admission and saved usage settlement for selected queued agents.
	pub fn with_credits(mut self, credits: impl Into<Arc<AgentCredits>>) -> Self {
		self.credits = Some(credits.into());
		self
	}
	/// Registers an executable agent exactly once and verifies its durable-store identity.
	pub fn register(&mut self, agent: Arc<Agent>) -> Result<(), AiError> {
		if agent
			.ai()
			.store()
			.is_none_or(|store| !Arc::ptr_eq(store, &self.store))
			|| self.agents.contains_key(agent.name())
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"queued agents require unique names and the registry's durable AI store",
			));
		}
		self.agents.insert(agent.name().into(), agent);
		Ok(())
	}

	/// Registers one concrete state type and the constructor that restores it in a worker.
	pub fn register_constructor<T: QueuedAgentState>(
		&mut self,
		name: &str,
		constructor: impl Fn(crate::serialization::RuntimeValue) -> Result<T, crate::serialization::SerializationError> + Send + Sync + 'static,
	) -> Result<(), AiError> {
		self.constructors.register(name, constructor)
	}

	/// Allowlists a model identity in saved queued-agent state.
	pub fn register_constructor_model(&self, name: &str, model: Arc<crate::db::Model>) -> Result<(), AiError> {
		self.constructors.register_model(name, model)
	}

	/// Resolves the persisted identity and checks that the result belongs to this runtime.
	async fn resolve(&self, run: &QueuedRun) -> Result<Arc<Agent>, AiError> {
		let agent = if let Some(wire) = &run.constructor_state {
			self.constructors.restore(wire, &self.store.database, run).await?
		} else {
			self.agents.get(&run.agent).cloned().ok_or_else(invalid_state)?
		};
		self.validate_agent(run, &agent)?;
		Ok(agent)
	}

	/// Keeps a prepared agent bound to the admitted class and this registry's durable store.
	fn validate_agent(&self, run: &QueuedRun, agent: &Agent) -> Result<(), AiError> {
		if agent.name() == run.agent && agent.ai().store().is_some_and(|store| Arc::ptr_eq(store, &self.store)) {
			Ok(())
		} else {
			Err(invalid_state())
		}
	}
	/// Contributes the normal versioned app job used by both web and distributed workers.
	pub fn job_definition(self: &Arc<Self>, name: impl Into<String>) -> JobDefinition {
		let registry = Arc::clone(self);
		let recovery = Arc::clone(self);
		JobDefinition::new(name, 1)
			.handle(move |context| {
				let registry = Arc::clone(&registry);
				async move { registry.execute_job(context).await }
			})
			.recover_exhausted(move |context| {
				let registry = Arc::clone(&recovery);
				async move { registry.recover_exhausted(context).await }
			})
	}

	/// Settles an expired final delivery without invoking the agent or its tools.
	async fn recover_exhausted(&self, job: JobContext) -> Result<(), String> {
		let Some(id) = queued_root(&job.delivery) else {
			return Ok(());
		};
		if job.cancellation.is_cancelled() {
			return Err("queued AI expiry recovery was interrupted".into());
		}
		let mut error = AiError::new(ErrorKind::Timeout, "The final AI worker attempt expired.");
		error.code = Some("worker_expired".into());
		self.store
			.terminal_queued(id, &job.delivery, &error)
			.await
			.map_err(|error| error.message)?;
		self.settle_closed_delivery(id, &job.delivery).await
			.map(|_| ())
			.map_err(|error| error.message)
	}
	/// Reconstructs trusted execution from durable admission and the current queue claim.
	async fn execute_job(&self, job: JobContext) -> JobOutcome {
		let Some(id) = queued_root(&job.delivery) else {
			return JobOutcome::Fail("invalid queued AI payload".into());
		};
		let mut scope = None;
		let mut outcome = self.execute_claim(id, &job, &mut scope).await;
		// An interrupt can commit while the provider is returning or approval is pending.
		// Surface the persisted cancellation reason even if a late write hit the fence first.
		if matches!(&outcome, Err(error) if error.kind == ErrorKind::Cancelled) {
			if let Ok(Some(saved)) = sqlx::query_scalar::<_, String>(
				"SELECT error FROM db3_ai_queued_runs WHERE id=? AND job_id=? AND status='cancelled' AND error IS NOT NULL"
			).bind(id).bind(&job.delivery.record.id).fetch_optional(self.store.database.executor()).await {
				if let Ok(error) = serde_json::from_str::<AiError>(&saved) {
					outcome = Err(error);
				}
			}
		}
		let mut closed = outcome.is_ok();
		if let Err(error) = &outcome {
			let ordinary = !matches!(
				error.kind,
				ErrorKind::Conflict
					| ErrorKind::RateLimited
					| ErrorKind::Cancelled
					| ErrorKind::Waiting
			);
			let terminal = if ordinary && (error.retryable() || error.kind == ErrorKind::Persistence) {
				match job.delivery.next_retry_delay(self.store.database.pool()).await {
					Ok(delay) => delay.is_none(),
					Err(_) => return JobOutcome::Defer {
						delay: Duration::from_secs(1),
						reason: "queued AI retry policy could not be evaluated".into(),
					},
				}
			} else {
				ordinary
			};
			closed = terminal || error.kind == ErrorKind::Cancelled;
			if terminal && self.store.terminal_queued(id, &job.delivery, error).await.is_err() {
				let reason = "queued AI terminal bookkeeping is pending".into();
				return if self.credits.is_some() {
					JobOutcome::Defer {
						delay: job.delivery.retry_delay.max(Duration::from_secs(1)),
						reason,
					}
				} else {
					JobOutcome::Retry(reason)
				};
			}
			if closed {
				if let Some(scope) = &scope {
					let status = sqlx::query_scalar::<_, String>("SELECT status FROM db3_ai_queued_runs WHERE id=? AND job_id=?")
						.bind(id).bind(&job.delivery.record.id)
						.fetch_optional(self.store.database.executor()).await;
					if matches!(status, Ok(Some(status)) if matches!(status.as_str(), "failed" | "blocked" | "cancelled")) {
						let _ = self.store.report_followups(id, scope.as_ref()).await;
						let _ = scope.observe(QueuedAgentEvent::Failed(error)).await;
					}
				}
			}
		}
		if closed && self.credits.is_some() {
			match self.settle_closed_delivery(id, &job.delivery).await {
				Ok(Some(acknowledgement)) => return acknowledgement,
				Ok(None) => {}
				Err(_) => {
					return JobOutcome::Defer {
						delay: job.delivery.retry_delay.max(Duration::from_secs(1)),
						reason: "queued AI terminal credit settlement is pending".into(),
					};
				}
			}
		}
		match outcome {
			Ok(()) => JobOutcome::Success,
			Err(error) if error.kind == ErrorKind::Conflict => JobOutcome::Defer {
				delay: Duration::from_millis(250),
				reason: error.message,
			},
			Err(error) if error.kind == ErrorKind::RateLimited => JobOutcome::Defer {
				delay: Duration::from_millis(error.retry_after_ms.unwrap_or(1000).clamp(1, if error.is_learned_capacity_deferral() { 604_800_000 } else { 60_000 })),
				reason: error.message,
			},
			Err(error) if error.kind == ErrorKind::Waiting => JobOutcome::Defer {
				delay: Duration::from_millis(error.retry_after_ms.unwrap_or(250).clamp(1, 60_000)),
				reason: error.message,
			},
			Err(error) if error.kind == ErrorKind::Cancelled => JobOutcome::Success,
			Err(error) if error.retryable() || error.kind == ErrorKind::Persistence => {
				JobOutcome::Retry(error.message)
			}
			Err(error) => JobOutcome::Fail(error.message),
		}
	}

	/// Charges saved work before acknowledging a closed delivery. Retrying this
	/// step retains the failed or cancelled root and never enters provider execution.
	async fn settle_closed_delivery(
		&self,
		id: &str,
		delivery: &ClaimedJob,
	) -> Result<Option<JobOutcome>, AiError> {
		let Some(credits) = &self.credits else {
			return Ok(None);
		};
		let row = sqlx::query("SELECT * FROM db3_ai_queued_runs
			WHERE id=? AND job_id=? AND status IN ('failed','cancelled','blocked')")
			.bind(id)
			.bind(&delivery.record.id)
			.fetch_optional(self.store.database.executor())
			.await
			.map_err(persistence)?;
		let Some(row) = row else { return Ok(None) };
		let run = queued_row(&row)?;
		let context = CallContext {
			user: Some(run.user.clone()),
			scope: run.scope.clone(),
			conversation_id: Some(run.conversation_id.clone()),
			..CallContext::default()
		};
		credits.settle(&self.store, &run, &context).await?;
		Ok(Some(if run.status == "cancelled" {
			JobOutcome::Success
		} else {
			JobOutcome::Fail(run.error.map_or_else(
				|| "queued AI run failed".into(),
				|error| error.message,
			))
		}))
	}

	/// Executes or settles one root without rerunning finalized provider work.
	async fn execute_claim(
		&self,
		id: &str,
		job: &JobContext,
		scope: &mut Option<Arc<dyn QueuedAttemptScope>>,
	) -> Result<(), AiError> {
		let (lease, mut run, finalized) = match self
			.store
			.claim_queued(id, &job.delivery)
			.await?
		{
			Claim::Done => return Ok(()),
			Claim::Wait => {
				return Err(AiError::new(
					ErrorKind::Conflict,
					"an earlier conversation turn is active",
				));
			}
			Claim::Ready(lease, run, finalized) => (lease, run, finalized),
		};
		run.writer_fence = Some(lease.fence);
		run.attempt = Some(job.delivery.record.attempts);
		run.job_id = Some(job.delivery.record.id.clone());
		run.status = if run.provider_finalized { "provider_finalized" } else { "running" }.into();
		let mut agent = match self.resolve(&run).await {
			Ok(agent) => agent,
			Err(error) => {
				if !run.provider_finalized {
					self.store.release_queued(&lease, &error).await?;
				}
				return Err(error);
			}
		};
		if let Some(hooks) = &self.hooks {
			if let Err(error) = hooks.before(&run).await {
				if !run.provider_finalized {
					self.store.release_queued(&lease, &error).await?;
				}
				return Err(error);
			}
		}
		let mut context = CallContext {
			user: Some(run.user.clone()),
			scope: run.scope.clone(),
			conversation_id: Some(run.conversation_id.clone()),
			parent_request_id: Some(run.id.clone()),
			root_request_id: Some(run.id.clone()),
			writer_fence: Some(lease.fence),
			operation: "agents.run".into(),
			cancellation: job.cancellation.clone(),
			..CallContext::default()
		};
		if let Some(hooks) = &self.hooks {
			match hooks.open(&run, &mut agent, &context).await {
				Ok(opened) => {
					*scope = opened;
					context.queued_attempt_scope = scope.clone();
					self.validate_agent(&run, &agent)?;
				}
				Err(error) => {
					if !run.provider_finalized {
						self.store.release_queued(&lease, &error).await?;
					}
					return Err(error);
				}
			}
		}
		let mut completed = if let Some(result) = finalized {
			agent.validate_output(&result.result.text)?;
			result
		} else {
			let mut result = self.queued_provider_result(&agent, &run, &lease, &context).await?;
			if let Err(error) = agent.approve_final_output(&context, &mut result.result).await {
				if error.kind == ErrorKind::Cancelled {
					self.store.release_queued(&lease, &error).await?;
				}
				return Err(error);
			}
			self.store.finalize_queued(&lease, &result).await?;
			result
		};
		run.provider_finalized = true;
		run.status = "provider_finalized".into();
		if let Some(credits) = &self.credits {
			completed.result.credit_cost = credits.settle(&self.store, &run, &context).await?;
		}
		let result = &completed.result;
		run.result = Some(result.clone());
		if let Some(hooks) = &self.hooks {
			if let Err(error) = hooks.settle(&run, result).await {
				if matches!(
					error.kind,
					ErrorKind::InvalidOutput
						| ErrorKind::Ownership
						| ErrorKind::Configuration
						| ErrorKind::Request
						| ErrorKind::Tool | ErrorKind::TurnLimit
				) {
					return Err(error);
				}
				return Err(AiError::new(
					ErrorKind::Persistence,
					"queued AI usage settlement is pending",
				));
			}
		}
		if let Some(scope) = scope.as_ref() {
			tokio::select! {
				biased;
				_ = context.cancellation.cancelled() => {
					return Err(AiError::new(ErrorKind::Waiting, "queued agent application checks were interrupted"));
				}
				checked = scope.complete(result) => checked.map_err(|_| {
					AiError::new(ErrorKind::Persistence, "queued agent application checks are pending")
				})?,
			}
		}
		self.store.finish_run(&lease, &Ok(result.clone()), completed.checkpoint.as_ref()).await?;
		if let Some(scope) = scope.as_ref() {
			let _ = self.store.report_followups(id, scope.as_ref()).await;
			if let Ok(id) = super::store::retained_item_id(&lease.request_id, &format!("provider:{}:assistant", result.request_id)) {
				let _ = scope.observe(QueuedAgentEvent::MessageCompleted { id: &id, text: &result.text }).await;
			}
			let _ = scope.observe(QueuedAgentEvent::Completed(result)).await;
		}
		agent.summarize_after_turn(&lease, &context).await;
		Ok(())
	}

	/// Runs new provider work or restores measured output left by an interrupted writer.
	async fn queued_provider_result(
		&self,
		agent: &Agent,
		run: &QueuedRun,
		lease: &RunLease,
		context: &CallContext,
	) -> Result<CompletedRun, AiError> {
		if let Some(result) = self.store.recover_finalized(run, lease).await? {
			return Ok(result);
		}
		let history = self.store.queued_history(run, context).await?;
		let execute = agent.execute_run(history, context.clone(), Some(lease));
		let budget = self.credits.as_ref().filter(|credits| {
			!credits.starts_without_credits(&run.agent, &run.user, run.scope.as_deref())
		}).and_then(|credits| {
			let wallet = credits.wallet(&run.agent, &run.user, run.scope.as_deref())?;
			Some(credits.provider_budget(&self.store, wallet, &run.id, context))
		});
		let outcome = match budget {
			Some(budget) => AGENT_CREDIT_BUDGET.scope(budget, execute).await,
			None => execute.await,
		};
		match outcome {
			Ok(result) => Ok(result),
			Err(mut error) => {
				if let Some(result) = self.store.recover_finalized(run, lease).await? {
					return Ok(result);
				}
				if error.code.as_deref() == Some("stream_output") {
					error.kind = ErrorKind::InvalidOutput;
				}
				if let Err(release) = self.store.release_queued(lease, &error).await {
					// An interrupt has already closed the root and atomically dispatched its successors.
					if release.kind != ErrorKind::Cancelled || error.code.as_deref() != Some(super::AGENT_INTERRUPTED_CODE) {
						return Err(release);
					}
				}
				Err(error)
			}
		}
	}
}

/// Reads the stable queued root identity from the installed job's payload.
fn queued_root(delivery: &ClaimedJob) -> Option<&str> {
	delivery.record.data.get("root_request_id").and_then(Value::as_str)
}
/// Application queue adapter; it never inspects the configured queue driver's internals.
pub struct QueuedAgents {
	queue: Queue,
	registry: Arc<QueuedAgentRegistry>,
	owner: AppPath,
	job: String,
	queue_name: String,
}
impl QueuedAgents {
	/// Binds admission to a declared app-owned queue job after runtime activation.
	pub fn new(
		queue: Queue,
		registry: Arc<QueuedAgentRegistry>,
		owner: AppPath,
		job: impl Into<String>,
	) -> Self {
		registry.store.bind_steering_runtime(queue.runtime());
		Self {
			queue,
			registry,
			owner,
			job: job.into(),
			queue_name: "default".into(),
		}
	}
	/// Routes accepted agent work to an explicitly configured worker queue.
	pub fn on_queue(mut self, name: impl Into<String>) -> Self {
		self.queue_name = name.into();
		self
	}
	/// Supplies text to the active owned run, with a durable, per-run idempotency key.
	/// Unread text becomes a normal queued question on this job if the run settles first.
	pub async fn steer(
		&self,
		agent: &str,
		input: &str,
		context: CallContext,
		idempotency_key: &str,
	) -> Result<SteeringReceipt, AiError> {
		self.steer_with_files(agent, input, &[], context, idempotency_key).await
	}

	/// Admits guidance with authorized media IDs, retaining the first input for each key.
	pub async fn steer_with_files(
		&self,
		agent: &str,
		input: &str,
		files: &[String],
		context: CallContext,
		idempotency_key: &str,
	) -> Result<SteeringReceipt, AiError> {
		if !self.registry.agents.contains_key(agent) {
			return Err(AiError::new(ErrorKind::Configuration, "queued agent is not registered"));
		}
		self.steer_state(agent, input, files, context, idempotency_key, None).await
	}

	/// Saves the registered constructor to use when guidance becomes a separate queued turn.
	pub async fn steer_registered<T: QueuedAgentState>(
		&self, agent: &str, state: &T, input: &str, files: &[String], context: CallContext, idempotency_key: &str,
	) -> Result<SteeringReceipt, AiError> {
		let state = self.registry.constructors.prepare(agent, state)?;
		self.steer_state(agent, input, files, context, idempotency_key, Some(&state)).await
	}

	/// Binds steering state to its first admitted input before the active run can finish.
	async fn steer_state(
		&self, agent: &str, input: &str, files: &[String], context: CallContext, idempotency_key: &str, state: Option<&str>,
	) -> Result<SteeringReceipt, AiError> {
		super::validate_user_files(files)?;
		let route = SteeringRoute {
			owner: self.owner.clone(),
			job: self.job.clone(),
			queue: self.queue_name.clone(),
		};
		self.queue.validate_dispatch(&route.dispatch_request("check")).map_err(|_| {
			AiError::new(ErrorKind::Configuration, "AI steering queue is unavailable")
		})?;
		self.registry.store.admit_steering(agent, input, files, &context, idempotency_key, &route, state).await
	}
	/// Admits a request durably before awaiting the ordinary queue acceptance boundary.
	pub async fn submit(
		&self,
		agent: &str,
		input: &str,
		context: CallContext,
		idempotency_key: Option<&str>,
	) -> Result<QueuedRunReceipt, AiError> {
		self.submit_with_files(agent, input, &[], context, idempotency_key).await
	}

	/// Admits a user turn with application-authorized media IDs onto its durable queue.
	pub async fn submit_with_files(
		&self,
		agent: &str,
		input: &str,
		files: &[String],
		context: CallContext,
		idempotency_key: Option<&str>,
	) -> Result<QueuedRunReceipt, AiError> {
		if !self.registry.agents.contains_key(agent) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"queued agent is not registered",
			));
		}
		self.submit_state(agent, input, files, context, idempotency_key, None).await
	}

	/// Serializes a registered instance before accepting any durable run state.
	pub async fn submit_registered<T: QueuedAgentState>(
		&self, agent: &str, state: &T, input: &str, files: &[String], context: CallContext, idempotency_key: Option<&str>,
	) -> Result<QueuedRunReceipt, AiError> {
		let state = self.registry.constructors.prepare(agent, state)?;
		self.submit_state(agent, input, files, context, idempotency_key, Some(state)).await
	}

	/// Keeps dispatch recovery anchored to the original admitted state.
	async fn submit_state(
		&self, agent: &str, input: &str, files: &[String], context: CallContext, idempotency_key: Option<&str>, state: Option<String>,
	) -> Result<QueuedRunReceipt, AiError> {
		if input.trim().is_empty()
			|| input.len() > 1024 * 1024
			|| idempotency_key.is_some_and(|key| key.is_empty() || key.len() > 191)
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"queued AI input or idempotency key is invalid",
			));
		}
		super::validate_user_files(files)?;
		let key = idempotency_key.map(|key| {
			format!(
				"{:x}",
				Sha256::digest(
					json!([
						self.owner.as_str(),
						self.job,
						context.user,
						context.scope,
						agent,
						key
					])
					.to_string()
					.as_bytes()
				)
			)
		});
		let (run, _) = self
			.registry
			.store
			.admit_queued(
				agent,
				input,
				files,
				&context,
				key.as_deref(),
				self.registry.credits.as_deref(),
				state,
			)
			.await?;
		if let Some(job_id) = run.job_id {
			return Ok(QueuedRunReceipt {
				job_id,
				conversation_id: run.conversation_id,
				request_id: run.id,
			});
		}
		if run.status != "queued" {
			return Err(AiError::new(
				ErrorKind::Conflict,
				"the matching AI submission cannot be dispatched in its current state",
			));
		}
		let dispatch = queued_dispatch(&self.owner, &self.job, &self.queue_name, &run.id);
		match self.queue.dispatch(dispatch).await {
			Ok(job_id) => {
				self.registry.store.ack_queued(&run.id, &job_id).await?;
				Ok(QueuedRunReceipt {
					job_id,
					conversation_id: run.conversation_id,
					request_id: run.id,
				})
			}
			Err(_) => Err(AiError::new(
				ErrorKind::Persistence,
				"queued AI dispatch is unconfirmed; retry the same admission key",
			)),
		}
	}
}

/// Uses the same durable job contract for a user submission and a late follow-up.
pub(super) fn queued_dispatch(owner: &AppPath, job: &str, queue: &str, id: &str) -> DispatchRequest {
	let mut request = DispatchRequest::new(owner.clone(), job, 1, json!({"root_request_id": id}));
	request.queue = queue.into();
	request.idempotency_key = Some(format!("ai:{id}"));
	request
}

/// Creates a fresh root and message identity from an already authorized actor and note.
fn new_queued_run(conversation: &str, user: &str, scope: Option<String>, agent: &str, input: &str) -> QueuedRun {
	QueuedRun {
		id: ulid::Ulid::new().to_string(),
		conversation_id: conversation.into(),
		user: user.into(),
		scope,
		agent: agent.into(),
		input: input.into(),
		status: "queued".into(),
		job_id: None,
		provider_finalized: false,
		result: None,
		error: None,
		writer_fence: None,
		attempt: None,
		constructor_state: None,
		sequence: 0,
		message_id: ulid::Ulid::new().to_string(),
	}
}

/// Reserves the queued root, preserving the SQL uniqueness error for normal idempotent admission.
async fn reserve_queued_run(
	transaction: &mut Transaction<'_, MySql>,
	run: &QueuedRun,
	key: Option<&str>,
	digest: &str,
) -> Result<(), sqlx::Error> {
	sqlx::query("INSERT INTO db3_ai_queued_runs
		(id,conversation_id,user_id,scope_id,agent,input,admission_key,input_digest,sequence_number,message_id,status,created_at_ms,constructor_state)
		VALUES (?,?,?,?,?,?,?,?,?,?,'queued',?,?)")
		.bind(&run.id)
		.bind(&run.conversation_id)
		.bind(&run.user)
		.bind(&run.scope)
		.bind(&run.agent)
		.bind(&run.input)
		.bind(key)
		.bind(digest)
		.bind(run.sequence)
		.bind(&run.message_id)
		.bind(now_ms())
		.bind(run.constructor_state.as_deref())
		.execute(&mut **transaction)
		.await?;
	Ok(())
}

/// Writes the canonical user message and root tracking under the owner's conversation lock.
async fn write_queued_question(
	transaction: &mut Transaction<'_, MySql>,
	run: &QueuedRun,
	files: &[String],
	parent_request: Option<&str>,
) -> Result<(), AiError> {
	let item = super::user_files::user_message(run.input.clone(), files);
	sqlx::query("INSERT INTO db3_ai_messages (id,conversation_id,sequence_number,item) VALUES (?,?,?,?)")
		.bind(&run.message_id)
		.bind(&run.conversation_id)
		.bind(run.sequence)
		.bind(serde_json::to_string(&item).map_err(serialization)?)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	sqlx::query("UPDATE db3_ai_conversations SET next_sequence=next_sequence+1,updated_at_ms=? WHERE id=?")
		.bind(now_ms())
		.bind(&run.conversation_id)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	let mut request = ProviderRequest::text(TextInput::new("", &run.input));
	request.input = vec![item];
	sqlx::query("INSERT INTO db3_ai_requests (id,conversation_id,parent_request_id,user_id,scope_id,operation,status,input,created_at_ms)
		VALUES (?,?,?,?,?,'agents.queue','queued',?,?)")
		.bind(&run.id)
		.bind(&run.conversation_id)
		.bind(parent_request)
		.bind(&run.user)
		.bind(&run.scope)
		.bind(serde_json::to_string(&request).map_err(serialization)?)
		.bind(now_ms())
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	Ok(())
}

/// Commits the unread steering as an ordinary turn along with its durable job in the caller's transaction.
pub(super) async fn enqueue_followup(
	transaction: &mut Transaction<'_, MySql>,
	queue: &Queue,
	route: &SteeringRoute,
	conversation: &Conversation,
	sequence: u64,
	input: &str,
	files: &[String],
	constructor_state: Option<String>,
) -> Result<String, AiError> {
	let user = conversation.user.as_deref().ok_or_else(|| {
		AiError::new(ErrorKind::Ownership, "queued AI admission requires a trusted user")
	})?;
	let mut run = new_queued_run(&conversation.id, user, conversation.scope.clone(), &conversation.agent, input);
	run.sequence = sequence;
	run.constructor_state = constructor_state;
	let digest = format!("{:x}", Sha256::digest(input.as_bytes()));
	reserve_queued_run(transaction, &run, None, &digest).await.map_err(persistence)?;
	write_queued_question(transaction, &run, files, None).await?;
	let job_id = queue.dispatch_in_transaction(transaction, route.dispatch_request(&run.id)).await
		.map_err(|_| AiError::new(ErrorKind::Persistence, "AI steering follow-up could not be queued"))?;
	sqlx::query("UPDATE db3_ai_queued_runs SET job_id=? WHERE id=?")
		.bind(job_id)
		.bind(&run.id)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	Ok(run.id)
}

/// Result of serialized FIFO admission under the conversation row lock.
enum Claim {
	Done,
	Wait,
	Ready(RunLease, Box<QueuedRun>, Option<CompletedRun>),
}
impl AiStore {
	/// Returns a private queued root only after exact trusted user/scope ownership checks.
	pub async fn queued(&self, id: &str, context: &CallContext) -> Result<QueuedRun, AiError> {
		let row = sqlx::query("SELECT * FROM db3_ai_queued_runs WHERE id=?")
			.bind(id)
			.fetch_optional(self.database.executor())
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "queued AI run is unavailable"))?;
		let run = queued_row(&row)?;
		if context.user.as_deref() != Some(&run.user) || context.scope != run.scope {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"queued AI run is unavailable",
			));
		}
		Ok(run)
	}
	/// Atomically retains a user message, pending root and idempotency fingerprint before dispatch.
	async fn admit_queued(
		&self,
		agent: &str,
		input: &str,
		files: &[String],
		context: &CallContext,
		key: Option<&str>,
		credits: Option<&AgentCredits>,
		constructor_state: Option<String>,
	) -> Result<(QueuedRun, bool), AiError> {
		let user = context.user.as_deref().ok_or_else(|| {
			AiError::new(
				ErrorKind::Ownership,
				"queued AI admission requires a trusted user",
			)
		})?;
		self.authorize_lineage(context).await?;
		let conversation = context
			.conversation_id
			.clone()
			.unwrap_or_else(|| ulid::Ulid::new().to_string());
		let mut run = new_queued_run(&conversation, user, context.scope.clone(), agent, input);
		run.constructor_state = constructor_state;
		let mut identity = vec![json!(agent), json!(input), json!(context.user), json!(context.scope), json!(context.conversation_id)];
		if let Some(metadata) = &context.conversation_metadata {
			identity.push(json!(metadata));
		}
		let identity = Value::Array(identity);
		let mut admission = if files.is_empty() { identity } else { json!([identity, files]) };
		admission.sort_all_objects();
		let legacy = format!("{:x}", Sha256::digest(admission.to_string().as_bytes()));
		let digest = run.constructor_state.as_ref().map(|wire| {
			format!("{:x}", Sha256::digest(json!(["serialized-agent-v1", legacy, wire]).to_string().as_bytes()))
		}).unwrap_or_else(|| legacy.clone());
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let insert = reserve_queued_run(&mut transaction, &run, key, &digest).await;
		if let Err(error) = insert {
			if error
				.as_database_error()
				.is_some_and(|error| error.is_unique_violation())
				&& key.is_some()
			{
				let row = sqlx::query(
					"SELECT * FROM db3_ai_queued_runs WHERE admission_key=? FOR UPDATE",
				)
				.bind(key)
				.fetch_one(&mut *transaction)
				.await
				.map_err(persistence)?;
				let saved = row
					.try_get::<String, _>("input_digest")
					.map_err(persistence)?;
				let run = queued_row(&row)?;
				if saved != digest && (run.constructor_state.is_some() || saved != legacy) {
					return Err(AiError::new(
						ErrorKind::Conflict,
						"AI submission key identifies different input",
					));
				}
				transaction.commit().await.map_err(persistence)?;
				return Ok((run, false));
			}
			return Err(persistence(error));
		}
		if context.conversation_id.is_none() {
			super::store::insert_agent_conversation(&mut transaction, &conversation, agent, context).await?;
		}
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(&conversation)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let current = conversation_row(&row)?;
		authorize(&current, context)?;
		super::store::authorize_conversation_metadata(&row, context)?;
		if current.agent != agent {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"AI conversation belongs to another agent",
			));
		}
		if let Some(policy) = credits {
			policy.admit(&mut transaction, &run).await?;
		}
		run.sequence = row.try_get("next_sequence").map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_queued_runs SET sequence_number=? WHERE id=?")
			.bind(run.sequence)
			.bind(&run.id)
			.execute(&mut *transaction)
			.await
			.map_err(persistence)?;
		write_queued_question(&mut transaction, &run, files, context.parent_request_id.as_deref()).await?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&conversation).await;
		Ok((run, true))
	}
	/// Stores the opaque driver acceptance receipt without changing an already-executing root.
	async fn ack_queued(&self, id: &str, job_id: &str) -> Result<(), AiError> {
		sqlx::query("UPDATE db3_ai_queued_runs SET job_id=COALESCE(job_id,?) WHERE id=? AND (job_id IS NULL OR job_id=?)").bind(job_id).bind(id).bind(job_id).execute(self.database.executor()).await.map_err(persistence)?;
		Ok(())
	}
	/// Claims only the first pending turn and fences previous attempts of this same queue root.
	async fn claim_queued(&self, id: &str, delivery: &ClaimedJob) -> Result<Claim, AiError> {
		let job_id = &delivery.record.id;
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let initial = sqlx::query("SELECT conversation_id FROM db3_ai_queued_runs WHERE id=?")
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Request, "queued AI root is unavailable"))?;
		let conversation: String = initial.try_get("conversation_id").map_err(persistence)?;
		let owner = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(&conversation)
			.fetch_one(&mut *transaction)
			.await
			.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_queued_runs WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_one(&mut *transaction)
			.await
			.map_err(persistence)?;
		let run = queued_row(&row)?;
		if matches!(run.status.as_str(), "completed" | "failed" | "cancelled" | "blocked") {
			return Ok(Claim::Done);
		}
		if run.job_id.as_ref().is_some_and(|saved| saved != job_id) {
			return Err(AiError::new(
				ErrorKind::Conflict,
				"queued AI root is bound to another delivery",
			));
		}
		let active: Option<String> = owner.try_get("active_request").map_err(persistence)?;
		if active.as_deref().is_some_and(|active| active != id) {
			return Ok(Claim::Wait);
		}
		let prior:(i64,)=sqlx::query_as("SELECT COUNT(*) FROM db3_ai_queued_runs WHERE conversation_id=? AND sequence_number<? AND status IN ('queued','running','provider_finalized')").bind(&conversation).bind(run.sequence).fetch_one(&mut *transaction).await.map_err(persistence)?;
		if prior.0 != 0 {
			return Ok(Claim::Wait);
		}
		let fence = owner
			.try_get::<u64, _>("fence")
			.map_err(persistence)?
			.checked_add(1)
			.ok_or_else(|| {
				AiError::new(ErrorKind::Persistence, "AI writer generation exhausted")
			})?;
		let finalized = row.try_get::<Option<String>, _>("result").map_err(persistence)?
			.map(|data| serde_json::from_str::<CompletedRun>(&data))
			.transpose().map_err(serialization)?;
		sqlx::query("UPDATE db3_ai_conversations SET active_request=?,fence=?,status='running',updated_at_ms=? WHERE id=?").bind(id).bind(fence).bind(now_ms()).bind(&conversation).execute(&mut *transaction).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_queued_runs SET job_id=COALESCE(job_id,?),writer_token=?,writer_generation=?,status=IF(result IS NULL,'running','provider_finalized') WHERE id=?").bind(job_id).bind(&delivery.lease_token).bind(fence).bind(id).execute(&mut *transaction).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_requests SET run_attempt=?,started_at_ms=COALESCE(started_at_ms,?) WHERE id=?")
			.bind(delivery.record.attempts).bind(now_ms()).bind(id)
			.execute(&mut *transaction).await.map_err(persistence)?;
		guard_queue_delivery(&mut transaction, delivery).await?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&conversation).await;
		Ok(Claim::Ready(
			RunLease {
				conversation_id: conversation,
				request_id: id.into(),
				input_sequence: run.sequence,
				fence,
				delivery: Some(delivery.clone()),
			},
			Box::new(run),
			finalized,
		))
	}
	/// Excludes future queued inputs while retaining every saved item belonging to this run.
	async fn queued_history(
		&self,
		run: &QueuedRun,
		context: &CallContext,
	) -> Result<ModelHistory, AiError> {
		self.conversation(&run.conversation_id, context).await?;
		let rows=sqlx::query("SELECT m.id,m.sequence_number,m.item FROM db3_ai_messages m WHERE m.conversation_id=? AND NOT EXISTS (SELECT 1 FROM db3_ai_queued_runs q WHERE q.message_id=m.id AND q.conversation_id=m.conversation_id AND q.sequence_number>?) ORDER BY m.sequence_number DESC LIMIT 100").bind(&run.conversation_id).bind(run.sequence).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let current=sqlx::query("SELECT message_id AS id,sequence_number,item,
			CAST(JSON_QUERY(item,'$.hosted_continuation') AS CHAR CHARACTER SET utf8mb4) AS hosted_continuation
			FROM db3_ai_run_items WHERE run_id=?
			UNION ALL SELECT m.id,m.sequence_number,m.item,NULL FROM db3_ai_messages m WHERE m.id=?")
			.bind(&run.id).bind(&run.message_id).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let mut hosted_continuation = None;
		for row in &current {
			if let Some(value) = row.try_get::<Option<String>, _>("hosted_continuation").map_err(persistence)? {
				let candidate = serde_json::from_str(&value).map_err(serialization)?;
				if hosted_continuation.as_ref().is_some_and(|saved| saved != &candidate) {
					return Err(AiError::new(ErrorKind::Configuration, "AI hosted tool continuation has conflicting provider accounts"));
				}
				hosted_continuation = Some(candidate);
			}
		}
		let mut all = BTreeMap::new();
		let mut seen = HashSet::new();
		for row in rows.into_iter().chain(current) {
			let id: String = row.try_get("id").map_err(persistence)?;
			if seen.insert(id) {
				all.insert(
					row.try_get::<u64, _>("sequence_number")
						.map_err(persistence)?,
					serde_json::from_str::<InputItem>(
						&row.try_get::<String, _>("item").map_err(persistence)?,
					)
					.map_err(serialization)?,
				);
			}
		}
		// Followup user input was admitted before a preceding run finished. Move this
		// run's own user bubble after earlier completed history, then restore its tools.
		let mut earlier = vec![];
		let mut current_items = vec![];
		let current_ids: HashSet<u64> =
			sqlx::query_scalar("SELECT sequence_number FROM db3_ai_run_items WHERE run_id=?")
				.bind(&run.id)
				.fetch_all(self.database.executor())
				.await
				.map_err(persistence)?
				.into_iter()
				.collect();
		let mut user = None;
		for (sequence, item) in all {
			if sequence == run.sequence {
				user = Some((sequence, item));
			} else if current_ids.contains(&sequence) {
				current_items.push((sequence, item));
			} else if !super::hosted_image::is_hosted_image(&item) && !super::computer::is_computer_item(&item) {
				earlier.push((sequence, item));
			}
		}
		if let Some(user) = user {
			earlier.push(user);
		}
		earlier.extend(current_items);
		let saved = self.saved_context(&run.conversation_id, run.sequence).await?;
		let mut history = ModelHistory::from_ordered(saved, run.sequence, earlier);
		history.hosted_continuation = hosted_continuation;
		Ok(history)
	}
	/// Persists paid output before application settlement; retries can now avoid provider execution.
	async fn finalize_queued(&self, lease: &RunLease, result: &CompletedRun) -> Result<(), AiError> {
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let sequence = lease.lock_writer(&mut transaction).await?;
		self.write_final_message(&mut transaction, lease, sequence, &result.result).await?;
		let changed=sqlx::query("UPDATE db3_ai_queued_runs SET status='provider_finalized',result=?,error=NULL WHERE id=? AND writer_generation=? AND status='running'").bind(serde_json::to_string(result).map_err(serialization)?).bind(&lease.request_id).bind(lease.fence).execute(&mut *transaction).await.map_err(persistence)?.rows_affected();
		if changed != 1 {
			return Err(AiError::new(
				ErrorKind::Cancelled,
				"queued AI writer was replaced",
			));
		}
		lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&lease.conversation_id).await;
		Ok(())
	}
	/// Recovers a completed final model call if its subsequent root checkpoint was interrupted.
	async fn recover_finalized(
		&self,
		run: &QueuedRun,
		lease: &RunLease,
	) -> Result<Option<CompletedRun>, AiError> {
		let rows=sqlx::query("WITH RECURSIVE lineage AS (SELECT id,parent_request_id,operation,status,provider,model,response,created_at_ms FROM db3_ai_requests WHERE id=? UNION ALL SELECT r.id,r.parent_request_id,r.operation,r.status,r.provider,r.model,r.response,r.created_at_ms FROM db3_ai_requests r JOIN lineage l ON r.parent_request_id=l.id) SELECT * FROM lineage WHERE operation='agents.run.model' AND status='completed' ORDER BY created_at_ms DESC,id DESC").bind(&run.id).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let mut usage = vec![];
		let mut final_response = None;
		for row in rows {
			let response: ProviderResponse =
				serde_json::from_str(&row.try_get::<String, _>("response").map_err(persistence)?)
					.map_err(serialization)?;
			usage.push(response.usage.clone());
			if final_response.is_none()
				&& response.tool_calls.is_empty()
				&& (!response.text.is_empty() || response.hosted_calls.iter().any(|call| {
					matches!(call, super::HostedToolCall::ImageGeneration { image } if image.stored.is_some())
				}))
			{
				final_response = Some((
					row.try_get::<String, _>("id").map_err(persistence)?,
					row.try_get::<String, _>("provider").map_err(persistence)?,
					response,
				));
			}
		}
		if let Some((request_id, _, response)) = &final_response {
			self.append_hosted_observations(lease, request_id, response, None)
				.await?;
		}
		Ok(
			final_response.map(|(request_id, provider, response)| CompletedRun { checkpoint: None, result: AgentResult {
				text: response.text,
				provider,
				model: response.model,
				request_id,
				conversation_id: Some(run.conversation_id.clone()),
				turns: usage.len(),
				tool_calls: 0,
				usage,
				hosted_images: response.hosted_calls.into_iter().filter_map(|call| match call {
					super::HostedToolCall::ImageGeneration { image } => Some(image),
					_ => None,
				}).collect(),
				citations: response.citations,
				file_citations: response.file_citations,
				credit_cost: None,
				output_metadata: None,
			}}),
		)
	}
	/// Ends the current writer while preserving tool checkpoints and a yielding root's logical FIFO ownership.
	async fn release_queued(&self, lease: &RunLease, error: &AiError) -> Result<(), AiError> {
		let retry = (error.retryable()
			|| matches!(
				error.kind,
				ErrorKind::RateLimited | ErrorKind::Persistence | ErrorKind::Waiting
			)) && error.code.as_deref() != Some("stream_output");
		let status = if retry {
			"queued"
		} else if error.kind == ErrorKind::Cancelled {
			"cancelled"
		} else {
			"failed"
		};
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		lease.lock_writer(&mut transaction).await?;
		let updated=sqlx::query("UPDATE db3_ai_queued_runs SET status=?,error=?,writer_token=NULL WHERE id=? AND writer_generation=? AND status<>'provider_finalized'").bind(status).bind(serde_json::to_string(error).map_err(serialization)?).bind(&lease.request_id).bind(lease.fence).execute(&mut *transaction).await.map_err(persistence)?.rows_affected();
		if updated == 0 {
			return Err(AiError::new(
				ErrorKind::Cancelled,
				"queued AI writer was replaced",
			));
		}
		// A dependency yield releases the execution lease, not the logical turn.
		// Its independently leased children must still prove which parent owns the
		// conversation while no parent worker or SQL connection is being retained.
		sqlx::query("UPDATE db3_ai_conversations SET active_request=CASE WHEN ? THEN active_request ELSE NULL END,status=?,updated_at_ms=? WHERE id=? AND active_request=? AND fence=?").bind(error.kind==ErrorKind::Waiting).bind(if retry{"waiting"}else{status}).bind(now_ms()).bind(&lease.conversation_id).bind(&lease.request_id).bind(lease.fence).execute(&mut *transaction).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_requests SET status=?,error=?,finished_at_ms=?,attention_notice=IF(?,NULL,attention_notice) WHERE id=?")
			.bind(if retry { "waiting" } else { status })
			.bind(serde_json::to_string(error).map_err(serialization)?)
			.bind(if retry { None } else { Some(now_ms()) })
			.bind(status == "cancelled")
			.bind(&lease.request_id)
			.execute(&mut *transaction)
			.await
			.map_err(persistence)?;
		let attention = if status == "failed" {
			self.record_run_attention(&mut transaction, &lease.conversation_id, &lease.request_id, super::AttentionKind::Failed).await?
		} else {
			None
		};
		lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		self.publish_attention(attention).await;
		self.notify_committed(&lease.conversation_id).await;
		Ok(())
	}
	/// Closes an exhausted or incompatible delivery without stranding later conversation turns.
	async fn terminal_queued(
		&self,
		id: &str,
		delivery: &ClaimedJob,
		error: &AiError,
	) -> Result<(), AiError> {
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let conversation: Option<String> = sqlx::query_scalar("SELECT conversation_id FROM db3_ai_queued_runs WHERE id=?")
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?;
		let Some(conversation) = conversation else {
			return Ok(());
		};
		let owner = sqlx::query(
			"SELECT active_request,fence FROM db3_ai_conversations WHERE id=? FOR UPDATE",
		)
		.bind(&conversation)
		.fetch_one(&mut *transaction)
		.await
		.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_queued_runs WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_one(&mut *transaction)
			.await
			.map_err(persistence)?;
		let run = queued_row(&row)?;
		if run.job_id.as_ref().is_some_and(|id| id != &delivery.record.id)
			|| matches!(run.status.as_str(), "completed" | "cancelled" | "blocked")
		{
			return Ok(());
		}
		let status = if run.provider_finalized {
			"blocked"
		} else {
			"failed"
		};
		if run.status != status {
			let encoded = serde_json::to_string(error).map_err(serialization)?;
			sqlx::query("UPDATE db3_ai_queued_runs SET status=?,error=?,writer_token=NULL,job_id=COALESCE(job_id,?) WHERE id=?")
				.bind(status)
				.bind(&encoded)
				.bind(&delivery.record.id)
				.bind(id)
				.execute(&mut *transaction)
				.await
				.map_err(persistence)?;
			sqlx::query("UPDATE db3_ai_requests SET status=?,error=?,finished_at_ms=? WHERE id=?")
				.bind(status)
				.bind(&encoded)
				.bind(now_ms())
				.bind(id)
				.execute(&mut *transaction)
				.await
				.map_err(persistence)?;
		}
		let active: Option<String> = owner.try_get("active_request").map_err(persistence)?;
		let writer: u64 = row.try_get("writer_generation").map_err(persistence)?;
		let fence: u64 = owner.try_get("fence").map_err(persistence)?;
		// An interrupted queue acknowledgement can repeat recovery after later turns run.
		// Preserve their attention and generation when this request no longer owns either.
		let attention = if active.as_deref() == Some(id) || (active.is_none() && writer != 0 && writer == fence) {
			sqlx::query("UPDATE db3_ai_conversations SET active_request=NULL,status=?,fence=fence+1,updated_at_ms=? WHERE id=?").bind(status).bind(now_ms()).bind(&conversation).execute(&mut *transaction).await.map_err(persistence)?;
			let kind = if status == "blocked" { super::AttentionKind::Blocked } else { super::AttentionKind::Failed };
			self.record_run_attention(&mut transaction, &conversation, id, kind).await?
		} else {
			None
		};
		let followup = if status == "failed" {
			self.promote_steering(&mut transaction, &conversation, id).await?
		} else { None };
		guard_queue_delivery(&mut transaction, delivery).await?;
		transaction.commit().await.map_err(persistence)?;
		self.publish_attention(attention).await;
		if let Some(queue) = followup {
			queue.notify_committed().await;
		}
		self.notify_committed(&conversation).await;
		Ok(())
	}

}
/// Decodes one admission row without exposing malformed private JSON in errors.
fn queued_row(row: &sqlx::mysql::MySqlRow) -> Result<QueuedRun, AiError> {
	let result = row
		.try_get::<Option<String>, _>("result")
		.map_err(persistence)?
		.map(|value| serde_json::from_str(&value))
		.transpose()
		.map_err(serialization)?;
	let status: String = row.try_get("status").map_err(persistence)?;
	Ok(QueuedRun {
		id: row.try_get("id").map_err(persistence)?,
		conversation_id: row.try_get("conversation_id").map_err(persistence)?,
		user: row.try_get("user_id").map_err(persistence)?,
		scope: row.try_get("scope_id").map_err(persistence)?,
		agent: row.try_get("agent").map_err(persistence)?,
		input: row.try_get("input").map_err(persistence)?,
		provider_finalized: result.is_some(),
		writer_fence: None,
		attempt: None,
		constructor_state: row.try_get("constructor_state").map_err(persistence)?,
		result,
		error: row
			.try_get::<Option<String>, _>("error")
			.map_err(persistence)?
			.map(|value| serde_json::from_str(&value))
			.transpose()
			.map_err(serialization)?,
		status,
		job_id: row.try_get("job_id").map_err(persistence)?,
		sequence: row.try_get("sequence_number").map_err(persistence)?,
		message_id: row.try_get("message_id").map_err(persistence)?,
	})
}
