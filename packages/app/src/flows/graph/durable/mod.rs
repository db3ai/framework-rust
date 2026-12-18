//! Durable named graphs over the installed app's queue and database.

mod child;
mod form;
mod form_html;
mod form_http;
mod history;
mod history_events;
mod schedule;
mod schedule_operator;
mod trigger;
mod turnstile;
mod webhook;
mod webhook_http;
mod worker;

pub use form::{GraphFormHost, GraphFormResponse, GraphFormSubmission};
pub use form_http::flow_form_routes;
pub use history::{
	GraphRunDetails, GraphRunEvent, GraphRunPage, GraphRunQuery, GraphRunRecord, GraphStepRecord,
};
pub use history_events::GraphRunFailure;
pub use schedule::{graph_schedule_triggers, GraphScheduleOccurrence, GraphScheduleTrigger};
pub use schedule_operator::GraphScheduleCommands;
pub use trigger::GraphTriggerError;
pub use turnstile::TurnstileVerification;
pub use webhook::{GraphWebhookError, GraphWebhookRequest, GraphWebhookResult};
pub use webhook_http::flow_webhook_routes;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, Transaction};

use super::run::normalize;
use super::{
	CompiledGraph, GraphBlockMetadata, GraphCompiler, GraphDefinition, GraphRunError,
	GraphStepResult, StepStatus, StoredGraphDefinition,
};
use crate::apps::AppPath;
use crate::db::Database;
use crate::flows::{FlowError, FlowFuture, Values};
use crate::queue::{DispatchRequest, HandlerRegistry, Queue, QueueError};

type Tx<'a> = Transaction<'a, MySql>;
type FlowResolver = dyn Fn(String) -> FlowFuture<'static, GraphDefinition> + Send + Sync;
const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;

/// Job identity and policy for one application-owned graph worker.
pub struct GraphQueueOptions {
	pub owner: AppPath,
	pub job: String,
	pub queue: String,
	pub max_attempts: u32,
	/// Routes an abandoned final step through graph failure recovery.
	pub fail_on_expired_final_attempt: bool,
	pub retry_delay: Duration,
}

impl GraphQueueOptions {
	/// Uses a declared version-one queue payload contract and standard retry policy.
	pub fn new(owner: AppPath, job: impl Into<String>) -> Self {
		Self {
			owner,
			job: job.into(),
			queue: "graph-flows".into(),
			max_attempts: 3,
			fail_on_expired_final_attempt: false,
			retry_delay: Duration::from_secs(1),
		}
	}
}

/// A runnable v2 service sharing the installed app's exact worker and pool.
pub struct DurableGraph {
	queue: Arc<Queue>,
	compiler: GraphCompiler,
	options: GraphQueueOptions,
	environment: BTreeMap<String, String>,
	resolve_flow: Option<Arc<FlowResolver>>,
	schedules: Option<schedule::GraphSchedules>,
}

/// A detached persistent record. The caller authorizes access before exposing it.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableGraphRun {
	pub id: String,
	pub flow_id: String,
	pub revision: String,
	pub status: String,
	pub replay_of: Option<String>,
	pub replay_definition: Option<String>,
	pub parent_run_id: Option<String>,
	pub parent_step: Option<String>,
	pub output: Option<Values>,
	pub steps: BTreeMap<String, DurableGraphStep>,
}

/// One step's public lifecycle and the latest actual attempt number.
#[derive(Debug, Serialize)]
pub struct DurableGraphStep {
	#[serde(flatten)]
	pub result: GraphStepResult,
	pub attempt: u32,
	pub nested_run_id: Option<String>,
	#[serde(skip)]
	job_id: Option<String>,
}

/// Source selection for a replay. The app supplies its authorized latest definition.
pub enum GraphReplay<'a> {
	Original,
	Latest(&'a GraphDefinition),
}

/// Validated source and input ready for admission without an external lookup.
struct PreparedGraph {
	graph: CompiledGraph,
	source: String,
	revision: String,
	input: Values,
	input_json: String,
}

/// An optional terminal decision from the scheduler.
type RunOutcome = Result<Values, GraphRunError>;

/// Independent replay and awaited-call relationships for the new run.
#[derive(Default)]
struct RunLineage<'a> {
	replay: Option<(&'a str, &'a str)>,
	parent: Option<(&'a str, &'a str)>,
	wait_depth: u8,
}

impl DurableGraph {
	/// Lists the registered declarations available to configure this worker's flows.
	pub fn block_metadata(&self) -> Vec<GraphBlockMetadata<'_>> {
		self.compiler.block_metadata()
	}

	/// Binds graph execution to an already installed job declaration.
	pub fn new(
		queue: Arc<Queue>,
		compiler: GraphCompiler,
		options: GraphQueueOptions,
	) -> Result<Self, FlowError> {
		let service = Self {
			queue,
			compiler,
			options,
			environment: BTreeMap::new(),
			resolve_flow: None,
			schedules: None,
		};
		service
			.queue
			.validate_dispatch(&service.dispatch_request("validate", "validate"))?;
		Ok(service)
	}

	/// Supplies only this application's settings for the lifetime of the service.
	pub fn with_environment(mut self, environment: BTreeMap<String, String>) -> Self {
		self.environment = environment;
		self
	}

	/// Looks up current child and scheduled source in this application's definitions.
	/// The callback runs outside SQL locks and may be repeated after a retry.
	pub fn with_flow_resolver<F, Fut>(mut self, resolver: F) -> Self
	where
		F: Fn(String) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<GraphDefinition, FlowError>> + Send + 'static,
	{
		self.resolve_flow = Some(Arc::new(move |name| Box::pin(resolver(name))));
		self
	}

	/// Installs the v2 store during setup without changing the older v1 tables.
	pub async fn install(database: &Database) -> Result<(), FlowError> {
		for statement in [
			"CREATE TABLE IF NOT EXISTS db3_flow_graph_runs (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				flow_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				revision CHAR(64) CHARACTER SET ascii NOT NULL,
				source LONGTEXT NOT NULL,
				input LONGTEXT NOT NULL,
				status VARCHAR(16) NOT NULL,
				output LONGTEXT NULL,
				created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
				completed_at DATETIME(6) NULL,
				INDEX (flow_id,created_at)
			) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_flow_graph_steps (
				run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				position INT UNSIGNED NOT NULL,
				state VARCHAR(16) NOT NULL,
				job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				attempt INT UNSIGNED NOT NULL DEFAULT 0,
				exit_name VARCHAR(255) NULL,
				output LONGTEXT NULL,
				PRIMARY KEY(run_id,name),
				INDEX (job_id,state),
				FOREIGN KEY (run_id) REFERENCES db3_flow_graph_runs(id) ON DELETE CASCADE
			) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"ALTER TABLE db3_flow_graph_runs
				ADD COLUMN IF NOT EXISTS replay_of CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS replay_definition VARCHAR(16) NULL,
				ADD COLUMN IF NOT EXISTS parent_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS parent_step VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS wait_depth TINYINT UNSIGNED NOT NULL DEFAULT 0",
			"ALTER TABLE db3_flow_graph_steps
				ADD COLUMN IF NOT EXISTS nested_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL",
			"ALTER TABLE db3_flow_graph_runs
				ADD COLUMN IF NOT EXISTS started_at DATETIME(6) NULL,
				ADD COLUMN IF NOT EXISTS updated_at DATETIME(6) NULL,
				ADD COLUMN IF NOT EXISTS failure LONGTEXT NULL,
				ADD COLUMN IF NOT EXISTS event_count INT UNSIGNED NOT NULL DEFAULT 0",
			"ALTER TABLE db3_flow_graph_steps
				ADD COLUMN IF NOT EXISTS record_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS block_name TEXT NULL,
				ADD COLUMN IF NOT EXISTS captured_input LONGTEXT NULL,
				ADD COLUMN IF NOT EXISTS failure LONGTEXT NULL,
				ADD COLUMN IF NOT EXISTS started_at DATETIME(6) NULL,
				ADD COLUMN IF NOT EXISTS completed_at DATETIME(6) NULL,
				ADD COLUMN IF NOT EXISTS updated_at DATETIME(6) NULL",
			"CREATE TABLE IF NOT EXISTS db3_flow_graph_events (
				run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				sequence_no INT UNSIGNED NOT NULL,
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				step_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
				event_type VARCHAR(32) NOT NULL,
				level VARCHAR(16) NULL,
				message TEXT NOT NULL,
				data LONGTEXT NULL,
				created_at DATETIME(6) NOT NULL,
				PRIMARY KEY (run_id,sequence_no),
				FOREIGN KEY (run_id) REFERENCES db3_flow_graph_runs(id) ON DELETE CASCADE
			) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_flow_graph_webhook_deliveries (
				delivery_key BINARY(32) NOT NULL PRIMARY KEY,
				payload_hash BINARY(32) NOT NULL,
				run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
			) ENGINE=InnoDB",
			"CREATE TABLE IF NOT EXISTS db3_flow_graph_schedules (
				schedule_key BINARY(32) NOT NULL,
				due_at BIGINT NOT NULL,
				job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				PRIMARY KEY (schedule_key,due_at)
			) ENGINE=InnoDB",
		] {
			sqlx::query(statement).execute(database.executor()).await?;
		}
		schedule_operator::backfill_receipts(database).await
	}

	/// Installs the matching leased step and configured start handlers.
	pub fn register_handler(
		self: &Arc<Self>,
		handlers: &mut HandlerRegistry,
	) -> Result<(), FlowError> {
		let service = Arc::clone(self);
		handlers.register(&self.options.job, 1, move |context| {
			let service = Arc::clone(&service);
			async move { service.process(context).await }
		})?;
		if let Some(schedules) = &self.schedules {
			let service = Arc::clone(self);
			handlers.register(&schedules.job, 1, move |context| {
				let service = Arc::clone(&service);
				async move { service.process_scheduled_start(context).await }
			})?;
		}
		Ok(())
	}

	/// Accepts the definition snapshot and its initial jobs in one commit.
	pub async fn start(
		&self,
		definition: GraphDefinition,
		input: Values,
	) -> Result<String, FlowError> {
		self.start_snapshot(self.prepare(definition, input)?, None)
			.await
	}

	/// Starts a run with the exact authored snapshot and revision selected by the host.
	pub async fn start_stored(
		&self,
		stored: &StoredGraphDefinition,
		input: Values,
	) -> Result<String, FlowError> {
		self.start_snapshot(self.prepare_stored(stored, input)?, None)
			.await
	}

	/// Replays the accepted definition or a newer one with the same ULID. The
	/// caller authorizes both the historical run and any replacement source.
	pub async fn replay(
		&self,
		previous: &str,
		selection: GraphReplay<'_>,
		input: Option<Values>,
	) -> Result<String, FlowError> {
		let latest = match selection {
			GraphReplay::Original => None,
			GraphReplay::Latest(definition) => Some(definition),
		};
		self.replay_captured(previous, latest, None, input).await
	}

	/// Replays a run against the exact replacement source selected by the application.
	pub async fn replay_stored(
		&self,
		previous: &str,
		latest: &StoredGraphDefinition,
		input: Option<Values>,
	) -> Result<String, FlowError> {
		self.replay_captured(previous, None, Some(latest), input)
			.await
	}

	/// Validates replay lineage and retains the original input and revision when selected.
	async fn replay_captured(
		&self,
		previous: &str,
		latest: Option<&GraphDefinition>,
		stored: Option<&StoredGraphDefinition>,
		input: Option<Values>,
	) -> Result<String, FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let row = sqlx::query(
			"SELECT CAST(flow_id AS CHAR CHARACTER SET utf8mb4) AS flow_id,
			CAST(revision AS CHAR CHARACTER SET utf8mb4) AS revision,source,input
			FROM db3_flow_graph_runs WHERE id=?",
		)
		.bind(previous)
		.fetch_optional(self.queue.database().pool())
		.await?
		.ok_or(FlowError::Missing)?;
		let input = match input {
			Some(input) => input,
			None => serde_json::from_str(row.try_get("input")?)
				.map_err(|_| FlowError::Validation("stored workflow input".into()))?,
		};
		let (prepared, mode) = if let Some(stored) = stored {
			(self.prepare_stored(stored, input)?, "latest")
		} else if let Some(latest) = latest {
			(self.prepare(latest.clone(), input)?, "latest")
		} else {
			(
				self.prepare_source(row.try_get("source")?, row.try_get("revision")?, input)?,
				"original",
			)
		};
		if prepared.graph.definition.id != row.try_get::<&str, _>("flow_id")? {
			return Err(FlowError::Definition(
				"workflow replay source has a different identity".into(),
			));
		}
		self.start_snapshot(prepared, Some((previous, mode))).await
	}

	/// Shares the acceptance transaction between first runs and linked replays.
	async fn start_snapshot(
		&self,
		prepared: PreparedGraph,
		lineage: Option<(&str, &str)>,
	) -> Result<String, FlowError> {
		let result = self
			.admit(
				prepared,
				RunLineage {
					replay: lineage,
					..Default::default()
				},
				None,
			)
			.await
			.map_err(|error| match error {
				GraphWebhookError::Execution(error) => error,
				GraphWebhookError::Rejected { message, .. } => FlowError::Validation(message),
			})?;
		Ok(result.run_id)
	}

	/// Commits the optional webhook receipt with the run and its first deliveries.
	async fn admit(
		&self,
		prepared: PreparedGraph,
		lineage: RunLineage<'_>,
		delivery: Option<webhook::WebhookDelivery>,
	) -> Result<GraphWebhookResult, GraphWebhookError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let id = ulid::Ulid::new().to_string();
		// A rejected transaction leaves neither a receipt nor a visible run or step job.
		let mut tx = self.queue.database().pool().begin().await?;
		let result = if let Some(delivery) = delivery {
			delivery.reserve(&mut tx, &id).await?
		} else {
			GraphWebhookResult {
				run_id: id.clone(),
				duplicate: false,
			}
		};
		if !result.duplicate {
			let outcome = self.insert_run(&mut tx, &id, prepared, lineage).await?;
			self.finish_tree(&mut tx, &id, outcome).await?;
		}
		tx.commit().await?;
		if !result.duplicate {
			self.queue.notify_committed().await;
		}
		Ok(result)
	}

	/// Normalizes the inputs and compiles the immutable snapshot before acquiring SQL locks.
	fn prepare(
		&self,
		definition: GraphDefinition,
		input: Values,
	) -> Result<PreparedGraph, FlowError> {
		let graph = self.compile_executable(definition)?;
		let input = normalize(input, &graph.definition.inputs, "input").map_err(run_error)?;
		Self::snapshot_graph(graph, input)
	}

	/// Detaches a stored definition without reconstructing its authored JSON fields.
	fn prepare_stored(
		&self,
		stored: &StoredGraphDefinition,
		input: Values,
	) -> Result<PreparedGraph, FlowError> {
		let source = serde_json::to_string(&stored.definition)
			.map_err(|_| FlowError::Validation("workflow snapshot".into()))?;
		self.prepare_source(source, stored.revision.clone(), input)
	}

	/// Checks the selected source, associating it with the revision actually accepted by the host.
	fn prepare_source(
		&self,
		source: String,
		revision: String,
		input: Values,
	) -> Result<PreparedGraph, FlowError> {
		if source.len() > MAX_SNAPSHOT_BYTES
			|| revision.len() != 64
			|| !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
		{
			return Err(FlowError::Validation(
				"workflow snapshot or revision".into(),
			));
		}
		let definition = serde_json::from_str(&source)
			.map_err(|_| FlowError::Definition("stored graph is invalid".into()))?;
		let graph = self.compile_executable(definition)?;
		let input = normalize(input, &graph.definition.inputs, "input").map_err(run_error)?;
		let input_json = encode(&input)?;
		Ok(PreparedGraph {
			graph,
			source,
			revision,
			input,
			input_json,
		})
	}

	/// Checks availability of every adapter before a run can admit jobs.
	fn compile_executable(&self, definition: GraphDefinition) -> Result<CompiledGraph, FlowError> {
		let graph = self.compile(definition)?;
		for step in graph.steps.values() {
			if step.block.runner.is_none()
				&& (!child::is_flow_call(step) || self.resolve_flow.is_none())
			{
				return Err(FlowError::Definition(format!(
					"step {:?} needs an execution adapter",
					step.name
				)));
			}
			if step.step.r#type == "flow.run"
				&& step.step.flow.as_deref() == Some(graph.definition.name.as_str())
			{
				return Err(FlowError::Definition(format!(
					"step {:?}: a flow cannot wait on itself",
					step.name
				)));
			}
			if step.exits.iter().any(|exit| exit.len() > 255) {
				return Err(FlowError::Validation("step exit storage limit".into()));
			}
		}
		Ok(graph)
	}

	/// Captures the checked source and validated input for durable admission.
	fn snapshot_graph(graph: CompiledGraph, input: Values) -> Result<PreparedGraph, FlowError> {
		let source = serde_json::to_string(&graph.definition)
			.map_err(|_| FlowError::Validation("workflow snapshot".into()))?;
		if source.len() > MAX_SNAPSHOT_BYTES {
			return Err(FlowError::Validation("workflow snapshot bytes".into()));
		}
		let input_json = encode(&input)?;
		Ok(PreparedGraph {
			graph,
			input,
			input_json,
			revision: hex::encode(Sha256::digest(source.as_bytes())),
			source,
		})
	}

	/// Inserts a new run using the caller's commit for both admission and any parent link.
	async fn insert_run(
		&self,
		tx: &mut Tx<'_>,
		id: &str,
		prepared: PreparedGraph,
		lineage: RunLineage<'_>,
	) -> Result<Option<RunOutcome>, FlowError> {
		let PreparedGraph {
			graph,
			source,
			revision,
			input,
			input_json,
		} = prepared;
		sqlx::query("INSERT INTO db3_flow_graph_runs
			(id,flow_id,revision,source,input,status,replay_of,replay_definition,parent_run_id,parent_step,wait_depth)
			VALUES(?,?,?,?,?,'queued',?,?,?,?,?)")
			.bind(id).bind(&graph.definition.id).bind(&revision).bind(source).bind(input_json)
			.bind(lineage.replay.map(|(previous, _)| previous)).bind(lineage.replay.map(|(_, mode)| mode))
			.bind(lineage.parent.map(|(id, _)| id)).bind(lineage.parent.map(|(_, step)| step))
			.bind(lineage.wait_depth).execute(&mut **tx).await?;
		let mut steps = BTreeMap::new();
		for step in graph.steps.values() {
			sqlx::query(
				"INSERT INTO db3_flow_graph_steps
				(run_id,name,position,state,record_id,block_name) VALUES(?,?,?,'pending',?,?)",
			)
			.bind(id)
			.bind(&step.name)
			.bind(step.sequence as u32)
			.bind(ulid::Ulid::new().to_string())
			.bind(history_events::step_label(step))
			.execute(&mut **tx)
			.await?;
			steps.insert(step.name.clone(), StepStatus::Pending.empty());
		}
		let label = graph
			.definition
			.title
			.as_deref()
			.filter(|title| !title.is_empty())
			.unwrap_or(&graph.definition.name);
		history_events::append_event(
			tx,
			id,
			None,
			"run.created",
			&format!("Run created for {label}."),
			Some(json!({"flowId":graph.definition.id,"definitionRevision":revision})),
		)
		.await?;
		if let Some((previous, _)) = lineage.replay {
			history_events::append_event(
				tx,
				id,
				None,
				"run.replayed",
				&format!("Replaying run {previous}."),
				Some(json!({"replayOfRunId":previous})),
			)
			.await?;
		}
		self.advance(tx, id, &graph, &input, steps).await
	}

	/// Reads the run and its steps under one consistent ownership boundary.
	pub async fn read(&self, id: &str) -> Result<DurableGraphRun, FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		// The run lock prevents a concurrent settlement from mixing old and new status in the projection.
		let mut tx = self.queue.database().pool().begin().await?;
		let row = sqlx::query(
			"SELECT CAST(flow_id AS CHAR CHARACTER SET utf8mb4) AS flow_id,
				CAST(revision AS CHAR CHARACTER SET utf8mb4) AS revision,status,output,
				CAST(replay_of AS CHAR CHARACTER SET utf8mb4) AS replay_of,replay_definition,
				CAST(parent_run_id AS CHAR CHARACTER SET utf8mb4) AS parent_run_id,
				CAST(parent_step AS CHAR CHARACTER SET utf8mb4) AS parent_step
				FROM db3_flow_graph_runs WHERE id=? FOR UPDATE",
		)
		.bind(id)
		.fetch_optional(&mut *tx)
		.await?
		.ok_or(FlowError::Missing)?;
		let run = DurableGraphRun {
			id: id.into(),
			flow_id: row.try_get("flow_id")?,
			revision: row.try_get("revision")?,
			status: row.try_get("status")?,
			replay_of: row.try_get("replay_of")?,
			replay_definition: row.try_get("replay_definition")?,
			parent_run_id: row.try_get("parent_run_id")?,
			parent_step: row.try_get("parent_step")?,
			output: decode_optional(row.try_get("output")?)?,
			steps: read_steps(&mut tx, id).await?,
		};
		tx.commit().await?;
		Ok(run)
	}

	/// Compiles the exact stored definition without consulting a mutable source file.
	fn compile(&self, definition: GraphDefinition) -> Result<CompiledGraph, FlowError> {
		self.compiler
			.compile(definition)
			.map_err(|error| FlowError::Definition(error.to_string()))
	}

	/// Builds the stable per-run/step admission identity used by every worker.
	fn dispatch_request(&self, id: &str, step: &str) -> DispatchRequest {
		let mut request = DispatchRequest::new(
			self.options.owner.clone(),
			&self.options.job,
			1,
			json!({"runId":id,"step":step}),
		);
		request.queue.clone_from(&self.options.queue);
		request.max_attempts = self.options.max_attempts;
		request.fail_on_expired_final_attempt = self.options.fail_on_expired_final_attempt;
		request.retry_delay = self.options.retry_delay;
		request.idempotency_key = Some(format!("graph:{id}:{step}"));
		request
	}
}

impl StepStatus {
	/// Constructs a status without a selected edge or output yet.
	fn empty(self) -> GraphStepResult {
		GraphStepResult {
			status: self,
			exit: None,
			output: None,
		}
	}

	/// Maps the portable state to the stored SQL representation.
	fn as_str(self) -> &'static str {
		match self {
			Self::Pending => "pending",
			Self::Queued => "queued",
			Self::Running => "running",
			Self::Waiting => "waiting",
			Self::Completed => "completed",
			Self::Skipped => "skipped",
			Self::Failed => "failed",
		}
	}

	/// Decodes only the states understood by this version of the store.
	fn parse(value: &str) -> Result<Self, FlowError> {
		match value {
			"pending" => Ok(Self::Pending),
			"queued" => Ok(Self::Queued),
			"running" => Ok(Self::Running),
			"waiting" => Ok(Self::Waiting),
			"completed" => Ok(Self::Completed),
			"skipped" => Ok(Self::Skipped),
			"failed" => Ok(Self::Failed),
			_ => Err(FlowError::Validation("stored step state".into())),
		}
	}
}

/// Decodes step rows inside the caller's existing run transaction.
async fn read_steps(
	tx: &mut Tx<'_>,
	id: &str,
) -> Result<BTreeMap<String, DurableGraphStep>, FlowError> {
	// A child transaction can already have read its own steps before locking its
	// parent. Locking reads see the parent's current rows under REPEATABLE READ.
	let rows = sqlx::query(
		"SELECT CAST(name AS CHAR CHARACTER SET utf8mb4) AS name,state,attempt,exit_name,
		CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
		CAST(nested_run_id AS CHAR CHARACTER SET utf8mb4) AS nested_run_id,output
		FROM db3_flow_graph_steps WHERE run_id=? ORDER BY position FOR UPDATE",
	)
	.bind(id)
	.fetch_all(&mut **tx)
	.await?;
	rows.into_iter()
		.map(|row| {
			let step = DurableGraphStep {
				result: GraphStepResult {
					status: StepStatus::parse(row.try_get("state")?)?,
					exit: row.try_get("exit_name")?,
					output: decode_optional(row.try_get("output")?)?,
				},
				attempt: row.try_get("attempt")?,
				nested_run_id: row.try_get("nested_run_id")?,
				job_id: row.try_get("job_id")?,
			};
			Ok((row.try_get("name")?, step))
		})
		.collect()
}

/// Converts a safe graph runtime error into the existing flow service vocabulary.
fn run_error(error: GraphRunError) -> FlowError {
	match error {
		GraphRunError::Invalid(path) => FlowError::Validation(path),
		other => FlowError::Block(other.to_string()),
	}
}

/// Serializes detached JSON values after the graph validated their payload size.
fn encode(value: &Values) -> Result<String, FlowError> {
	serde_json::to_string(value).map_err(|_| FlowError::Validation("stored workflow value".into()))
}

/// Decodes nullable persisted values without treating missing as an empty map.
fn decode_optional(value: Option<&str>) -> Result<Option<Values>, FlowError> {
	value
		.map(|value| {
			serde_json::from_str(value)
				.map_err(|_| FlowError::Validation("stored workflow value".into()))
		})
		.transpose()
}
