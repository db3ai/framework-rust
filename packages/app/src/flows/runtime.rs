//! Durable run/step/event boundaries with optional dispatch through the existing queue.

use super::*;
use crate::apps::AppPath;
use crate::db::Database;
use crate::queue::{DispatchRequest, HandlerRegistry, JobContext, JobOutcome, Queue};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

/// Detached durable run observation; acceptance and successful completion remain distinct.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowRun {
	pub id: String,
	pub flow_id: String,
	pub status: String,
	pub position: u32,
	pub input: Values,
	pub output: Option<Values>,
	pub replay_of: Option<String>,
}
#[derive(Clone)]
struct QueueBinding {
	queue: Arc<Queue>,
	owner: AppPath,
	job: String,
}
/// Application service over immutable definitions, registered callbacks and durable run rows.
pub struct Flows {
	database: Database,
	definitions: Arc<dyn FlowDefinitionStore>,
	blocks: Arc<BlockRegistry>,
	queue: Option<QueueBinding>,
}
impl Flows {
	/// Shares real application dependencies without creating tables or executing blocks.
	pub fn new(
		database: Database,
		definitions: Arc<dyn FlowDefinitionStore>,
		blocks: Arc<BlockRegistry>,
	) -> Self {
		Self {
			database,
			definitions,
			blocks,
			queue: None,
		}
	}
	/// Uses the application's existing admitted queue for one durable job per block boundary.
	pub fn with_queue(mut self, queue: Arc<Queue>, owner: AppPath, job: impl Into<String>) -> Self {
		self.queue = Some(QueueBinding {
			queue,
			owner,
			job: job.into(),
		});
		self
	}
	/// Registers the configured exact job identity, retaining application-scoped flow services.
	pub fn register_handler(
		self: &Arc<Self>,
		handlers: &mut HandlerRegistry,
	) -> Result<(), FlowError> {
		let binding = self
			.queue
			.as_ref()
			.ok_or_else(|| FlowError::Definition("queue binding is absent".into()))?;
		let service = Arc::clone(self);
		handlers.register(binding.job.clone(), 1, move |context| {
			let service = Arc::clone(&service);
			async move { service.process_job(context).await }
		})?;
		Ok(())
	}
	/// Creates service tables only during explicit setup or reviewed migrations.
	pub async fn install(database: &Database) -> Result<(), FlowError> {
		for sql in [
		"CREATE TABLE IF NOT EXISTS db3_flow_runs(id CHAR(26) PRIMARY KEY,flow_id CHAR(26) NOT NULL,snapshot LONGTEXT NOT NULL,revision VARCHAR(64) NOT NULL,input LONGTEXT NOT NULL,output LONGTEXT NULL,status VARCHAR(16) NOT NULL,position INT UNSIGNED NOT NULL DEFAULT 0,replay_of CHAR(26) NULL,parent_step_id CHAR(26) NULL)",
		"CREATE TABLE IF NOT EXISTS db3_flow_steps(id CHAR(26) PRIMARY KEY,run_id CHAR(26) NOT NULL,block_id CHAR(26) NOT NULL,position INT UNSIGNED NOT NULL,status VARCHAR(16) NOT NULL,attempts INT UNSIGNED NOT NULL DEFAULT 0,input LONGTEXT NULL,output LONGTEXT NULL,error TEXT NULL,token CHAR(26) NULL,child_run_id CHAR(26) NULL,UNIQUE KEY run_position(run_id,position),FOREIGN KEY(run_id) REFERENCES db3_flow_runs(id))",
		"CREATE TABLE IF NOT EXISTS db3_flow_events(id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,run_id CHAR(26) NOT NULL,step_id CHAR(26) NULL,kind VARCHAR(32) NOT NULL,message VARCHAR(4096) NOT NULL,data LONGTEXT NOT NULL,created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),INDEX(run_id,id),FOREIGN KEY(run_id) REFERENCES db3_flow_runs(id))",
	]{sqlx::query(sql).execute(database.executor()).await?;}
		Ok(())
	}
	/// Resolves nested graphs before persistence, rejecting recursive references and depth abuse.
	fn compile_definition(
		&self,
		definition: FlowDefinition,
		mut ancestors: BTreeSet<String>,
	) -> FlowFuture<'_, CompiledFlow> {
		Box::pin(async move {
			if ancestors.len() >= 16 || !ancestors.insert(definition.id.clone()) {
				return Err(FlowError::Definition(
					"recursive or over-depth subflow reference".into(),
				));
			}
			let mut nested = BTreeMap::new();
			for block in &definition.blocks {
				if block.r#type == "flow.subflow" {
					let id = block.flow_id.as_deref().ok_or_else(|| {
						FlowError::Definition("subflow requires a flow ID".into())
					})?;
					let source = self.definitions.load(id).await?;
					let child = self
						.compile_definition(source.definition, ancestors.clone())
						.await?;
					nested.insert(block.id.clone(), Box::new(child));
				}
			}
			super::compiler::compile_nested(definition, &self.blocks, nested)
		})
	}

	/// Validates an app-owned trigger occurrence before accepting its public flow values.
	pub async fn trigger(
		&self,
		definition_id: &str,
		trigger_id: &str,
		input: Values,
	) -> Result<FlowRun, FlowError> {
		let source = self.definitions.load(definition_id).await?;
		let trigger = source
			.definition
			.blocks
			.iter()
			.find(|block| block.id == trigger_id)
			.ok_or_else(|| FlowError::Definition("trigger block is missing".into()))?;
		if self.blocks.block(&trigger.r#type)?.kind != BlockKind::Trigger {
			return Err(FlowError::Definition(
				"block is not an external trigger".into(),
			));
		}
		self.start(definition_id, input).await
	}

	/// Persists an immutable source snapshot and validated input before scheduling work.
	pub async fn start(&self, definition_id: &str, input: Values) -> Result<FlowRun, FlowError> {
		let source = self.definitions.load(definition_id).await?;
		let compiled = self
			.compile_definition(source.definition, BTreeSet::new())
			.await?;
		let run = self
			.create_run(compiled, source.revision, input, None, None)
			.await?;
		self.reconcile().await?;
		Ok(run)
	}
	/// Creates a new lineage using either the original graph snapshot or current source explicitly.
	pub async fn replay(
		&self,
		id: &str,
		latest: bool,
		input: Option<Values>,
	) -> Result<FlowRun, FlowError> {
		let original = self.run(id).await?;
		let (compiled, revision) = if latest {
			let source = self.definitions.load(&original.flow_id).await?;
			(
				self.compile_definition(source.definition, BTreeSet::new())
					.await?,
				source.revision,
			)
		} else {
			let row = sqlx::query("SELECT snapshot,revision FROM db3_flow_runs WHERE id=?")
				.bind(id)
				.fetch_one(self.database.executor())
				.await?;
			(
				serde_json::from_str(row.try_get::<&str, _>("snapshot")?)
					.map_err(|_| FlowError::Definition("stored snapshot is invalid".into()))?,
				row.try_get("revision")?,
			)
		};
		let run = self
			.create_run(
				compiled,
				revision,
				input.unwrap_or(original.input),
				Some(id.into()),
				None,
			)
			.await?;
		self.reconcile().await?;
		Ok(run)
	}
	/// Atomically records all pending block boundaries and immutable run constructor state.
	async fn create_run(
		&self,
		compiled: CompiledFlow,
		revision: String,
		input: Values,
		replay_of: Option<String>,
		parent_step_id: Option<String>,
	) -> Result<FlowRun, FlowError> {
		let input = validate_values(&input, &compiled.definition.inputs, "input")?;
		let input_json = payload(&input)?;
		let snapshot = serde_json::to_string(&compiled)
			.map_err(|_| FlowError::Definition("snapshot serialization failed".into()))?;
		if snapshot.len() > 4 * 1024 * 1024 {
			return Err(FlowError::Validation("snapshot bytes".into()));
		}
		let id = ulid::Ulid::new().to_string();
		let mut tx = self.database.pool().begin().await?;
		sqlx::query("INSERT INTO db3_flow_runs(id,flow_id,snapshot,revision,input,status,replay_of,parent_step_id) VALUES(?,?,?,?,?,'pending',?,?)").bind(&id).bind(&compiled.definition.id).bind(snapshot).bind(revision).bind(input_json).bind(&replay_of).bind(parent_step_id).execute(&mut*tx).await?;
		for (index, block_id) in compiled.order.iter().enumerate() {
			sqlx::query("INSERT INTO db3_flow_steps(id,run_id,block_id,position,status) VALUES(?,?,?,?,'pending')").bind(ulid::Ulid::new().to_string()).bind(&id).bind(block_id).bind(index as u32).execute(&mut*tx).await?;
		}
		sqlx::query("INSERT INTO db3_flow_events(run_id,kind,message,data) VALUES(?,'run.created','Run accepted','{}')").bind(&id).execute(&mut*tx).await?;
		tx.commit().await?;
		Ok(FlowRun {
			id,
			flow_id: compiled.definition.id,
			status: "pending".into(),
			position: 0,
			input,
			output: None,
			replay_of,
		})
	}
	/// Reconciles durable pending boundaries with queue acceptance after acknowledgement gaps.
	pub async fn reconcile(&self) -> Result<usize, FlowError> {
		let Some(binding) = &self.queue else {
			return Ok(0);
		};
		let rows=sqlx::query("SELECT s.run_id,s.position FROM db3_flow_steps s JOIN db3_flow_runs r ON r.id=s.run_id AND r.position=s.position WHERE r.status IN('pending','running') AND s.status='pending' ORDER BY s.run_id LIMIT 1000").fetch_all(self.database.executor()).await?;
		let mut count = 0;
		for row in rows {
			let run_id: String = row.try_get("run_id")?;
			let position: u32 = row.try_get("position")?;
			let mut request = DispatchRequest::new(
				binding.owner.clone(),
				&binding.job,
				1,
				json!({"runId":run_id,"position":position}),
			);
			request.queue = "flows".into();
			request.idempotency_key = Some(format!("flow:{run_id}:{position}"));
			binding.queue.dispatch(request).await?;
			count += 1;
		}
		Ok(count)
	}
	/// Executes an unqueued durable run synchronously, retrying each failed block at most three times.
	pub async fn run_inline(&self, id: &str) -> Result<FlowRun, FlowError> {
		if self.queue.is_some() {
			return Err(FlowError::Definition(
				"queued runs execute through their worker".into(),
			));
		}
		for _ in 0..3000 {
			let run = self.run(id).await?;
			if matches!(run.status.as_str(), "succeeded" | "failed") {
				return Ok(run);
			}
			match self.advance(id, run.position, None).await {
				Ok(_) => {}
				Err(FlowError::Block(_)) => {}
				Err(error) => return Err(error),
			}
		}
		Err(FlowError::Definition(
			"run exceeded sequential step budget".into(),
		))
	}
	/// Reads durable run status without exposing executable callbacks or loading source files.
	pub async fn run(&self, id: &str) -> Result<FlowRun, FlowError> {
		let row=sqlx::query("SELECT id,flow_id,status,position,input,output,replay_of FROM db3_flow_runs WHERE id=?").bind(id).fetch_optional(self.database.executor()).await?.ok_or(FlowError::Missing)?;
		Ok(FlowRun {
			id: row.try_get("id")?,
			flow_id: row.try_get("flow_id")?,
			status: row.try_get("status")?,
			position: row.try_get("position")?,
			input: serde_json::from_str(row.try_get::<&str, _>("input")?)
				.map_err(|_| FlowError::Validation("stored input".into()))?,
			output: row
				.try_get::<Option<String>, _>("output")?
				.map(|value| {
					serde_json::from_str(&value)
						.map_err(|_| FlowError::Validation("stored output".into()))
				})
				.transpose()?,
			replay_of: row.try_get("replay_of")?,
		})
	}
	/// Returns ordered step lifecycle and block log entries for an authorized run.
	pub async fn events(&self, id: &str) -> Result<Vec<Value>, FlowError> {
		self.run(id).await?;
		sqlx::query("SELECT id,step_id,kind,message,data FROM db3_flow_events WHERE run_id=? ORDER BY id").bind(id).fetch_all(self.database.executor()).await?.into_iter().map(|row|Ok(json!({"id":row.try_get::<u64,_>("id")?,"stepId":row.try_get::<Option<String>,_>("step_id")?,"kind":row.try_get::<String,_>("kind")?,"message":row.try_get::<String,_>("message")?,"data":serde_json::from_str::<Value>(row.try_get::<&str,_>("data")?).map_err(|_|FlowError::Validation("stored event".into()))?}))).collect()
	}
	/// Adapts one queue delivery to durable flow execution, preserving queue attempt semantics.
	async fn process_job(&self, context: JobContext) -> JobOutcome {
		let data = &context.delivery.record.data;
		let Some(run_id) = data.get("runId").and_then(Value::as_str) else {
			return JobOutcome::Fail("invalid flow payload".into());
		};
		let Some(position) = data
			.get("position")
			.and_then(Value::as_u64)
			.and_then(|value| u32::try_from(value).ok())
		else {
			return JobOutcome::Fail("invalid flow payload".into());
		};
		if context.cancellation.is_cancelled() {
			return JobOutcome::Cancelled;
		}
		match self.advance(run_id, position, Some(&context)).await {
			Ok(_) => match self.reconcile().await {
				Ok(_) => JobOutcome::Success,
				Err(error) => JobOutcome::Retry(error.to_string()),
			},
			Err(FlowError::Busy) => JobOutcome::Cancelled,
			Err(FlowError::Waiting) => JobOutcome::Defer {
				delay: std::time::Duration::from_millis(250),
				reason: "subflow is still running".into(),
			},
			Err(error) => JobOutcome::Retry(error.to_string()),
		}
	}
	/// Resumes one durable child snapshot inside its parent's admitted, fenced queue attempt.
	fn execute_subflow<'a>(
		&'a self,
		compiled: &'a CompiledFlow,
		block_id: &'a str,
		step_id: &'a str,
		token: &'a str,
		input: Values,
		delivery: Option<&'a JobContext>,
	) -> FlowFuture<'a, Values> {
		Box::pin(async move {
			let child: Option<String> = sqlx::query_scalar(
				"SELECT child_run_id FROM db3_flow_steps WHERE id=? AND token=?",
			)
			.bind(step_id)
			.bind(token)
			.fetch_one(self.database.executor())
			.await?;
			let child_id = if let Some(id) = child {
				id
			} else {
				let snapshot = compiled
					.nested
					.get(block_id)
					.ok_or_else(|| FlowError::Definition("nested snapshot is missing".into()))?;
				let child = self
					.create_run(
						(**snapshot).clone(),
						"snapshot".into(),
						input,
						None,
						Some(step_id.into()),
					)
					.await?;
				sqlx::query("UPDATE db3_flow_steps SET child_run_id=? WHERE id=? AND token=?")
					.bind(&child.id)
					.bind(step_id)
					.bind(token)
					.execute(self.database.executor())
					.await?;
				child.id
			};
			if self.queue.is_some() {
				let child = self.run(&child_id).await?;
				if child.status == "succeeded" {
					return child
						.output
						.ok_or_else(|| FlowError::Validation("subflow output".into()));
				}
				if child.status == "failed" {
					return Err(FlowError::Block("subflow failed".into()));
				}
				self.reconcile().await?;
				return Err(FlowError::Waiting);
			}
			for _ in 0..3000 {
				let child = self.run(&child_id).await?;
				if child.status == "succeeded" {
					return child
						.output
						.ok_or_else(|| FlowError::Validation("subflow output".into()));
				}
				if child.status == "failed" {
					return Err(FlowError::Block("subflow failed".into()));
				}
				match self.advance(&child_id, child.position, delivery).await {
					Ok(_) => {}
					Err(FlowError::Block(_)) if delivery.is_none() => {}
					Err(error) => return Err(error),
				}
			}
			Err(FlowError::Definition("subflow exceeded step budget".into()))
		})
	}

	/// Claims, executes outside the SQL transaction, then conditionally commits one block boundary.
	fn advance<'a>(
		&'a self,
		id: &'a str,
		position: u32,
		delivery: Option<&'a JobContext>,
	) -> FlowFuture<'a, bool> {
		Box::pin(async move {
			let token = delivery
				.map(|context| context.delivery.lease_token.clone())
				.unwrap_or_else(|| ulid::Ulid::new().to_string());
			let mut tx = self.database.pool().begin().await?;
			let run = sqlx::query(
				"SELECT snapshot,input,status,position FROM db3_flow_runs WHERE id=? FOR UPDATE",
			)
			.bind(id)
			.fetch_optional(&mut *tx)
			.await?
			.ok_or(FlowError::Missing)?;
			if !matches!(run.try_get::<&str, _>("status")?, "pending" | "running")
				|| run.try_get::<u32, _>("position")? != position
			{
				tx.rollback().await?;
				return Ok(false);
			}
			if let Some(context) = delivery {
				if !valid_delivery(&mut tx, context).await? {
					return Err(FlowError::Busy);
				}
			}
			let compiled: CompiledFlow = serde_json::from_str(run.try_get::<&str, _>("snapshot")?)
				.map_err(|_| FlowError::Definition("stored snapshot invalid".into()))?;
			let block_id = compiled
				.order
				.get(position as usize)
				.ok_or_else(|| FlowError::Definition("stored position invalid".into()))?
				.clone();
			let block = compiled
				.definition
				.blocks
				.iter()
				.find(|block| block.id == block_id)
				.cloned()
				.ok_or_else(|| FlowError::Definition("stored block missing".into()))?;
			let step=sqlx::query("SELECT id,status,attempts FROM db3_flow_steps WHERE run_id=? AND position=? FOR UPDATE").bind(id).bind(position).fetch_one(&mut*tx).await?;
			if step.try_get::<&str, _>("status")? == "running" && delivery.is_none() {
				return Err(FlowError::Busy);
			}
			let step_id: String = step.try_get("id")?;
			let attempt: u32 = step.try_get::<u32, _>("attempts")? + 1;
			let mut input = if position == 0 {
				serde_json::from_str(run.try_get::<&str, _>("input")?)
					.map_err(|_| FlowError::Validation("stored input".into()))?
			} else {
				BTreeMap::new()
			};
			if position > 0 {
				for edge in compiled
					.definition
					.connections
					.iter()
					.filter(|edge| edge.target_block_id == block_id)
				{
					let output:String=sqlx::query_scalar("SELECT output FROM db3_flow_steps WHERE run_id=? AND block_id=? AND status='succeeded'").bind(id).bind(&edge.source_block_id).fetch_one(&mut*tx).await?;
					let values: Values = serde_json::from_str(&output)
						.map_err(|_| FlowError::Validation("stored port output".into()))?;
					input.insert(
						edge.target_port.clone(),
						values
							.get(&edge.source_port)
							.cloned()
							.unwrap_or(Value::Null),
					);
				}
			}
			let contract = &compiled.contracts[&block_id];
			let input = validate_values(&input, &contract.inputs, "block.input")?;
			sqlx::query("UPDATE db3_flow_steps SET status='running',attempts=?,token=?,input=?,error=NULL WHERE id=?").bind(attempt).bind(&token).bind(payload(&input)?).bind(&step_id).execute(&mut*tx).await?;
			sqlx::query("UPDATE db3_flow_runs SET status='running' WHERE id=?")
				.bind(id)
				.execute(&mut *tx)
				.await?;
			sqlx::query("INSERT INTO db3_flow_events(run_id,step_id,kind,message,data) VALUES(?,?,'step.started','Block started','{}')").bind(id).bind(&step_id).execute(&mut*tx).await?;
			tx.commit().await?;
			let context = BlockContext {
				flow_id: compiled.definition.id.clone(),
				run_id: id.into(),
				step_run_id: step_id.clone(),
				block: block.clone(),
				config: contract.config.clone(),
				database: self.database.clone(),
			};
			let result = if block.r#type == "flow.subflow" {
				self.execute_subflow(&compiled, &block_id, &step_id, &token, input, delivery)
					.await
			} else if matches!(block.r#type.as_str(), "flow.input" | "flow.output") {
				Ok(input)
			} else {
				match self.blocks.block(&block.r#type) {
					Ok(definition) => AssertUnwindSafe((definition.run)(input, context))
						.catch_unwind()
						.await
						.unwrap_or_else(|_| Err(FlowError::Block("block panic".into()))),
					Err(error) => Err(error),
				}
			}
			.and_then(|output| validate_values(&output, &contract.outputs, "block.output"))
			.and_then(|output| {
				payload(&output)?;
				if position as usize + 1 == compiled.order.len() {
					validate_values(&output, &compiled.definition.outputs, "flow.output")
				} else {
					Ok(output)
				}
			});
			let mut tx = self.database.pool().begin().await?;
			if let Some(context) = delivery {
				if !valid_delivery(&mut tx, context).await? {
					return Err(FlowError::Busy);
				}
			}
			let current: Option<String> =
				sqlx::query_scalar("SELECT token FROM db3_flow_steps WHERE id=? FOR UPDATE")
					.bind(&step_id)
					.fetch_one(&mut *tx)
					.await?;
			if current.as_deref() != Some(&token) {
				return Err(FlowError::Busy);
			}
			match result {
				Err(FlowError::Waiting) => {
					sqlx::query("UPDATE db3_flow_steps SET status='waiting',token=NULL,attempts=GREATEST(attempts-1,0) WHERE id=? AND token=?").bind(&step_id).bind(&token).execute(&mut*tx).await?;
					tx.commit().await?;
					Err(FlowError::Waiting)
				}
				Ok(output) => {
					let final_step = position as usize + 1 == compiled.order.len();
					sqlx::query("UPDATE db3_flow_steps SET status='succeeded',output=?,token=NULL WHERE id=? AND token=?").bind(payload(&output)?).bind(&step_id).bind(&token).execute(&mut*tx).await?;
					sqlx::query("UPDATE db3_flow_runs SET position=?,status=?,output=? WHERE id=? AND position=?").bind(position+1).bind(if final_step{"succeeded"}else{"running"}).bind(if final_step{Some(payload(&output)?)}else{None}).bind(id).bind(position).execute(&mut*tx).await?;
					sqlx::query("INSERT INTO db3_flow_events(run_id,step_id,kind,message,data) VALUES(?,?,'step.completed','Block completed','{}')").bind(id).bind(&step_id).execute(&mut*tx).await?;
					tx.commit().await?;
					Ok(true)
				}
				Err(error) => {
					let final_attempt = if let Some(context) = delivery {
						context.delivery.next_retry_delay(&mut *tx).await?.is_none()
					} else {
						attempt >= 3
					};
					sqlx::query("UPDATE db3_flow_steps SET status=?,error=?,token=NULL WHERE id=? AND token=?").bind(if final_attempt{"failed"}else{"pending"}).bind(error.to_string()).bind(&step_id).bind(&token).execute(&mut*tx).await?;
					if final_attempt {
						sqlx::query("UPDATE db3_flow_runs SET status='failed' WHERE id=?")
							.bind(id)
							.execute(&mut *tx)
							.await?;
					}
					sqlx::query("INSERT INTO db3_flow_events(run_id,step_id,kind,message,data) VALUES(?,?,'step.failed',?,'{}')").bind(id).bind(&step_id).bind(error.to_string()).execute(&mut*tx).await?;
					tx.commit().await?;
					Err(FlowError::Block(error.to_string()))
				}
			}
		})
	}
}

/// Confirms the actual queue lease and fencing token before any flow-state commit.
async fn valid_delivery(
	transaction: &mut sqlx::Transaction<'_, sqlx::MySql>,
	context: &JobContext,
) -> Result<bool, FlowError> {
	let valid:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs WHERE id=? AND lease_token=? AND status='running' AND lease_until_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED)").bind(&context.delivery.record.id).bind(&context.delivery.lease_token).fetch_one(&mut**transaction).await?;
	Ok(valid == 1)
}
/// Serializes a block boundary under the retained payload limit before SQL persistence.
fn payload(value: &Values) -> Result<String, FlowError> {
	let value =
		serde_json::to_string(value).map_err(|_| FlowError::Validation("payload".into()))?;
	if value.len() > 1024 * 1024 {
		return Err(FlowError::Validation("payload bytes".into()));
	}
	Ok(value)
}
