use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;
use serde_json::json;
use sqlx::Row;

use super::child::is_flow_call;
use super::history_events::{
	append_event, append_step_outcome, encode_history, leased_step_context, recorded_settings,
	step_label, GraphRunFailure,
};
use super::{encode, read_steps, DurableGraph, DurableGraphStep, PreparedGraph, RunOutcome, Tx};
use crate::flows::graph::run::{edge_open, edge_taken, routed_failure};
use crate::flows::graph::values::ReferenceScope;
use crate::flows::graph::{CompiledGraph, GraphRunError, GraphStepResult, StepStatus};
use crate::flows::{FlowError, Values};
use crate::queue::{ClaimedJob, JobContext, JobOutcome, Queue, QueueError};

/// A current run projection protected by the caller's transaction.
pub(super) struct LockedRun {
	pub(super) status: String,
	pub(super) source: String,
	pub(super) input: Values,
	pub(super) steps: BTreeMap<String, DurableGraphStep>,
	wait_depth: u8,
}

/// An admitted attempt and the immutable state handed to its callback.
struct ActiveAttempt {
	graph: CompiledGraph,
	input: Values,
	prior: BTreeMap<String, GraphStepResult>,
	wait_depth: u8,
}

/// Work prepared outside SQL locks that can be published under the lease.
enum StepExecution {
	Step(GraphStepResult),
	Child {
		prepared: Box<PreparedGraph>,
		wait_depth: Option<u8>,
	},
}

impl DurableGraph {
	/// Drives one registered delivery using the framework's cancellation and lease.
	pub(super) async fn process(&self, context: JobContext) -> JobOutcome {
		if context.cancellation.is_cancelled() {
			return JobOutcome::Cancelled;
		}
		let delivery = &context.delivery;
		let data = &delivery.record.data;
		let (Some(id), Some(name)) = (data["runId"].as_str(), data["step"].as_str()) else {
			return JobOutcome::Fail("invalid graph job".into());
		};
		if delivery.record.owner != self.options.owner
			|| delivery.record.queue != self.options.queue
			|| delivery.record.job != self.options.job
			|| delivery.record.payload_version != 1
		{
			return JobOutcome::Fail("invalid graph delivery binding".into());
		}
		let attempt = match self.begin_attempt(id, name, delivery).await {
			Ok(Some(snapshot)) => snapshot,
			Ok(None) => return JobOutcome::Success,
			Err(FlowError::Busy) => return JobOutcome::Cancelled,
			Err(error) => return JobOutcome::Retry(error.to_string()),
		};
		let step = &attempt.graph.steps[name];
		let scope = ReferenceScope {
			input: &attempt.input,
			steps: &attempt.prior,
			environment: &self.environment,
		};
		// Callback futures may do asynchronous provider work. The worker owns
		// timeout and cancellation, and the durable write checks its lease again.
		let result = AssertUnwindSafe(async {
			if is_flow_call(step) {
				let (prepared, wait_depth) =
					self.prepare_child(step, &scope, attempt.wait_depth).await?;
				Ok(StepExecution::Child {
					prepared: Box::new(prepared),
					wait_depth,
				})
			} else {
				step.execute(
					&scope,
					leased_step_context(self.queue.clone(), id, name, &context),
				)
				.await
				.map(StepExecution::Step)
			}
		})
		.catch_unwind()
		.await
		.unwrap_or(Err(GraphRunError::Failed));
		if context.cancellation.is_cancelled() {
			return JobOutcome::Cancelled;
		}
		match self
			.settle(id, name, delivery, &attempt.graph, result)
			.await
		{
			Ok(outcome) => outcome,
			Err(FlowError::Busy) => JobOutcome::Cancelled,
			Err(error) => JobOutcome::Retry(error.to_string()),
		}
	}

	/// Advances one final expired delivery after the queue has marked it failed.
	/// Invoke on a worker idle or maintenance boundary. Returns false if idle.
	pub async fn recover_exhausted(&self) -> Result<bool, FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let candidate = sqlx::query(
			"SELECT CAST(step.run_id AS CHAR CHARACTER SET utf8mb4) AS run_id,
			CAST(step.name AS CHAR CHARACTER SET utf8mb4) AS name,
			CAST(LEAST(job.attempts,job.max_attempts) AS UNSIGNED) AS attempts FROM db3_flow_graph_steps step
			JOIN db3_queue_jobs job ON job.id=step.job_id
			JOIN db3_flow_graph_runs run ON run.id=step.run_id
			WHERE step.state IN ('queued','running') AND run.status IN ('queued','running')
			AND job.queue=? AND job.owner=? AND job.job=? AND job.payload_version=1 AND job.status='failed'
			ORDER BY step.run_id,step.position LIMIT 1",
		)
		.bind(&self.options.queue)
		.bind(self.options.owner.as_str())
		.bind(&self.options.job)
		.fetch_optional(self.queue.database().pool())
		.await?;
		let Some(candidate) = candidate else {
			return Ok(false);
		};
		let id: String = candidate.try_get("run_id")?;
		let name: String = candidate.try_get("name")?;
		let attempt = u32::try_from(candidate.try_get::<u64, _>("attempts")?)
			.map_err(|_| FlowError::Validation("stored attempt count".into()))?;
		// Another recovery worker may settle this step while we wait for the
		// run row. Once locked, only still-open steps can route a final failure.
		let mut tx = self.queue.database().pool().begin().await?;
		let snapshot = load_locked_run(&mut tx, &id).await?;
		if terminal_run(&snapshot.status)
			|| !snapshot.steps.get(&name).is_some_and(|step| {
				matches!(step.result.status, StepStatus::Queued | StepStatus::Running)
			}) {
			tx.commit().await?;
			return Ok(true);
		}
		sqlx::query("UPDATE db3_flow_graph_steps SET attempt=? WHERE run_id=? AND name=?")
			.bind(attempt)
			.bind(&id)
			.bind(&name)
			.execute(&mut *tx)
			.await?;
		let graph = self.compile_source(&snapshot.source).ok();
		let step = graph.as_ref().and_then(|graph| graph.steps.get(&name));
		let recovery = step.is_some_and(|step| step.has_error_edge());
		let label = step.map_or(name.as_str(), step_label);
		let expired = GraphRunError::Step("The final attempt expired.".into());
		let diagnostic = GraphRunFailure::from(&expired);
		let result = if recovery {
			routed_failure(GraphRunError::Step(diagnostic.message.clone()))
		} else {
			StepStatus::Failed.empty()
		};
		write_result(&mut tx, &id, &name, &result, Some(&diagnostic)).await?;
		append_step_outcome(
			&mut tx,
			&id,
			&name,
			label,
			&result,
			Some(&diagnostic),
			attempt,
		)
		.await?;
		let outcome = if let Some(graph) = graph.filter(|_| recovery) {
			let mut steps = step_results(snapshot.steps);
			steps.insert(name, result);
			self.advance(&mut tx, &id, &graph, &snapshot.input, steps)
				.await?
		} else {
			Some(Err(expired))
		};
		self.finish_tree(&mut tx, &id, outcome).await?;
		tx.commit().await?;
		self.queue.notify_committed().await;
		Ok(true)
	}

	/// Opens a step attempt under its real queue lease, then releases SQL locks
	/// before the application callback is invoked.
	async fn begin_attempt(
		&self,
		id: &str,
		name: &str,
		delivery: &ClaimedJob,
	) -> Result<Option<ActiveAttempt>, FlowError> {
		// A stale delivery cannot replace attempt state written by its successor.
		let mut tx = self.queue.database().pool().begin().await?;
		let snapshot = load_locked_run(&mut tx, id).await?;
		let step = snapshot.steps.get(name).ok_or(FlowError::Missing)?;
		if step.job_id.as_deref() != Some(delivery.record.id.as_str()) {
			return Err(FlowError::Definition(
				"step job does not match its accepted delivery".into(),
			));
		}
		if terminal_run(&snapshot.status)
			|| matches!(
				step.result.status,
				StepStatus::Waiting
					| StepStatus::Completed
					| StepStatus::Skipped
					| StepStatus::Failed
			) {
			tx.commit().await?;
			return Ok(None);
		}
		if !matches!(step.result.status, StepStatus::Queued | StepStatus::Running)
			|| !Queue::guard_transaction_lease(&mut tx, delivery).await?
		{
			return Err(FlowError::Busy);
		}
		let graph = self.compile_source(&snapshot.source)?;
		let compiled = graph.steps.get(name).ok_or(FlowError::Missing)?;
		let prior = step_results(snapshot.steps);
		let captured = recorded_settings(compiled, &snapshot.input, &prior);
		let label = step_label(compiled);
		sqlx::query(
			"UPDATE db3_flow_graph_steps SET state='running',attempt=?,captured_input=?,failure=NULL,
			started_at=UTC_TIMESTAMP(6),completed_at=NULL,updated_at=UTC_TIMESTAMP(6) WHERE run_id=? AND name=?",
		)
		.bind(delivery.record.attempts)
		.bind(captured)
		.bind(id)
		.bind(name)
		.execute(&mut *tx)
		.await?;
		if snapshot.status == "queued" {
			sqlx::query("UPDATE db3_flow_graph_runs SET status='running',started_at=UTC_TIMESTAMP(6) WHERE id=?")
				.bind(id)
				.execute(&mut *tx)
				.await?;
			append_event(
				&mut tx,
				id,
				None,
				"run.started",
				&format!("Run started with {label}."),
				None,
			)
			.await?;
		}
		append_event(
			&mut tx,
			id,
			Some(name),
			"step.started",
			&format!("{label} started."),
			Some(json!({"attempt":delivery.record.attempts})),
		)
		.await?;
		if !Queue::guard_transaction_lease(&mut tx, delivery).await? {
			return Err(FlowError::Busy);
		}
		tx.commit().await?;
		Ok(Some(ActiveAttempt {
			graph,
			input: snapshot.input,
			prior,
			wait_depth: snapshot.wait_depth,
		}))
	}

	/// Commits the outcome and any newly ready jobs before the worker acknowledges.
	/// If acknowledgement is lost, a later delivery skips terminal steps.
	async fn settle(
		&self,
		id: &str,
		name: &str,
		delivery: &ClaimedJob,
		graph: &CompiledGraph,
		execution: Result<StepExecution, GraphRunError>,
	) -> Result<JobOutcome, FlowError> {
		// Two predecessors must not enqueue the same joining step.
		let mut tx = self.queue.database().pool().begin().await?;
		let snapshot = load_locked_run(&mut tx, id).await?;
		if terminal_run(&snapshot.status) {
			tx.commit().await?;
			return Ok(JobOutcome::Success);
		}
		if !Queue::guard_transaction_lease(&mut tx, delivery).await? {
			return Err(FlowError::Busy);
		}
		let last = execution.is_err() && delivery.next_retry_delay(&mut *tx).await?.is_none();
		let diagnostic = execution.as_ref().err().map(GraphRunFailure::from);
		let step = &graph.steps[name];
		let (result, failure, job_outcome) = match execution {
			Ok(StepExecution::Step(result)) => (Some(result), None, JobOutcome::Success),
			Ok(StepExecution::Child {
				prepared,
				wait_depth,
			}) => (
				self.start_child(&mut tx, id, step, *prepared, wait_depth)
					.await?,
				None,
				JobOutcome::Success,
			),
			Err(error) if last && step.has_error_edge() => {
				(Some(routed_failure(error)), None, JobOutcome::Success)
			}
			Err(error) if last => (
				Some(StepStatus::Failed.empty()),
				Some(error),
				JobOutcome::Fail("graph step failed".into()),
			),
			Err(_) => (
				Some(StepStatus::Queued.empty()),
				None,
				JobOutcome::Retry("graph step failed".into()),
			),
		};
		if let Some(result) = result {
			let completed = matches!(result.status, StepStatus::Completed | StepStatus::Failed);
			write_result(&mut tx, id, name, &result, diagnostic.as_ref()).await?;
			append_step_outcome(
				&mut tx,
				id,
				name,
				step_label(step),
				&result,
				diagnostic.as_ref(),
				delivery.record.attempts,
			)
			.await?;
			let outcome = if let Some(error) = failure {
				Some(Err(error))
			} else if completed {
				let mut states = step_results(snapshot.steps);
				states.insert(name.into(), result);
				self.advance(&mut tx, id, graph, &snapshot.input, states)
					.await?
			} else {
				None
			};
			self.finish_tree(&mut tx, id, outcome).await?;
		}
		// Recheck after the other SQL writes in case they waited on contention.
		if !Queue::guard_transaction_lease(&mut tx, delivery).await? {
			return Err(FlowError::Busy);
		}
		tx.commit().await?;
		self.queue.notify_committed().await;
		Ok(job_outcome)
	}

	/// Queues a join only when every incoming edge has a decided outcome and
	/// at least one was taken. One source snapshot serves all workers.
	pub(super) async fn advance(
		&self,
		tx: &mut Tx<'_>,
		id: &str,
		graph: &CompiledGraph,
		input: &Values,
		mut states: BTreeMap<String, GraphStepResult>,
	) -> Result<Option<RunOutcome>, FlowError> {
		let mut open = false;
		for step in graph.steps.values() {
			let current = states.get(&step.name).ok_or(FlowError::Missing)?.status;
			if current != StepStatus::Pending {
				open |= matches!(
					current,
					StepStatus::Queued | StepStatus::Running | StepStatus::Waiting
				);
				continue;
			}
			if step.incoming.iter().any(|edge| edge_open(edge, &states)) {
				open = true;
				continue;
			}
			if !step.incoming.iter().any(|edge| edge_taken(edge, &states)) {
				let result = StepStatus::Skipped.empty();
				write_result(tx, id, &step.name, &result, None).await?;
				append_step_outcome(tx, id, &step.name, step_label(step), &result, None, 0).await?;
				states.insert(step.name.clone(), result);
				continue;
			}
			let job = self
				.queue
				.dispatch_in_transaction(tx, self.dispatch_request(id, &step.name))
				.await?;
			sqlx::query(
				"UPDATE db3_flow_graph_steps SET state='queued',job_id=?,updated_at=UTC_TIMESTAMP(6) WHERE run_id=? AND name=?",
			)
			.bind(&job)
			.bind(id)
			.bind(&step.name)
			.execute(&mut **tx)
			.await?;
			append_event(
				tx,
				id,
				Some(&step.name),
				"step.queued",
				&format!("{} queued.", step_label(step)),
				Some(json!({"queue":self.options.queue,"queueJobId":job})),
			)
			.await?;
			states.insert(step.name.clone(), StepStatus::Queued.empty());
			open = true;
		}
		if open {
			return Ok(None);
		}
		let scope = ReferenceScope {
			input,
			steps: &states,
			environment: &self.environment,
		};
		Ok(Some(graph.resolve_output(&scope)))
	}

	/// Reads the immutable serialized snapshot into the live callback registry.
	pub(super) fn compile_source(&self, source: &str) -> Result<CompiledGraph, FlowError> {
		let definition = serde_json::from_str(source)
			.map_err(|_| FlowError::Definition("stored graph is invalid".into()))?;
		self.compile(definition)
	}
}

/// Locks one run so status and step transitions see a consistent generation.
pub(super) async fn load_locked_run(tx: &mut Tx<'_>, id: &str) -> Result<LockedRun, FlowError> {
	let row = sqlx::query(
		"SELECT status,source,input,wait_depth FROM db3_flow_graph_runs WHERE id=? FOR UPDATE",
	)
	.bind(id)
	.fetch_optional(&mut **tx)
	.await?
	.ok_or(FlowError::Missing)?;
	Ok(LockedRun {
		status: row.try_get("status")?,
		source: row.try_get("source")?,
		input: serde_json::from_str(row.try_get("input")?)
			.map_err(|_| FlowError::Validation("stored workflow input".into()))?,
		steps: read_steps(tx, id).await?,
		wait_depth: row.try_get("wait_depth")?,
	})
}

/// Detaches earlier public outcomes from recovery metadata.
pub(super) fn step_results(
	states: BTreeMap<String, DurableGraphStep>,
) -> BTreeMap<String, GraphStepResult> {
	states
		.into_iter()
		.map(|(name, state)| (name, state.result))
		.collect()
}

/// Writes the result while the caller owns the run and, for execution, its lease.
pub(super) async fn write_result(
	tx: &mut Tx<'_>,
	id: &str,
	name: &str,
	result: &GraphStepResult,
	failure: Option<&GraphRunFailure>,
) -> Result<(), FlowError> {
	let output = result.output.as_ref().map(encode).transpose()?;
	let diagnostic = failure.map(encode_history).transpose()?;
	sqlx::query(
		"UPDATE db3_flow_graph_steps SET state=?,exit_name=?,output=?,failure=?,
		completed_at=IF(? IN ('completed','failed','skipped'),UTC_TIMESTAMP(6),NULL),updated_at=UTC_TIMESTAMP(6)
		WHERE run_id=? AND name=?",
	)
	.bind(result.status.as_str())
	.bind(&result.exit)
	.bind(output)
	.bind(diagnostic)
	.bind(result.status.as_str())
	.bind(id)
	.bind(name)
	.execute(&mut **tx)
	.await?;
	Ok(())
}

/// Records the terminal state with the final decision, inside the same commit.
pub(super) async fn finish_run(
	tx: &mut Tx<'_>,
	id: &str,
	outcome: &RunOutcome,
) -> Result<(), FlowError> {
	let (status, message) = if outcome.is_ok() {
		("completed", "Run completed.")
	} else {
		("failed", "Run failed.")
	};
	let output = outcome.as_ref().ok().map(encode).transpose()?;
	let failure = outcome.as_ref().err().map(GraphRunFailure::from);
	let diagnostic = failure.as_ref().map(encode_history).transpose()?;
	sqlx::query(
		"UPDATE db3_flow_graph_runs SET status=?,output=?,failure=?,completed_at=UTC_TIMESTAMP(6) WHERE id=?",
	)
	.bind(status)
	.bind(output)
	.bind(diagnostic)
	.bind(id)
	.execute(&mut **tx)
	.await?;
	append_event(
		tx,
		id,
		None,
		&format!("run.{status}"),
		message,
		failure.map(|error| json!(error)),
	)
	.await
}

/// Identifies runs whose siblings should settle without executing new effects.
pub(super) fn terminal_run(status: &str) -> bool {
	matches!(status, "completed" | "failed")
}
