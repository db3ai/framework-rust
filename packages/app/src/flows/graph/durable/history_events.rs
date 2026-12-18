use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use serde_json::{json, Value};
use sqlx::Row;

use super::{Tx, MAX_SNAPSHOT_BYTES};
use crate::flows::graph::compiler::ERROR_EXIT;
use crate::flows::graph::values::ReferenceScope;
use crate::flows::graph::{
	CompiledGraphStep, GraphLogLevel, GraphRunError, GraphStepContext, GraphStepResult, StepStatus,
};
use crate::flows::{FlowError, Values};
use crate::queue::{ClaimedJob, JobContext, Queue, QueueError};

/// Stores a public failure message without a raw provider error or stack trace.
#[derive(Debug, Serialize, serde::Deserialize)]
pub struct GraphRunFailure {
	pub name: String,
	pub message: String,
}

impl From<&GraphRunError> for GraphRunFailure {
	/// Selects the public message that may appear in a run or its error branch.
	fn from(error: &GraphRunError) -> Self {
		Self {
			name: "Error".into(),
			message: super::super::run::public_step_failure(error).into(),
		}
	}
}

/// Advances the event sequence and writes the event inside the locked run transaction.
pub(super) async fn append_event(
	tx: &mut Tx<'_>,
	id: &str,
	step: Option<&str>,
	kind: &str,
	message: &str,
	data: Option<Value>,
) -> Result<(), FlowError> {
	append_event_with_level(tx, id, step, kind, None, message, data).await
}

/// Assigns one sequence to both lifecycle and app-authored log events.
async fn append_event_with_level(
	tx: &mut Tx<'_>,
	id: &str,
	step: Option<&str>,
	kind: &str,
	level: Option<&str>,
	message: &str,
	data: Option<Value>,
) -> Result<(), FlowError> {
	let event = ulid::Ulid::new().to_string();
	let data = data.as_ref().map(encode_history).transpose()?;
	sqlx::query("UPDATE db3_flow_graph_runs SET event_count=event_count+1,updated_at=UTC_TIMESTAMP(6) WHERE id=?")
		.bind(id)
		.execute(&mut **tx)
		.await?;
	sqlx::query("INSERT INTO db3_flow_graph_events
		(run_id,sequence_no,id,step_name,event_type,level,message,data,created_at)
		SELECT id,event_count-1,?,?,?,?,LEFT(?,1024),?,UTC_TIMESTAMP(6) FROM db3_flow_graph_runs WHERE id=?")
		.bind(event).bind(step).bind(kind).bind(level).bind(message).bind(data).bind(id)
		.execute(&mut **tx)
		.await?;
	Ok(())
}

/// Owns enough lease state to validate each app-authored event independently.
struct StepLog {
	queue: Arc<Queue>,
	run_id: String,
	name: String,
	delivery: ClaimedJob,
}

impl StepLog {
	/// Fences log writes so a cancelled or replaced attempt cannot report new events.
	async fn write(
		&self,
		level: GraphLogLevel,
		message: &str,
		data: Option<Value>,
	) -> Result<(), FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		// Lock the run before the queue row, matching the worker's settlement order.
		let mut tx = self.queue.database().pool().begin().await?;
		let status: String =
			sqlx::query_scalar("SELECT status FROM db3_flow_graph_runs WHERE id=? FOR UPDATE")
				.bind(&self.run_id)
				.fetch_one(&mut *tx)
				.await?;
		if status != "running" {
			return Err(FlowError::Busy);
		}
		let row = sqlx::query(
			"SELECT state,attempt,CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id
			FROM db3_flow_graph_steps WHERE run_id=? AND name=? FOR UPDATE",
		)
		.bind(&self.run_id)
		.bind(&self.name)
		.fetch_one(&mut *tx)
		.await?;
		if row.try_get::<&str, _>("state")? != "running"
			|| row.try_get::<u32, _>("attempt")? != self.delivery.record.attempts
			|| row.try_get::<Option<&str>, _>("job_id")? != Some(self.delivery.record.id.as_str())
			|| !Queue::guard_transaction_lease(&mut tx, &self.delivery).await?
		{
			return Err(FlowError::Busy);
		}
		append_event_with_level(
			&mut tx,
			&self.run_id,
			Some(&self.name),
			"step.log",
			Some(level.as_str()),
			message,
			data,
		)
		.await?;
		if !Queue::guard_transaction_lease(&mut tx, &self.delivery).await? {
			return Err(FlowError::Busy);
		}
		tx.commit().await?;
		Ok(())
	}
}

/// Captures the current attempt and gives the block a fenced logger.
pub(super) fn leased_step_context(
	queue: Arc<Queue>,
	run_id: &str,
	name: &str,
	job: &JobContext,
) -> GraphStepContext {
	let log = Arc::new(StepLog {
		queue,
		run_id: run_id.into(),
		name: name.into(),
		delivery: job.delivery.clone(),
	});
	GraphStepContext::durable(
		run_id.into(),
		name.into(),
		job.cancellation.clone(),
		move |level, message, data| {
			let log = Arc::clone(&log);
			async move {
				log.write(level, &message, data)
					.await
					.map_err(|_| GraphRunError::Failed)
			}
		},
	)
}

/// Records the outcome of an admitted attempt or a graph skip.
pub(super) async fn append_step_outcome(
	tx: &mut Tx<'_>,
	id: &str,
	name: &str,
	label: &str,
	result: &GraphStepResult,
	failure: Option<&GraphRunFailure>,
	attempt: u32,
) -> Result<(), FlowError> {
	let (kind, message, data) = match result.status {
		StepStatus::Queued => (
			"step.retrying",
			format!("{label} will retry."),
			Some(json!({"attempt":attempt,"error":failure})),
		),
		StepStatus::Failed => (
			"step.failed",
			if result.exit.as_deref() == Some(ERROR_EXIT) {
				format!("{label} failed; taking its error exit.")
			} else {
				format!("{label} failed.")
			},
			failure.map(|failure| json!(failure)),
		),
		StepStatus::Completed => (
			"step.completed",
			result.exit.as_deref().map_or_else(
				|| format!("{label} completed."),
				|exit| format!("{label} completed: {exit}."),
			),
			result.exit.as_deref().map(|exit| json!({"exit":exit})),
		),
		StepStatus::Skipped => ("step.skipped", format!("{label} skipped."), None),
		_ => return Err(FlowError::Validation("workflow attempt outcome".into())),
	};
	append_event(tx, id, Some(name), kind, &message, data).await
}

/// Applies the workflow payload bound to an inspection value.
pub(super) fn encode_history(value: &impl Serialize) -> Result<String, FlowError> {
	let encoded = serde_json::to_string(value)
		.map_err(|_| FlowError::Validation("workflow history value".into()))?;
	if encoded.len() > MAX_SNAPSHOT_BYTES {
		return Err(FlowError::Validation(
			"workflow history value exceeds the capture limit".into(),
		));
	}
	Ok(encoded)
}

/// Masks settings references and omits values beyond the diagnostic size limit.
pub(super) fn recorded_settings(
	step: &CompiledGraphStep,
	input: &Values,
	prior: &BTreeMap<String, GraphStepResult>,
) -> Option<String> {
	let environment = BTreeMap::new();
	let scope = ReferenceScope {
		input,
		steps: prior,
		environment: &environment,
	};
	let recorded = step
		.step
		.config
		.iter()
		.map(|(key, value)| Ok((key.clone(), scope.resolve(value, true)?)))
		.collect::<Result<Values, GraphRunError>>()
		.ok()?;
	encode_history(&recorded).ok()
}

/// Chooses the authored step title or its registered display name.
pub(super) fn step_label(step: &CompiledGraphStep) -> &str {
	step.step
		.title
		.as_deref()
		.filter(|title| !title.is_empty())
		.unwrap_or(&step.block.name)
}
