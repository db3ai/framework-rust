//! Workflow catalogues and delivery receipts in the application's scheduler console.

use std::sync::Arc;

use futures_util::future::BoxFuture;
use sqlx::Row;

use super::DurableGraph;
use crate::apps::AppPath;
use crate::db::Database;
use crate::flows::FlowError;
use crate::queue::Queue;
use crate::scheduler::{
	validate_history, ScheduleCommandSource, ScheduledDefinition, ScheduledRun, SchedulerError,
	QUEUE_OCCURRENCE_STATUS,
};

/// A trusted operator's view of one application's durable workflow schedules.
pub struct GraphScheduleCommands {
	queue: Arc<Queue>,
	owner: AppPath,
	queue_name: String,
	job: String,
	graph: Option<Arc<DurableGraph>>,
}

impl GraphScheduleCommands {
	/// Reads previous deliveries when the application has withdrawn its workflow declarations.
	pub fn history_only(
		queue: Arc<Queue>,
		owner: AppPath,
		queue_name: &str,
		start_job: &str,
	) -> Self {
		Self {
			queue,
			owner,
			queue_name: queue_name.into(),
			job: start_job.into(),
			graph: None,
		}
	}

	/// Uses the same declarations, delivery binding and history as the workflow worker.
	pub fn for_graph(graph: Arc<DurableGraph>) -> Result<Self, FlowError> {
		let schedules = graph
			.schedules
			.as_ref()
			.ok_or_else(|| FlowError::Definition("no graph schedules are configured".into()))?;
		Ok(Self {
			queue: Arc::clone(&graph.queue),
			owner: graph.options.owner.clone(),
			queue_name: graph.options.queue.clone(),
			job: schedules.job.clone(),
			graph: Some(graph),
		})
	}

	/// Loads the state of each retained delivery without returning its inputs or definition.
	async fn read_history(
		&self,
		status: Option<&str>,
		limit: u32,
	) -> Result<Vec<ScheduledRun>, SchedulerError> {
		validate_history(status, limit)?;
		let status = status.filter(|status| !status.is_empty());
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(SchedulerError::Runtime)?;
		let pool = self.queue.database().pool();
		let installed: i32 = sqlx::query_scalar(
			"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE()
			AND table_name='db3_flow_graph_schedules')",
		)
		.fetch_one(pool)
		.await?;
		if installed == 0 {
			return Ok(Vec::new());
		}
		let state = format!("CAST(COALESCE(r.status,IF(j.id IS NULL,NULL,{QUEUE_OCCURRENCE_STATUS})) AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_bin");
		let rows = sqlx::query(&format!(
			"SELECT CAST(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(COALESCE(r.metadata,j.payload),'$.receiptId')),o.job_id)
				AS CHAR CHARACTER SET utf8mb4) AS receipt_id,
			CAST(JSON_UNQUOTE(JSON_EXTRACT(COALESCE(r.metadata,j.payload),'$.schedule')) AS CHAR CHARACTER SET utf8mb4) AS name,
			o.due_at, CAST(o.job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
			CAST({state} AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS status,
			CAST(COALESCE(r.attempts,j.attempts,0) AS UNSIGNED) AS attempts,
			CAST(IF(r.status IS NULL,j.last_error,r.last_error) AS CHAR CHARACTER SET utf8mb4) AS last_error
			FROM db3_flow_graph_schedules o LEFT JOIN db3_queue_receipts r ON r.job_id=o.job_id
			LEFT JOIN db3_queue_jobs j ON j.id=o.job_id
			WHERE COALESCE(r.owner,j.owner)=? AND COALESCE(r.queue,j.queue)=? AND COALESCE(r.job,j.job)=?
			AND COALESCE(r.payload_version,j.payload_version)=1 AND {state} IS NOT NULL
			AND (? IS NULL OR {state}=?) ORDER BY o.due_at DESC,receipt_id DESC LIMIT ?",
		)).bind(self.owner.as_str()).bind(&self.queue_name).bind(&self.job)
			.bind(status).bind(status).bind(limit).fetch_all(pool).await?;
		rows.into_iter()
			.map(|row| {
				Ok(ScheduledRun {
					id: row.try_get("receipt_id")?,
					name: row.try_get("name")?,
					due_at: row.try_get("due_at")?,
					job_id: row.try_get("job_id")?,
					status: row.try_get("status")?,
					attempts: row.try_get("attempts")?,
					last_error: row.try_get("last_error")?,
				})
			})
			.collect()
	}
}

/// Preserves older schedule deliveries during an additive framework schema upgrade.
pub(super) async fn backfill_receipts(database: &Database) -> Result<(), FlowError> {
	Queue::expand_receipt_schema(database).await?;
	let has_queue: bool = sqlx::query_scalar(
		"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE()
		AND table_name='db3_queue_jobs')",
	)
	.fetch_one(database.executor())
	.await?;
	if has_queue {
		sqlx::query(
			"INSERT INTO db3_queue_receipts (job_id,owner,queue,job,payload_version,metadata,status,attempts,last_error)
			SELECT j.id,j.owner,j.queue,j.job,j.payload_version,
				JSON_OBJECT('schedule',JSON_UNQUOTE(JSON_EXTRACT(j.payload,'$.schedule')),
					'receiptId',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(j.payload,'$.receiptId')),j.id)),
				IF(j.status IN ('succeeded','failed'),j.status,NULL),
				IF(j.status IN ('succeeded','failed'),j.attempts,NULL),
				IF(j.status IN ('succeeded','failed'),j.last_error,NULL)
			FROM db3_flow_graph_schedules s JOIN db3_queue_jobs j ON j.id=s.job_id
			WHERE j.payload_version=1 AND JSON_UNQUOTE(JSON_EXTRACT(j.payload,'$.schedule')) LIKE 'flows.%'
			ON DUPLICATE KEY UPDATE job_id=db3_queue_receipts.job_id",
		)
		.execute(database.executor())
		.await?;
	}
	Ok(())
}

impl ScheduleCommandSource for GraphScheduleCommands {
	/// Projects authored triggers without admitting work or revealing default inputs.
	fn definitions(&self) -> Vec<ScheduledDefinition> {
		let Some(schedules) = self
			.graph
			.as_ref()
			.and_then(|graph| graph.schedules.as_ref())
		else {
			return Vec::new();
		};
		schedules
			.triggers
			.values()
			.map(|trigger| ScheduledDefinition {
				name: trigger.name.clone(),
				timing: trigger.timing(),
				job_name: String::new(),
			})
			.collect()
	}

	/// Reserves an immediately available delivery alongside regular calendar occurrences.
	fn run_now<'a>(
		&'a self,
		name: &'a str,
	) -> BoxFuture<'a, Result<Option<String>, SchedulerError>> {
		Box::pin(async move {
			let Some(graph) = &self.graph else {
				return Ok(None);
			};
			let Some(trigger) = graph
				.schedules
				.as_ref()
				.and_then(|schedules| schedules.triggers.get(name))
			else {
				return Ok(None);
			};
			let now = graph.schedule_time().await.map_err(operator_error)?;
			for offset in 0..60 {
				let due = now.checked_add(offset).ok_or(SchedulerError::InvalidTime)?;
				let (_, id) = graph
					.accept_schedule(&self.job, trigger, due, true)
					.await
					.map_err(operator_error)?;
				if id.is_some() {
					return Ok(id);
				}
			}
			Err(SchedulerError::History(format!(
				"{name:?} has a run queued for every second of the next minute"
			)))
		})
	}

	/// Filters history even when the referring workflow file is no longer configured.
	fn history<'a>(
		&'a self,
		status: Option<&'a str>,
		limit: u32,
	) -> BoxFuture<'a, Result<Vec<ScheduledRun>, SchedulerError>> {
		Box::pin(self.read_history(status, limit))
	}
}

/// Keeps workflow diagnostics in the scheduler's existing error contract.
fn operator_error(error: FlowError) -> SchedulerError {
	match error {
		FlowError::Database(error) => SchedulerError::Database(error),
		FlowError::Queue(error) => SchedulerError::Dispatch(error),
		other => SchedulerError::Definition(other.to_string()),
	}
}
