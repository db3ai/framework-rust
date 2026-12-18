use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use sqlx::mysql::MySqlRow;
use sqlx::{Connection, MySqlConnection, Row};

use super::history_events::GraphRunFailure;
use super::{DurableGraph, Tx};
use crate::flows::{FlowError, Values};
use crate::queue::QueueError;

/// Selects one page of durable runs for a workflow.
#[derive(Default)]
pub struct GraphRunQuery {
	pub status: Option<String>,
	pub search: Option<String>,
	pub page: u64,
	pub per_page: u32,
}

/// Newest-first run records and a count before pagination.
#[derive(Debug, Serialize)]
pub struct GraphRunPage {
	pub runs: Vec<GraphRunRecord>,
	pub total: u64,
}

/// The immutable authored snapshot, current status and lineage of an accepted run.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphRunRecord {
	pub id: String,
	pub flow_id: String,
	pub flow_name: String,
	pub status: String,
	pub definition_revision: String,
	pub definition_snapshot: Value,
	pub input: Values,
	pub output: Option<Values>,
	pub error: Option<GraphRunFailure>,
	pub replay_of: Option<String>,
	pub replay_definition: Option<String>,
	pub parent_run: Option<String>,
	pub parent_block_id: Option<String>,
	pub started_at: Option<String>,
	pub completed_at: Option<String>,
	pub created_at: String,
	pub updated_at: String,
}

/// An ordered step record, including the most recently admitted attempt.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphStepRecord {
	pub id: String,
	pub run: String,
	pub block_id: String,
	pub block_type: String,
	pub block_name: String,
	pub sequence: u32,
	pub status: String,
	pub exit: Option<String>,
	pub attempt: u32,
	pub queue_job_id: Option<String>,
	pub nested_run: Option<String>,
	pub input: Option<Values>,
	pub output: Option<Values>,
	pub error: Option<GraphRunFailure>,
	pub started_at: Option<String>,
	pub completed_at: Option<String>,
	pub created_at: String,
	pub updated_at: String,
}

/// A committed event in a run's sequence, optionally associated with a step.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphRunEvent {
	pub id: String,
	pub run: String,
	pub step_run: Option<String>,
	pub sequence: u32,
	pub r#type: String,
	pub level: Option<String>,
	pub message: String,
	pub data: Option<Value>,
	pub created_at: String,
}

/// A run, its ordered steps and its timeline from one database snapshot.
#[derive(Debug, Serialize)]
pub struct GraphRunDetails {
	pub run: GraphRunRecord,
	pub steps: Vec<GraphStepRecord>,
	pub events: Vec<GraphRunEvent>,
}

const RUN_FIELDS: &str = "SELECT CAST(id AS CHAR CHARACTER SET utf8mb4) AS id,
	CAST(flow_id AS CHAR CHARACTER SET utf8mb4) AS flow_id,status,
	CAST(revision AS CHAR CHARACTER SET utf8mb4) AS revision,source,input,output,failure,
	CAST(replay_of AS CHAR CHARACTER SET utf8mb4) AS replay_of,replay_definition,
	CAST(parent_run_id AS CHAR CHARACTER SET utf8mb4) AS parent_run_id,
	CAST(parent_step AS CHAR CHARACTER SET utf8mb4) AS parent_step,
	DATE_FORMAT(started_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS started,
	DATE_FORMAT(completed_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS completed,
	DATE_FORMAT(created_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS created,
	DATE_FORMAT(COALESCE(updated_at,completed_at,created_at),'%Y-%m-%dT%H:%i:%s.%fZ') AS updated
	FROM db3_flow_graph_runs";

const HISTORY_FILTER: &str = " WHERE flow_id=? AND (?='' OR status=?) AND
	(?='' OR LOCATE(LOWER(?),LOWER(id))>0 OR LOCATE(LOWER(?),LOWER(input))>0)";

impl DurableGraph {
	/// Looks up runs for a single workflow after the caller authorizes access to it.
	pub async fn find_runs(
		&self,
		flow_id: &str,
		query: &GraphRunQuery,
	) -> Result<GraphRunPage, FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let mut connection = self.queue.database().pool().acquire().await?;
		let mut tx = read_snapshot(&mut connection).await?;
		let status = query.status.as_deref().unwrap_or_default();
		let search = query.search.as_deref().unwrap_or_default().trim();
		let total: u64 = sqlx::query_scalar(&format!(
			"SELECT CAST(COUNT(*) AS UNSIGNED) FROM db3_flow_graph_runs{HISTORY_FILTER}"
		))
		.bind(flow_id)
		.bind(status)
		.bind(status)
		.bind(search)
		.bind(search)
		.bind(search)
		.fetch_one(&mut *tx)
		.await?;
		let per_page = if query.per_page == 0 {
			20
		} else {
			query.per_page.min(100)
		};
		let offset = query
			.page
			.saturating_sub(1)
			.saturating_mul(u64::from(per_page));
		let runs = if offset < total {
			sqlx::query(&format!(
				"{RUN_FIELDS}{HISTORY_FILTER} ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?"
			))
			.bind(flow_id)
			.bind(status)
			.bind(status)
			.bind(search)
			.bind(search)
			.bind(search)
			.bind(per_page)
			.bind(offset)
			.fetch_all(&mut *tx)
			.await?
			.iter()
			.map(run_record)
			.collect::<Result<Vec<_>, _>>()?
		} else {
			Vec::new()
		};
		tx.commit().await?;
		Ok(GraphRunPage { runs, total })
	}

	/// Reads historical data even if the definition or its block adapters have since been removed.
	pub async fn run_details(&self, id: &str) -> Result<GraphRunDetails, FlowError> {
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let mut connection = self.queue.database().pool().acquire().await?;
		let mut tx = read_snapshot(&mut connection).await?;
		let row = sqlx::query(&format!("{RUN_FIELDS} WHERE id=?"))
			.bind(id)
			.fetch_optional(&mut *tx)
			.await?
			.ok_or(FlowError::Missing)?;
		let run = run_record(&row)?;
		let steps = step_records(&mut tx, &run).await?;
		let events = run_events(&mut tx, id).await?;
		tx.commit().await?;
		Ok(GraphRunDetails { run, steps, events })
	}
}

/// Keeps multi-query projections consistent independently of the server's isolation default.
async fn read_snapshot(connection: &mut MySqlConnection) -> Result<Tx<'_>, FlowError> {
	sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
		.execute(&mut *connection)
		.await?;
	Ok(connection.begin_with("START TRANSACTION READ ONLY").await?)
}

/// Decodes a run record directly from its saved source.
fn run_record(row: &MySqlRow) -> Result<GraphRunRecord, FlowError> {
	let snapshot: Value = decode(row.try_get("source")?)?;
	let flow_name = snapshot["title"]
		.as_str()
		.or_else(|| snapshot["name"].as_str())
		.unwrap_or_default()
		.into();
	Ok(GraphRunRecord {
		id: row.try_get("id")?,
		flow_id: row.try_get("flow_id")?,
		flow_name,
		status: row.try_get("status")?,
		definition_revision: row.try_get("revision")?,
		definition_snapshot: snapshot,
		input: decode(row.try_get("input")?)?,
		output: decode_optional(row.try_get("output")?)?,
		error: decode_optional(row.try_get("failure")?)?,
		replay_of: row.try_get("replay_of")?,
		replay_definition: row.try_get("replay_definition")?,
		parent_run: row.try_get("parent_run_id")?,
		parent_block_id: row.try_get("parent_step")?,
		started_at: row.try_get("started")?,
		completed_at: row.try_get("completed")?,
		created_at: row.try_get("created")?,
		updated_at: row.try_get("updated")?,
	})
}

/// Projects earlier step rows using their authored metadata when a capture field is absent.
async fn step_records(
	tx: &mut Tx<'_>,
	run: &GraphRunRecord,
) -> Result<Vec<GraphStepRecord>, FlowError> {
	sqlx::query(
		"SELECT CAST(name AS CHAR CHARACTER SET utf8mb4) AS name,
		CAST(COALESCE(record_id,CONCAT(run_id,'/',name)) AS CHAR CHARACTER SET utf8mb4) AS id,
		state,block_name,position,attempt,exit_name,
		CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
		CAST(nested_run_id AS CHAR CHARACTER SET utf8mb4) AS nested_run_id,captured_input,output,failure,
		DATE_FORMAT(started_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS started,
		DATE_FORMAT(completed_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS completed,
		DATE_FORMAT(updated_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS updated
		FROM db3_flow_graph_steps WHERE run_id=? ORDER BY position,name",
	)
	.bind(&run.id)
	.fetch_all(&mut **tx)
	.await?
	.iter()
	.map(|row| step_record(row, run))
	.collect()
}

/// Decodes one captured step without resolving its configuration again.
fn step_record(row: &MySqlRow, run: &GraphRunRecord) -> Result<GraphStepRecord, FlowError> {
	let block_id: String = row.try_get("name")?;
	let source = &run.definition_snapshot["steps"][&block_id];
	let block_type = source["type"].as_str().unwrap_or_default().to_owned();
	let block_name = row
		.try_get::<Option<String>, _>("block_name")?
		.unwrap_or_else(|| source["title"].as_str().unwrap_or(&block_type).into());
	Ok(GraphStepRecord {
		id: row.try_get("id")?,
		run: run.id.clone(),
		block_id,
		block_type,
		block_name,
		sequence: row.try_get("position")?,
		status: row.try_get("state")?,
		exit: row.try_get("exit_name")?,
		attempt: row.try_get("attempt")?,
		queue_job_id: row.try_get("job_id")?,
		nested_run: row.try_get("nested_run_id")?,
		input: decode_optional(row.try_get("captured_input")?)?,
		output: decode_optional(row.try_get("output")?)?,
		error: decode_optional(row.try_get("failure")?)?,
		started_at: row.try_get("started")?,
		completed_at: row.try_get("completed")?,
		created_at: run.created_at.clone(),
		updated_at: row
			.try_get::<Option<String>, _>("updated")?
			.unwrap_or_else(|| run.created_at.clone()),
	})
}

/// Returns the committed timeline with step links in run sequence order.
async fn run_events(tx: &mut Tx<'_>, run: &str) -> Result<Vec<GraphRunEvent>, FlowError> {
	sqlx::query(
		"SELECT CAST(e.id AS CHAR CHARACTER SET utf8mb4) AS id,e.sequence_no,
		CAST(COALESCE(s.record_id,CONCAT(s.run_id,'/',s.name)) AS CHAR CHARACTER SET utf8mb4) AS step_run,
		e.event_type,e.level,e.message,e.data,DATE_FORMAT(e.created_at,'%Y-%m-%dT%H:%i:%s.%fZ') AS created
		FROM db3_flow_graph_events e LEFT JOIN db3_flow_graph_steps s
		ON s.run_id=e.run_id AND s.name=e.step_name WHERE e.run_id=? ORDER BY e.sequence_no",
	)
	.bind(run)
	.fetch_all(&mut **tx)
	.await?
	.iter()
	.map(|row| {
		Ok(GraphRunEvent {
			id: row.try_get("id")?,
			run: run.into(),
			step_run: row.try_get("step_run")?,
			sequence: row.try_get("sequence_no")?,
			r#type: row.try_get("event_type")?,
			level: row.try_get("level")?,
			message: row.try_get("message")?,
			data: decode_optional(row.try_get("data")?)?,
			created_at: row.try_get("created")?,
		})
	})
	.collect()
}

/// Decodes a captured value with a storage-specific error.
fn decode<T: DeserializeOwned>(value: &str) -> Result<T, FlowError> {
	serde_json::from_str(value).map_err(|_| FlowError::Validation("stored workflow history".into()))
}

/// Preserves missing capture information on legacy records.
fn decode_optional<T: DeserializeOwned>(value: Option<&str>) -> Result<Option<T>, FlowError> {
	value.map(decode).transpose()
}
