//! Named calendar starts admitted through the graph's existing durable queue.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;

use super::{DurableGraph, GraphDefinition, PreparedGraph, RunLineage, Tx};
use crate::flows::graph::values::javascript_text;
use crate::flows::{FlowError, Values};
use crate::queue::{ClaimedJob, DispatchRequest, JobContext, JobOutcome, Queue, QueueError};
use crate::scheduler::{schedule_timing, DailySchedule};

/// An authored schedule with a stable identity and fixed start input.
#[derive(Debug)]
pub struct GraphScheduleTrigger {
	pub name: String,
	pub flow_id: String,
	pub input: Values,
	recurrence: Recurrence,
}

#[derive(Debug)]
enum Recurrence {
	Minute,
	Hour,
	Day(DailySchedule),
}

/// The persisted receipt for an occurrence, using UTC Unix seconds.
#[derive(Debug)]
pub struct GraphScheduleOccurrence {
	pub name: String,
	pub scheduled_for: i64,
	pub job_id: String,
	pub run_id: Option<String>,
}

pub(super) struct GraphSchedules {
	pub(super) job: String,
	pub(super) triggers: BTreeMap<String, GraphScheduleTrigger>,
}

/// The occurrence freezes input and references the current source by stable ID.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduledStart {
	flow: String,
	input: Values,
	schedule: String,
	scheduled_for: i64,
	receipt_id: Option<String>,
}

/// Reads and validates built-in schedule settings from a named flow.
pub fn graph_schedule_triggers(
	definition: &GraphDefinition,
) -> Result<Vec<GraphScheduleTrigger>, FlowError> {
	let mut schedules = Vec::new();
	for (name, trigger) in &definition.triggers {
		if trigger.r#type != "trigger.schedule" {
			continue;
		}
		let invalid = |reason: &str| FlowError::Definition(format!("triggers.{name}: {reason}"));
		let every = trigger.config.get("every").filter(|value| !value.is_null());
		if every.is_some_and(|value| {
			!matches!(javascript_text(value).as_str(), "minute" | "hour" | "day")
		}) {
			return Err(invalid("every is minute, hour or day"));
		}
		let time = match trigger.config.get("at") {
			None => "00:00",
			Some(time) if every.is_none_or(|value| value.as_str() == Some("day")) => {
				time.as_str().ok_or_else(|| invalid("at requires HH:MM"))?
			}
			Some(_) => return Err(invalid("at requires a daily schedule")),
		};
		let timezone = trigger
			.config
			.get("timezone")
			.and_then(Value::as_str)
			.unwrap_or("UTC");
		let calendar = DailySchedule::new(time, timezone.trim())
			.map_err(|_| invalid("expected HH:MM and an IANA timezone"))?;
		let recurrence = match every.and_then(Value::as_str) {
			Some("minute") => Recurrence::Minute,
			Some("hour") => Recurrence::Hour,
			_ => Recurrence::Day(calendar),
		};
		let input = match trigger.config.get("input") {
			None => Values::new(),
			Some(Value::Object(input)) => input
				.iter()
				.map(|(key, value)| (key.clone(), value.clone()))
				.collect(),
			Some(_) => return Err(invalid("input must be an object")),
		};
		schedules.push(GraphScheduleTrigger {
			name: format!("flows.{}.{}", definition.name, name),
			flow_id: definition.id.clone(),
			input,
			recurrence,
		});
	}
	Ok(schedules)
}

impl GraphScheduleTrigger {
	/// Describes this declaration with the same calendar vocabulary as scheduled jobs.
	pub(super) fn timing(&self) -> String {
		match &self.recurrence {
			Recurrence::Minute => schedule_timing(None, 60),
			Recurrence::Hour => schedule_timing(None, 3_600),
			Recurrence::Day(calendar) => schedule_timing(Some(calendar), 0),
		}
	}

	/// Finds the first due UTC minute strictly after `after` in Unix seconds.
	pub fn next_after(&self, after: i64) -> Result<i64, FlowError> {
		let due = match &self.recurrence {
			Recurrence::Minute => next_boundary(after, 60),
			Recurrence::Hour => next_boundary(after, 3600),
			Recurrence::Day(calendar) => calendar.next_after(after),
		};
		due.ok_or_else(|| FlowError::Validation("schedule evaluation time".into()))
	}
}

impl DurableGraph {
	/// Binds the configured catalogue and its distinct, version-one start job.
	/// A resolver supplies authorized source by stable flow ID when the job runs.
	pub fn with_scheduled_flows(
		mut self,
		start_job: impl Into<String>,
		definitions: &[GraphDefinition],
	) -> Result<Self, FlowError> {
		let job = start_job.into();
		if job == self.options.job {
			return Err(FlowError::Definition(
				"the graph start job must differ from the step job".into(),
			));
		}
		self.queue
			.validate_dispatch(&self.schedule_request(&job, json!({})))?;
		let mut triggers = BTreeMap::new();
		for definition in definitions {
			self.compile_executable(definition.clone())?;
			for trigger in graph_schedule_triggers(definition)? {
				let name = trigger.name.clone();
				if triggers.insert(name.clone(), trigger).is_some() {
					return Err(FlowError::Definition(format!(
						"duplicate schedule {name:?}"
					)));
				}
			}
		}
		if !triggers.is_empty() && self.resolve_flow.is_none() {
			return Err(FlowError::Definition(
				"scheduled flows require a definition resolver".into(),
			));
		}
		self.schedules = Some(GraphSchedules { job, triggers });
		Ok(self)
	}

	/// Seeds the first future slot of each configured schedule using database time.
	pub async fn keep_schedules(&self) -> Result<Vec<GraphScheduleOccurrence>, FlowError> {
		if self
			.schedules
			.as_ref()
			.is_none_or(|schedules| schedules.triggers.is_empty())
		{
			return Ok(Vec::new());
		}
		let now = self.schedule_time().await?;
		self.keep_schedules_at(now).await
	}

	/// Seeds the first slot after an explicit evaluation instant in Unix seconds.
	/// The queue still uses database time to determine when a delivery is eligible.
	pub async fn keep_schedules_at(
		&self,
		after: i64,
	) -> Result<Vec<GraphScheduleOccurrence>, FlowError> {
		let Some(schedules) = &self.schedules else {
			return Ok(Vec::new());
		};
		let mut receipts = Vec::with_capacity(schedules.triggers.len());
		for trigger in schedules.triggers.values() {
			receipts.push(self.keep_schedule(&schedules.job, trigger, after).await?);
		}
		Ok(receipts)
	}

	/// Reads retained occurrence receipts for an application-authorized caller.
	pub async fn schedule_occurrences(
		&self,
		name: &str,
		limit: u32,
	) -> Result<Vec<GraphScheduleOccurrence>, FlowError> {
		if !(1..=1000).contains(&limit) {
			return Err(FlowError::Validation(
				"schedule occurrence limit must be between 1 and 1000".into(),
			));
		}
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let key = self.schedule_key(name);
		let rows = sqlx::query(
			"SELECT due_at,CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
			CAST(run_id AS CHAR CHARACTER SET utf8mb4) AS run_id
			FROM db3_flow_graph_schedules WHERE schedule_key=? ORDER BY due_at DESC LIMIT ?",
		)
		.bind(&key[..])
		.bind(limit)
		.fetch_all(self.queue.database().pool())
		.await?;
		rows.into_iter()
			.map(|row| {
				Ok(GraphScheduleOccurrence {
					name: name.into(),
					scheduled_for: row.try_get("due_at")?,
					job_id: row.try_get("job_id")?,
					run_id: row.try_get("run_id")?,
				})
			})
			.collect()
	}

	/// Uses a single clock for occurrence selection across producers and workers.
	pub(super) async fn schedule_time(&self) -> Result<i64, FlowError> {
		Ok(
			sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)")
				.fetch_one(self.queue.database().pool())
				.await?,
		)
	}

	/// Keeps the next regular occurrence under its calendar identity.
	async fn keep_schedule(
		&self,
		job: &str,
		trigger: &GraphScheduleTrigger,
		after: i64,
	) -> Result<GraphScheduleOccurrence, FlowError> {
		let due = trigger.next_after(after)?;
		Ok(self.accept_schedule(job, trigger, due, false).await?.0)
	}

	/// Commits the delivery with its occurrence. A manual submission skips an
	/// occupied instant and has no queue delay, even if its receipt uses a later second.
	pub(super) async fn accept_schedule(
		&self,
		job: &str,
		trigger: &GraphScheduleTrigger,
		due: i64,
		manual: bool,
	) -> Result<(GraphScheduleOccurrence, Option<String>), FlowError> {
		if due < 0 {
			return Err(FlowError::Validation(
				"the due instant must be at or after the Unix epoch".into(),
			));
		}
		let _permit = self
			.queue
			.runtime()
			.enter()
			.map_err(|error| QueueError::Runtime(error.to_string()))?;
		let key = self.schedule_key(&trigger.name);
		let mut tx = self.queue.database().pool().begin().await?;
		sqlx::query(
			"INSERT INTO db3_flow_graph_schedules (schedule_key,due_at)
			VALUES (?,?) ON DUPLICATE KEY UPDATE schedule_key=schedule_key",
		)
		.bind(&key[..])
		.bind(due)
		.execute(&mut *tx)
		.await?;
		let row = sqlx::query(
			"SELECT CAST(job_id AS CHAR CHARACTER SET utf8mb4) AS job_id,
			CAST(run_id AS CHAR CHARACTER SET utf8mb4) AS run_id FROM db3_flow_graph_schedules
			WHERE schedule_key=? AND due_at=? FOR UPDATE",
		)
		.bind(&key[..])
		.bind(due)
		.fetch_one(&mut *tx)
		.await?;
		let existing_job: Option<String> = row.try_get("job_id")?;
		let enqueued = existing_job.is_none();
		let mut receipt_id = None;
		let job_id = match existing_job {
			Some(id) => id,
			None => {
				let mut data = json!({"flow":trigger.flow_id,"input":trigger.input,"schedule":trigger.name,"scheduledFor":due});
				let delay = if manual {
					let id = ulid::Ulid::new().to_string();
					data["receiptId"] = Value::String(id.clone());
					receipt_id = Some(id);
					Duration::ZERO
				} else {
					let now: i64 = sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)")
						.fetch_one(&mut *tx)
						.await?;
					Duration::from_secs(due.saturating_sub(now).max(0) as u64)
				};
				let mut request = self.schedule_request(job, data);
				request.delay = delay;
				request.idempotency_key = Some(format!("schedule:{}:{due}", hex::encode(key)));
				let id = self.queue.dispatch_in_transaction(&mut tx, request).await?;
				let metadata = json!({"schedule": trigger.name, "receiptId": receipt_id.as_ref().unwrap_or(&id)});
				Queue::retain_receipt_in_transaction(&mut tx, &id, &metadata).await?;
				sqlx::query("UPDATE db3_flow_graph_schedules SET job_id=? WHERE schedule_key=? AND due_at=?")
					.bind(&id).bind(&key[..]).bind(due).execute(&mut *tx).await?;
				id
			}
		};
		let run_id = row.try_get("run_id")?;
		tx.commit().await?;
		if enqueued {
			self.queue.notify_committed().await;
		}
		Ok((GraphScheduleOccurrence {
			name: trigger.name.clone(),
			scheduled_for: due,
			job_id,
			run_id,
		}, receipt_id))
	}

	/// Applies the same worker queue, retry policy and ownership as graph steps.
	fn schedule_request(&self, job: &str, data: Value) -> DispatchRequest {
		let mut request = DispatchRequest::new(self.options.owner.clone(), job, 1, data);
		request.queue.clone_from(&self.options.queue);
		request.max_attempts = self.options.max_attempts;
		request.fail_on_expired_final_attempt = self.options.fail_on_expired_final_attempt;
		request.retry_delay = self.options.retry_delay;
		request
	}

	/// Keeps occurrence identities local to this app and named queue.
	fn schedule_key(&self, name: &str) -> [u8; 32] {
		Sha256::digest(format!(
			"{}\0{}\0{name}",
			self.options.owner.as_str(),
			self.options.queue
		))
		.into()
	}

	/// Advances the cadence at claim time and publishes the accepted start once.
	pub(super) async fn process_scheduled_start(&self, context: JobContext) -> JobOutcome {
		let Some(schedules) = &self.schedules else {
			return JobOutcome::Fail("no graph schedules are configured".into());
		};
		let delivery = &context.delivery;
		if delivery.record.owner != self.options.owner
			|| delivery.record.queue != self.options.queue
			|| delivery.record.job != schedules.job
			|| delivery.record.payload_version != 1
		{
			return JobOutcome::Fail("invalid graph start delivery binding".into());
		}
		let Ok(job) = serde_json::from_value::<ScheduledStart>(delivery.record.data.clone()) else {
			return JobOutcome::Fail("invalid graph start payload".into());
		};
		if !job.schedule.starts_with("flows.")
			|| job.scheduled_for < 0
			|| (job.scheduled_for % 60 != 0 && !job.receipt_id.as_ref().is_some_and(|id| ulid::Ulid::from_string(id).is_ok()))
			|| ulid::Ulid::from_string(&job.flow).is_err()
		{
			return JobOutcome::Fail("invalid graph start identity".into());
		}
		if context.cancellation.is_cancelled() {
			return JobOutcome::Cancelled;
		}
		match self
			.start_occurrence(schedules, job, delivery, &context.cancellation)
			.await
		{
			Ok(true) => JobOutcome::Success,
			Ok(false) => JobOutcome::Fail("The scheduled flow occurrence does not match this delivery.".into()),
			Err(FlowError::Busy) => JobOutcome::Cancelled,
			Err(_) => JobOutcome::Retry("scheduled graph start failed".into()),
		}
	}

	/// Validates the receipt and resolves current source outside transaction locks.
	async fn start_occurrence(
		&self,
		schedules: &GraphSchedules,
		job: ScheduledStart,
		delivery: &ClaimedJob,
		cancellation: &crate::queue::Cancellation,
	) -> Result<bool, FlowError> {
		let key = self.schedule_key(&job.schedule);
		let row = sqlx::query(
			"SELECT CAST(run_id AS CHAR CHARACTER SET utf8mb4) AS run_id
			FROM db3_flow_graph_schedules WHERE schedule_key=? AND due_at=? AND job_id=?",
		)
		.bind(&key[..])
		.bind(job.scheduled_for)
		.bind(&delivery.record.id)
		.fetch_optional(self.queue.database().pool())
		.await?;
		let Some(row) = row else {
			return Ok(false);
		};
		if let Some(trigger) = schedules.triggers.get(&job.schedule) {
			let now = self.schedule_time().await?;
			self.keep_schedule(&schedules.job, trigger, now.max(job.scheduled_for))
				.await?;
		}
		if row.try_get::<Option<String>, _>("run_id")?.is_some() {
			return Ok(true);
		}
		let resolve = self.resolve_flow.as_ref().ok_or(FlowError::Missing)?;
		let definition = AssertUnwindSafe(async { resolve(job.flow.clone()).await })
			.catch_unwind()
			.await
			.unwrap_or(Err(FlowError::Missing))?;
		if definition.id != job.flow {
			return Err(FlowError::Missing);
		}
		let prepared = self.prepare(definition, job.input)?;
		if cancellation.is_cancelled() {
			return Err(FlowError::Busy);
		}
		self.accept_occurrence(&key, job.scheduled_for, delivery, prepared)
			.await?;
		Ok(true)
	}

	/// Commits run and receipt together while holding the current queue lease.
	/// A later queue acknowledgement may be lost, in which case the receipt prevents a duplicate.
	async fn accept_occurrence(
		&self,
		key: &[u8],
		due: i64,
		delivery: &ClaimedJob,
		prepared: PreparedGraph,
	) -> Result<(), FlowError> {
		let mut tx = self.queue.database().pool().begin().await?;
		if !Queue::guard_transaction_lease(&mut tx, delivery).await? {
			return Err(FlowError::Busy);
		}
		let run_id = locked_run_id(&mut tx, key, due, &delivery.record.id).await?;
		if run_id.is_none() {
			let id = ulid::Ulid::new().to_string();
			let outcome = self
				.insert_run(&mut tx, &id, prepared, RunLineage::default())
				.await?;
			self.finish_tree(&mut tx, &id, outcome).await?;
			sqlx::query(
				"UPDATE db3_flow_graph_schedules SET run_id=? WHERE schedule_key=? AND due_at=?",
			)
			.bind(id)
			.bind(key)
			.bind(due)
			.execute(&mut *tx)
			.await?;
		}
		if !Queue::guard_transaction_lease(&mut tx, delivery).await? {
			return Err(FlowError::Busy);
		}
		tx.commit().await?;
		if run_id.is_none() {
			self.queue.notify_committed().await;
		}
		Ok(())
	}
}

/// Reads the exact occurrence accepted for the currently leased delivery.
async fn locked_run_id(
	tx: &mut Tx<'_>,
	key: &[u8],
	due: i64,
	job: &str,
) -> Result<Option<String>, FlowError> {
	Ok(sqlx::query_scalar(
		"SELECT CAST(run_id AS CHAR CHARACTER SET utf8mb4)
		FROM db3_flow_graph_schedules WHERE schedule_key=? AND due_at=? AND job_id=? FOR UPDATE",
	)
	.bind(key)
	.bind(due)
	.bind(job)
	.fetch_one(&mut **tx)
	.await?)
}

/// Handles minute and hour boundaries without overflow at the edge of the clock.
fn next_boundary(after: i64, interval: i64) -> Option<i64> {
	after
		.div_euclid(interval)
		.checked_add(1)?
		.checked_mul(interval)
}
