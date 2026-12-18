//! Shared calendar and delayed delivery cases for durable Notes schedules.

use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use db3_app::apps::AppPath;
use db3_app::flows::graph::{
	graph_schedule_triggers, DurableGraph, GraphDefinition, GraphQueueOptions, GraphTrigger,
};
use db3_app::flows::{FlowError, Values};
use db3_app::queue::{JobStatus, Queue};
use db3_app::{App, AppOptions};
use serde::Deserialize;
use serde_json::json;

use super::support::{with_database, TestResult};
use super::{compiler, fixture, fixture_dir, register_worker, run_ready, runtime_with_schedules};

#[derive(Deserialize)]
struct CalendarCase {
	name: String,
	config: Values,
	after: String,
	due: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OccurrenceCase {
	name: String,
	seed_after: String,
	due: String,
	latest_label: String,
	output: String,
}

#[derive(Deserialize)]
struct ScheduleFixture {
	definition: GraphDefinition,
	child: GraphDefinition,
	calendar: Vec<CalendarCase>,
	occurrence: OccurrenceCase,
}

/// Evaluates portable calendar cases and runs a late job with the current source.
#[tokio::test]
#[ignore = "requires shared fixtures and a disposable MariaDB"]
async fn shared_note_schedules() -> TestResult {
	with_database("graph_schedules", |database| async move {
		let data: ScheduleFixture =
			serde_json::from_slice(&std::fs::read(fixture_dir().join("notes-schedules.json"))?)?;
		for case in &data.calendar {
			let mut definition = data.definition.clone();
			definition.triggers.clear();
			definition.triggers.insert(
				"test".into(),
				GraphTrigger {
					r#type: "trigger.schedule".into(),
					config: case.config.clone(),
				},
			);
			let result = graph_schedule_triggers(&definition);
			if let Some(due) = &case.due {
				let triggers = result?;
				assert_eq!(
					triggers[0]
						.next_after(DateTime::parse_from_rfc3339(&case.after)?.timestamp())?,
					DateTime::parse_from_rfc3339(due)?.timestamp(),
					"{}",
					case.name
				);
			} else {
				assert!(result.is_err(), "{}", case.name);
			}
		}
		let runtime = runtime_with_schedules(&database, true).await?;
		let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
		let app = Arc::new(App::new(AppOptions::default())?);
		let (_, blocks) = fixture();
		let mut options = GraphQueueOptions::new(AppPath::new("notes")?, "notes.graph");
		options.queue = "graph-schedules".into();
		options.retry_delay = Duration::ZERO;
		let expected = data.occurrence;
		let child_definition = data.child.clone();
		let mut latest = data.definition.clone();
		latest.steps["accept"]
			.config
			.insert("label".into(), json!(expected.latest_label));
		let flows = Arc::new(
			DurableGraph::new(Arc::clone(&queue), compiler(blocks.blocks, None)?, options)?
				.with_flow_resolver(move |id| {
					let definition = if latest.id == id {
						Some(latest.clone())
					} else {
						(child_definition.name == id).then(|| child_definition.clone())
					};
					async move { definition.ok_or(FlowError::Missing) }
				})
				.with_scheduled_flows(
					"notes.graph_start",
					std::slice::from_ref(&data.definition),
				)?,
		);
		let seed = DateTime::parse_from_rfc3339(&expected.seed_after)?.timestamp();
		let (first, second) =
			tokio::try_join!(flows.keep_schedules_at(seed), flows.keep_schedules_at(seed))?;
		assert_eq!(first.len(), 1);
		assert_eq!(second.len(), 1);
		let receipt = &first[0];
		assert_eq!(receipt.name, expected.name);
		assert_eq!(
			receipt.scheduled_for,
			DateTime::parse_from_rfc3339(&expected.due)?.timestamp()
		);
		assert_eq!(receipt.job_id, second[0].job_id);
		let commands = db3_app::flows::graph::GraphScheduleCommands::for_graph(Arc::clone(&flows))?;
		let pending = db3_app::scheduler::ScheduleCommandSource::history(&commands, Some("queued"), 10).await?;
		assert_eq!(pending.len(), 1);
		assert_eq!(pending[0].job_id.as_deref(), Some(receipt.job_id.as_str()));
		let worker = register_worker(&flows, Arc::clone(&queue), &app, "graph-schedules")?;
		let before = database_time(&database).await?;
		sqlx::query("CREATE TRIGGER reject_scheduled_start BEFORE UPDATE ON db3_queue_receipts FOR EACH ROW
			BEGIN IF OLD.job='notes.graph_start' AND NEW.status='succeeded' THEN
			SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='scheduled acknowledgement unavailable'; END IF; END")
			.execute(database.pool()).await?;
		let refused = worker.run_once().await;
		sqlx::query("DROP TRIGGER reject_scheduled_start").execute(database.pool()).await?;
		assert!(refused.is_err(), "scheduled acknowledgement should have been refused");
		let interrupted = queue.inspect(&receipt.job_id).await?.ok_or("missing delivery after refused receipt")?;
		assert_eq!(interrupted.status, JobStatus::Running);
		let previous = flows.schedule_occurrences(&expected.name, 10).await?;
		let admitted = previous.iter().find(|item| item.job_id == receipt.job_id)
			.and_then(|item| item.run_id.clone()).ok_or("scheduled start must retain its admitted run")?;
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?").bind(&receipt.job_id)
			.execute(database.pool()).await?;
		for _ in 0..2 {
			assert!(worker.run_once().await?.is_some());
		}
		let lost = queue.claim(&["graph-schedules".into()], Duration::from_secs(30)).await?
			.ok_or("could not claim child work before worker replacement")?;
		sqlx::query("UPDATE db3_queue_jobs SET lease_until_ms=0 WHERE id=?").bind(&lost.record.id)
			.execute(database.pool()).await?;
		run_ready(&worker, &flows).await?;
		let after = database_time(&database).await?;
		let receipts = flows.schedule_occurrences(&expected.name, 10).await?;
		assert_eq!(receipts.len(), 2, "{receipts:?}");
		let (next, completed) = (&receipts[0], &receipts[1]);
		assert!(next.run_id.is_none(), "{receipts:?}");
		assert!(
			next.scheduled_for > before && next.scheduled_for <= after.div_euclid(60) * 60 + 60
		);
		assert_eq!(completed.job_id, receipt.job_id);
		assert_eq!(completed.run_id.as_deref(), Some(admitted.as_str()));
		let run = flows
			.read(
				completed
					.run_id
					.as_deref()
					.ok_or("no scheduled run linked")?,
			)
			.await?;
		assert_eq!(run.flow_id, data.definition.id);
		assert_eq!(run.status, "completed");
		let child_id = run.steps["accept"].nested_run_id.as_deref().ok_or("no scheduled child linked")?;
		let child = flows.read(child_id).await?;
		assert_eq!(child.flow_id, data.child.id);
		assert_eq!(child.parent_run_id.as_deref(), Some(run.id.as_str()));
		assert_eq!(child.status, "completed");
		assert_eq!(child.output.as_ref().ok_or("missing child output")?["saved"], expected.output);
		let parents: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_flow_graph_runs WHERE flow_id=?")
			.bind(&data.definition.id).fetch_one(database.pool()).await?;
		let children: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_flow_graph_runs WHERE parent_run_id=?")
			.bind(&run.id).fetch_one(database.pool()).await?;
		assert_eq!((parents, children), (1, 1));
		assert_eq!(
			run.output.ok_or("missing output")?["saved"],
			expected.output
		);
		sqlx::query("DELETE FROM db3_queue_jobs WHERE id=? AND status='succeeded'")
			.bind(&completed.job_id).execute(database.pool()).await?;
		let history = db3_app::scheduler::ScheduleCommandSource::history(&commands, Some("succeeded"), 10).await?;
		assert_eq!(history.len(), 1);
		assert_eq!(history[0].job_id.as_deref(), Some(completed.job_id.as_str()));
		assert_eq!(history[0].attempts, 2);
		Ok(())
	})
	.await
}

/// Brackets the worker's decision using the same time source as the queue.
async fn database_time(database: &db3_app::db::Database) -> Result<i64, sqlx::Error> {
	sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)")
		.fetch_one(database.pool())
		.await
}
