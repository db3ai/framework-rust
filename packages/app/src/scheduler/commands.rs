//! Console adapters over a caller-owned installed scheduler.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat};
use futures_util::future::BoxFuture;

use crate::cli::{
	CommandDefinition, CommandError, CommandOption, CommandOptionValue, CommandOutput,
};

use super::{
	operations::STATUSES, QueuedScheduler, ScheduledDefinition, ScheduledRun,
	Scheduler, SchedulerError,
};

/// Additional scheduling service shown alongside the application's installed schedules.
pub trait ScheduleCommandSource: Send + Sync {
	/// Lists the service's current schedule declarations.
	fn definitions(&self) -> Vec<ScheduledDefinition>;
	/// Returns the dedicated occurrence ID, or `None` for an unknown name.
	fn run_now<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<String>, SchedulerError>>;
	/// Reads the service's retained outcomes under the standard history limits.
	fn history<'a>(&'a self, status: Option<&'a str>, limit: u32) -> BoxFuture<'a, Result<Vec<ScheduledRun>, SchedulerError>>;
}

/// Registers list, run and history commands without dispatching work.
/// Each command returns an array of output lines for the terminal adapter.
pub fn create_scheduler_commands(
	scheduler: Arc<QueuedScheduler>,
) -> Result<Vec<CommandDefinition>, CommandError> {
	create_commands(SchedulerConsole {
		catch_up: None,
		queued: Some(scheduler),
		additional: None,
	})
}

/// Registers one console for catch-up and optional delayed definitions from the same runtime.
/// Manual dispatch uses each definition's configured policy and history spans both.
pub fn create_scheduler_commands_for(
	catch_up: Arc<Scheduler>,
	queued: Option<Arc<QueuedScheduler>>,
) -> Result<Vec<CommandDefinition>, CommandError> {
	create_scheduler_commands_with_source(catch_up, queued, None)
}

/// Uses the standard console for installed and supplemental schedules and their retained history.
pub fn create_scheduler_commands_with_source(
	catch_up: Arc<Scheduler>,
	queued: Option<Arc<QueuedScheduler>>,
	additional: Option<Arc<dyn ScheduleCommandSource>>,
) -> Result<Vec<CommandDefinition>, CommandError> {
	if let Some(queued) = &queued {
		if !Arc::ptr_eq(&catch_up.runtime, &queued.inner.runtime) {
			return Err(execution(SchedulerError::Definition(
				"scheduler commands require the same runtime session".into(),
			)));
		}
	}
	let console = SchedulerConsole {
		catch_up: Some(catch_up),
		queued,
		additional,
	};
	let definitions = console.definitions();
	if definitions
		.windows(2)
		.any(|pair| pair[0].name == pair[1].name)
	{
		return Err(execution(SchedulerError::Definition(
			"a schedule must use one policy in the console".into(),
		)));
	}
	create_commands(console)
}

/// Routes manual runs to the scheduler that owns the corresponding recurring definition.
#[derive(Clone)]
struct SchedulerConsole {
	catch_up: Option<Arc<Scheduler>>,
	queued: Option<Arc<QueuedScheduler>>,
	additional: Option<Arc<dyn ScheduleCommandSource>>,
}

impl SchedulerConsole {
	/// Lists both kinds of declarations in the same order as a single scheduler.
	fn definitions(&self) -> Vec<ScheduledDefinition> {
		let mut definitions = self
			.catch_up
			.as_ref()
			.map_or_else(Vec::new, |scheduler| scheduler.definitions());
		if let Some(queued) = &self.queued {
			definitions.extend(queued.definitions());
		}
		if let Some(additional) = &self.additional {
			definitions.extend(additional.definitions());
		}
		definitions.sort_by(|left, right| left.name.cmp(&right.name));
		definitions
	}

	/// Reserves the immediate occurrence without changing the definition's recurrence policy.
	async fn run_now(&self, name: &str) -> Result<String, SchedulerError> {
		if let Some(additional) = &self.additional {
			if let Some(id) = additional.run_now(name).await? {
				return Ok(id);
			}
		}
		if let Some(queued) = &self.queued {
			if queued
				.inner
				.schedules
				.iter()
				.any(|schedule| schedule.declaration.name == name)
			{
				return Ok(queued.run_now(name).await?.id);
			}
		}
		match &self.catch_up {
			Some(scheduler) => Ok(scheduler.run_now(name).await?.id),
			None => Err(SchedulerError::Definition("unknown schedule".into())),
		}
	}

	/// Reads the shared ledger once, including completed receipts for withdrawn definitions.
	async fn history(
		&self,
		status: Option<&str>,
		limit: u32,
	) -> Result<Vec<ScheduledRun>, SchedulerError> {
		let mut runs = match &self.catch_up {
			Some(scheduler) => scheduler.history(status, limit).await,
			None => {
				self.queued
					.as_ref()
					.expect("queued-only console has a scheduler")
					.history(status, limit)
					.await
			}
		}?;
		if let Some(additional) = &self.additional {
			runs.extend(additional.history(status, limit).await?);
			runs.sort_by(|left, right| right.due_at.cmp(&left.due_at).then_with(|| right.id.cmp(&left.id)));
			runs.truncate(limit as usize);
		}
		Ok(runs)
	}
}

/// Builds the standard operator commands for the installed schedules and their retained history.
fn create_commands(console: SchedulerConsole) -> Result<Vec<CommandDefinition>, CommandError> {
	let list = console.clone();
	let run = console.clone();
	Ok(vec![
		CommandDefinition::standalone(
			"scheduler:list",
			"List the application schedules.",
			move |_| {
				let lines = list
					.definitions()
					.into_iter()
					.map(|item| {
						if item.job_name.is_empty() {
							format!("{}\t{}", item.name, item.timing)
						} else {
							format!("{}\t{}\t{}", item.name, item.timing, item.job_name)
						}
					})
					.collect::<Vec<_>>();
				async move { Ok(CommandOutput::success(serde_json::json!(lines))) }
			},
		)?,
		CommandDefinition::standalone(
			"scheduler:run",
			"Queue one run beside the regular schedule.",
			move |context| {
				let scheduler = run.clone();
				async move {
					let name = &context.arguments["name"];
					let id = scheduler.run_now(name).await.map_err(execution)?;
					let message = format!("[scheduler] Queued {name} ({id}).");
					Ok(CommandOutput::success(serde_json::json!([message])))
				}
			},
		)?
		.argument("name", true)?,
		CommandDefinition::standalone(
			"scheduler:history",
			"Read recent scheduled runs.",
			move |context| {
				let scheduler = console.clone();
				async move {
					let limit = context
						.options
						.get("limit")
						.and_then(CommandOptionValue::as_number)
						.unwrap_or(25.0) as u32;
					let status = context
						.options
						.get("status")
						.and_then(CommandOptionValue::as_str);
					let runs = scheduler.history(status, limit).await.map_err(execution)?;
					let lines = if runs.is_empty() {
						vec!["[scheduler] No scheduled runs found.".into()]
					} else {
						runs.into_iter().map(history_line).collect()
					};
					Ok(CommandOutput::success(serde_json::json!(lines)))
				}
			},
		)?
		.option(
			CommandOption::number(
				"limit",
				"Maximum runs to return",
				true,
				Some(1.0),
				Some(200.0),
			)
			.default(CommandOptionValue::Number(25.0)),
		)?
		.option(CommandOption::string(
			"status",
			format!("Filter by status: {}.", STATUSES.join(", ")),
		))?,
	])
}

/// Projects a history row without printing payloads or multiline diagnostics.
fn history_line(run: ScheduledRun) -> String {
	let due = DateTime::from_timestamp(run.due_at, 0)
		.map(|date| date.to_rfc3339_opts(SecondsFormat::Millis, true));
	let error = run
		.last_error
		.as_deref()
		.and_then(|reason| reason.lines().next())
		.filter(|reason| !reason.is_empty());
	format!(
		"{}\t{}\t{}\t{}\t{}\t{}",
		due.as_deref().unwrap_or("-"),
		run.name,
		run.status,
		run.job_id.as_deref().unwrap_or("-"),
		run.attempts,
		error.unwrap_or("-")
	)
}

/// Converts a service error to the console's ordinary failure result.
fn execution(error: super::SchedulerError) -> CommandError {
	CommandError::Execution(error.to_string())
}
