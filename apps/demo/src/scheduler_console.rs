//! Runs installed schedules over the same Notes catalogue as the worker.

use std::sync::Arc;

use db3_app::apps::RuntimeSession;
use db3_app::cli::{Cli, CommandRegistry};
use db3_app::flows::graph::DurableGraph;
use db3_app::queue::Queue;
use db3_app::scheduler::{
	create_scheduler_commands_with_source, QueuedScheduler, Scheduler, SchedulerOptions,
};

use super::{workflow, workspace_summary, DemoApplication, DemoResult, WorkflowWebhooks};

impl DemoApplication {
	/// Opens the installed scheduler for the CLI without starting HTTP, storage or AI services.
	pub async fn scheduler_console(
		database_url: &str,
		webhooks: bool,
		recovery: bool,
		summary_enabled: bool,
		args: &[String],
	) -> DemoResult {
		Self::scheduler_console_impl(
			database_url,
			webhooks,
			None,
			recovery,
			summary_enabled,
			args,
		)
		.await
	}

	/// Opens the installed job console with the same optional workflow source as Notes workers.
	pub async fn scheduler_console_with_workflows(
		database_url: &str,
		workflows: Option<WorkflowWebhooks>,
		recovery: bool,
		summary_enabled: bool,
		args: &[String],
	) -> DemoResult {
		Self::scheduler_console_impl(
			database_url,
			workflows.is_some(),
			workflows,
			recovery,
			summary_enabled,
			args,
		)
		.await
	}

	/// Admits the catalogue and closes the operator's runtime even if source or dispatch fails.
	async fn scheduler_console_impl(
		database_url: &str,
		webhooks: bool,
		workflows: Option<WorkflowWebhooks>,
		recovery: bool,
		summary_enabled: bool,
		args: &[String],
	) -> DemoResult {
		let host = Self::queue_console_app(database_url, webhooks, recovery).await?;
		let result = async {
			let queue = host
				.provided::<Queue>()
				.ok_or("the Notes scheduler requires its installed queue")?;
			let summary = if summary_enabled {
				Some(workspace_summary::scheduler(queue.runtime())?)
			} else {
				None
			};
			let graph = match workflows {
				Some(config) => {
					Some(workflow::webhook_service(None, Arc::clone(&queue), config).await?)
				}
				None => None,
			};
			run(queue, summary, graph, args).await
		}
		.await;
		let closed = host.close().await;
		result?;
		closed.map_err(Into::into)
	}

	/// Runs scheduler commands from an already admitted Notes process.
	pub async fn run_scheduler_command(&self, args: &[String]) -> DemoResult {
		let queue = Arc::new(Queue::new(Arc::clone(&self.runtime))?);
		run(queue, self.workspace_summary.clone(), self.webhooks.clone(), args).await
	}
}

/// Selects the same catch-up definitions for manual commands and recurring ticks.
pub(super) fn catch_up(runtime: &Arc<RuntimeSession>, queue: Arc<Queue>) -> DemoResult<Scheduler> {
	let mut bindings = runtime.active_apps().schedule_bindings();
	bindings.retain(|binding| binding.schedule != workspace_summary::NAME);
	Ok(Scheduler::for_bindings(
		Arc::clone(runtime),
		queue,
		bindings,
		SchedulerOptions::default(),
	)?)
}

/// Displays outcomes from the framework console while leaving handler execution to the worker.
async fn run(
	queue: Arc<Queue>,
	summary: Option<Arc<QueuedScheduler>>,
	graph: Option<Arc<DurableGraph>>,
	args: &[String],
) -> DemoResult {
	let runtime = Arc::clone(queue.runtime());
	let scheduler = Arc::new(catch_up(&runtime, Arc::clone(&queue))?);
	if args.first().is_some_and(|arg| arg == "scheduler:keep") {
		if args.len() != 1 {
			return Err("scheduler:keep takes no arguments".into());
		}
		scheduler.tick().await?;
		if let Some(summary) = summary {
			summary.keep().await?;
		}
		if let Some(graph) = graph {
			graph.keep_schedules().await?;
		}
		println!("[scheduler] Reconciled scheduled work.");
		return Ok(());
	}
	let workflows = workflow::schedule_commands(queue, graph)?;
	let mut registry = CommandRegistry::new();
	for definition in create_scheduler_commands_with_source(scheduler, summary, Some(workflows))? {
		registry.register(definition)?;
	}
	let result = Cli::new(registry).run(args).await;
	if result.exit_code != 0 {
		return Err(result.errors.join("\n").into());
	}
	for output in result.output {
		if let Ok(lines) = serde_json::from_str::<Vec<String>>(&output) {
			for line in lines {
				println!("{line}");
			}
		} else {
			println!("{output}");
		}
	}
	Ok(())
}
