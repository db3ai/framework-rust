//! Shares the MariaDB job catalogue and lifecycle with Notes operator workers.

use std::future::Future;
use std::sync::Arc;

use db3_app::queue::{
	Cancellation, HandlerRegistry, JobOutcome, JobRecord, ProcessStatus, Queue, Worker,
	WorkerCommand, WorkerOptions,
};
use tokio::task::JoinSet;

use super::{DemoApplication, DemoResult};

impl DemoApplication {
	/// Runs operator-selected pools against the same installed jobs as the release worker.
	pub async fn work_console(&self, command: WorkerCommand, stop: Cancellation) -> DemoResult {
		let handlers = self.sql_handlers()?;
		let mut workers = Vec::with_capacity(command.pools.len());
		for pool in command.pools {
			let label = pool.label();
			let count = pool.max_jobs_per_tick;
			let options = WorkerOptions::default();
			let interval = pool.interval.unwrap_or(options.poll_interval);
			let worker = self
				.sql_queue_worker(handlers.clone(), options)?
				.with_pool(pool)?
				.with_name(&command.name);
			let worker = if command.verbose {
				worker.with_tick_observer(|count| println!("[queue] Worker reached the per-tick limit of {count} deliveries."))
			} else {
				worker
			};
			let worker = if command.once || command.verbose {
				worker.with_attempt_observer(print_attempt)
			} else {
				worker
			};
			workers.push((label, interval, count, worker));
		}
		if command.once {
			let (label, _, _, worker) = workers.pop().ok_or("a worker pool is required")?;
			if worker.run_once_with_stop(&stop).await?.is_none() && !stop.is_cancelled() {
				println!("[queue] No jobs available on {label:?}.");
			}
			return Ok(());
		}
		self.keep_worker_schedules().await?;
		self.with_queue_relay(&stop, async {
			let mut running = JoinSet::new();
			for (label, interval, count, worker) in workers {
				println!(
					"[queue] Worker started for {label:?} (worker {:?}, interval {}ms, max {count} jobs/tick).",
					command.name,
					interval.as_millis()
				);
				let stop = stop.clone();
				running.spawn(async move { worker.run(stop).await });
			}
			let mut failure: DemoResult = Ok(());
			while let Some(joined) = running.join_next().await {
				stop.cancel();
				let result: DemoResult = match joined {
					Ok(outcome) => outcome.map(|_| ()).map_err(Into::into),
					Err(error) => Err(error.into()),
				};
				failure = failure.and(result);
			}
			failure
		})
		.await
	}

	/// Shares one relay subscription across the process and joins it with the worker lifecycle.
	pub(super) async fn with_queue_relay(
		&self,
		stop: &Cancellation,
		work: impl Future<Output = DemoResult>,
	) -> DemoResult {
		let listener = self.runtime.queue_wakeups().follow_remote(stop, || {
			println!("Notes MariaDB queue relay ready.");
		});
		let operation = async {
			let result = work.await;
			stop.cancel();
			result
		};
		tokio::join!(operation, listener).0
	}

	/// Resolves the installed handlers, including the optional workflow's durable repairs.
	pub(super) fn sql_handlers(&self) -> DemoResult<HandlerRegistry> {
		let mut handlers = self.runtime.active_apps().job_handlers()?;
		if let Some(webhooks) = &self.webhooks {
			webhooks.register_handler(&mut handlers)?;
			let flows = Arc::clone(webhooks);
			// The existing scheduled heartbeat settles abandoned final deliveries.
			handlers.register("demo.heartbeat", 1, move |_| {
				let flows = Arc::clone(&flows);
				async move {
					for _ in 0..16 {
						match flows.recover_exhausted().await {
							Ok(true) => {}
							Ok(false) => break,
							Err(error) => return JobOutcome::Retry(error.to_string()),
						}
					}
					JobOutcome::Success
				}
			})?;
		}
		Ok(handlers)
	}

	/// Binds recurrence preparation to the normal fenced claim path.
	pub(super) fn sql_queue_worker(
		&self,
		handlers: HandlerRegistry,
		options: WorkerOptions,
	) -> DemoResult<Worker> {
		let worker = Worker::new(
			Queue::new(Arc::clone(&self.runtime))?,
			Arc::clone(&self.host),
			handlers,
			options,
		)?;
		let worker = if std::env::var("DB3_NOTES_QUEUE_PUSH_ONLY").as_deref() == Ok("1") {
			worker.with_push_wakeups()
		} else {
			worker
		};
		Ok(match &self.workspace_summary {
			Some(summary) => summary.bind_worker(worker),
			None => worker,
		})
	}

	/// Ensures the configured schedules exist when starting a continuous worker.
	pub(super) async fn keep_worker_schedules(&self) -> DemoResult {
		if let Some(webhooks) = &self.webhooks {
			webhooks.keep_schedules().await?;
		}
		if let Some(summary) = &self.workspace_summary {
			summary.keep().await?;
		}
		Ok(())
	}
}

/// Prints attempt identity and outcome to the trusted terminal without the job payload.
pub(super) fn print_attempt(job: &JobRecord, status: ProcessStatus) {
	if status == ProcessStatus::Succeeded {
		println!(
			"[queue] Processed {}#{} on {:?}.",
			job.job, job.id, job.queue
		);
	} else {
		println!(
			"[queue] {}#{} on {:?}: {status:?}.",
			job.job, job.id, job.queue
		);
	}
}
