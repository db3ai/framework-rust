//! Thin console adapters over app installation, queue and scheduler services.

use std::future::Future;
use std::process::ExitCode;
use std::sync::Arc;

use db3_app::apps::{AppMaintenanceCommand, AppManager, Apps, RuntimeSession};
use db3_app::queue::{Cancellation, DispatchRequest, Queue, Worker, WorkerOptions};
use db3_app::scheduler::{Scheduler, SchedulerOptions};
use db3_app::App;

use crate::{web, StarterResult};

/// Lists command metadata without opening the database, starting apps or applying migrations.
pub(crate) fn print_help(catalogue: &Apps) -> StarterResult {
	println!(
		"App maintenance\napps:init | {}",
		AppMaintenanceCommand::HELP
	);
	println!("Execution: serve | serve-all [concurrency] | work [concurrency] | queue:work [concurrency] | queue:once | queue:dispatch <job> [JSON] | scheduler:work | scheduler:tick");
	let metadata = catalogue.describe();
	let paths: Vec<_> = metadata.iter().map(|app| app.path.as_str()).collect();
	for command in catalogue.activate(&paths)?.commands()?.describe() {
		println!("{} — {}", command.name, command.description);
	}
	Ok(())
}

/// Runs explicit maintenance or opens one validated runtime for operational work.
pub(crate) async fn run(
	host: Arc<App>,
	catalogue: Apps,
	arguments: &[String],
) -> StarterResult<ExitCode> {
	let database = host.db().await?;
	let manager = AppManager::new(database.as_ref().clone(), catalogue);
	let name = arguments.first().map(String::as_str).unwrap_or("serve");
	let values = arguments.get(1..).unwrap_or_default();
	if name == "apps:init" {
		count(values, 0, 0)?;
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		Scheduler::initialize(&database).await?;
		println!("Framework metadata is ready for explicit app installation.");
		return Ok(ExitCode::SUCCESS);
	}
	if let Some(command) = AppMaintenanceCommand::parse(arguments)? {
		let output = command.execute(&manager).await?;
		if !output.is_empty() {
			println!("{output}");
		}
		return Ok(ExitCode::SUCCESS);
	}
	let runtime = manager.start_runtime().await?;
	let result = operate(host, Arc::clone(&runtime), name, values).await;
	let cleanup = runtime.close().await;
	let code = result?;
	cleanup?;
	Ok(code)
}

/// Dispatches operational adapters while all work shares one host and runtime registration.
async fn operate(
	host: Arc<App>,
	runtime: Arc<RuntimeSession>,
	name: &str,
	values: &[String],
) -> StarterResult<ExitCode> {
	match name {
		"queue:dispatch" => {
			count(values, 1, 2)?;
			let declaration = runtime
				.active_apps()
				.jobs()
				.into_iter()
				.find(|job| job.name == values[0])
				.ok_or("job is not declared by an installed app")?;
			let data = values
				.get(1)
				.map(|json| serde_json::from_str(json))
				.transpose()?
				.unwrap_or(serde_json::Value::Null);
			let request = DispatchRequest::new(
				declaration.owner,
				declaration.name,
				declaration.payload_version,
				data,
			);
			let id = Queue::new(runtime)?.dispatch(request).await?;
			println!("Accepted {id}");
		}
		"queue:once" => {
			count(values, 0, 0)?;
			let queue = Queue::new(Arc::clone(&runtime))?;
			let worker = Worker::new(
				queue,
				host,
				runtime.active_apps().job_handlers()?,
				WorkerOptions::default(),
			)?;
			println!("{:?}", worker.run_once().await?);
		}
		"scheduler:tick" => {
			count(values, 0, 0)?;
			let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
			let scheduler = scheduler(Arc::clone(&runtime), queue)?;
			println!("{:?}", scheduler.tick().await?);
		}
		"queue:work" | "scheduler:work" | "work" | "serve" | "serve-all" => {
			let concurrency = if matches!(name, "scheduler:work" | "serve") {
				count(values, 0, 0)?;
				16
			} else {
				concurrency(values)?
			};
			let stop = Cancellation::new();
			with_shutdown(
				Arc::clone(&runtime),
				stop.clone(),
				run_services(host, runtime, name, concurrency, stop),
			)
			.await?;
		}
		_ => {
			let output = runtime.execute_command(name, values, host).await?;
			println!("{}", output.value);
			return Ok(ExitCode::from(output.exit_code));
		}
	}
	Ok(ExitCode::SUCCESS)
}

/// Builds the scheduler from payloads owned by the installed feature definitions.
fn scheduler(runtime: Arc<RuntimeSession>, queue: Arc<Queue>) -> StarterResult<Scheduler> {
	let bindings = runtime.active_apps().schedule_bindings();
	Ok(Scheduler::new(
		runtime,
		queue,
		bindings,
		SchedulerOptions::default(),
	)?)
}

/// Runs selected web/worker/scheduler loops concurrently and drains siblings when any exits.
async fn run_services(
	host: Arc<App>,
	runtime: Arc<RuntimeSession>,
	mode: &str,
	concurrency: usize,
	stop: Cancellation,
) -> StarterResult {
	let web_enabled = matches!(mode, "serve" | "serve-all");
	let queue_enabled = matches!(mode, "queue:work" | "work" | "serve-all");
	let scheduler_enabled = matches!(mode, "scheduler:work" | "work" | "serve-all");
	let worker = if queue_enabled {
		Some(Worker::new(
			Queue::new(Arc::clone(&runtime))?,
			Arc::clone(&host),
			runtime.active_apps().job_handlers()?,
			WorkerOptions {
				concurrency,
				..Default::default()
			},
		)?)
	} else {
		None
	};
	let scheduled = if scheduler_enabled {
		Some(scheduler(
			Arc::clone(&runtime),
			Arc::new(Queue::new(Arc::clone(&runtime))?),
		)?)
	} else {
		None
	};
	let web_loop = async {
		if !web_enabled {
			return Ok(());
		}
		let result = web::serve(host, runtime, stop.clone()).await;
		stop.cancel();
		result
	};
	let queue_loop = async {
		let Some(worker) = worker.as_ref() else {
			return Ok(());
		};
		let result = worker.run(stop.clone()).await;
		stop.cancel();
		let report = result?;
		println!("Worker stopped: {report:?}");
		Ok::<(), Box<dyn std::error::Error>>(())
	};
	let scheduler_loop = async {
		let Some(scheduled) = scheduled.as_ref() else {
			return Ok(());
		};
		let result = scheduled.run(stop.clone()).await;
		stop.cancel();
		result?;
		Ok::<(), Box<dyn std::error::Error>>(())
	};
	let (web, queue, scheduled) = tokio::join!(web_loop, queue_loop, scheduler_loop);
	web?;
	queue?;
	scheduled?;
	Ok(())
}

/// Converts process stop signals into cooperative shutdown and waits for every selected loop.
async fn with_shutdown<F>(
	runtime: Arc<RuntimeSession>,
	stop: Cancellation,
	operation: F,
) -> StarterResult
where
	F: Future<Output = StarterResult>,
{
	println!(
		"Runtime {} started; send SIGINT or SIGTERM to drain.",
		runtime.id()
	);
	tokio::pin!(operation);
	tokio::select! {
		result = &mut operation => result,
		signal = shutdown_signal() => {
			stop.cancel();
			let result = operation.await;
			signal?;
			result
		}
	}
}

/// Waits for either normal console interruption or deployment termination on Unix.
#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
	let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
	tokio::select! { result = tokio::signal::ctrl_c() => result, _ = terminate.recv() => Ok(()) }
}

/// Waits for console interruption on platforms without Unix signals.
#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
	tokio::signal::ctrl_c().await
}

/// Validates the intentionally small starter positional command surface.
fn count(values: &[String], minimum: usize, maximum: usize) -> StarterResult {
	if (minimum..=maximum).contains(&values.len()) {
		Ok(())
	} else {
		Err("invalid number of command arguments".into())
	}
}

/// Parses an optional worker concurrency bound before starting any handler.
fn concurrency(values: &[String]) -> StarterResult<usize> {
	count(values, 0, 1)?;
	let value = values
		.first()
		.map(|value| value.parse::<usize>())
		.transpose()?
		.unwrap_or(16);
	if !(1..=4096).contains(&value) {
		return Err("concurrency must be in 1..=4096".into());
	}
	Ok(value)
}
