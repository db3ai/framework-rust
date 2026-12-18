//! Runs registered queue commands over the selected Notes backend.

use db3_app::cli::{parse_command_arguments, Cli, CommandError, CommandOutput, CommandRegistry};
use db3_app::apps::AppPath;
use db3_app::db::Database;
use db3_app::queue::{
	create_queue_commands, create_queue_worker_command, prune_job_runs, Cancellation,
	make_job_command, JobRunRetention, Queue, WorkerCommand, WorkerPool,
};
use db3_app::App;
use db3_demo::{DemoApplication, DemoResult};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// Resolves CLI options before lazily opening the Notes producer and prints ordinary console lines.
pub(super) fn run() -> DemoResult {
	let arguments = std::env::args_os()
		.skip(1)
		.map(|value| value.into_string())
		.collect::<Result<Vec<_>, _>>()
		.map_err(|_| "queue arguments must be UTF-8")?;
	let mut registry = CommandRegistry::new();
	let source_generation = arguments.first().is_some_and(|command| command == "queue:make-job");
	if source_generation {
		registry.register(make_job_command()?)?;
	} else if matches!(
		arguments.first().map(String::as_str),
		Some("queue" | "queue:work")
	) {
		registry.register(create_queue_worker_command(
			worker_pools(),
			|command, stop| async move {
				check_worker_backend().map_err(bootstrap_error)?;
				super::run(super::Role::Worker, None, Some((command, stop)))
					.await
					.map_err(bootstrap_error)?;
				Ok(CommandOutput::success(""))
			},
		)?)?;
	} else if arguments.first().is_some_and(|command| command == "queue:prune-runs") {
		registry.register(db3_app::cli::CommandDefinition::standalone(
			"queue:prune-runs", "Remove expired job runs and their diagnostic history.",
			|_| async { prune_notes_job_runs().await.map_err(bootstrap_error) },
		)?)?;
	} else if arguments.first().is_some_and(|command| command == "queue:cancel-delivery") {
		registry.register(db3_app::cli::CommandDefinition::new(
			"queue:cancel-delivery", "Cancel a waiting delivery and retain its recorded outcome.",
			|context| async move {
				let app = context.prepare_app().await?;
				cancel_delivery(&app, &context.arguments["delivery-id"]).await.map_err(bootstrap_error)
			},
		)?.argument("delivery-id", true)?)?;
	} else if arguments.first().is_some_and(|command| command == "queue:record-summary") {
		registry.register(db3_app::cli::CommandDefinition::new(
			"queue:record-summary", "Queue a Notes summary with retained progress and diagnostics.",
			|context| async move {
				let app = context.prepare_app().await?;
				let receipt = DemoApplication::record_workspace_summary(&app).await.map_err(bootstrap_error)?;
				Ok(CommandOutput::success(receipt))
			},
		)?)?;
	} else if let Some(command @ ("queue:chain-summary" | "queue:batch-summary")) = arguments.first().map(String::as_str) {
		let batched = command == "queue:batch-summary";
		let description = if batched {
			"Submit a count check and a workspace summary independently."
		} else {
			"Check the saved note count before publishing a workspace summary."
		};
		registry.register(db3_app::cli::CommandDefinition::new(
			command, description,
			move |context| async move {
				let expected = expected_note_count(&context.arguments["expected"])?;
				let app = context.prepare_app().await?;
				let receipt = if batched {
					DemoApplication::batch_workspace_summary(&app, expected).await
				} else {
					DemoApplication::chain_workspace_summary(&app, expected).await
				}.map_err(bootstrap_error)?;
				Ok(CommandOutput::success(receipt))
			},
		)?.argument("expected", true)?)?;
	} else {
		for command in create_queue_commands(&std::env::var("QUEUE_NAME").unwrap_or_default())? {
			registry.register(command)?;
		}
	}
	let requires_sql = match arguments.first().map(String::as_str) {
		Some("queue:record-summary" | "queue:chain-summary" | "queue:batch-summary" | "queue:cancel-delivery") => true,
		Some("queue:dispatch") => registry.definition("queue:dispatch").ok()
			.and_then(|command| parse_command_arguments(&command.describe(), &arguments[1..]).ok())
			.and_then(|input| input.arguments.get("job").map(|job| job == DemoApplication::RECORDED_SUMMARY_JOB))
			.unwrap_or_default(),
		_ => false,
	};
	let cli =
		Cli::new(registry).create_app(move || async move { queue_host(requires_sql).await.map_err(bootstrap_error) });
	let cli = if source_generation && std::path::Path::new("apps/demo/Cargo.toml").is_file() {
		cli.directory("apps/demo")
	} else {
		cli
	};
	let result = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let signal = Cancellation::new();
			let requested = signal.clone();
			let listener = tokio::spawn(async move {
				if super::shutdown_signal().await.is_ok() {
					requested.cancel();
				}
			});
			let result = cli.run_with_signal(&arguments, signal).await;
			listener.abort();
			let _ = listener.await;
			result
		});
	for line in result.output {
		let line = serde_json::from_str::<String>(&line).unwrap_or(line);
		if !line.is_empty() {
			println!("{line}");
		}
	}
	if result.exit_code != 0 {
		return Err(if result.errors.is_empty() {
			"queue command was interrupted".into()
		} else {
			result.errors.join("\n").into()
		});
	}
	Ok(())
}

/// Settles a waiting receipt on the selected transport using the admitted Notes history store.
async fn cancel_delivery(app: &App, id: &str) -> DemoResult<CommandOutput> {
	let queue = app.provided::<Queue>().ok_or("Notes cancellation requires the installed queue catalogue")?;
	#[cfg(feature = "redis-queue")]
	if let Some(driver) = app.provided::<db3_app::queue::redis_backend::RedisQueueDriver>() {
		let cancelled = driver.cancel_with_run_store(id, &queue).await?;
		return Ok(CommandOutput::success(serde_json::json!({ "cancelled": cancelled })));
	}
	let cancelled = queue.cancel(&AppPath::new("demo")?, id).await?;
	Ok(CommandOutput::success(serde_json::json!({ "cancelled": cancelled })))
}

/// Bounds the expected count to a whole number representable in every edition.
fn expected_note_count(value: &str) -> Result<u64, CommandError> {
	value.parse::<u64>().ok()
		.filter(|count| *count < (1 << 53) && value.bytes().all(|byte| byte.is_ascii_digit()))
		.ok_or_else(|| CommandError::Arguments("supply a valid expected note count".into()))
}

/// Runs one history cleanup on the Notes database, independently of transport selection.
async fn prune_notes_job_runs() -> DemoResult<CommandOutput> {
	let url = super::database_url()?;
	super::validate_database(&url, true)?;
	let database = Database::connect(&url, 4).await?;
	let deleted = prune_job_runs(&database, &JobRunRetention::default(), SystemTime::now()).await;
	database.close().await;
	Ok(CommandOutput::success(serde_json::json!({ "deleted": deleted? })))
}

/// Declares the named Notes pools shared by the embedded and console workers.
pub(super) fn worker_pools() -> BTreeMap<String, WorkerPool> {
	BTreeMap::from([
		(
			"previews".into(),
			WorkerPool {
				queues: Some(vec!["notes-previews".into()]),
				concurrency: 2,
				interval: Some(Duration::from_millis(300)),
				stagger: true,
				..Default::default()
			},
		),
		(
			"preview-repair".into(),
			WorkerPool {
				queues: Some(vec!["notes-repair".into()]),
				interval: Some(Duration::from_millis(800)),
				..Default::default()
			},
		),
		(
			"summaries".into(),
			WorkerPool {
				queues: Some(vec!["notes-scheduled".into()]),
				concurrency: 2,
				interval: Some(Duration::from_millis(300)),
				stagger: true,
				..Default::default()
			},
		),
		(
			"summary-repair".into(),
			WorkerPool {
				queues: Some(vec!["notes-summary-repair".into()]),
				interval: Some(Duration::from_millis(800)),
				..Default::default()
			},
		),
	])
}

/// Checks worker adapter availability before constructing the Notes host.
fn check_worker_backend() -> DemoResult {
	match driver().as_str() {
		"database" => Ok(()),
		"redis" if cfg!(feature = "redis-queue") => Ok(()),
		"redis" => Err("this Notes executable was built without the Redis queue adapter".into()),
		name => Err(format!("unsupported queue driver {name:?}").into()),
	}
}

/// Executes an operator-selected worker on the same admitted host as the release worker.
pub(super) async fn run_worker(
	application: &DemoApplication,
	command: WorkerCommand,
	stop: Cancellation,
) -> DemoResult {
	super::configure_role(application, super::Role::Worker, None, command.once)?;
	if driver() == "database" {
		return application.work_console(command, stop).await;
	}
	redis_worker(application, command, stop).await
}

/// Opens the optional Redis transport while the framework owns the Notes runtime.
#[cfg(feature = "redis-queue")]
async fn redis_worker(
	application: &DemoApplication,
	command: WorkerCommand,
	stop: Cancellation,
) -> DemoResult {
	let _permit = application.runtime.enter()?;
	let (endpoint, prefix) = redis_settings();
	let worker = db3_demo::NotePreviews::open_operator(
		Arc::clone(&application.services),
		&endpoint,
		&prefix,
	)
	.await?;
	let recorded = db3_app::queue::Queue::new(Arc::clone(&application.runtime))?;
	let result = worker.run_console(command, &stop, recorded).await;
	worker.close().await;
	result
}

/// Keeps the unlinked executable's worker error clear even for direct callers.
#[cfg(not(feature = "redis-queue"))]
async fn redis_worker(_: &DemoApplication, _: WorkerCommand, _: Cancellation) -> DemoResult {
	check_worker_backend()
}

/// Selects the configured transport consistently for producers and workers.
pub(super) fn driver() -> String {
	setting(&["QUEUE_DRIVER", "QUEUE_CONNECTION"], "database")
}

/// Opens the selected queue backend after CLI validation, using the app's normal producer settings.
async fn queue_host(requires_sql: bool) -> DemoResult<Arc<App>> {
	let transport = driver();
	match transport.as_str() {
		"redis" if !requires_sql => return redis_host(Arc::new(App::new(Default::default())?)).await,
		"redis" | "database" => {}
		name => return Err(format!("unsupported queue driver {name:?}").into()),
	}
	let database = super::database_url()?;
	super::validate_database(&database, true)?;
	let webhooks = std::env::var("DB3_NOTES_WORKFLOW_WEBHOOKS").as_deref() == Ok("1");
	let recovery = ["DB3_NOTES_RECOVERY_OUTBOX", "DB3_NOTES_RECOVERY_PROVIDER"]
		.iter()
		.any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
	let app = DemoApplication::queue_console_app(&database, webhooks, recovery).await?;
	if transport == "redis" {
		redis_host(app).await
	} else {
		Ok(app)
	}
}

/// Opens the optional Redis producer in its own namespace and closes it with the command host.
#[cfg(feature = "redis-queue")]
async fn redis_host(app: Arc<App>) -> DemoResult<Arc<App>> {
	use db3_app::queue::redis_backend::{RedisQueueDriver, RedisQueueOptions};
	let (endpoint, prefix) = redis_settings();
	let driver = match RedisQueueDriver::connect(&endpoint, &prefix, RedisQueueOptions::default()).await {
		Ok(driver) => Arc::new(driver),
		Err(error) => {
			let _ = app.close().await;
			return Err(error.into());
		}
	};
	let closing = driver.clone();
	app.on_close(move || async move {
		closing.close().await;
		Ok(())
	})?;
	app.provide(driver).map_err(std::io::Error::other)?;
	Ok(app)
}

/// Resolves the operator namespace once for both directions of delivery.
#[cfg(feature = "redis-queue")]
fn redis_settings() -> (String, String) {
	let endpoint = setting(
		&["QUEUE_REDIS_URL", "REDIS_URL", "DB3_NOTES_QUEUE_URL"],
		"redis://127.0.0.1:6379",
	);
	let prefix = setting(
		&["QUEUE_REDIS_PREFIX", "DB3_NOTES_QUEUE_PREFIX"],
		"platform:queue",
	);
	(endpoint, prefix)
}

/// Gives the operator the missing adapter diagnostic before any connection is opened.
#[cfg(not(feature = "redis-queue"))]
async fn redis_host(app: Arc<App>) -> DemoResult<Arc<App>> {
	let _ = app.close().await;
	Err("this Notes executable was built without the Redis queue adapter".into())
}

/// Selects the first configured setting and ignores empty environment values.
fn setting(names: &[&str], fallback: &str) -> String {
	names
		.iter()
		.filter_map(|name| std::env::var(name).ok())
		.find_map(|value| {
			let value = value.trim();
			(!value.is_empty()).then(|| value.to_owned())
		})
		.unwrap_or_else(|| fallback.into())
}

/// Formats a startup error for a trusted operator without writing submitted queue data.
fn bootstrap_error(error: Box<dyn std::error::Error + Send + Sync>) -> CommandError {
	CommandError::Execution(error.to_string())
}
