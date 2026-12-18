//! Launches web, concurrent workers and scheduling from the same demo application.

mod agent_command;
mod browser_check;
mod cache_config;
mod credit_command;
mod google;
mod intercom_command;
mod local_time_command;
mod invoice_command;
mod model_command;
mod notification_mail;
mod online_apps;
mod proxy_routes_command;
mod queue_command;
mod table_command;
mod usage_command;
#[cfg(feature = "web-push")]
mod web_push_config;

use cache_config::notes_cache;
use db3_app::ai::FileAgentStore;
use db3_app::apps::AppMaintenanceCommand;
use db3_app::cache::Cache;
use db3_app::config::Env;
use db3_app::db::MySqlSettings;
use db3_app::queue::{Cancellation, WorkerCommand};
use db3_app::security::{ensure_app_key, read_app_key, Security, SecurityError};
use db3_demo::{agent_catalog, AttachmentStorage, DemoApplication, DemoResult, RecoveryTransport, SignInSettings, WorkflowWebhooks};
use std::io::{self, Write};
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;

/// Selects initialization or the processes represented by a release profile.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Role {
	Demo,
	AgentsList,
	AgentRun,
	Handoff,
	Migrate,
	MigrateBaseline,
	CheckSchema,
	All,
	Web,
	Worker,
	NotificationOnce,
	RecoveryOnce,
	SummaryOnce,
}

impl Role {
	/// Reads one explicit role while retaining the existing local demo entry point.
	fn read() -> DemoResult<Self> {
		let mut args = std::env::args_os().skip(1);
		let argument = args.next();
		let role = match argument.as_deref().and_then(std::ffi::OsStr::to_str) {
			None if argument.is_none() => Self::Demo,
			Some("--agents-list") => Self::AgentsList,
			Some("--migrate" | "db:migrate") => {
				match args.next().as_deref() {
					None => Self::Migrate,
					Some(option) if option == "--baseline-if-matching" => Self::MigrateBaseline,
					Some(_) => return Err("use db:migrate [--baseline-if-matching]".into()),
				}
			}
			Some("db:check") => Self::CheckSchema,
			Some("--all") => Self::All,
			Some("--web") => Self::Web,
			Some("--worker") => Self::Worker,
			Some("--notification-once") => Self::NotificationOnce,
			Some("--recovery-once") => Self::RecoveryOnce,
			Some("--workspace-summary-once") => Self::SummaryOnce,
			_ => return Err("select --migrate, --all, --web, --worker, --notification-once, --recovery-once or an agent command, or start the local demo without arguments".into()),
		};
		if args.next().is_some() {
			return Err("select one Notes process role".into());
		}
		Ok(role)
	}

	/// Indicates which role opens an HTTP listener.
	fn serves_http(self) -> bool {
		matches!(self, Self::Demo | Self::All | Self::Web)
	}

	/// Indicates which role runs queue workers and schedules.
	fn processes_jobs(self) -> bool {
		matches!(self, Self::Demo | Self::All | Self::Worker)
	}
}

/// Lists static metadata directly or runs the selected app role on Tokio.
fn main() -> std::process::ExitCode {
	let command = std::env::args_os().nth(1);
	if command.as_deref() == Some(std::ffi::OsStr::new("agents:run")) {
		return agent_command::main();
	}
	if command.as_deref() == Some(std::ffi::OsStr::new("agents:history")) {
		return agent_command::history();
	}
	let result = match command.as_deref().and_then(std::ffi::OsStr::to_str) {
		Some("security:ensure-key") => prepare_application_key(),
		Some("db3-agents") => agent_instructions(),
		Some("repl" | "repl:bridge") => run_notes_repl(),
		Some("apps:make-migration") => model_command::make_app(),
		Some(command) if command.starts_with("apps:") => run_app_maintenance(),
		Some(command) if command == "queue" || command.starts_with("queue:") => queue_command::run(),
		Some("scheduler:list" | "scheduler:keep" | "scheduler:run" | "scheduler:history") => run_scheduler_console(),
		Some("notes:resolve-local-time") => local_time_command::run(),
		Some("notes:proxy-routes") => proxy_routes_command::run(),
		Some(command @ ("notes:provider-budget:reconcile" | "notes:provider-budget:recover-legacy")) => reconcile_output_budget(command),
		Some(command) if command.starts_with("notes:usage:") => usage_command::run(),
		Some("notes:intercom") => intercom_command::run(),
		Some("notes:invoices") => invoice_command::run(),
		Some("notes:credits") => credit_command::run(),
		Some("notes:browser-proxy") => run_browser_proxy(),
		Some("notes:browser-check") => browser_check::run(),
		Some("notes:handoff") if std::env::args_os().skip(2).eq([std::ffi::OsStr::new("--help")]) => {
			println!("notes:handoff OWNER NOTE [QUEUE_KEY] [--image=FILE_ID]");
			Ok(())
		}
		Some("notes:handoff-preview") if std::env::args_os().skip(2).eq([std::ffi::OsStr::new("--help")]) => {
			println!("notes:handoff-preview OWNER NOTE [--image=FILE_ID]");
			Ok(())
		}
		Some("notes:handoff" | "notes:handoff-preview") => tokio::runtime::Builder::new_multi_thread().enable_all().build()
			.map_err(Into::into).and_then(|runtime| runtime.block_on(run(Role::Handoff, None, None))),
		Some("db:schema-inspect") => table_command::inspect(),
		Some("db:make-migration") => model_command::make(),
		Some("db:model-schema") => model_command::snapshot(),
		Some("db:table-schema" | "db:table-plan") => table_command::run(),
		_ => Role::read().and_then(|role| {
			if role == Role::AgentsList {
				let mut output = io::stdout().lock();
				let catalogue = agent_catalog(&FileAgentStore::new("db3/agents"))?;
				serde_json::to_writer(&mut output, &catalogue)?;
				writeln!(output)?;
				return Ok(());
			}
			tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.build()?
				.block_on(run(role, None, None))
		}),
	};
	match result {
		Ok(()) => std::process::ExitCode::SUCCESS,
		Err(error) => {
			eprintln!("{error}");
			std::process::ExitCode::FAILURE
		}
	}
}

/// Prepares the local key without starting Notes or printing the credential.
fn prepare_application_key() -> DemoResult {
	if std::env::args_os().len() != 2 {
		return Err("use security:ensure-key".into());
	}
	let key = ensure_app_key(Path::new("."))?;
	Security::from_key(&key)?;
	writeln!(io::stdout().lock(), "Application key is configured.")?;
	Ok(())
}

/// Starts the developer console before opening any web role or provider clients.
fn run_notes_repl() -> DemoResult {
	let args: Vec<_> = std::env::args_os().skip(1).collect();
	let (command, options) = args.split_first().ok_or("a console command is required")?;
	if command == "repl" && options.len() == 1 && (options[0] == "--help" || options[0] == "-h") {
		println!("repl  Explore Notes and its models from a JavaScript terminal.");
		return Ok(());
	}
	if !options.is_empty() {
		return Err("repl takes no arguments".into());
	}
	if command == "repl" {
		return Ok(db3_app::cli::launch_script_repl()?);
	}
	let database = database_url()?;
	validate_database(&database, true)?;
	let webhooks = std::env::var("DB3_NOTES_WORKFLOW_WEBHOOKS").as_deref() == Ok("1");
	let recovery = ["DB3_NOTES_RECOVERY_OUTBOX", "DB3_NOTES_RECOVERY_PROVIDER"].iter()
		.any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
	tokio::runtime::Builder::new_current_thread().enable_all().build()?
		.block_on(async {
			DemoApplication::serve_script_console_with_cache(&database, webhooks, recovery, Some(notes_cache().await?)).await
		})
}

/// Runs the installed instruction scaffold before any runtime services are opened.
fn agent_instructions() -> DemoResult {
	let arguments = std::env::args_os()
		.skip(2)
		.map(|value| value.into_string())
		.collect::<Result<Vec<_>, _>>()
		.map_err(|_| "db3-agents arguments must be UTF-8")?;
	db3_app::cli::agent_guide::run(&std::env::current_dir()?, &arguments, io::stdout().lock())?;
	Ok(())
}

/// Runs a transport only for the caller's isolated Notes browser session.
fn run_browser_proxy() -> DemoResult {
	use db3_http_axum::browser_proxy::{BrowserProxy, BrowserProxyOptions};
	let args: Vec<_> = std::env::args_os().skip(2).collect();
	let local = args.as_slice() == [std::ffi::OsStr::new("--allow-private")];
	if !args.is_empty() && !local {
		return Err("use notes:browser-proxy [--allow-private]".into());
	}
	let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
	runtime.block_on(async {
		let proxy = BrowserProxy::start(BrowserProxyOptions { allow_private: local, ..Default::default() }).await?;
		let mut output = io::stdout().lock();
		serde_json::to_writer(&mut output, proxy.settings())?;
		writeln!(output)?;
		output.flush()?;
		drop(output);
		tokio::task::spawn_blocking(|| io::copy(&mut io::stdin().lock(), &mut io::sink())).await??;
		proxy.close().await;
		Ok(())
	})
}

/// Records the supplied provider measurement without starting models, workers or the Notes listener.
fn reconcile_output_budget(command: &str) -> DemoResult {
	let args: Vec<_> = std::env::args().skip(2).collect();
	let usage = format!("{command} HOLD_ID OUTPUT_TOKENS");
	if args.as_slice() == ["--help"] {
		println!("{usage}");
		return Ok(());
	}
	let [id, output] = args.as_slice() else {
		return Err(format!("use {usage}").into());
	};
	let output = output.parse::<u32>().ok().filter(|_| args[1].bytes().all(|b| b.is_ascii_digit()))
		.ok_or("Supply a hold ULID and a confirmed unsigned output token count.")?;
	let url = database_url()?;
	validate_database(&url, true)?;
	tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
		let database = db3_app::db::Database::connect(&url, 2).await?;
		let result = if command == "notes:provider-budget:recover-legacy" {
			db3_demo::recover_legacy_note_provider_hold(&database, id, output).await
		} else {
			db3_demo::reconcile_note_provider_hold(&database, id, output).await
		};
		database.pool().close().await;
		result
	})?;
	println!("{}", serde_json::json!({"holdId":id,"reportedTokens":output}));
	Ok(())
}

/// Executes maintenance directly without starting a Notes listener, worker or external provider.
fn run_app_maintenance() -> DemoResult {
	let arguments: Vec<String> = std::env::args().skip(1).collect();
	if arguments.as_slice() == ["apps:help"] {
		println!("{}\n{}", AppMaintenanceCommand::HELP, model_command::APP_HELP);
		return Ok(());
	}
	let command = AppMaintenanceCommand::parse(&arguments)?.ok_or("unknown app command")?;
	let database = database_url()?;
	validate_database(&database, true)?;
	let webhooks = std::env::var("DB3_NOTES_WORKFLOW_WEBHOOKS").as_deref() == Ok("1");
	let recovery = std::env::var_os("DB3_NOTES_RECOVERY_OUTBOX").is_some_and(|value| !value.is_empty())
		|| std::env::var("DB3_NOTES_RECOVERY_PROVIDER").is_ok_and(|value| !value.is_empty());
	let output = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(DemoApplication::app_maintenance(&database, webhooks, recovery, command))?;
	if !output.is_empty() {
		println!("{output}");
	}
	Ok(())
}

/// Runs the trusted operator console against explicitly configured Notes storage.
fn run_scheduler_console() -> DemoResult {
	let arguments = std::env::args_os().skip(1)
		.map(|argument| argument.into_string().map_err(|_| "scheduler arguments must be UTF-8"))
		.collect::<Result<Vec<_>, _>>()?;
	let database = database_url()?;
	validate_database(&database, true)?;
	let webhooks = std::env::var("DB3_NOTES_WORKFLOW_WEBHOOKS").as_deref() == Ok("1");
	let recovery = ["DB3_NOTES_RECOVERY_OUTBOX", "DB3_NOTES_RECOVERY_PROVIDER"]
		.iter()
		.any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
	let summary = std::env::var("DB3_NOTES_WORKSPACE_SUMMARY").as_deref() == Ok("1");
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let workflows = if webhooks { load_workflow_configuration(true).await?.1 } else { None };
			DemoApplication::scheduler_console_with_workflows(&database, workflows, recovery, summary, &arguments).await
		})
}

/// Reads the configured workflow source for the preview and durable Notes roles.
async fn load_workflow_configuration(durable: bool) -> DemoResult<(Option<Vec<u8>>, Option<WorkflowWebhooks>)> {
	match std::env::var_os("DB3_NOTES_FLOW_FILE") {
		Some(path) => WorkflowWebhooks::load_path(Path::new(&path), durable.then(workflow_environment)).await,
		None if durable => Err("durable workflow triggers require DB3_NOTES_FLOW_FILE".into()),
		None => Ok((None, None)),
	}
}

/// Prepares the seeded local demo or starts a release role from the same executable.
async fn run(role: Role, agent_command: Option<&agent_command::AgentCommand>, worker: Option<(WorkerCommand, Cancellation)>) -> DemoResult {
	let summary_enabled = std::env::var("DB3_NOTES_WORKSPACE_SUMMARY").as_deref() == Ok("1");
	if role == Role::SummaryOnce && !summary_enabled {
		return Err("configure DB3_NOTES_WORKSPACE_SUMMARY=1 to use the Notes scheduler".into());
	}
	let origin = release_origin(role)?;
	let database = database_url()?;
	validate_database(&database, origin.is_some())?;
	let directory = std::env::var_os("DB3_DEMO_DATA_ROOT")
		.map(std::path::PathBuf::from)
		.unwrap_or_else(|| std::env::temp_dir().join("db3-rust-demo"));
	let durable_workflows = std::env::var("DB3_NOTES_WORKFLOW_WEBHOOKS").as_deref() == Ok("1");
	let (workflow, hook_config) = load_workflow_configuration(durable_workflows).await?;
	let recovery_outbox = std::env::var_os("DB3_NOTES_RECOVERY_OUTBOX")
		.filter(|value| !value.is_empty())
		.map(std::path::PathBuf::from);
	let recovery_provider = std::env::var("DB3_NOTES_RECOVERY_PROVIDER").ok().filter(|value| !value.is_empty());
	let recovery_enabled = recovery_outbox.is_some() || recovery_provider.is_some();
	if recovery_outbox.is_some() && recovery_provider.is_some() {
		return Err("select a Notes recovery outbox or provider".into());
	}
	let notification_outbox = std::env::var_os("DB3_NOTES_NOTIFICATION_OUTBOX")
		.filter(|value| !value.is_empty())
		.map(std::path::PathBuf::from);
	let notification_provider = std::env::var("DB3_NOTES_NOTIFICATION_PROVIDER")
		.ok().filter(|value| !value.is_empty());
	let app_key = read_app_key(Path::new("."))?;
	let push_enabled = std::env::var("DB3_NOTES_WEB_PUSH").as_deref() == Ok("1");
	if push_enabled {
		if !cfg!(feature = "web-push") {
			return Err("Notes Web Push requires the web-push build feature".into());
		}
		Security::from_key(app_key.as_deref().ok_or(SecurityError::InvalidKey)?)?;
	}
	if recovery_enabled && origin.as_ref().is_some_and(|origin| !loopback(origin)) {
		return Err("the Notes recovery demo requires a local development host".into());
	}
	if role == Role::Migrate {
		DemoApplication::migrate(&database, hook_config.is_some(), recovery_enabled)
			.await?;
		println!("Schema ready");
		return Ok(());
	}
	if role == Role::MigrateBaseline {
		let receipt = DemoApplication::migrate_with_baseline(&database, hook_config.is_some(), recovery_enabled).await?;
		println!("{}", serde_json::to_string(&receipt)?);
		return Ok(());
	}
	if role == Role::CheckSchema {
		let report = DemoApplication::check_models(&database, hook_config.is_some(), recovery_enabled).await?;
		println!("{report}");
		return if report["matches"] == true { Ok(()) } else { Err("committed migrations and the database differ".into()) };
	}
	let listener = if role.serves_http() {
		Some(listen(origin.is_some()).await?)
	} else {
		None
	};
	if recovery_provider.is_some() && listener.as_ref().is_some_and(|listener| {
		listener.local_addr().is_ok_and(|address| !address.ip().is_loopback())
	}) {
		return Err("the Notes recovery mail demo requires a loopback listener".into());
	}
	if (notification_outbox.is_some() || notification_provider.is_some()) && (
		origin.as_ref().is_some_and(|origin| !loopback(origin))
		|| listener.as_ref().is_some_and(|listener| listener.local_addr().is_ok_and(|addr| !addr.ip().is_loopback()))
	) {
		return Err("the Notes notification demo requires a local development host".into());
	}
	let files = AttachmentStorage::from_environment(&directory.join("files")).await?;
	let recovery = if let Some(provider) = recovery_provider {
		let (sender, from) = notification_mail::open_loopback_mail(&provider)?;
		let cipher = Security::from_key(app_key.as_deref().ok_or(SecurityError::InvalidKey)?)?;
		let browser = match (&origin, &listener) {
			(Some(origin), _) => origin.clone(),
			(None, Some(listener)) => url::Url::parse(&format!("http://{}", listener.local_addr()?))?,
			(None, None) => return Err("a separate Notes recovery worker needs APP_ORIGIN for its email links".into()),
		};
		Some(RecoveryTransport::mail(provider, sender, from, cipher, &browser)?)
	} else {
		recovery_outbox.map(RecoveryTransport::file)
	};
	let google = listener.as_ref().map(|listener| google::options(origin.as_ref(), listener.local_addr()?)).transpose()?.flatten();
	let startup = NotesStartup {
		database, directory, hook_config, recovery, files, summary_enabled,
		sign_in: SignInSettings { google, app_key },
		notification_outbox, notification_provider, push_enabled, origin, workflow,
		attention_enabled: std::env::var("DB3_NOTES_AGENT_ATTENTION").as_deref() == Ok("1"),
	};
	if role == Role::Web && std::env::var("APPS_MANAGE_ONLINE").as_deref() == Ok("true") {
		return online_apps::serve(startup, listener.ok_or("online management requires an HTTP listener")?).await;
	}
	let application = startup.start(role).await?;
	let result = if let Some((command, stop)) = worker {
		queue_command::run_worker(&application, command, stop).await
	} else if role == Role::NotificationOnce {
		application.work_notification_once().await
	} else if role == Role::RecoveryOnce {
		application.work_recovery_once().await
	} else if role == Role::SummaryOnce {
		application.work_workspace_summary_once().await
	} else if role == Role::Handoff {
		run_note_handoff(&application).await
	} else if let Some(command) = agent_command {
		command.execute(&application).await
	} else {
		run_roles(
			role,
			&application,
			listener,
			startup.origin,
			startup.workflow.as_deref(),
		)
		.await
	};
	let closed = application.close().await;
	result?;
	closed
}

/// Executes one explicit handoff command using the initialized app without opening an HTTP listener.
async fn run_note_handoff(application: &DemoApplication) -> DemoResult {
	let mut args: Vec<_> = std::env::args_os().skip(2).map(|argument| argument.into_string())
		.collect::<Result<_, _>>().map_err(|_| "handoff arguments must be UTF-8")?;
	let preview = std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("notes:handoff-preview"));
	let image = args.last().and_then(|arg| arg.strip_prefix("--image=")).map(str::to_owned);
	if image.is_some() {
		args.pop();
	}
	let result = match (preview, args.as_slice()) {
		(true, [owner, note]) => application.preview_note_handoff_with_image(owner, note, image.as_deref()).await?,
		(true, _) => return Err("use notes:handoff-preview OWNER NOTE [--image=FILE_ID]".into()),
		(false, [owner, note]) => application.note_handoff_with_image(owner, note, None, image.as_deref()).await?,
		(false, [owner, note, key]) => application.note_handoff_with_image(owner, note, Some(key), image.as_deref()).await?,
		(false, _) => return Err("use notes:handoff OWNER NOTE [QUEUE_KEY] [--image=FILE_ID]".into()),
	};
	let mut output = io::stdout().lock();
	serde_json::to_writer(&mut output, &result)?;
	writeln!(output)?;
	Ok(())
}

/// Retains the validated settings shared by initial startup and replacement web generations.
struct NotesStartup {
	database: String,
	directory: std::path::PathBuf,
	hook_config: Option<WorkflowWebhooks>,
	recovery: Option<RecoveryTransport>,
	files: AttachmentStorage,
	summary_enabled: bool,
	sign_in: SignInSettings,
	notification_outbox: Option<std::path::PathBuf>,
	notification_provider: Option<String>,
	push_enabled: bool,
	attention_enabled: bool,
	origin: Option<url::Url>,
	workflow: Option<Vec<u8>>,
}

impl NotesStartup {
	/// Builds Notes from the admitted release and reapplies the configured host providers.
	async fn start(&self, role: Role) -> DemoResult<Arc<DemoApplication>> {
		let mut application = DemoApplication::start_with_settings(
			&self.database, &self.directory, self.hook_config.clone(), self.recovery.clone(),
			self.files.clone(), role == Role::Demo, self.sign_in.clone(),
		).await?;
		if let Err(error) = self.configure(&mut application).await {
			application.close().await?;
			return Err(error);
		}
		Ok(Arc::new(application))
	}

	/// Applies the runtime-specific integrations after installation has been verified.
	async fn configure(&self, application: &mut DemoApplication) -> DemoResult {
		if self.sign_in.app_key.is_some() {
			application.services.auth.set_two_factor_security(application.host.security()?)?;
		}
		if std::env::var("DB3_NOTES_PASSKEYS").as_deref() == Ok("1") {
			#[cfg(feature = "passkeys")]
			{
				let origin = self.origin.as_ref().ok_or("Notes passkeys require APP_ORIGIN")?;
				application.services.auth.set_passkey_security(db3_app::auth::PasskeySettings {
					name: "db3 Notes".into(), origin: origin.origin().ascii_serialization(),
				}, application.host.security()?)?;
			}
			#[cfg(not(feature = "passkeys"))]
			return Err("Notes passkeys require the passkeys build feature".into());
		}
		if self.summary_enabled {
			application.enable_workspace_summary()?;
		}
		let sender = notification_mail::sender(self.notification_outbox.as_deref(), self.notification_provider.as_deref()).await?;
		if self.push_enabled {
			#[cfg(feature = "web-push")]
			web_push_config::configure(application, self.origin.as_ref(), sender).await?;
			#[cfg(not(feature = "web-push"))]
			return Err("Notes Web Push requires the web-push build feature".into());
		} else if let Some(sender) = sender {
			application.configure_notification_mail(sender)?;
		}
		if self.attention_enabled {
			application.enable_agent_attention(self.origin.clone())?;
		}
		Ok(())
	}
}

/// Attaches shared services and lets a finite worker settle work without a remote relay target.
fn configure_role(
	application: &DemoApplication,
	role: Role,
	cache: Option<Arc<Cache>>,
	worker_once: bool,
) -> DemoResult {
	if let Some(cache) = cache {
		application
			.host
			.provide(cache)
			.map_err(std::io::Error::other)?;
	}
	let relay_token = std::env::var("DB3_NOTES_REALTIME_TOKEN").unwrap_or_default();
	let relay_url = std::env::var("DB3_NOTES_REALTIME_URL").unwrap_or_default();
	let (relay_token, relay_url) = (relay_token.trim(), relay_url.trim());
	if !relay_token.is_empty() || !relay_url.is_empty() {
		if role == Role::Worker && relay_url.is_empty() {
			if worker_once {
				return Ok(());
			}
			return Err("the Notes worker relay requires DB3_NOTES_REALTIME_URL".into());
		}
		application.configure_realtime_relay(relay_token, (role == Role::Worker).then_some(relay_url))?;
	}
	Ok(())
}

/// Builds the Notes router and its configured browser and machine connections.
fn web_routes(application: &DemoApplication, origin: &str, workflow: Option<&[u8]>, administrator: Option<&online_apps::Administrator>) -> DemoResult<db3_app::http::Router> {
	let mut routes = application.router_with_workflow(origin, workflow)?;
	online_apps::mount_catalogue(&mut routes, application, administrator)?;
	application.mount_workflow_designer(
		&mut routes,
		origin,
		&std::env::var("APP_ADMIN_USER_ID").unwrap_or_default(),
		&std::env::var("APP_ADMIN_EMAIL").unwrap_or_default(),
	)?;
	if let Some(grant) = std::env::var_os("DB3_NOTES_MACHINE_GRANT_FILE").filter(|value| !value.is_empty()) {
		application.mount_machine_socket(&mut routes, grant.into())?;
	}
	Ok(routes)
}

/// Fails clearly when a configured preview queue has no linked adapter.
#[cfg(not(feature = "redis-queue"))]
fn reject_unlinked_preview_queue() -> DemoResult {
	if ["DB3_NOTES_QUEUE_URL", "DB3_NOTES_QUEUE_PREFIX"]
		.iter()
		.any(|name| std::env::var(name).is_ok_and(|value| !value.trim().is_empty()))
	{
		return Err("this Notes executable was built without the Redis queue adapter".into());
	}
	Ok(())
}

/// Wires role-specific services and drains them before releasing the application session.
async fn run_roles(
	role: Role,
	application: &Arc<DemoApplication>,
	listener: Option<TcpListener>,
	origin: Option<url::Url>,
	workflow: Option<&[u8]>,
) -> DemoResult {
	configure_role(application, role, Some(notes_cache().await?), false)?;
	let names = std::env::var("DB3_NOTES_WORKER_POOLS").unwrap_or_default();
	let named_pools = if role.processes_jobs() && !names.trim().is_empty() {
		if queue_command::driver() != "database" {
			return Err("embedded Notes worker pools require the database queue".into());
		}
		Some(WorkerCommand::for_named_pools(names.trim(), &queue_command::worker_pools())?)
	} else {
		None
	};
	let mut web = if let Some(listener) = listener {
		let origin = match origin {
			Some(origin) => origin.origin().ascii_serialization(),
			None => format!("http://{}", listener.local_addr()?),
		};
		let routes = web_routes(application, &origin, workflow, None)?;
		Some((listener, origin, routes))
	} else {
		None
	};
	#[cfg(feature = "redis-queue")]
	let previews = db3_demo::NotePreviews::open_configured(Arc::clone(&application.services)).await?;
	#[cfg(feature = "redis-queue")]
	if let (Some(previews), Some((_, origin, routes))) = (&previews, web.as_mut()) {
		previews.mount(routes, origin)?;
	}
	#[cfg(not(feature = "redis-queue"))]
	reject_unlinked_preview_queue()?;
	let stop = Cancellation::new();
	let signal_app = Arc::clone(application);
	let signal_stop = stop.clone();
	let signal = tokio::spawn(async move {
		let _ = shutdown_signal().await;
		signal_stop.cancel();
		signal_app.close_sockets().await;
	});
	if let Some((_, origin, _)) = &web {
		println!(
			"db3 Rust demo ready at {origin} ({})",
			application.services.ai_mode
		);
	} else {
		println!("db3 Rust Notes worker ready");
	}
	let worker = async {
		if !role.processes_jobs() {
			return Ok(());
		}
		let result = match named_pools {
			Some(command) => application.work_console(command, stop.clone()).await,
			None => application.work(stop.clone()).await,
		};
		stop.cancel();
		application.close_sockets().await;
		result
	};
	let scheduler = async {
		if !role.processes_jobs() {
			return Ok(());
		}
		let result = application.schedule(stop.clone()).await;
		stop.cancel();
		application.close_sockets().await;
		result
	};
	let web = async {
		let Some((listener, _, routes)) = web.take() else {
			return Ok(());
		};
		let result = db3_http_axum::serve(
			listener,
			Arc::clone(&application.host),
			routes,
			db3_demo::NOTES_BODY_LIMIT,
			stop.clone(),
		)
		.await;
		stop.cancel();
		application.close_sockets().await;
		result
	};
	let preview_worker = async {
		#[cfg(feature = "redis-queue")]
		if let Some(previews) = previews.as_ref().filter(|_| role.processes_jobs()) {
			if let Err(error) = previews.run(&stop).await {
				stop.cancel();
				application.close_sockets().await;
				return Err(error);
			}
		}
		Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
	};
	let (work, scheduled, web, preview_work) = tokio::join!(worker, scheduler, web, preview_worker);
	signal.abort();
	let _ = signal.await;
	#[cfg(feature = "redis-queue")]
	if let Some(previews) = &previews {
		previews.close().await;
	}
	work?;
	scheduled?;
	web?;
	preview_work?;
	Ok(())
}

/// Resolves the public or private browser origin independently from the listener.
fn release_origin(role: Role) -> DemoResult<Option<url::Url>> {
	if role == Role::Demo {
		return Ok(None);
	}
	let Some(value) = std::env::var_os("APP_ORIGIN") else {
		return Ok(None);
	};
	let invalid =
		"APP_ORIGIN must be an HTTP or HTTPS origin without credentials, a path, query or fragment";
	let origin = url::Url::parse(value.to_str().ok_or(invalid)?).map_err(|_| invalid)?;
	if !matches!(origin.scheme(), "http" | "https")
		|| !origin.has_host()
		|| !origin.username().is_empty()
		|| origin.password().is_some()
		|| origin.path() != "/"
		|| origin.query().is_some()
		|| origin.fragment().is_some()
	{
		return Err(invalid.into());
	}
	Ok(Some(origin))
}

/// Recognizes the local addresses accepted by the seeded demo and recovery fixture.
fn loopback(endpoint: &url::Url) -> bool {
	matches!(
		endpoint.host_str(),
		Some("127.0.0.1" | "localhost" | "[::1]")
	)
}

/// Requires a real database name and confines seeded or implicit demo roles to local schemas.
fn validate_database(connection: &str, explicit_release: bool) -> DemoResult {
	let endpoint = url::Url::parse(connection).map_err(|_| "invalid Notes database URL")?;
	if !matches!(endpoint.scheme(), "mysql" | "mariadb")
		|| !endpoint.has_host()
		|| endpoint.path().trim_matches('/').is_empty()
	{
		return Err("configure a named MariaDB database for Notes".into());
	}
	if !explicit_release
		&& (!loopback(&endpoint) || !endpoint.path().starts_with("/db3_rust_demo_"))
	{
		return Err("the demo requires a dedicated local db3_rust_demo_ database".into());
	}
	Ok(())
}

/// Binds Cloud's assigned listener for releases or the established loopback port for the demo.
async fn listen(explicit_release: bool) -> DemoResult<TcpListener> {
	let configured_host = if explicit_release {
		std::env::var("HOST").ok()
	} else {
		None
	};
	let host = configured_host
		.as_deref()
		.filter(|host| !host.is_empty())
		.unwrap_or("127.0.0.1");
	let port = if explicit_release {
		std::env::var("PORT")
	} else {
		std::env::var("DB3_DEMO_PORT").or_else(|_| std::env::var("PORT"))
	};
	let port = port
		.ok()
		.map(|port| port.parse::<u16>())
		.transpose()?
		.unwrap_or(3002);
	Ok(TcpListener::bind((host, port)).await?)
}

/// Reads explicit credentials or Cloud's process environment without embedding them in commands.
fn database_url() -> DemoResult<String> {
	let explicit = std::env::var("DB3_DEMO_DATABASE_URL").ok().filter(|value| !value.trim().is_empty());
	let settings = MySqlSettings::with_overrides(&Env::process(), explicit.as_deref(), None)?;
	Ok(settings.url().to_string())
}

/// Reads the settings available to the app-owned Notes workflow.
fn workflow_environment() -> std::collections::BTreeMap<String, String> {
	std::env::vars_os()
		.filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
		.collect()
}

/// Converts console interruption and deployment termination into cooperative cancellation.
#[cfg(unix)]
async fn shutdown_signal() -> std::io::Result<()> {
	let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
	tokio::select! {result=tokio::signal::ctrl_c()=>result,_=terminate.recv()=>Ok(())}
}
/// Supports console interruption on platforms without Unix signal handling.
#[cfg(not(unix))]
async fn shutdown_signal() -> std::io::Result<()> {
	tokio::signal::ctrl_c().await
}
