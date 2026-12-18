//! One complete reusable feature app exercising the framework's service contracts.

mod ai_connections;
mod ai_provider;
mod account_merge;
mod account_merge_proof;
mod account_preferences;
mod packaged_apps;
mod review_labels;
mod script_console;
mod script_storage;
mod agent_catalog;
mod note_file_editor;
mod workspace_command;
#[cfg(feature = "image-processing")]
mod workspace_image;
pub use agent_catalog::{agent_catalog, note_review_spec, NoteWordCount};
mod attachment_routes;
mod page_capture;
mod attachment_storage;
mod note_files;
pub use attachment_storage::AttachmentStorage;
mod conversations;
mod queued_note_agent;
mod handoff;
mod designed_tables;
mod note_generation;
mod semantic_search;
mod output_budget;
mod note_allowance;
pub use note_allowance::{configured_credit_payments, notes_stripe_api};
mod note_billing_webhook;
pub use note_billing_webhook::{plan_started_file, with_plan_started_file};

/// Default request bytes for ordinary Notes routes and both web launch modes.
pub const NOTES_BODY_LIMIT: usize = 96 * 1024;
pub use output_budget::{reconcile_note_provider_hold, recover_legacy_note_provider_hold};
mod notes_stats;
mod note_machine;
mod note_inbox;
mod note_import;
mod note_notifications;
mod log_destinations;
mod note_attention;
#[cfg(feature = "web-push")]
mod note_push;
mod note_routes;
mod note_listing;
mod note_overview;
mod note_page;
mod guide;
mod feature_clients;
mod rooms;
mod realtime_relay;
#[cfg(feature = "redis-queue")]
mod note_previews;
#[cfg(feature = "redis-queue")]
pub use note_previews::NotePreviews;
mod provider_routes;
mod password_policy;
mod session_routes;
mod two_factor_routes;
#[cfg(feature = "passkeys")]
mod passkey_routes;
mod recovery_delivery;
mod recovery_mail;
pub use recovery_delivery::RecoveryTransport;
mod database_backup;
mod routes;
mod schema;
mod security_review;
mod scheduler_console;
mod sql_worker;
mod workflow;
mod workflow_designer;
mod workspace_summary;
mod workspace_files;
mod workspace_file_assistant;
mod workspace_run_activity;
mod workspace_download;
mod workspace_disk_upload;
mod workspace_integration;
mod workspace_memo_assistant;
mod workspace_memo_input;
mod workspace_upload;
mod workspaces;
mod workspace_api;
pub use workflow::WorkflowWebhooks;
use db3_app::ai::{
	Agent, AgentCredits, AgentOptions, Ai, AiOptions, AiStore, CallContext, ProviderSelection, TextInput,
};
use db3_app::apps::*;
use db3_app::auth::{Auth, GoogleAuthProvider, GoogleOptions, Identity, TokenOptions};
use db3_app::db::{Database, Model, Value as FieldValue};
use db3_app::flows::*;
use db3_app::flows::graph::{flow_form_routes, flow_webhook_routes, DurableGraph, GraphFormHost};
use db3_app::in_app::{InApp, InAppMessage, InAppOptions, InboxQuery};
use db3_app::logging::{HttpExchangeMonitor, HttpExchangeOptions, Level, Log};
use db3_app::mail::{Mail, MailMessage};
use db3_app::media::Media;
use db3_app::notifications::{Notification, NotificationChannel, Notifications, Recipient};
use db3_app::notifications::FOLLOW_UP_QUEUE;
use db3_app::queue::{Cancellation, JobContext, JobOutcome, Queue, Worker, WorkerOptions};
use db3_app::scheduler::QueuedScheduler;
use db3_app::{App, AppOptions};
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

/// Application boundary error, retaining typed provider errors only inside the host.
pub type DemoResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
/// Services owned by the reusable demo app rather than global process state.
pub struct DemoServices {
	notification_delivery: OnceLock<note_notifications::ConfiguredDelivery>,
	workspace_integration: Option<workspace_integration::WorkspaceIntegration>,
	pub database: Database,
	pub model: Arc<Model>,
	pub auth: Arc<Auth>,
	pub inbox: Arc<InApp>,
	pub media: Arc<Media>,
	notes_disk: String,
	notes_uploads: db3_app::media::ResumableUploads,
	pub ai: Arc<Ai>,
	summary_providers: Option<ProviderSelection>,
	assistant_providers: Option<ProviderSelection>,
	assistant_skills: Vec<db3_app::ai::AgentSkill>,
	assistant_credits: Option<Arc<AgentCredits>>,
	account_allowance: bool,
	web_search_max_calls: Option<u8>,
	file_search: Option<db3_app::ai::HostedTool>,
	past_conversations: u32,
	pub agent: Arc<Agent>,
	pub notifications: Arc<Notifications>,
	pub flows: Arc<Flows>,
	pub flow_id: String,
	pub ai_mode: String,
	pub directory: PathBuf,
	pub log: Arc<Log>,
	pub changed: tokio::sync::broadcast::Sender<Value>,
	pub runtime: OnceLock<Weak<RuntimeSession>>,
	pub sockets: OnceLock<Arc<db3_app::websocket::WebSockets>>,
	realtime_relay: OnceLock<realtime_relay::NotesRealtimeRelay>,
}
/// A committed note creation observed through the framework asynchronous event service.
struct NoteCreated {
	user: String,
	id: String,
	title: String,
}
/// The notification template is pure application code; framework services own delivery.
struct NoteNotification {
	id: String,
	title: String,
	body: String,
}
impl Notification for NoteNotification {
	/// Names a stable business occurrence family.
	fn kind(&self) -> &str {
		"demo.note.updated"
	}
	/// Uses durable inbox and local mail preview providers without external delivery.
	fn via(&self, _user: &Identity) -> Vec<NotificationChannel> {
		vec![NotificationChannel::InApp, NotificationChannel::Mail]
	}
	/// Deduplicates retries of the same committed note occurrence.
	fn key(&self, _user: &Identity) -> Option<String> {
		Some(self.id.clone())
	}
	/// Renders recipient-facing inbox content.
	fn to_in_app(&self, _user: &Identity) -> Option<InAppMessage> {
		Some(InAppMessage {
			title: self.title.clone(),
			body: self.body.clone(),
			..Default::default()
		})
	}
	/// Renders provider-neutral local mail preview content.
	fn to_mail(&self, user: &Identity) -> Option<MailMessage> {
		Some(MailMessage {
			to: vec![db3_app::mail::MailAddress::Address(user.email.clone())],
			subject: self.title.clone(),
			text: Some(self.body.clone()),
			..Default::default()
		})
	}
}
/// Startup credentials selected by the Notes host before it opens the runtime.
#[derive(Clone, Default)]
pub struct SignInSettings {
	/// Trusted Google audiences, if this deployment enables Google sign-in.
	pub google: Option<GoogleOptions>,
	/// Application-owned key shared by web and worker processes.
	pub app_key: Option<String>,
}

/// Shared web/worker/scheduler composition with an explicitly installed app runtime.
pub struct DemoApplication {
	pub host: Arc<App>,
	pub runtime: Arc<RuntimeSession>,
	/// The compiled catalogue and database used to admit this Notes runtime.
	pub manager: Arc<AppManager>,
	/// Enables the one-click demo account in the seeded local launcher.
	#[cfg(feature = "vue-ssr")]
	pub(crate) demo_login: bool,
	google_client_id: Option<String>,
	pub services: Arc<DemoServices>,
	webhooks: Option<Arc<DurableGraph>>,
	workflow_files: Option<db3_app::flows::graph::FileGraphDefinitionStore>,
	queued_notes: Arc<db3_app::ai::QueuedAgents>,
	recovery_enabled: bool,
	recovery_provider: Option<String>,
	workspace_summary: Option<Arc<QueuedScheduler>>,
}
impl DemoApplication {
	/// Installed job name selecting the retained workspace summary in operator commands.
	pub const RECORDED_SUMMARY_JOB: &'static str = workspace_summary::RECORDED_KIND;

	/// Initializes an explicitly supplied isolated demo database and application data directory.
	pub async fn create(database_url: &str, directory: impl AsRef<Path>) -> DemoResult<Self> {
		Self::create_configured(database_url, directory.as_ref(), None, None, None).await
	}

	/// Creates the demo with an authorized webhook graph and its durable worker.
	pub async fn create_with_webhooks(
		database_url: &str,
		directory: impl AsRef<Path>,
		webhooks: WorkflowWebhooks,
	) -> DemoResult<Self> {
		Self::create_configured(database_url, directory.as_ref(), Some(webhooks), None, None).await
	}

	/// Hosts the complete demo with an explicitly supplied provider boundary.
	pub async fn create_with_provider(
		database_url: &str,
		directory: impl AsRef<Path>,
		provider: Arc<dyn db3_app::ai::Provider>,
	) -> DemoResult<Self> {
		Self::create_configured(database_url, directory.as_ref(), None, Some(provider), None).await
	}

	/// Shares the selected local demo features across web, scheduling and worker roles.
	pub async fn create_configured(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		provider: Option<Arc<dyn db3_app::ai::Provider>>,
		recovery_outbox: Option<&Path>,
	) -> DemoResult<Self> {
		let storage = AttachmentStorage::open(&directory.join("files"), None, None).await?;
		Self::create_with_attachment_storage(database_url, directory, webhooks, provider, recovery_outbox, storage).await
	}

	/// Boots Notes with stable named disks configured by its process host.
	pub async fn create_with_attachment_storage(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		provider: Option<Arc<dyn db3_app::ai::Provider>>,
		recovery_outbox: Option<&Path>,
		files: AttachmentStorage,
	) -> DemoResult<Self> {
		let recovery = recovery_outbox.map(RecoveryTransport::file);
		Self::assemble(database_url, directory, webhooks, provider, recovery, files, true, SignInSettings::default()).await
	}

	/// Applies the Notes schema in its own maintenance process before admitting runtime roles.
	pub async fn migrate(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult {
		schema::migrate(database_url, webhooks, recovery, false).await.map(|_| ())
	}

	/// Runs explicit Notes adoption when its reviewed model and authored schema match.
	pub async fn migrate_with_baseline(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult<Value> {
		Ok(serde_json::to_value(schema::migrate(database_url, webhooks, recovery, true).await?)?)
	}

	/// Inspects the model schema used by Notes' web and worker roles.
	pub fn model_snapshot() -> DemoResult<db3_app::db::migrations::SchemaSnapshot> {
		schema::model_schema(&schema::model()?)
	}

	/// Opens the same model migration source used by Notes release and runtime admission.
	pub fn model_migration_source() -> DemoResult<db3_app::db::migrations::ModelMigrationSource> {
		schema::model_migration_source()
	}

	/// Generates source for a local Notes feature before preparing any database or providers.
	pub fn make_app_migration(
		id: &str,
		options: db3_app::db::migrations::MakeModelMigrationOptions<'_>,
	) -> DemoResult<db3_app::db::migrations::MakeModelMigrationResult> {
		Ok(db3_app::apps::make_app_migration(std::path::Path::new("."), &workspaces::local_features()?, id, options)?)
	}

	/// Compares the installed Notes schema and ledger to the compiled release.
	pub async fn check_models(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult<serde_json::Value> {
		schema::check_models(database_url, webhooks, recovery).await
	}

	/// Opens the verified Notes job catalogue for a queue producer, without loading external providers.
	pub async fn queue_console_app(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult<Arc<App>> {
		schema::queue_console_app(database_url, webhooks, recovery).await
	}

	/// Queues a recorded Notes workspace summary through the prepared application host.
	pub async fn record_workspace_summary(app: &App) -> DemoResult<serde_json::Value> {
		workspace_summary::record(app).await
	}

	/// Queues the operator's count check and its dependent summary through the prepared host.
	pub async fn chain_workspace_summary(app: &App, expected: u64) -> DemoResult<serde_json::Value> {
		workspace_summary::chain(app, expected).await
	}

	/// Queues the count check and summary as independent work through the prepared host.
	pub async fn batch_workspace_summary(app: &App, expected: u64) -> DemoResult<serde_json::Value> {
		workspace_summary::batch(app, expected).await
	}

	/// Runs a validated maintenance command using the same compiled Notes catalogue as the runtime.
	pub async fn app_maintenance(
		database_url: &str,
		webhooks: bool,
		recovery: bool,
		command: AppMaintenanceCommand<'_>,
	) -> DemoResult<String> {
		let designs = designed_tables::DesignedTables::load()?;
		let catalogue = workspaces::catalogue(schema::definition(schema::model()?, webhooks, recovery)?, &designs)?;
		let database = Database::connect(database_url, 2).await?;
		let manager = AppManager::new(database.clone(), catalogue);
		let result: DemoResult<String> = match command {
			AppMaintenanceCommand::List => async {
				Ok(serde_json::to_string(&Self::feature_inventory(manager.describe().await?))?)
			}.await,
			command => command.execute(&manager).await.map_err(Into::into),
		};
		database.pool().close().await;
		result
	}

	/// Selects the Notes feature catalogue, where the core host is always implicit.
	pub fn feature_inventory(mut items: Vec<db3_app::apps::AppInventory>) -> Vec<db3_app::apps::AppInventory> {
		items.retain(|item| item.metadata.manifest.id != "demo");
		items
	}

	/// Opens runtime roles against a prepared schema without adding demo credentials.
	pub async fn start_prepared(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		recovery_outbox: Option<&Path>,
		files: AttachmentStorage,
	) -> DemoResult<Self> {
		let recovery = recovery_outbox.map(RecoveryTransport::file);
		Self::start_with_recovery_transport(database_url, directory, webhooks, recovery, files, false).await
	}

	/// Starts an installed or local demo runtime with the host's selected private recovery transport.
	pub async fn start_with_recovery_transport(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		recovery: Option<RecoveryTransport>,
		files: AttachmentStorage,
		initialize_demo: bool,
	) -> DemoResult<Self> {
		Self::start_with_sign_in(database_url, directory, webhooks, recovery, files, initialize_demo, None).await
	}

	/// Starts Notes with its password policy and optional trusted Google audiences.
	pub async fn start_with_sign_in(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		recovery: Option<RecoveryTransport>,
		files: AttachmentStorage,
		initialize_demo: bool,
		google: Option<GoogleOptions>,
	) -> DemoResult<Self> {
		Self::start_with_settings(database_url, directory, webhooks, recovery, files, initialize_demo, SignInSettings {
			google, app_key: None,
		}).await
	}

	/// Starts Notes with credentials explicitly resolved at the application boundary.
	pub async fn start_with_settings(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		recovery: Option<RecoveryTransport>,
		files: AttachmentStorage,
		initialize_demo: bool,
		settings: SignInSettings,
	) -> DemoResult<Self> {
		Self::assemble(database_url, directory, webhooks, None, recovery, files, initialize_demo, settings).await
	}

	/// Composes the same routes and workers for local initialization and prepared runtime roles.
	async fn assemble(
		database_url: &str,
		directory: &Path,
		webhooks: Option<WorkflowWebhooks>,
		provider: Option<Arc<dyn db3_app::ai::Provider>>,
		recovery: Option<RecoveryTransport>,
		files: AttachmentStorage,
		initialize_demo: bool,
		settings: SignInSettings,
	) -> DemoResult<Self> {
		let SignInSettings { google, app_key } = settings;
		let designs = designed_tables::DesignedTables::load()?;
		let recovery_enabled = recovery.is_some();
		let recovery_provider = recovery.as_ref().and_then(RecoveryTransport::provider).map(str::to_owned);
		let directory = directory.to_path_buf();
		tokio::fs::create_dir_all(&directory).await?;
		let upload_directory = std::env::var_os("DB3_NOTES_UPLOAD_DIRECTORY")
			.filter(|value| !value.is_empty())
			.map(PathBuf::from)
			.unwrap_or_else(|| directory.join("resumable-uploads"));
		let notes_uploads = db3_app::media::ResumableUploads::open(upload_directory, Default::default()).await?;
		let host = Arc::new(App::new(AppOptions {
			directory: Some(directory.clone()),
			config_values: Some(json!({"notes": {"attachmentMaxBytes": attachment_routes::raw_attachment_limit()?}})),
			database_url: Some(database_url.into()),
			security_key: app_key,
			..Default::default()
		})?);
		let database = host.db().await?.as_ref().clone();
		database_backup::configure(&database);
		let health_database = database.clone();
		host.health().register_async("database", move || {
			let database = health_database.clone();
			async move {
				sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(database.executor()).await
					.map(|_| db3_app::health::Status::Healthy)
					.map_err(|_| "Notes database is unavailable.".into())
			}
		})?;
		let google_client_id = google.as_ref().and_then(|options| {
			options.client_ids.iter().map(|id| id.trim()).find(|id| !id.is_empty()).map(str::to_owned)
		});
		let auth = Arc::new(password_policy::create_auth(database.clone(), host.passwords(), google)?);
		let inbox_hooks = Arc::new(note_inbox::Hooks::default());
		let inbox = Arc::new(InApp::new(Arc::clone(&auth), InAppOptions {
			policy: Some(inbox_hooks.clone()), changed: Some(inbox_hooks.clone()),
		}));
		let (updates, updates_receiver) = tokio::sync::broadcast::channel(64);
		let ai_store = Arc::new(AiStore::new(database.clone()).with_observer(Arc::new(move |update| {
			let _ = updates.send(update);
		})));
		if initialize_demo {
			schema::install_services(&database, &auth, &inbox, &ai_store, webhooks.is_some(), recovery_enabled).await?;
		}
		let mail = Arc::new(Mail::file(directory.join("mail")));
		let notifications = Arc::new(Notifications::new(
			Arc::clone(&auth),
			Arc::clone(&inbox),
			Arc::clone(&mail),
		));
		let storage = files.storage;
		let mut variant_options = db3_app::media::ImageVariantOptions::default();
		if let Some(disk) = std::env::var("DB3_NOTES_IMAGE_CACHE_DISK").ok().filter(|value| !value.trim().is_empty()) {
			variant_options.cache_disk = Some(disk.trim().to_owned());
		}
		if let Some(prefix) = std::env::var("DB3_NOTES_IMAGE_CACHE_PREFIX").ok().filter(|value| !value.trim().is_empty()) {
			variant_options.cache_prefix = prefix.trim().to_owned();
		}
		let media = Arc::new(
			Media::with_disk_lookup(database.clone(), storage.clone()).with_image_variant_cache(variant_options)?,
		);
		let log = log_destinations::configure(&host, &directory).await?;
		let monitor = HttpExchangeMonitor::new(HttpExchangeOptions {
			exclude: Some(Arc::new(private_log_exchange)),
			..Default::default()
		}).with_request_bodies().with_hidden_request_body_logs();
		host.provide(Arc::new(monitor)).map_err(std::io::Error::other)?;
		let live = provider.is_none() && std::env::var("DB3_DEMO_AI_MODE").ok().as_deref() == Some("live");
		let summary_providers = ai_connections::feature_selection("DB3_NOTES_SUMMARY_PROVIDERS")?;
		let assistant_providers = ai_connections::feature_selection("DB3_NOTES_ASSISTANT_PROVIDERS")?;
		let assistant_skills = conversations::configured_skills()?;
		let web_search_max_calls = conversations::configured_search()?;
		let file_search = conversations::configured_file_search()?;
		let past_conversations = conversations::configured_past_conversations()?;
		let connections = if let Some(provider) = provider {
			ai_connections::AiConnections { providers: vec![provider], defaults: None, auxiliary: None }
		} else if live {
			ai_connections::configured(&database, [summary_providers.as_ref(), assistant_providers.as_ref()])?
		} else {
			ai_connections::AiConnections { providers: vec![Arc::new(ai_provider::DemoProvider)], defaults: None, auxiliary: None }
		};
		let account_allowance = note_allowance::enabled();
		let credit_service = note_allowance::wallet_credits(&database)?;
		let ai = Arc::new(Ai::new(AiOptions {
			providers: connections.providers,
			provider_selection: connections.defaults,
			auxiliary_provider: connections.auxiliary,
			allowance: credit_service.as_ref().filter(|_| account_allowance).map(|credits| {
				Arc::new(note_allowance::NoteAccountAllowance(credits.clone())) as Arc<dyn db3_app::ai::Allowance>
			}),
			store: Some(ai_store),
			max_concurrent: 8,
			..Default::default()
		})?);
		let model = schema::model()?;
		let agent=Arc::new(Agent::new(Arc::clone(&ai),"workspace","Help the user understand their notes. Use workspace_notes before answering questions about this workspace.",vec![Arc::new(ai_provider::NotesTool{model:Arc::clone(&model),database:database.clone()})],AgentOptions::default())?);
		let (flow_id, flows) = create_flows(&database, &directory).await?;
		let (changed, _) = tokio::sync::broadcast::channel(128);
		let services = Arc::new(DemoServices {
			notification_delivery: OnceLock::new(),
			workspace_integration: host.security().ok().map(workspace_integration::WorkspaceIntegration::new).transpose()?,
			database: database.clone(),
			model,
			auth,
			inbox,
			media,
			notes_disk: files.write_disk,
			notes_uploads,
			ai,
			summary_providers,
			assistant_providers,
			assistant_skills,
			assistant_credits: conversations::configured_credits(credit_service.as_ref())?,
			account_allowance,
			web_search_max_calls,
			file_search,
			past_conversations,
			agent,
			notifications,
			flows,
			flow_id,
			ai_mode: if live {
				"Live provider".into()
			} else {
				"Demo provider".into()
			},
			directory,
			log: Arc::clone(&log),
			changed,
			runtime: OnceLock::new(),
			sockets: OnceLock::new(),
			realtime_relay: OnceLock::new(),
		});
		inbox_hooks.bind(&services)?;
		realtime_relay::publish_conversation_updates(&host, &services, updates_receiver)?;
		host.provide(Arc::clone(&services)).map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.auth))
			.map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.ai))
			.map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.inbox))
			.map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.notifications))
			.map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.media))
			.map_err(std::io::Error::other)?;
		host.provide(Arc::clone(&services.flows))
			.map_err(std::io::Error::other)?;
		host.provide(mail).map_err(std::io::Error::other)?;
		host.provide(storage).map_err(std::io::Error::other)?;
		let registry = conversations::queued_registry(&services)?;
		let mut notes_definition = definition(Arc::clone(&services), webhooks.is_some(), recovery_enabled)?;
		notes_definition.lifecycle = notes_lifecycle(Arc::clone(&host), &services);
		attach_handler(&mut notes_definition, registry.job_definition(conversations::NOTE_JOB))?;
		attach_handler(&mut notes_definition, note_notifications::job(Arc::clone(&services)))?;
		if let Some(recovery) = recovery {
			let recovery = recovery.prepare().await?;
			attach_handler(&mut notes_definition, recovery_delivery::job(Arc::clone(&services), recovery))?;
		}
		let manager = Arc::new(AppManager::new(database.clone(), workspaces::catalogue(notes_definition, &designs)?));
		if initialize_demo {
			let installed = designs.preflight(&manager).await?;
			if schema::try_expand(&manager).await? {
				schema::expand_queue_schema(&database).await?;
			} else {
				schema::prepare_installation(&manager, &database).await?;
			}
			designs.migrate(&manager, installed).await?;
			if designs.definition().is_some() {
				designs.publish(&database, &services.model).await?;
			}
			if services.auth.find_by_email("demo@example.test").await?.is_none() {
				let _ = services.auth.register_with_password(
					"Demo workspace",
					"demo@example.test",
					"demo-workspace-password",
					TokenOptions::default(),
				).await?;
			}
		} else {
			schema::require_installed(&manager, &database).await?;
			designs.require_ready(&manager).await?;
		}
		let runtime = manager.start_runtime().await?;
		let ready: DemoResult<_> = async {
			if !runtime.active_apps().describe().iter().any(|app| app.path.as_str() == "demo") {
				return Err("the Notes app is not enabled in this runtime".into());
			}
			let queued_notes = Arc::new(db3_app::ai::QueuedAgents::new(
				Queue::new(Arc::clone(&runtime))?, registry, AppPath::new("demo")?,
				format!("demo.{}",conversations::NOTE_JOB),
			));
			services
				.runtime
				.set(Arc::downgrade(&runtime))
				.map_err(|_| std::io::Error::other("demo runtime already bound"))?;
			let workflow_files = webhooks.as_ref().and_then(|config| config.files.clone());
			let webhooks = if let Some(config) = webhooks {
				let queue = Arc::new(Queue::new(Arc::clone(&runtime))?);
				Some(workflow::webhook_service(Some(Arc::clone(&services)), queue, config).await?)
			} else {
				None
			};
			Ok((queued_notes, webhooks, workflow_files))
		}.await;
		let (queued_notes, webhooks, workflow_files) = match ready {
			Ok(ready) => ready,
			Err(error) => {
				let _ = runtime.close().await;
				let _ = host.close().await;
				return Err(error);
			}
		};
		Ok(Self {
			host,
			runtime,
			manager,
			#[cfg(feature = "vue-ssr")]
			demo_login: initialize_demo,
			google_client_id,
			services,
			webhooks,
			workflow_files,
			queued_notes,
			recovery_enabled,
			recovery_provider,
			workspace_summary: None,
		})
	}
	/// Installs Google's proof verifier and exposes only the primary public client ID to Notes.
	pub fn configure_google(&mut self, options: GoogleOptions) -> DemoResult {
		let primary = options.client_ids.iter().map(|id| id.trim()).find(|id| !id.is_empty()).map(str::to_owned);
		self.services.auth.register_provider(Arc::new(GoogleAuthProvider::new(options)?))?;
		self.google_client_id = primary;
		Ok(())
	}
	/// Builds all HTTP actions from the admitted module definition and serves the shared Vue bundle.
	pub fn router(&self, origin: &str) -> DemoResult<db3_app::http::Router> {
		self.router_with_workflow(origin, None)
	}
	/// Mounts the demo and the optional portable Notes workflow preview.
	pub fn router_with_workflow(
		&self,
		origin: &str,
		source: Option<&[u8]>,
	) -> DemoResult<db3_app::http::Router> {
		let mut routes = routes::router(self, origin, source)?;
		note_billing_webhook::mount(&mut routes, &self.services.database)?;
		note_import::mount(&mut routes, &self.services, origin)?;
		if self.services.notification_delivery.get().is_some() {
			note_notifications::mount(&mut routes, &self.services, origin)?;
		}
		#[cfg(feature = "web-push")]
		if let Some(push) = note_notifications::web_push(&self.services) {
			note_push::mount(&mut routes, self.services.clone(), push, origin)?;
		}
		if let Some(webhooks) = &self.webhooks {
			flow_webhook_routes(&mut routes, Arc::clone(webhooks), "/_db3/flows")?;
			flow_form_routes(&mut routes, GraphFormHost::new(Arc::clone(webhooks)), "/_db3/flows")?;
		}
		Ok(routes)
	}
	/// Runs bounded queue workers until cooperative application shutdown.
	pub async fn work(&self, stop: Cancellation) -> DemoResult {
		let mut options = WorkerOptions {
			concurrency: 8,
			..Default::default()
		};
		if self.workspace_summary.is_some() {
			options.queues.push(workspace_summary::QUEUE.into());
		}
		if self.recovery_enabled {
			options.queues.push(recovery_delivery::QUEUE.into());
		}
		if self.services.notification_delivery.get().is_some() {
			options.queues.push(FOLLOW_UP_QUEUE.into());
		}
		if self.webhooks.is_some() {
			options.queues.push(workflow::WORKFLOW_QUEUE.into());
		}
		let worker = self.sql_queue_worker(self.sql_handlers()?, options)?
			.with_attempt_observer(sql_worker::print_attempt);
		self.keep_worker_schedules().await?;
		self.with_queue_relay(&stop, async {
			worker.run(stop.clone()).await?;
			Ok(())
		}).await
	}

	/// Enables the optional queued workspace summary on this installed Notes runtime.
	pub fn enable_workspace_summary(&mut self) -> DemoResult {
		self.workspace_summary = Some(workspace_summary::scheduler(&self.runtime)?);
		Ok(())
	}

	/// Allows a scheduler console process to signal an already-running Notes worker.
	pub fn configure_queue_producer(&self) -> DemoResult {
		realtime_relay::configure_queue_producer(&self.runtime)
	}

	/// Settles one due workspace summary using the installed worker claim and recurrence hook.
	pub async fn work_workspace_summary_once(&self) -> DemoResult {
		self.workspace_summary.as_ref().ok_or("configure DB3_NOTES_WORKSPACE_SUMMARY=1 to run the Notes workspace summary")?;
		self.work_once_in(workspace_summary::QUEUE).await
	}

	/// Configures the explicit file-only notification transport before starting a Notes role.
	pub async fn configure_notification_outbox(&self, directory: &Path) -> DemoResult {
		self.configure_notification_mail(Self::notification_outbox(directory).await?)
	}

	/// Opens the validated private file outbox for composing notification channels.
	pub async fn notification_outbox(directory: &Path) -> DemoResult<Mail> {
		Ok(Mail::file(recovery_delivery::open_outbox(directory).await?))
	}

	/// Provides the app-owned transport used by Notes routes and its installed worker.
	pub fn configure_notification_mail(&self, sender: Mail) -> DemoResult {
		note_notifications::configure(
			&self.services, Some(sender),
			#[cfg(feature = "web-push")]
			None,
		)
	}

	/// Exposes browser enrollment availability to the Notes shell.
	pub fn web_push_enabled(&self) -> bool {
		#[cfg(feature = "web-push")]
		return note_notifications::web_push(&self.services).is_some();
		#[cfg(not(feature = "web-push"))]
		false
	}

	/// Enables browser delivery alongside optional mail using one durable coordinator.
	#[cfg(feature = "web-push")]
	pub fn configure_web_push(
		&self, sender: Option<Mail>, options: db3_app::push::Options, certificate: Option<&[u8]>,
	) -> DemoResult {
		let security = self.host.security()?;
		let database = self.services.database.clone();
		let browser = match certificate {
			Some(pem) => db3_app::push::Push::with_root_certificate(database, &security, options, pem)?,
			None => db3_app::push::Push::new(database, &security, options)?,
		};
		note_notifications::configure(&self.services, sender, Some(Arc::new(browser)))
	}

	/// Processes at most one due follow-up through the Notes runtime's installed worker handlers.
	pub async fn work_notification_once(&self) -> DemoResult {
		if self.services.notification_delivery.get().is_none() {
			return Err("the Notes notification transport is unavailable".into());
		}
		self.work_once_in(FOLLOW_UP_QUEUE).await
	}

	/// Processes one available password recovery job using the installed worker.
	pub async fn work_recovery_once(&self) -> DemoResult {
		if !self.recovery_enabled {
			return Err("the Notes recovery transport is unavailable".into());
		}
		self.work_once_in(recovery_delivery::QUEUE).await
	}

	/// Runs a single bounded claim using the normal runtime and registered handlers.
	async fn work_once_in(&self, queue: &str) -> DemoResult {
		self.worker_once_in(queue)?.run_once().await?;
		Ok(())
	}

	/// Creates a one-delivery worker without opening another runtime or taking any jobs.
	fn worker_once_in(&self, queue: &str) -> DemoResult<Worker> {
		self.sql_queue_worker(
			self.sql_handlers()?,
			WorkerOptions { queues: vec![queue.into()], concurrency: 1, ..Default::default() },
		)
	}
	/// Runs persistent interval scheduling from the same app declaration.
	pub async fn schedule(&self, stop: Cancellation) -> DemoResult {
		let queue = Arc::new(Queue::new(Arc::clone(&self.runtime))?);
		let scheduler = scheduler_console::catch_up(&self.runtime, queue)?;
		scheduler.run(stop).await?;
		Ok(())
	}
	/// Stops socket admission and drains upgraded browser connections.
	pub async fn close_sockets(&self) {
		if let Some(relay) = self.services.realtime_relay.get() {
			relay.queue_shutdown.cancel();
		}
		if let Some(sockets) = self.services.sockets.get() {
			sockets.close().await;
		}
	}
	/// Closes host services after the process roles have drained admitted application work.
	pub async fn close(&self) -> DemoResult {
		self.close_sockets().await;
		if let Some(publisher) = self.services.realtime_relay.get().and_then(|relay| relay.publisher.as_ref()) {
			publisher.close().await;
		}
		self.runtime.close().await?;
		self.host.close().await?;
		Ok(())
	}
}

/// Excludes private inputs and file payloads from the Notes exchange monitor.
fn private_log_exchange(request: &db3_app::http::Request) -> bool {
	let path = request.path.as_str();
	path.starts_with("/api/account/two-factor/")
		|| path.starts_with("/api/account/passkeys")
		|| path.starts_with("/api/login/passkey")
		|| path.starts_with("/api/account/merge")
		|| path == "/api/push/devices"
		|| path == "/api/notes/billing/webhook"
		|| path.starts_with("/_internal/")
		|| path.starts_with("/api/notes/") && path.contains("/attachments")
		|| path.starts_with("/api/note-workspaces/")
			&& (path.contains("/files") || path.contains("/memo-assistant/")
				|| path.ends_with("/integration") || path.ends_with("/integration/send-memo")
				|| path.ends_with("/memo") || path == "/api/note-workspaces/mcp")
		|| path.starts_with("/api/apps/workspace_notes/")
			&& (path.ends_with("/memo") || path.ends_with("/files") || path.contains("/files/")
				|| path.contains("/storage/"))
}

impl DemoServices {
	/// Resolves a fresh bearer identity from an HttpOnly same-origin demo session cookie.
	pub async fn viewer(&self, request: &db3_app::http::Request) -> DemoResult<Option<Identity>> {
		let address = request.remote_address.map(|address| address.to_string());
		match session_token(request) {
			Some(token) => Ok(self.auth.authenticate_token_with_usage(&token, address.as_deref()).await?),
			None => Ok(None),
		}
	}
	/// Builds a queue handle without creating a service/runtime strong-reference cycle.
	pub fn queue(&self) -> DemoResult<Queue> {
		Ok(Queue::new(
			self.runtime
				.get()
				.and_then(Weak::upgrade)
				.ok_or_else(|| std::io::Error::other("demo runtime unavailable"))?,
		)?)
	}
	/// Loads only owner-authorized records through the concrete-field query contract.
	pub async fn notes(&self, user: &str) -> DemoResult<Vec<Value>> {
		Ok(self
			.model
			.query(&self.database)
			.where_eq("owner", FieldValue::Text(user.into()))?
			.order_by("id", true)?
			.limit(50)
			.all()
			.await?
			.iter()
			.map(|record| record.to_json())
			.collect())
	}
	/// Produces a browser-safe aggregate without including hashes, tokens or provider credentials.
	pub async fn workspace(&self, user: Option<Identity>) -> DemoResult<Value> {
		let mut result = json!({"viewer":user,"notes":[],"files":[],"inbox":[],"jobs_pending":0,"ai_mode":self.ai_mode,"features":["Apps","Fields + SQL","Authentication","AI + tools","Async queue","Scheduler","Storage + media","Notifications","Mail preview","Flows","Events","Cache","Validation","Logging","Serialization","Vue SSR"]});
		if let Some(user) = user {
			result["viewer"] = serde_json::to_value(&user)?;
			result["notes"] = json!(self.notes(&user.id).await?);
			let rows=sqlx::query("SELECT f.id,f.name,f.mime_type,f.size FROM db3_media_files f JOIN db3_media_libraries l ON l.id=f.library_id
				WHERE l.scope_type='user' AND l.scope_id=? AND f.status='ready' ORDER BY f.id DESC LIMIT 50").bind(&user.id).fetch_all(self.database.executor()).await?;
			result["files"]=Value::Array(rows.into_iter().map(|row|Ok(json!({"id":row.try_get::<String,_>("id")?,"name":row.try_get::<String,_>("name")?,"mime_type":row.try_get::<String,_>("mime_type")?,"size":row.try_get::<u64,_>("size")?}))).collect::<Result<Vec<_>,sqlx::Error>>()?);
			let inbox = self
				.auth
				.run_with_user(user.clone(), self.inbox.inbox(InboxQuery::default()))
				.await?;
			result["inbox"]=Value::Array(inbox.items.into_iter().map(|item|json!({"id":item.id,"title":item.message.title,"body":item.message.body,"created_at":item.created_at})).collect());
			let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_queue_jobs WHERE owner='demo' AND status IN ('pending','running') AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.user'))=?").bind(&user.id).fetch_one(self.database.executor()).await?;
			result["jobs_pending"] = json!(count);
		}
		Ok(result)
	}
	/// Processes a detached job while native AI work remains independently bounded.
	pub async fn summarize(&self, context: JobContext) -> DemoResult {
		let id = context.delivery.record.data["id"]
			.as_str()
			.ok_or("note ID missing")?;
		let user = context.delivery.record.data["user"]
			.as_str()
			.ok_or("note owner missing")?;
		let row = sqlx::query("SELECT title,body FROM demo_notes WHERE id=? AND owner=?")
			.bind(id)
			.bind(user)
			.fetch_one(self.database.executor())
			.await?;
		if context.cancellation.is_cancelled() {
			return Err("job cancelled before processing".into());
		}
		if !self
			.transition_note(&context.delivery, id, user, None)
			.await?
		{
			return Ok(());
		}
		let result = self
			.ai
			.generate_text(
				TextInput::new(
					"Write a concise factual summary.",
					row.try_get::<String, _>("body")?,
				),
				CallContext {
					user: Some(user.into()),
					scope: Some("demo".into()),
					operation: "demo.note.summary".into(),
					cancellation: context.cancellation.clone(),
					..Default::default()
				},
			)
			.await?;
		if context.cancellation.is_cancelled() {
			return Err("job cancelled before persistence".into());
		}
		if !self
			.transition_note(&context.delivery, id, user, Some(&result.text))
			.await?
		{
			return Ok(());
		}
		if let Err(error) = self
			.notifications
			.send(
				&[Recipient::Id(user.into())],
				&NoteNotification {
					id: format!("summary:{id}"),
					title: "AI summary ready".into(),
					body: row.try_get("title")?,
				},
			)
			.await
		{
			let _ = self.log.write(
				Level::Warn,
				"Summary notification delivery needs retry",
				BTreeMap::from([
					("error".into(), json!(error.to_string())),
					("note".into(), json!(id)),
				]),
			);
		}
		let _ = self
			.changed
			.send(json!({"user":user,"kind":"note.updated"}));
		Ok(())
	}

	/// Serializes one note transition with its actual queue lease, releasing both locks before I/O.
	///
	/// Lock order is always queue then note. Database time is checked only after
	/// both locks are acquired, so waiting cannot admit an expired attempt. Ready
	/// notes are immutable and repeated valid deliveries never call the provider.
	async fn transition_note(
		&self,
		delivery: &db3_app::queue::ClaimedJob,
		id: &str,
		user: &str,
		summary: Option<&str>,
	) -> DemoResult<bool> {
		let mut transaction = self.database.pool().begin().await?;
		if sqlx::query("SELECT id FROM db3_queue_jobs WHERE id=? FOR UPDATE")
			.bind(&delivery.record.id)
			.fetch_optional(&mut *transaction)
			.await?
			.is_none()
		{
			return Err("job lease unavailable".into());
		}
		let note = sqlx::query("SELECT status FROM demo_notes WHERE id=? AND owner=? FOR UPDATE")
			.bind(id)
			.bind(user)
			.fetch_optional(&mut *transaction)
			.await?
			.ok_or("note unavailable")?;
		let lease = "SELECT EXISTS(SELECT 1 FROM db3_queue_jobs WHERE id=? AND lease_token=? AND status='running' AND lease_until_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED))";
		let live: i64 = sqlx::query_scalar(lease)
			.bind(&delivery.record.id)
			.bind(&delivery.lease_token)
			.fetch_one(&mut *transaction)
			.await?;
		if live == 0 {
			return Err("job lease lost before note transition".into());
		}
		if note.try_get::<String, _>("status")? == "ready" {
			transaction.commit().await?;
			return Ok(false);
		}
		if summary.is_none() && note.try_get::<String, _>("status")? == "running" {
			transaction.commit().await?;
			return Ok(true);
		}
		let result = if let Some(summary) = summary {
			sqlx::query("UPDATE demo_notes SET summary=?,status='ready' WHERE id=? AND owner=? AND EXISTS (SELECT 1 FROM db3_queue_jobs WHERE id=? AND lease_token=? AND status='running' AND lease_until_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED))")
				.bind(summary).bind(id).bind(user).bind(&delivery.record.id).bind(&delivery.lease_token)
				.execute(&mut *transaction).await?
		} else {
			sqlx::query("UPDATE demo_notes SET status='running' WHERE id=? AND owner=? AND EXISTS (SELECT 1 FROM db3_queue_jobs WHERE id=? AND lease_token=? AND status='running' AND lease_until_ms>CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS UNSIGNED))")
				.bind(id).bind(user).bind(&delivery.record.id).bind(&delivery.lease_token)
				.execute(&mut *transaction).await?
		};
		if result.rows_affected() == 0 {
			return Err("job lease expired before note transition".into());
		}
		transaction.commit().await?;
		Ok(true)
	}
}

#[cfg(test)]
#[path = "../tests/lease.rs"]
mod lease_tests;

/// Resolves the demo's own cookie without accepting submitted actor identifiers.
pub fn session_token(request: &db3_app::http::Request) -> Option<String> {
	session_token_header(request.headers.get("cookie")?)
}

/// Reads the same Notes session cookie from a transport-owned control request.
pub fn session_token_header(header: &str) -> Option<String> {
	header.split(';').find_map(|part| {
		part.trim()
			.strip_prefix("db3_demo_session=")
			.map(str::to_owned)
	})
}
/// Defines the app's own database, HTTP, job and schedule contributions before activation.
fn definition(services: Arc<DemoServices>, webhooks: bool, recovery: bool) -> DemoResult<AppDefinition> {
	let mut definition = schema::definition(Arc::clone(&services.model), webhooks, recovery)?;
	attach_handler(&mut definition, database_backup::job())?;
	attach_handler(&mut definition, workspace_summary::job(workspace_summary::JOB, Arc::clone(&services)))?;
	attach_handler(&mut definition, workspace_summary::job(workspace_summary::RECORDED_JOB, Arc::clone(&services)))?;
	routes::actions(&mut definition, Arc::clone(&services))?;
	attach_handler(&mut definition, JobDefinition::new("summarize", 1).handle(move |context| {
			let services = Arc::clone(&services);
			async move {
				match services.summarize(context).await {
					Ok(()) => JobOutcome::Success,
					Err(error) => JobOutcome::Retry(error.to_string()),
				}
			}
		}))?;
	if !webhooks {
		attach_handler(&mut definition, JobDefinition::new("heartbeat", 1).handle(|_| async { JobOutcome::Success }))?;
	}
	Ok(definition)
}

/// Owns the Notes change listener for the lifetime of the admitted runtime.
fn notes_lifecycle(host: Arc<App>, services: &Arc<DemoServices>) -> AppLifecycle {
	let services = Arc::downgrade(services);
	AppLifecycle::default().start(move |startup| {
		let host = Arc::clone(&host);
		let services = services.clone();
		Box::pin(async move {
			let listener = host.events().listen_async::<NoteCreated, _, _>(move |event| {
				deliver_note_created(services.clone(), event)
			});
			startup.defer(move || {
				let host = Arc::clone(&host);
				async move {
					host.events().forget::<NoteCreated>(listener);
					Ok(())
				}
			});
			Ok(())
		})
	})
}

/// Publishes the committed invalidation and records the owner-only notification.
async fn deliver_note_created(
	services: Weak<DemoServices>,
	event: Arc<NoteCreated>,
) -> Result<(), db3_app::events::EventError> {
	if let Some(services) = services.upgrade() {
		note_routes::publish(&services, &event.user, &event.id, "created").await;
		let result = services.notifications.send(
			&[Recipient::Id(event.user.clone())],
			&NoteNotification {
				id: format!("created:{}", event.id),
				title: "Note saved".into(),
				body: event.title.clone(),
			},
		).await;
		if let Err(error) = result {
			let _ = services.log.write(
				Level::Warn,
				"Note notification delivery needs retry",
				BTreeMap::from([
					("error".into(), json!(error.to_string())),
					("note".into(), json!(event.id)),
				]),
			);
		}
	}
	Ok(())
}

/// Attaches executable code to the same job declaration used during release maintenance.
fn attach_handler(definition: &mut AppDefinition, handler: JobDefinition) -> DemoResult {
	let declared = definition.jobs.iter_mut()
		.find(|job| job.name == handler.name && job.payload_version == handler.payload_version)
		.ok_or("Notes handler does not match a declared job")?;
	*declared = handler;
	Ok(())
}
/// Creates and saves a real two-stage typed workflow in the local definition store.
async fn create_flows(database: &Database, directory: &Path) -> DemoResult<(String, Arc<Flows>)> {
	let store = Arc::new(FileDefinitionStore::new(directory.join("flows")).await?);
	let registry = Arc::new(BlockRegistry::default());
	let schema = BTreeMap::from([("text".into(), ValueDefinition::required(ValueKind::String))]);
	registry.register(BlockDefinition::new(
		"text.normalize",
		schema.clone(),
		schema.clone(),
		|mut input, _| async move {
			input.insert(
				"text".into(),
				json!(input["text"]
					.as_str()
					.unwrap()
					.split_whitespace()
					.collect::<Vec<_>>()
					.join(" ")),
			);
			Ok(input)
		},
	))?;
	registry.register(BlockDefinition::new(
		"text.summarize",
		schema.clone(),
		schema.clone(),
		|mut input, _| async move {
			input.insert(
				"text".into(),
				json!(input["text"]
					.as_str()
					.unwrap()
					.split_whitespace()
					.take(24)
					.collect::<Vec<_>>()
					.join(" ")),
			);
			Ok(input)
		},
	))?;
	let id = "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned();
	let existing = store.load(&id).await;
	if matches!(existing, Err(FlowError::Missing)) {
		// Replicas starting together publish the same default definition to a shared directory.
		let first = "01ARZ3NDEKTSV4RRFFQ69G5FAW".to_owned();
		let second = "01ARZ3NDEKTSV4RRFFQ69G5FAX".to_owned();
		let saved = store
			.save(
				FlowDefinition {
					schema_version: 1,
					id: id.clone(),
					name: "Text summary".into(),
					description: None,
					inputs: schema.clone(),
					outputs: schema,
					blocks: vec![
						BlockInstance {
							id: first.clone(),
							r#type: "text.normalize".into(),
							name: None,
							config: BTreeMap::new(),
							position: Position::default(),
							flow_id: None,
						},
						BlockInstance {
							id: second.clone(),
							r#type: "text.summarize".into(),
							name: None,
							config: BTreeMap::new(),
							position: Position::default(),
							flow_id: None,
						},
					],
					connections: vec![Connection {
						id: "01ARZ3NDEKTSV4RRFFQ69G5FAY".into(),
						source_block_id: first,
						source_port: "text".into(),
						target_block_id: second,
						target_port: "text".into(),
					}],
				},
				None,
			)
			.await;
		if matches!(saved, Err(FlowError::Revision)) {
			store.load(&id).await?;
		} else {
			saved?;
		}
	} else {
		existing?;
	}
	Ok((id, Arc::new(Flows::new(database.clone(), store, registry))))
}
