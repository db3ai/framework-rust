//! Explicit maintenance and the model declarations shared with the Notes runtime.

use std::sync::Arc;

use db3_app::ai::AiStore;
use db3_app::apps::{
	AppDefinition, AppManagementError, AppManager, AppManifest, InstallationState,
	InstallationStatus, JobDefinition, MigrationBaseline, ScheduleDefinition,
};
use db3_app::auth::Auth;
use db3_app::db::fields::{
	Generation, StringField, TextField, TimestampAuto, TimestampField, UlidField,
};
use db3_app::db::migrations::{
	inspect_schema, InspectionIndex, InspectionIndexColumn, InspectionSnapshot, InspectionTable, Migration, MigrationError,
	MigrationPolicy, MigrationSafety, MigrationScope, ModelMigrationSource,
	SchemaSnapshot,
};
use db3_app::db::{Database, Field, Model, Value as FieldValue};
use db3_app::flows::{graph::DurableGraph, Flows};
use db3_app::in_app::{InApp, InAppOptions};
use db3_app::media::Media;
use db3_app::notifications::{DurableNotifications, FOLLOW_UP_JOB};
use db3_app::queue::{initialize_job_run_history, Queue};
use db3_app::scheduler::Scheduler;
use db3_app::{App, AppOptions};

use super::{conversations, database_backup, designed_tables::DesignedTables, recovery_delivery, workflow, workspace_summary, workspaces, DemoResult};

const DEMO_VERSION: &str = "0.1.7";

/// Schema receipt emitted by the opt-in Notes migration command.
#[derive(Default, serde::Serialize)]
pub struct NotesMigrationResult {
	applied: Vec<String>,
	baselined: Vec<String>,
}

/// Binds producer commands to the installed job catalogue and releases admission with the CLI host.
pub(super) async fn queue_console_app(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult<Arc<App>> {
	let designs = DesignedTables::load()?;
	let host = Arc::new(App::new(AppOptions {
		database_url: Some(database_url.into()),
		database_connections: Some(4),
		..Default::default()
	})?);
	let prepared: DemoResult = async {
		let database = host.db().await?;
		let manager = AppManager::new(database.as_ref().clone(), workspaces::catalogue(definition(model()?, webhooks, recovery)?, &designs)?);
		require_installed(&manager, database.as_ref()).await?;
		designs.require_ready(&manager).await?;
		let runtime = manager.start_runtime().await?;
		let closing = runtime.clone();
		if let Err(error) = host.on_close(move || async move { closing.close().await.map_err(|error| error.to_string()) }) {
			runtime.close().await?;
			return Err(error.into());
		}
		super::realtime_relay::configure_queue_producer(&runtime)?;
		host.provide(Arc::new(Queue::new(runtime)?)).map_err(std::io::Error::other)?;
		Ok(())
	}.await;
	if let Err(error) = prepared {
		host.close().await?;
		return Err(error);
	}
	Ok(host)
}

/// Prepares the schema with no listener, queue worker, provider call or seeded account.
pub(super) async fn migrate(
	database_url: &str,
	webhooks: bool,
	recovery: bool,
	baseline_if_matching: bool,
) -> DemoResult<NotesMigrationResult> {
	let designs = DesignedTables::load()?;
	let host = App::new(AppOptions {
		database_url: Some(database_url.into()),
		database_connections: Some(4),
		..Default::default()
	})?;
	let result: DemoResult<NotesMigrationResult> = async {
		let database = host.db().await?;
		let notes = model()?;
		let manager = AppManager::new(
			database.as_ref().clone(),
			workspaces::catalogue(definition(Arc::clone(&notes), webhooks, recovery)?, &designs)?,
		);
		let installed = designs.preflight(&manager).await?;
		#[cfg(feature = "web-push")]
		db3_app::push::Push::install_schema(&database).await?;
		let auth = Arc::new(super::password_policy::create_auth(database.as_ref().clone(), host.passwords(), None)?);
		let inbox = InApp::new(Arc::clone(&auth), InAppOptions::default());
		let store = AiStore::new(database.as_ref().clone());
		let mut receipt = NotesMigrationResult::default();
		if !baseline_if_matching && try_expand(&manager).await? {
			expand_queue_schema(&database).await?;
			db3_app::billing::Usage::install(&database).await?;
			db3_app::billing::Invoicing::install(&database).await?;
			db3_app::billing::Credits::install(&database).await?;
			auth.install_schema().await?;
			inbox.install_schema().await?;
			DurableNotifications::install_schema(&database).await?;
			store.install().await?;
			Media::install(&database).await?;
			workspaces::migrate(&database).await?;
			if webhooks {
				DurableGraph::install(&database).await?;
			}
			if recovery {
				recovery_delivery::install_cooldowns(&database).await?;
			}
		} else {
			install_services(&database, &auth, &inbox, &store, webhooks, recovery).await?;
			if baseline_if_matching {
				let snapshot = notes_migration_baseline(&notes)?;
				let baseline = MigrationBaseline {
					snapshot: &snapshot,
					owned_tables: &["demo_notes", "demo_note_attachments", "collaboration_access",
						"collaboration_rooms", "notes_ai_output_holds", "demo_note_embeddings"],
					views: &[("demo_note_search", &["id", "owner", "title", "model", "embedding"])],
				};
				receipt = prepare_installation_inner(&manager, &database, Some(&baseline)).await?;
			} else {
				prepare_installation(&manager, &database).await?;
			}
		}
		designs.migrate(&manager, installed).await?;
		designs.publish(&database, &notes).await?;
		Ok(receipt)
	}
	.await;
	let closed = host.close().await;
	let receipt = result?;
	closed.map_err(|error| {
		std::io::Error::other(format!("application shutdown failed: {error:?}"))
	})?;
	Ok(receipt)
}

/// Combines the current model snapshot and the authored objects outside that model.
fn notes_migration_baseline(model: &Arc<Model>) -> DemoResult<InspectionSnapshot> {
	let mut snapshot = InspectionSnapshot::from(&model_schema(model)?);
	let note = snapshot.tables.iter_mut().find(|table| table.name == "demo_notes")
		.ok_or("Notes model snapshot is missing its table")?;
	note.indexes.push(InspectionIndex {
		name: "ix_demo_owner".into(),
		columns: vec![InspectionIndexColumn { name: "owner".into(), order: None }],
		unique: false,
		kind: "normal".into(),
	});
	let authored: Vec<InspectionTable> = serde_json::from_str(include_str!("../assets/notes-migration-baseline.json"))?;
	snapshot.tables.extend(authored);
	Ok(snapshot)
}

/// Checks compiled models, committed history and the live Notes catalog without starting a role.
pub(super) async fn check_models(database_url: &str, webhooks: bool, recovery: bool) -> DemoResult<serde_json::Value> {
	let database = Database::connect(database_url, 2).await?;
	let result = model_status(&database, webhooks, recovery).await;
	database.close().await;
	result
}

/// Checks the prepared catalogue through a caller-owned database connection.
pub(super) async fn model_status(database: &Database, webhooks: bool, recovery: bool) -> DemoResult<serde_json::Value> {
	let model = model()?;
	let expected = InspectionSnapshot::from(&model_schema(&model)?);
	let designs = DesignedTables::load()?;
	let definitions = workspaces::catalogue(definition(model, webhooks, recovery)?, &designs)?;
	let manager = AppManager::new(database.clone(), definitions);
	let required = manager.compiled_release("demo")?;
	let installed = installed_app(&manager, "demo").await?;
	let current = installed.as_ref().is_some_and(|entry| entry.state == InstallationState::Enabled && entry.version >= required);
	let report = inspect_schema(database.pool(), &expected).await?;
	// Return the observed catalog when it already rules out this release.
	if current && report.compatible {
		manager.check_installed("demo").await?;
		require_installed(&manager, database).await?;
		designs.require_ready(&manager).await?;
	}
	let exact_release = installed.is_some_and(|entry| entry.version == required);
	Ok(serde_json::json!({
		"matches": current && exact_release && report.schema_matches,
		"compatible": current && report.compatible,
		"snapshotMatches": true,
		"schemaMatches": report.schema_matches,
		"observed": report.observed,
	}))
}

/// Installs the framework services that own schema outside the Notes app ledger.
pub(super) async fn install_services(
	database: &Database,
	auth: &Auth,
	inbox: &InApp,
	ai: &AiStore,
	webhooks: bool,
	recovery: bool,
) -> DemoResult {
	auth.install_schema().await?;
	db3_app::billing::Usage::install(database).await?;
	db3_app::billing::Invoicing::install(database).await?;
	db3_app::billing::Credits::install(database).await?;
	inbox.install_schema().await?;
	DurableNotifications::install_schema(database).await?;
	Media::install(database).await?;
	ai.install().await?;
	workspaces::migrate(database).await?;
	Flows::install(database).await?;
	if webhooks {
		DurableGraph::install(database).await?;
	}
	if recovery {
		recovery_delivery::install_cooldowns(database).await?;
	}
	Ok(())
}

/// Creates the application model used by both maintenance and runtime admission.
pub(super) fn model() -> DemoResult<Arc<Model>> {
	Ok(Model::new_with_label_fields(
		"demo_notes",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("owner", UlidField::default().generated(Generation::None))
				.required()
				.hidden(),
			Field::new("title", StringField::new(120)).label("Title").required(),
			Field::new("body", TextField::default().max_length(20_000)).label("Note").required(),
			Field::new("summary", TextField::default()),
			Field::new("status", StringField::new(16)).required().default(FieldValue::Text("saved".into())),
			Field::new(
				"createdAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Create),
			)
			.column("created_at"),
			Field::new(
				"updatedAt",
				TimestampField::default()
					.precision(3)
					.auto(TimestampAuto::Both),
			)
			.column("updated_at"),
		],
		&["title"],
	)?)
}

/// Starts the app definition with the model and its immutable migration assets.
pub(super) fn definition(
	model: Arc<Model>,
	webhooks: bool,
	recovery: bool,
) -> DemoResult<AppDefinition> {
	let source = model_migration_source()?;
	let release = source.release(&model_schema(&model)?)?;
	let mut definition =
		AppDefinition::new(AppManifest::new("demo", "Rust workspace", release.release().to_string())?);
	definition.jobs.extend([
		JobDefinition::new("summarize", 1),
		JobDefinition::new("heartbeat", 1),
		JobDefinition::new(conversations::NOTE_JOB, 1),
		JobDefinition::new(FOLLOW_UP_JOB, 1),
		JobDefinition::new(database_backup::JOB, 1),
		JobDefinition::new(workspace_summary::JOB, 1),
		workspace_summary::recorded_job(),
	]);
	if webhooks {
		definition.jobs.extend([
			JobDefinition::new(workflow::WORKFLOW_JOB, 1),
			JobDefinition::new(workflow::WORKFLOW_START_JOB, 1),
		]);
	}
	if recovery {
		definition
			.jobs
			.push(JobDefinition::new(recovery_delivery::JOB, 1));
	}
	definition
		.schedules
		.push(ScheduleDefinition::new("minute", "heartbeat", 1, 60));
	definition.schedules.push(
		ScheduleDefinition::hourly(workspace_summary::LOCAL_NAME, workspace_summary::JOB, 1).on_queue(workspace_summary::QUEUE),
	);
	definition
		.models
		.push(db3_app::apps::ModelDefinition::new("Note", model));
	definition.migrations = Some(release);
	Ok(definition)
}

/// Returns the model registry's authored baseline and directory of generated Notes migrations.
pub(super) fn model_migration_source() -> DemoResult<ModelMigrationSource> {
	Ok(ModelMigrationSource {
		directory: "db3/model-migrations".into(),
		scope: MigrationScope::new("demo")?,
		baseline: serde_json::from_str(include_str!("../assets/schema.snapshot.json"))?,
		authored: authored_migrations()?,
		initial_release: DEMO_VERSION.parse()?,
	})
}

/// Collects the same model schema for source generation and release admission.
pub(super) fn model_schema(model: &Arc<Model>) -> DemoResult<SchemaSnapshot> {
	Ok(SchemaSnapshot::from_models(std::slice::from_ref(model))?)
}

/// Preserves the immutable authored migration prefix that installed the original Notes model.
fn authored_migrations() -> DemoResult<Vec<Migration>> {
	Ok(
	vec![
		Migration::new("20261110000100_create_notes", b"CREATE TABLE demo_notes (id CHAR(26) PRIMARY KEY, owner CHAR(26) NOT NULL, title VARCHAR(120) NOT NULL, body LONGTEXT NOT NULL, summary LONGTEXT NULL, status VARCHAR(16) NOT NULL DEFAULT 'saved', INDEX ix_demo_owner(owner)) ENGINE=InnoDB".to_vec(), None, MigrationSafety::Additive)?,
		Migration::new(
			"20261211200419_create_note_attachments",
			b"CREATE TABLE demo_note_attachments (
				file_id CHAR(26) CHARACTER SET utf8mb4 NOT NULL PRIMARY KEY,
				note_id CHAR(26) NOT NULL,
				INDEX (note_id,file_id),
				FOREIGN KEY (note_id) REFERENCES demo_notes(id) ON DELETE RESTRICT,
				FOREIGN KEY (file_id) REFERENCES db3_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB".to_vec(),
			None,
			MigrationSafety::Additive,
		)?,
		Migration::expand(
			"20261211232500_add_note_timestamps",
			b"ALTER TABLE demo_notes
				ADD COLUMN created_at TIMESTAMP(3) NULL DEFAULT NULL,
				ADD COLUMN updated_at TIMESTAMP(3) NULL DEFAULT NULL".to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212010000_collaboration_access",
			super::rooms::ACCESS_SCHEMA.as_bytes().to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212010001_collaboration_rooms",
			super::rooms::HISTORY_SCHEMA.as_bytes().to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212153500_provider_holds",
			super::output_budget::SCHEMA.as_bytes().to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212220300_provider_hold_window",
			b"ALTER TABLE notes_ai_output_holds ADD COLUMN reconcile_after_ms BIGINT UNSIGNED NULL".to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212225000_note_semantic_index",
			super::semantic_search::STORAGE.as_bytes().to_vec(),
			None,
		)?,
		Migration::expand(
			"20261212225001_note_semantic_view",
			super::semantic_search::VIEW.as_bytes().to_vec(),
			None,
		)?,
		Migration::expand(
			"20261213060500_notes_identity_fields",
			b"ALTER TABLE users ADD COLUMN IF NOT EXISTS notes_view VARCHAR(4) NULL,
				ADD COLUMN IF NOT EXISTS notes_lifecycle_stage VARCHAR(32) NULL".to_vec(),
			None,
		)?,
	],
	)
}

/// Tries the reviewed release path before touching infrastructure owned by stopped runtimes.
pub(super) async fn try_expand(manager: &AppManager) -> DemoResult<bool> {
	let release = manager.compiled_release("demo")?;
	let Some(installed) = installed_app(manager, "demo").await? else {
		return Ok(false);
	};
	if installed.state != InstallationState::Enabled || installed.version >= release {
		return Ok(false);
	}
	match manager.expand("demo").await {
		Ok(_) => Ok(true),
		Err(AppManagementError::Migration(MigrationError::NotAnExpansion(_)))
		| Err(AppManagementError::OfflineSetupRequired(_))
		| Err(AppManagementError::UnverifiedRelease { .. }) if installed.expanding_to.is_none() => Ok(false),
		Err(error) => Err(error.into()),
	}
}

/// Installs missing or newer Notes schemas and leaves existing compatible versions in place.
pub(super) async fn prepare_installation(manager: &AppManager, database: &Database) -> DemoResult {
	prepare_installation_inner(manager, database, None).await.map(|_| ())
}

/// Initializes the infrastructure and selects the matching-schema policy only for the Notes owner.
async fn prepare_installation_inner(
	manager: &AppManager,
	database: &Database,
	baseline: Option<&MigrationBaseline<'_>>,
) -> DemoResult<NotesMigrationResult> {
	let installed = installed_app(manager, "demo").await?;
	let release = manager.compiled_release("demo")?;
	if installed
		.as_ref()
		.is_some_and(|entry| entry.state != InstallationState::Enabled || entry.version > release)
	{
		return Err("the installed Notes release requires maintenance before migration".into());
	}
	if installed.is_none() {
		manager.initialize().await?;
	}
	initialize_job_run_history(database).await?;
	if installed
		.is_none_or(|entry| entry.state == InstallationState::Enabled && entry.version < release)
	{
		Queue::initialize(database).await?;
		Scheduler::initialize(database).await?;
		if let Some(baseline) = baseline {
			let result = manager.install_with_baseline("demo", MigrationPolicy::default(), baseline).await?;
			return Ok(NotesMigrationResult { applied: result.applied, baselined: result.baselined });
		}
		manager.install("demo", MigrationPolicy::default()).await?;
	} else {
		expand_queue_schema(database).await?;
	}
	Ok(NotesMigrationResult::default())
}

/// Applies the compatible queue upgrades required by this Notes executable.
pub(super) async fn expand_queue_schema(database: &Database) -> DemoResult {
	Queue::expand_attempt_schema(database).await?;
	Queue::expand_reservation_time_schema(database).await?;
	Queue::expand_retry_schema(database).await?;
	Queue::expand_retry_policy_schema(database).await?;
	Queue::expand_recorded_run_schema(database).await?;
	Queue::expand_chain_schema(database).await?;
	Queue::expand_receipt_schema(database).await?;
	Queue::expand_worker_schema(database).await?;
	Ok(())
}

/// Checks the Notes release and framework columns before admitting a runtime role.
pub(super) async fn require_installed(manager: &AppManager, database: &Database) -> DemoResult {
	let release = manager.compiled_release("demo")?;
	if !installed_app(manager, "demo")
		.await?
		.is_some_and(|entry| entry.state == InstallationState::Enabled && entry.version >= release)
	{
		return Err("apply the Notes schema before starting a runtime role".into());
	}
	for statement in [
		"SELECT deferred, retry_of, retry_backoff, retry_until_seconds, recorded_run_id, chained FROM db3_queue_jobs LIMIT 0",
		"SELECT job_id, metadata, status FROM db3_queue_receipts LIMIT 0",
		"SELECT exclude_queues, processed, failed, last_job_at_ms FROM db3_queue_workers LIMIT 0",
		"SELECT id, `key` FROM collaboration_access LIMIT 0",
		"SELECT name, contents FROM collaboration_rooms LIMIT 0",
		"SELECT notes_view, notes_lifecycle_stage FROM users LIMIT 0",
		"SELECT id, owner, name, memo, integration_settings FROM notes_workspaces LIMIT 0",
		"SELECT id, state, held_tokens, reported_tokens, reconcile_after_ms FROM notes_ai_output_holds LIMIT 0",
		"SELECT name, email_verified_at FROM auth_providers LIMIT 0",
		"SELECT context_state FROM db3_ai_conversations LIMIT 0",
		"SELECT run_attempt,started_at_ms FROM db3_ai_requests LIMIT 0",
		"SELECT files FROM db3_ai_steering LIMIT 0",
		"SELECT through_turn,through_sequence,input FROM db3_ai_model_context LIMIT 0",
		"SELECT provider_file_id FROM db3_media_provider_files LIMIT 0",
		"SELECT document_id, receipt FROM db3_media_document_images LIMIT 0",
	] {
		match sqlx::query(statement).execute(database.executor()).await {
			Ok(_) => {}
			Err(sqlx::Error::Database(error))
				if error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
					.is_some_and(|error| matches!(error.number(), 1054 | 1146)) =>
			{
				return Err("apply the Notes schema before starting a runtime role".into());
			}
			Err(error) => return Err(error.into()),
		}
	}
	Ok(())
}

/// Resolves an installed app and distinguishes a fresh database from a query error.
pub(super) async fn installed_app(manager: &AppManager, owner: &str) -> DemoResult<Option<InstallationStatus>> {
	match manager.status().await {
		Ok(entries) => Ok(entries.into_iter().find(|entry| entry.owner == owner)),
		Err(AppManagementError::Database(sqlx::Error::Database(error)))
			if error
				.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
				.is_some_and(|error| error.number() == 1146) =>
		{
			Ok(None)
		}
		Err(error) => Err(error.into()),
	}
}
