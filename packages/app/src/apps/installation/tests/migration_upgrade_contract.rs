//! Shared additive upgrade of an existing MariaDB schema and authored reverse SQL.

use super::support::{with_database, TestResult};
use db3_app::apps::{
	AppAction, AppDefinition, AppManagementError, AppManager, AppManifest, AppPath, Apps,
	JobDefinition, ManagedGeneration, ManagedHost, ManagedHostError, MigrationRepair,
};
use db3_app::db::migrations::{
	Migration, MigrationError, MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet,
};
use db3_app::db::Database;
use db3_app::queue::{DispatchRequest, Queue};
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Deserialize)]
struct Source {
	id: String,
	up: String,
	down: Option<String>,
}

#[derive(Deserialize)]
struct Note {
	id: i64,
	title: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	table: String,
	initial: Source,
	expand: Source,
	existing: Note,
	older_writer: Note,
	annotation: String,
}

/// Packages the fixture's SQL as one Rust release without modifying the database.
fn release(
	version: &str,
	sources: &[&Source],
	review_expansion: bool,
	payload_version: u32,
) -> TestResultFor<Apps> {
	let mut definition = AppDefinition::new(AppManifest::new(
		"notes",
		"Notes migration fixture",
		version,
	)?);
	definition.manifest.description = Some(format!("Migration fixture {version}"));
	let migrations = sources
		.iter()
		.enumerate()
		.map(|(index, source)| {
			let down = source.down.as_ref().map(|sql| sql.as_bytes().to_vec());
			let up = source.up.as_bytes().to_vec();
			if index > 0 && review_expansion {
				Migration::expand(&source.id, up, down)
			} else {
				Migration::new(&source.id, up, down, MigrationSafety::Additive)
			}
		})
		.collect::<Result<Vec<_>, _>>()?;
	definition
		.jobs
		.push(JobDefinition::new("preview", payload_version));
	definition.migrations = Some(MigrationSet::new(
		MigrationScope::new("notes")?,
		version.parse()?,
		migrations,
	)?);
	Ok(Apps::new(vec![definition])?)
}

type TestResultFor<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Reads the authored SQL and observations shared by the three editions.
fn fixture() -> TestResultFor<Fixture> {
	let path = PathBuf::from(std::env::var("DB3_CONTRACTS_DIR")?)
		.join("fixtures/migration-upgrade-v1.json");
	Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

/// Applies the same authored migrations and old-writer input as the Go and TypeScript fixtures.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_migration_upgrade() -> TestResult {
	let fixture = fixture()?;
	assert_eq!(fixture.version, 1);
	assert_eq!(fixture.table, "portable_migration_notes");

	with_database("migration_shared", |database| async move {
		let v1 = AppManager::new(
			database.clone(),
			release("1.0.0", &[&fixture.initial], false, 1)?,
		);
		v1.initialize().await?;
		Queue::initialize(&database).await?;
		v1.install("notes", MigrationPolicy::default()).await?;
		let previous = v1.start_runtime().await?;
		insert_note(&database, &fixture.existing).await?;
		let queue = Queue::new(Arc::clone(&previous))?;
		let pending = queue
			.dispatch(DispatchRequest::new(
				AppPath::new("notes")?,
				"notes.preview",
				1,
				json!({"note_id": fixture.existing.id}),
			))
			.await?;
		let both = [&fixture.initial, &fixture.expand];
		let unreviewed = AppManager::new(database.clone(), release("1.1.0", &both, false, 1)?);
		assert!(matches!(
			unreviewed.expand("notes").await,
			Err(AppManagementError::Migration(
				MigrationError::NotAnExpansion(_)
			))
		));
		let incompatible = AppManager::new(database.clone(), release("1.1.0", &both, true, 2)?);
		assert!(incompatible.expand("notes").await.is_err());
		assert!(!has_editor_column(&database).await?);
		let v2 = AppManager::new(database.clone(), release("1.1.0", &both, true, 1)?);
		let different_worker = AppManager::new(
			database.clone(),
			release("1.0.0", &[&fixture.initial], false, 2)?,
		);
		let outlier = different_worker.start_runtime().await?;
		assert!(v2
			.expand("notes")
			.await
			.unwrap_err()
			.to_string()
			.contains("running release"));
		let outlier_queue = Queue::new(Arc::clone(&outlier))?;
		outlier_queue
			.dispatch(DispatchRequest::new(
				AppPath::new("notes")?,
				"notes.preview",
				2,
				json!({"note_id": fixture.existing.id}),
			))
			.await?;
		outlier.close().await?;
		assert!(v2
			.expand("notes")
			.await
			.unwrap_err()
			.to_string()
			.contains("outstanding work"));
		assert!(!has_editor_column(&database).await?);
		sqlx::query("DELETE FROM db3_queue_jobs WHERE owner='notes' AND payload_version=2")
			.execute(database.pool())
			.await?;
		assert!(matches!(
			v2.install("notes", MigrationPolicy::default()).await,
			Err(AppManagementError::RuntimesPresent)
		));
		let code_update = AppManager::new(
			database.clone(),
			release("1.0.1", &[&fixture.initial], false, 1)?,
		);
		assert_eq!(
			code_update.expand("notes").await?.version.to_string(),
			"1.0.1"
		);
		assert!(!has_editor_column(&database).await?);
		let code_runtime = code_update.start_runtime().await?;
		assert_eq!(
			code_runtime.active_apps().describe()[0].manifest.version,
			"1.0.1"
		);
		v2.expand("notes").await?;
		v2.expand("notes").await?;
		let current = v2.start_runtime().await?;
		assert_eq!(
			current.active_apps().describe()[0].manifest.version,
			"1.1.0"
		);
		let old_view = v1.describe_running(&previous).await?.remove(0);
		assert!(old_view.ready);
		assert_eq!(old_view.metadata.manifest.version, "1.0.0");
		assert_eq!(old_view.installed_version.as_deref(), Some("1.1.0"));
		let new_view = v2.describe_running(&current).await?.remove(0);
		assert!(new_view.ready);
		assert_eq!(new_view.metadata.manifest.version, "1.1.0");
		assert_eq!(new_view.installed_version.as_deref(), Some("1.1.0"));
		let snapshot: String = sqlx::query_scalar("SELECT public_description FROM db3_apps WHERE owner='notes'")
			.fetch_one(database.pool()).await?;
		let snapshot: serde_json::Value = serde_json::from_str(&snapshot)?;
		assert_eq!(snapshot["manifest"]["description"], "Migration fixture 1.1.0");
		let older = previous.enter()?;
		insert_note(&database, &fixture.older_writer).await?;
		drop(older);
		assert_titles(&database, &fixture).await?;
		let editor_note: Option<String> =
			sqlx::query_scalar("SELECT editor_note FROM portable_migration_notes WHERE id=?")
				.bind(fixture.existing.id)
				.fetch_one(database.pool())
				.await?;
		assert!(editor_note.is_none());
		sqlx::query("UPDATE portable_migration_notes SET editor_note=? WHERE id=?")
			.bind(&fixture.annotation)
			.bind(fixture.existing.id)
			.execute(database.pool())
			.await?;

		// A binary rollback uses the old model with the expanded schema and preserves queued work.
		previous.close().await?;
		let restarted = v1.start_runtime().await?;
		assert_eq!(
			restarted.active_apps().describe()[0].manifest.version,
			"1.0.0"
		);
		let delivery = Queue::new(Arc::clone(&current))?
			.claim(&["default".into()], Duration::from_secs(5))
			.await?
			.expect("previous release's queued job");
		assert_eq!(delivery.record.id, pending);
		assert_eq!(
			delivery.record.data,
			json!({"note_id": fixture.existing.id})
		);
		Queue::new(Arc::clone(&current))?
			.complete(&delivery)
			.await?;
		assert!(matches!(
			v2.rollback(
				"notes",
				MigrationPolicy {
					allow_destructive: true,
					..Default::default()
				}
			)
			.await,
			Err(AppManagementError::RuntimesPresent)
		));
		restarted.close().await?;
		code_runtime.close().await?;
		current.close().await?;
		v2.disable("notes").await?;
		assert!(v2
			.rollback("notes", MigrationPolicy::default())
			.await
			.is_err());
		let reversed = v2
			.rollback(
				"notes",
				MigrationPolicy {
					allow_destructive: true,
					..Default::default()
				},
			)
			.await?;
		assert_eq!(reversed, fixture.expand.id);
		assert!(!has_editor_column(&database).await?);
		assert_titles(&database, &fixture).await?;
		v2.install("notes", MigrationPolicy::default()).await?;
		assert_titles(&database, &fixture).await?;
		let runtime = v2.start_runtime().await?;
		runtime.close().await?;
		assert!(
			v1.start_runtime().await.is_err(),
			"offline reinstall supersedes older release eligibility"
		);
		Ok(())
	})
	.await
}

/// Verifies the same lost migration acknowledgment and inspected repair as the Go fixture.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn shared_interrupted_expansion() -> TestResult {
	let fixture = fixture()?;
	with_database("expand_repair", |database| async move {
		let before = Arc::new(AppManager::new(
			database.clone(), release("1.0.0", &[&fixture.initial], false, 1)?,
		));
		let next = AppManager::new(
			database.clone(), release("1.1.0", &[&fixture.initial, &fixture.expand], true, 1)?,
		);
		before.initialize().await?;
		Queue::initialize(&database).await?;
		before.install("notes", MigrationPolicy::default()).await?;
		let old = before.start_runtime().await?;
		let queue = Queue::new(old.clone())?;
		let owner = AppPath::new("notes")?;
		let delivery = queue.dispatch(DispatchRequest::new(
			owner, "notes.preview", 1, json!({ "note_id": fixture.older_writer.id }),
		)).await?;
		let host = ManagedHost::new(ManagedGeneration {
			manager: before.clone(), runtime: old.clone(), service: (), quiesce: None, dispose: None,
		}, || Box::pin(async { Err("unexpected replacement during expansion".into()) }), Duration::from_secs(3));

		// MariaDB applies the additive DDL, and the fixture rejects the ledger acknowledgment.
		sqlx::query("CREATE TRIGGER reject_online_ack BEFORE UPDATE ON db3_app_migrations FOR EACH ROW
			BEGIN IF NEW.owner='notes' AND NEW.status='applied' THEN SIGNAL SQLSTATE '45000'
			SET MESSAGE_TEXT='fixture rejects acknowledgment'; END IF; END")
			.execute(database.pool()).await?;
		assert!(matches!(next.expand("notes").await, Err(AppManagementError::Database(_))));
		let catalogue = before.describe_running(&old).await?.remove(0);
		assert!(catalogue.ready);
		assert_eq!(catalogue.state, "enabled");
		assert_eq!(catalogue.installed_version.as_deref(), Some("1.0.0"));
		assert_eq!(catalogue.expanding_to.as_deref(), Some("1.1.0"));
		assert_eq!(next.status().await?[0].expanding_to.map(|version| version.to_string()).as_deref(), Some("1.1.0"));
		assert!(matches!(before.start_runtime().await, Err(AppManagementError::ExpansionPending { .. })));
		assert!(matches!(next.start_runtime().await, Err(AppManagementError::ExpansionPending { .. })));
		assert!(matches!(
			host.manage(AppAction::Disable, "notes").await,
			Err(ManagedHostError::Operation(AppManagementError::ExpansionPending { .. }))
		));
		assert!(host.acquire().is_ok());
		let admitted = old.enter()?;
		insert_note(&database, &fixture.older_writer).await?;
		drop(admitted);
		assert!(has_editor_column(&database).await?);

		sqlx::query("DROP TRIGGER reject_online_ack").execute(database.pool()).await?;
		assert!(matches!(next.expand("notes").await, Err(AppManagementError::Migration(MigrationError::IncompleteHistory(_)))));
		let edited = Source {
			id: fixture.expand.id.clone(), up: format!("{} ", fixture.expand.up), down: fixture.expand.down.clone(),
		};
		let wrong = AppManager::new(database.clone(), release("1.1.0", &[&fixture.initial, &edited], true, 1)?);
		assert!(matches!(wrong.expand("notes").await, Err(AppManagementError::ExpansionPending { .. })));
		let asset = Migration::expand(&fixture.expand.id, fixture.expand.up.as_bytes().to_vec(),
			fixture.expand.down.as_ref().map(|sql| sql.as_bytes().to_vec()))?;
		let changed = Migration::expand(&edited.id, edited.up.into_bytes(), edited.down.map(String::into_bytes))?;
		assert!(matches!(
			wrong.repair_migration("notes", changed.id(), changed.checksum(), MigrationRepair::AppliedAfterInspection).await,
			Err(AppManagementError::ExpansionPending { .. })
		));
		next.repair_migration("notes", asset.id(), asset.checksum(), MigrationRepair::AppliedAfterInspection).await?;
		assert_eq!(next.expand("notes").await?.version.to_string(), "1.1.0");
		assert_eq!(next.status().await?[0].expanding_to, None);

		let current = next.start_runtime().await?;
		let replacement_queue = Queue::new(current.clone())?;
		let claimed = replacement_queue.claim(&["default".into()], Duration::from_secs(5)).await?
			.expect("existing durable work is available to the replacement worker");
		assert_eq!(claimed.record.id, delivery);
		replacement_queue.complete(&claimed).await?;
		let rolled_back = before.start_runtime().await?;
		let recorded: String = sqlx::query_scalar("SELECT title FROM portable_migration_notes WHERE id=?")
			.bind(fixture.older_writer.id).fetch_one(database.pool()).await?;
		assert_eq!(recorded, fixture.older_writer.title);
		rolled_back.close().await?;
		current.close().await?;
		host.close().await?;
		Ok(())
	}).await
}

/// Keeps running old code available and blocks fresh admission after a partially applied expansion.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and disposable MariaDB"]
async fn failed_expansion_retains_history_and_does_not_publish_eligibility() -> TestResult {
	let fixture = fixture()?;
	with_database("expand_failure", |database| async move {
		let old = AppManager::new(
			database.clone(),
			release("1.0.0", &[&fixture.initial], false, 1)?,
		);
		old.initialize().await?;
		old.install("notes", MigrationPolicy::default()).await?;
		let running = old.start_runtime().await?;
		insert_note(&database, &fixture.existing).await?;
		let failure = Source {
			id: "20261211000300_missing_table".into(),
			up: "ALTER TABLE missing_expansion_table ADD COLUMN remark VARCHAR(80) NULL".into(),
			down: None,
		};
		let next = AppManager::new(
			database.clone(),
			release(
				"1.1.0",
				&[&fixture.initial, &fixture.expand, &failure],
				true,
				1,
			)?,
		);
		assert!(matches!(
			next.expand("notes").await,
			Err(AppManagementError::Database(_))
		));
		assert!(has_editor_column(&database).await?);
		let status: String = sqlx::query_scalar(
			"SELECT status FROM db3_app_migrations WHERE owner='notes' AND migration_id=?",
		)
		.bind(&failure.id)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(status, "failed");
		let proof: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM db3_app_schema_releases WHERE owner='notes' AND version='1.1.0'",
		)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(proof, 0);
		let previous_request = running.enter()?;
		insert_note(&database, &fixture.older_writer).await?;
		assert_titles(&database, &fixture).await?;
		drop(previous_request);
		let installed = old.describe_running(&running).await?.remove(0);
		assert!(installed.ready);
		assert_eq!(installed.installed_version.as_deref(), Some("1.0.0"));
		assert_eq!(installed.expanding_to.as_deref(), Some("1.1.0"));
		assert!(matches!(
			old.start_runtime().await,
			Err(AppManagementError::ExpansionPending { .. })
		));
		assert!(matches!(
			next.expand("notes").await,
			Err(AppManagementError::Migration(MigrationError::IncompleteHistory(_)))
		));
		running.close().await?;
		Ok(())
	})
	.await
}

/// Inspects the actual schema before and after the expansion and its reversal.
async fn has_editor_column(database: &Database) -> TestResultFor<bool> {
	Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='portable_migration_notes' AND COLUMN_NAME='editor_note')")
		.fetch_one(database.pool()).await?)
}

/// Writes only the initial release's columns before or after the upgrade.
async fn insert_note(database: &Database, note: &Note) -> TestResult {
	sqlx::query("INSERT INTO portable_migration_notes (id,title) VALUES (?,?)")
		.bind(note.id)
		.bind(&note.title)
		.execute(database.pool())
		.await?;
	Ok(())
}

/// Checks intact application values independently of migration ledger layout.
async fn assert_titles(database: &Database, fixture: &Fixture) -> TestResult {
	for note in [&fixture.existing, &fixture.older_writer] {
		let title: String =
			sqlx::query_scalar("SELECT title FROM portable_migration_notes WHERE id=?")
				.bind(note.id)
				.fetch_one(database.pool())
				.await?;
		assert_eq!(title, note.title);
	}
	Ok(())
}
