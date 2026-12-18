//! Real offline authored rollback, retained fingerprints, and uncertain reverse repair.
#[path = "../../../testing/mod.rs"]
mod support;
#[path = "migration_upgrade_contract.rs"]
mod shared;
use db3_app::apps::{
	AppDefinition, AppMaintenanceCommand, AppManagementError, AppManager, AppManifest, AppPath,
	Apps, InstallationState, JobDefinition, MigrationBaseline, MigrationRepair, RollbackRepair,
};
use db3_app::db::migrations::{
	InspectionSnapshot, Migration, MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet,
};
use db3_app::queue::{DispatchRequest, Queue};
use serde_json::json;
use std::sync::Arc;
use support::{with_database, TestResult};

/// Defines immutable forward/reverse assets without performing schema work during discovery.
fn catalogue(uncertain: bool) -> Apps {
	let mut app = AppDefinition::new(AppManifest::new("notes", "Notes", "1.0.0").unwrap());
	app.jobs.push(JobDefinition::new("perform", 1));
	let first = Migration::new(
		"20261110000100_records",
		b"CREATE TABLE notes_records(id BIGINT PRIMARY KEY,value VARCHAR(80))".to_vec(),
		Some(b"DROP TABLE notes_records".to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	let up = if uncertain {
		"ALTER TABLE notes_records ADD COLUMN extra TEXT NULL; CREATE TABLE notes_aux(id BIGINT PRIMARY KEY)"
	} else {
		"ALTER TABLE notes_records ADD COLUMN extra TEXT NULL"
	};
	let down = if uncertain {
		"ALTER TABLE notes_records DROP COLUMN extra; DROP TABLE notes_aux"
	} else {
		"ALTER TABLE notes_records DROP COLUMN extra"
	};
	let second = Migration::new(
		"20261110000200_extra",
		up.as_bytes().to_vec(),
		Some(down.as_bytes().to_vec()),
		MigrationSafety::Additive,
	)
	.unwrap();
	app.migrations = Some(
		MigrationSet::new(
			MigrationScope::new("notes").unwrap(),
			"1.0.0".parse().unwrap(),
			vec![first, second],
		)
		.unwrap(),
	);
	Apps::new(vec![app]).unwrap()
}
/// Allows only the explicitly requested destructive authored reverse operation.
fn destructive() -> MigrationPolicy {
	MigrationPolicy {
		allow_destructive: true,
		..Default::default()
	}
}

/// Adopts two authored migrations at once and protects the unchanged legacy data from down SQL.
#[tokio::test]
async fn adopted_migrations_remain_forward_only() -> TestResult {
	with_database("baseline_floor", |database| async move {
		let manager = AppManager::new(database.clone(), catalogue(false));
		manager.initialize().await?;
		sqlx::query("CREATE TABLE notes_records(id BIGINT PRIMARY KEY,value VARCHAR(80),extra TEXT NULL)")
			.execute(database.pool()).await?;
		sqlx::query("INSERT INTO notes_records(id,value,extra) VALUES(1,'legacy','retained')")
			.execute(database.pool()).await?;
		let snapshot: InspectionSnapshot = serde_json::from_value(json!({
			"formatVersion": 1, "dialect": "mariadb", "tables": [{
				"name": "notes_records", "indexes": [], "foreignKeys": [], "columns": [
					{"name":"id","type":"bigint","nullable":false,"primary":true,"unique":false},
					{"name":"value","type":"varchar(80)","nullable":true,"primary":false,"unique":false},
					{"name":"extra","type":"text","nullable":true,"primary":false,"unique":false}
				]
			}]
		}))?;
		let baseline = MigrationBaseline { snapshot: &snapshot, owned_tables: &["notes_records"], views: &[] };
		let adopted = manager.install_with_baseline("notes", MigrationPolicy::default(), &baseline).await?;
		assert!(adopted.applied.is_empty());
		assert_eq!(adopted.baselined, ["20261110000100_records", "20261110000200_extra"]);
		assert_eq!(adopted.installation.state, InstallationState::Enabled);
		manager.check_installed("notes").await?;
		manager.disable("notes").await?;
		let failure = manager.rollback("notes", destructive()).await.expect_err("baseline allowed a reversal");
		assert!(failure.to_string().contains("adopted migrations are forward-only"));
		let extra: String = sqlx::query_scalar("SELECT extra FROM notes_records WHERE id=1")
			.fetch_one(database.pool()).await?;
		assert_eq!(extra, "retained");
		Ok(())
	}).await
}

/// Runtime/work checks precede DDL, and successful rollback keeps identity for a safe reinstall.
#[tokio::test]
async fn authored_reverse_is_offline_guarded_and_retains_fingerprint() -> TestResult {
	with_database("rollback", |database| async move {
		let manager = AppManager::new(database.clone(), catalogue(false));
		manager.initialize().await?;
		Queue::initialize(&database).await?;
		manager.install("notes", MigrationPolicy::default()).await?;
		let id = "20261110000200_extra";
		let checksum: String = sqlx::query_scalar(
			"SELECT CAST(checksum AS CHAR) FROM db3_app_migrations WHERE owner='notes' AND migration_id=?",
		)
		.bind(id)
		.fetch_one(database.pool())
		.await?;
		let runtime = manager.start_runtime().await?;
		assert!(matches!(
			manager.rollback("notes", destructive()).await,
			Err(AppManagementError::RuntimesPresent)
		));
		let queue = Queue::new(Arc::clone(&runtime))?;
		queue
			.dispatch(DispatchRequest::new(AppPath::new("notes")?, "notes.perform", 1, json!({})))
			.await?;
		runtime.close().await?;
		assert!(manager.disable("notes").await.is_err());
		let runtime = manager.start_runtime().await?;
		let queue = Queue::new(Arc::clone(&runtime))?;
		let job = queue
			.claim(&["default".into()], std::time::Duration::from_secs(3))
			.await?
			.expect("the pending job can drain");
		queue.complete(&job).await?;
		runtime.close().await?;

		assert!(matches!(
			manager.rollback("notes", destructive()).await,
			Err(AppManagementError::Invalid(message)) if message.contains("disable or uninstall")
		));
		assert_eq!(manager.status().await?[0].state, InstallationState::Enabled);
		manager.disable("notes").await?;
		assert!(manager.rollback("notes", MigrationPolicy::default()).await.is_err());
		assert_eq!(manager.rollback("notes", destructive()).await?, id);
		let row: (String, String) = sqlx::query_as(
			"SELECT CAST(checksum AS CHAR), CAST(status AS CHAR) FROM db3_app_migrations WHERE owner='notes' AND migration_id=?",
		)
		.bind(id)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(row, (checksum, "rolled_back".into()));
		assert_eq!(manager.status().await?[0].state, InstallationState::Failed);

		manager.install("notes", MigrationPolicy::default()).await?;
		let columns: i64 = sqlx::query_scalar(
			"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='notes_records' AND COLUMN_NAME='extra'",
		)
		.fetch_one(database.pool())
		.await?;
		assert_eq!(columns, 1);
		Ok(())
	})
	.await
}

/// Partial MariaDB DDL cannot be blindly retried or repaired through the forward-only pathway.
#[tokio::test]
async fn uncertain_reverse_requires_exact_inspected_repair() -> TestResult {
	with_database("reverse_repair",|database|async move{
		let manager=AppManager::new(database.clone(),catalogue(true));manager.initialize().await?;manager.install("notes",MigrationPolicy::default()).await?;
		let checksum:String=sqlx::query_scalar("SELECT CAST(checksum AS CHAR) FROM db3_app_migrations WHERE owner='notes' AND migration_id='20261110000200_extra'").fetch_one(database.pool()).await?;
		manager.disable("notes").await?;
		// The second drop will fail, while the intended final reverse schema is inspectable.
		sqlx::query("DROP TABLE notes_aux").execute(database.pool()).await?;assert!(manager.rollback("notes",destructive()).await.is_err());let status:String=sqlx::query_scalar("SELECT CAST(status AS CHAR) FROM db3_app_migrations WHERE owner='notes' AND migration_id='20261110000200_extra'").fetch_one(database.pool()).await?;assert_eq!(status,"rollback_failed");assert!(manager.install("notes",MigrationPolicy::default()).await.is_err());assert!(manager.repair_migration("notes","20261110000200_extra",&checksum,MigrationRepair::AppliedAfterInspection).await.is_err());
		assert!(manager.repair_rollback("notes","20261110000200_extra","wrong",RollbackRepair::RolledBackAfterInspection).await.is_err());manager.repair_rollback("notes","20261110000200_extra",&checksum,RollbackRepair::RolledBackAfterInspection).await?;manager.install("notes",MigrationPolicy::default()).await?;assert_eq!(manager.status().await?[0].state,InstallationState::Enabled);Ok(())
	}).await
}

/// The shipped command adapter preserves app state on rejected intent and records inspected repair.
#[tokio::test]
async fn console_preserves_atomic_intent_and_recovers_lost_acknowledgement() -> TestResult {
	with_database("reverse_console", |database| async move {
		let manager = AppManager::new(database.clone(), catalogue(false));
		manager.initialize().await?;
		execute_command(&manager, &["apps:install", "notes"]).await?;
		let id = "20261110000200_extra";
		let checksum: String = sqlx::query_scalar(
			"SELECT CAST(checksum AS CHAR) FROM db3_app_migrations WHERE owner='notes' AND migration_id=?",
		)
		.bind(id)
		.fetch_one(database.pool())
		.await?;
		sqlx::query("INSERT INTO notes_records(id,value,extra) VALUES(1,'kept','removed')")
			.execute(database.pool())
			.await?;
		assert!(execute_command(&manager, &["apps:rollback", "notes"]).await.is_err());
		execute_command(&manager, &["apps:uninstall", "notes"]).await?;
		let rollback = ["apps:rollback", "notes", "--allow-contract"];
		sqlx::raw_sql("CREATE TRIGGER reject_reverse_intent BEFORE UPDATE ON db3_app_migrations FOR EACH ROW
			BEGIN IF NEW.status='reverting' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects intent'; END IF; END")
			.execute(database.pool())
			.await?;
		assert!(execute_command(&manager, &rollback).await.is_err());
		assert_eq!(manager.status().await?[0].state, InstallationState::Uninstalled);
		let annotation: String = sqlx::query_scalar("SELECT extra FROM notes_records WHERE id=1")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(annotation, "removed");
		sqlx::query("DROP TRIGGER reject_reverse_intent").execute(database.pool()).await?;

		sqlx::raw_sql("CREATE TRIGGER reject_reverse_ack BEFORE UPDATE ON db3_app_migrations FOR EACH ROW
			BEGIN IF NEW.status='rolled_back' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects acknowledgement'; END IF; END")
			.execute(database.pool())
			.await?;
		assert!(execute_command(&manager, &rollback).await.is_err());
		assert_eq!(manager.status().await?[0].state, InstallationState::Failed);
		assert!(execute_command(&manager, &["apps:install", "notes"]).await.is_err());
		let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='notes_records' AND COLUMN_NAME='extra'")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(remaining, 0);
		sqlx::query("DROP TRIGGER reject_reverse_ack").execute(database.pool()).await?;
		assert!(execute_command(&manager, &["apps:repair", "notes", id, "wrong", "--rolled-back"]).await.is_err());
		assert!(execute_command(&manager, &["apps:repair", "notes", id, &checksum, "--applied"]).await.is_err());
		execute_command(&manager, &["apps:repair", "notes", id, &checksum, "--rolled-back"]).await?;
		let row: (String, String) = sqlx::query_as("SELECT CAST(checksum AS CHAR),CAST(status AS CHAR)
			FROM db3_app_migrations WHERE owner='notes' AND migration_id=?")
			.bind(id)
			.fetch_one(database.pool())
			.await?;
		assert_eq!(row, (checksum, "rolled_back".into()));
		execute_command(&manager, &["apps:install", "notes"]).await?;
		let row: (String, Option<String>) = sqlx::query_as("SELECT value,extra FROM notes_records WHERE id=1")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(row, ("kept".into(), None));
		Ok(())
	})
	.await
}

/// Parses the same command line as the starter and Notes consoles before invoking the app manager.
async fn execute_command(
	manager: &AppManager,
	arguments: &[&str],
) -> Result<String, AppManagementError> {
	let arguments: Vec<String> = arguments.iter().map(|value| (*value).to_owned()).collect();
	AppMaintenanceCommand::parse(&arguments)?
		.expect("an app maintenance command")
		.execute(manager)
		.await
}
