//! Real MariaDB evidence for offline installation and runtime admission safety.

#[path = "../../../testing/mod.rs"]
mod support;
#[path = "work.rs"]
mod work;

use db3_app::db::fields::{IntegerField, StringField};
use std::sync::Arc;
use std::time::Duration;

use db3_app::apps::{
	AppDefinition, AppManagementError, AppManager, AppManifest, Apps, InstallationState,
	MigrationRepair, ModelDefinition, RecoveryConfirmation,
};
use db3_app::db::migrations::{
	Migration, MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet,
};
use db3_app::db::{Field, Model};
use support::with_database;

/// Constructs inert test code with one immutable migration and one owned model.
fn notes(version: &str, sql: &str) -> AppDefinition {
	let mut definition = AppDefinition::new(AppManifest::new("notes", "Notes", version).unwrap());
	definition.models.push(ModelDefinition::new(
		"Record",
		Model::new(
			"notes_records",
			"id",
			vec![
				Field::new("id", IntegerField::default()).required(),
				Field::new("value", StringField::new(100)).required(),
			],
		)
		.unwrap(),
	));
	definition.migrations = Some(
		MigrationSet::new(
			MigrationScope::new("notes").unwrap(),
			version.parse().unwrap(),
			vec![Migration::new(
				"20261109000100_records",
				sql.as_bytes().to_vec(),
				None,
				MigrationSafety::Additive,
			)
			.unwrap()],
		)
		.unwrap(),
	);
	definition
}

/// Creates a minimal definition without database or resource side effects.
fn simple(id: &str) -> AppDefinition {
	AppDefinition::new(AppManifest::new(id, id, "1.0.0").unwrap())
}

const CREATE_NOTES: &str =
	"CREATE TABLE notes_records (id BIGINT PRIMARY KEY, value VARCHAR(100) NOT NULL)";

/// Uninstall never executes down or drops rows, and reinstall validates retained history.
#[tokio::test]
async fn install_uninstall_and_reinstall_preserve_owned_data() {
	with_database("app_reinstall", |database| async move {
		let manager = AppManager::new(
			database.clone(),
			Apps::new(vec![notes("1.0.0", CREATE_NOTES)]).unwrap(),
		);
		assert!(
			manager.start_runtime().await.is_err(),
			"boot cannot create metadata"
		);
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		sqlx::query("INSERT INTO notes_records VALUES (1,'retained')")
			.execute(database.pool())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		assert_eq!(runtime.active_apps().describe()[0].path.as_str(), "notes");
		assert!(matches!(
			manager.uninstall("notes").await,
			Err(AppManagementError::RuntimesPresent)
		));
		runtime.close().await.unwrap();
		manager.uninstall("notes").await.unwrap();
		assert_eq!(
			manager.status().await.unwrap()[0].state,
			InstallationState::Uninstalled
		);
		let runtime = manager.start_runtime().await.unwrap();
		assert!(runtime.active_apps().describe().is_empty());
		runtime.close().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let value: String = sqlx::query_scalar("SELECT value FROM notes_records WHERE id=1")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!(value, "retained");
		let count: i64 =
			sqlx::query_scalar("SELECT COUNT(*) FROM db3_app_migrations WHERE owner='notes'")
				.fetch_one(database.pool())
				.await
				.unwrap();
		assert_eq!(count, 1);
	})
	.await;
}

/// Multiple processes coexist, while close drains permits and unclean markers fail closed.
#[tokio::test]
async fn runtime_admission_drains_and_preserves_unclean_markers() {
	with_database("app_runtime", |database| async move {
		let manager = AppManager::new(database, Apps::new(vec![simple("notes")]).unwrap());
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let first = manager.start_runtime().await.unwrap();
		let second = manager.start_runtime().await.unwrap();
		assert_eq!(manager.runtime_ids().await.unwrap().len(), 2);
		assert!(manager
			.recover_runtime(first.id(), RecoveryConfirmation::AllProcessesStopped)
			.await
			.is_err());
		let setup_refusal = manager.initialize().await;
		assert!(
			matches!(setup_refusal, Err(AppManagementError::RuntimesPresent)),
			"unexpected live-runtime setup result: {setup_refusal:?}"
		);
		let permit = first.enter().unwrap();
		assert!(
			tokio::time::timeout(Duration::from_millis(20), first.close())
				.await
				.is_err()
		);
		assert!(first.enter().is_err());
		drop(permit);
		first.close().await.unwrap();
		assert!(manager.uninstall("notes").await.is_err());
		second.close().await.unwrap();
		let unclean = manager.start_runtime().await.unwrap();
		let id = unclean.id().to_owned();
		drop(unclean);
		assert!(matches!(
			manager.uninstall("notes").await,
			Err(AppManagementError::RuntimesPresent)
		));
		let mut recovered = false;
		for _ in 0..30 {
			if manager
				.recover_runtime(&id, RecoveryConfirmation::AllProcessesStopped)
				.await
				.is_ok()
			{
				recovered = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		assert!(
			recovered,
			"dropped dedicated connection must release its process lock"
		);
		manager.uninstall("notes").await.unwrap();
	})
	.await;
}

/// Failed marker deletion releases admission before returning and permits an immediate close retry.
#[tokio::test]
async fn runtime_close_failure_releases_admission_for_retry() {
	with_database("app_close_retry", |database| async move {
		let manager = AppManager::new(database.clone(), Apps::new(vec![simple("notes")]).unwrap());
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let runtime = manager.start_runtime().await.unwrap();
		// Simulate inaccessible marker metadata within this disposable database.
		sqlx::query("RENAME TABLE db3_app_runtimes TO unavailable_runtimes")
			.execute(database.pool())
			.await
			.unwrap();
		assert!(matches!(
			runtime.close().await,
			Err(AppManagementError::Database(_))
		));
		assert!(matches!(
			runtime.enter(),
			Err(AppManagementError::RuntimeClosing)
		));
		sqlx::query("RENAME TABLE unavailable_runtimes TO db3_app_runtimes")
			.execute(database.pool())
			.await
			.unwrap();
		assert!(matches!(
			manager.initialize().await,
			Err(AppManagementError::RuntimesPresent)
		));
		runtime.close().await.unwrap();
		manager.uninstall("notes").await.unwrap();
	})
	.await;
}

/// Durable dependencies survive omitted compiled dependants and prevent incompatible upgrades.
#[tokio::test]
async fn installed_dependencies_and_children_cannot_be_stranded() {
	with_database("app_dependencies", |database| async move {
		let mut parent = simple("notes");
		parent.children.push(simple("reports"));
		let mut dependent = simple("crm");
		dependent.manifest.requires.insert("notes".into(), 1);
		let manager = AppManager::new(
			database.clone(),
			Apps::new(vec![parent, dependent]).unwrap(),
		);
		manager.initialize().await.unwrap();
		assert!(manager
			.install("notes/reports", MigrationPolicy::default())
			.await
			.is_err());
		assert!(manager
			.install("crm", MigrationPolicy::default())
			.await
			.is_err());
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		manager
			.install("notes/reports", MigrationPolicy::default())
			.await
			.unwrap();
		manager
			.install("crm", MigrationPolicy::default())
			.await
			.unwrap();
		assert!(manager.uninstall("notes").await.is_err());
		let mut replacement = simple("notes");
		replacement.manifest.version = "2.0.0".into();
		replacement.manifest.api_version = 2;
		let incomplete_host =
			AppManager::new(database.clone(), Apps::new(vec![replacement]).unwrap());
		assert!(incomplete_host
			.install("notes", MigrationPolicy::default())
			.await
			.is_err());
		assert!(
			incomplete_host.start_runtime().await.is_err(),
			"enabled missing code must fail boot"
		);
		manager.uninstall("crm").await.unwrap();
		manager.uninstall("notes/reports").await.unwrap();
		manager.uninstall("notes").await.unwrap();
	})
	.await;
}

/// Pending-before-DDL records prevent automatic replay after a partial multi-statement failure.
#[tokio::test]
async fn partial_ddl_fails_closed_until_explicit_inspected_repair() {
	with_database("app_ddl_failure", |database| async move {
		let sql = format!("{CREATE_NOTES}; INSERT INTO notes_records VALUES (1,'first'); INSERT INTO missing_table VALUES (1)");
		let definition = notes("1.0.0", &sql);
		let checksum = definition.migrations.as_ref().unwrap().migrations()[0].checksum().to_owned();
		let manager = AppManager::new(database.clone(), Apps::new(vec![definition]).unwrap());
		manager.initialize().await.unwrap();
		assert!(manager.install("notes", MigrationPolicy::default()).await.is_err());
		assert_eq!(manager.status().await.unwrap()[0].state, InstallationState::Failed);
		assert!(manager.install("notes", MigrationPolicy::default()).await.is_err());
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM notes_records").fetch_one(database.pool()).await.unwrap();
		assert_eq!(count, 1, "the successful first statements must not be replayed");
		let runtime = manager.start_runtime().await.unwrap();
		assert!(runtime.active_apps().describe().is_empty());
		runtime.close().await.unwrap();
		assert!(manager.repair_migration("notes", "20261109000100_records", "wrong", MigrationRepair::AppliedAfterInspection).await.is_err());
		// Complete the failed authored statement manually before attesting inspection.
		sqlx::query("CREATE TABLE missing_table (id BIGINT PRIMARY KEY)").execute(database.pool()).await.unwrap();
		sqlx::query("INSERT INTO missing_table VALUES (1)").execute(database.pool()).await.unwrap();
		manager.repair_migration("notes", "20261109000100_records", &checksum, MigrationRepair::AppliedAfterInspection).await.unwrap();
		manager.install("notes", MigrationPolicy::default()).await.unwrap();
		assert_eq!(manager.status().await.unwrap()[0].state, InstallationState::Enabled);
	}).await;
}

/// Boot checks source checksums/releases and schema shape without performing catch-up migrations.
#[tokio::test]
async fn boot_and_reinstall_reject_drift_and_downgrades() {
	with_database("app_drift", |database| async move {
		let definition = notes("2.0.0", CREATE_NOTES);
		let manager = AppManager::new(database.clone(), Apps::new(vec![definition]).unwrap());
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let edited = AppManager::new(
			database.clone(),
			Apps::new(vec![notes("2.0.0", &format!("{CREATE_NOTES}; SELECT 1"))]).unwrap(),
		);
		assert!(edited.start_runtime().await.is_err());
		assert!(edited
			.install("notes", MigrationPolicy::default())
			.await
			.is_err());
		let old = AppManager::new(
			database.clone(),
			Apps::new(vec![notes("1.0.0", CREATE_NOTES)]).unwrap(),
		);
		assert!(old.start_runtime().await.is_err());
		assert!(old
			.install("notes", MigrationPolicy::default())
			.await
			.is_err());
		sqlx::query("ALTER TABLE notes_records DROP COLUMN value")
			.execute(database.pool())
			.await
			.unwrap();
		assert!(manager.start_runtime().await.is_err());
		assert!(manager.runtime_ids().await.unwrap().is_empty());
	})
	.await;
}

/// A second administrative process cannot enter while migration SQL still owns maintenance.
#[tokio::test]
async fn maintenance_lock_serializes_independent_managers() {
	with_database("app_lock", |database| async move {
		let mut definition = simple("notes");
		definition.migrations = Some(
			MigrationSet::new(
				MigrationScope::new("notes").unwrap(),
				"1.0.0".parse().unwrap(),
				vec![Migration::new(
					"20261109000100_wait",
					b"SELECT SLEEP(0.2)".to_vec(),
					None,
					MigrationSafety::Additive,
				)
				.unwrap()],
			)
			.unwrap(),
		);
		let first = Arc::new(AppManager::new(
			database.clone(),
			Apps::new(vec![definition.clone()]).unwrap(),
		));
		let second = AppManager::new(database.clone(), Apps::new(vec![definition]).unwrap());
		first.initialize().await.unwrap();
		let running = {
			let first = Arc::clone(&first);
			tokio::spawn(async move { first.install("notes", MigrationPolicy::default()).await })
		};
		for _ in 0..100 {
			let pending: i64 = sqlx::query_scalar(
				"SELECT COUNT(*) FROM db3_app_migrations WHERE status='pending'",
			)
			.fetch_one(database.pool())
			.await
			.unwrap();
			if pending == 1 {
				break;
			}
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
		assert!(matches!(
			second.install("notes", MigrationPolicy::default()).await,
			Err(AppManagementError::MaintenanceBusy)
		));
		// Runtime admission waits for the short maintenance owner rather than failing spuriously.
		let runtime = second.start_runtime().await.unwrap();
		running.await.unwrap().unwrap();
		runtime.close().await.unwrap();
	})
	.await;
}

/// Simultaneous worker processes start and drain without caller-managed lock retries.
#[tokio::test]
async fn concurrent_runtime_start_and_close_wait_for_short_admission_locks() {
	with_database("app_concurrent", |database| async move {
		let first = AppManager::new(database.clone(), Apps::new(vec![simple("notes")]).unwrap());
		let second = AppManager::new(database, Apps::new(vec![simple("notes")]).unwrap());
		first.initialize().await.unwrap();
		first
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		let (left, right) = tokio::join!(first.start_runtime(), second.start_runtime());
		let left = left.unwrap();
		let right = right.unwrap();
		assert_ne!(left.id(), right.id());
		assert_eq!(first.runtime_ids().await.unwrap().len(), 2);
		let (left_closed, right_closed) = tokio::join!(left.close(), right.close());
		left_closed.unwrap();
		right_closed.unwrap();
		assert!(first.runtime_ids().await.unwrap().is_empty());
		first.uninstall("notes").await.unwrap();
	})
	.await;
}

/// Cancellation after a persisted pending marker cannot authorize automatic SQL replay.
#[tokio::test]
async fn cancelled_install_retains_an_uncertain_migration() {
	with_database("app_cancel", |database| async move {
		let barrier = format!("db3_test_cancel_{}", ulid::Ulid::new());
		let mut blocker = database.pool().acquire().await.unwrap();
		let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
			.bind(&barrier)
			.fetch_one(&mut *blocker)
			.await
			.unwrap();
		assert_eq!(acquired, Some(1));
		let mut definition = simple("notes");
		definition.migrations = Some(
			MigrationSet::new(
				MigrationScope::new("notes").unwrap(),
				"1.0.0".parse().unwrap(),
				vec![Migration::new(
					"20261109000100_wait",
					format!("SELECT GET_LOCK('{barrier}', 10); SELECT RELEASE_LOCK('{barrier}')")
						.into_bytes(),
					None,
					MigrationSafety::Additive,
				)
				.unwrap()],
			)
			.unwrap(),
		);
		let manager = Arc::new(AppManager::new(
			database.clone(),
			Apps::new(vec![definition]).unwrap(),
		));
		manager.initialize().await.unwrap();
		let running = {
			let manager = Arc::clone(&manager);
			tokio::spawn(async move { manager.install("notes", MigrationPolicy::default()).await })
		};
		let mut observed = false;
		for _ in 0..100 {
			let pending: i64 = sqlx::query_scalar(
				"SELECT COUNT(*) FROM db3_app_migrations WHERE status='pending'",
			)
			.fetch_one(database.pool())
			.await
			.unwrap();
			if pending == 1 {
				observed = true;
				break;
			}
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
		assert!(observed);
		running.abort();
		assert!(running.await.unwrap_err().is_cancelled());
		assert_eq!(
			manager.status().await.unwrap()[0].state,
			InstallationState::Failed
		);
		let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
			.bind(&barrier)
			.fetch_one(&mut *blocker)
			.await
			.unwrap();
		assert_eq!(released, Some(1));
		drop(blocker);
		// Observe cancellation cleanup at the server before asserting the durable
		// refusal; a fixed sleep cannot establish that its pending query has ended.
		tokio::time::timeout(Duration::from_secs(3), async {
			loop {
				let held: Option<i64> = sqlx::query_scalar(
					"SELECT IS_USED_LOCK(CONCAT('db3_apps_', LEFT(SHA2(DATABASE(), 256), 32)))",
				)
				.fetch_one(database.pool())
				.await
				.unwrap();
				if held.is_none() {
					break;
				}
				tokio::time::sleep(Duration::from_millis(2)).await;
			}
		})
		.await
		.expect("cancelled installer must release its dedicated maintenance connection");
		let reinstall = manager.install("notes", MigrationPolicy::default()).await;
		assert!(
			matches!(
				reinstall,
				Err(AppManagementError::Migration(
					db3_app::db::migrations::MigrationError::IncompleteHistory(_)
				))
			),
			"unexpected retry after cancelled migration: {reinstall:?}"
		);
		let status: String = sqlx::query_scalar("SELECT status FROM db3_app_migrations")
			.fetch_one(database.pool())
			.await
			.unwrap();
		assert_eq!(status, "pending");
	})
	.await;
}

/// Nonterminal durable jobs and uncertain schedule dispatches block both upgrade and removal.
#[tokio::test]
async fn outstanding_work_refuses_upgrade_and_uninstall() {
	with_database("app_pending", |database| async move {
		let manager = AppManager::new(database.clone(), Apps::new(vec![simple("notes")]).unwrap());
		manager.initialize().await.unwrap();
		manager.install("notes", MigrationPolicy::default()).await.unwrap();
		// These rows use the shared storage boundary and emulate already persisted work.
		sqlx::query("CREATE TABLE db3_queue_jobs (owner VARCHAR(255), status VARCHAR(16))").execute(database.pool()).await.unwrap();
		sqlx::query("CREATE TABLE db3_schedule_occurrences (owner VARCHAR(255), status VARCHAR(16))").execute(database.pool()).await.unwrap();
		for (table, state) in [("db3_queue_jobs", "pending"), ("db3_queue_jobs", "running"), ("db3_schedule_occurrences", "pending")] {
			sqlx::query(&format!("INSERT INTO {table} VALUES ('notes',?)")).bind(state).execute(database.pool()).await.unwrap();
			assert!(manager.uninstall("notes").await.is_err());
			assert!(manager.install("notes", MigrationPolicy::default()).await.is_err());
			sqlx::query(&format!("DELETE FROM {table}")).execute(database.pool()).await.unwrap();
		}
		sqlx::query("INSERT INTO db3_queue_jobs VALUES ('notes','failed'),('notes','succeeded'),('another','pending')").execute(database.pool()).await.unwrap();
		sqlx::query("INSERT INTO db3_schedule_occurrences VALUES ('notes','enqueued')").execute(database.pool()).await.unwrap();
		manager.uninstall("notes").await.unwrap();
		assert_eq!(manager.status().await.unwrap()[0].state, InstallationState::Uninstalled);
	}).await;
}

/// Inaccessible or broken safety metadata cannot masquerade as an uninitialized service.
#[tokio::test]
async fn metadata_probe_errors_fail_closed() {
	with_database("app_metadata", |database| async move {
		let manager = AppManager::new(database.clone(), Apps::new(vec![simple("notes")]).unwrap());
		manager.initialize().await.unwrap();
		manager
			.install("notes", MigrationPolicy::default())
			.await
			.unwrap();
		// A broken view yields a real metadata-access failure without creating global test users/grants.
		sqlx::query("CREATE TABLE notes_work (owner VARCHAR(255), status VARCHAR(16))")
			.execute(database.pool())
			.await
			.unwrap();
		sqlx::query("CREATE VIEW db3_queue_jobs AS SELECT owner,status FROM notes_work")
			.execute(database.pool())
			.await
			.unwrap();
		sqlx::query("DROP TABLE notes_work")
			.execute(database.pool())
			.await
			.unwrap();
		let refusal = manager.uninstall("notes").await.unwrap_err();
		match refusal {
			AppManagementError::Database(sqlx::Error::Database(error)) => {
				assert_ne!(
					error
						.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
						.unwrap()
						.number(),
					1146
				);
			}
			error => panic!("expected direct safety metadata error, got {error:?}"),
		}
		assert_eq!(
			manager.status().await.unwrap()[0].state,
			InstallationState::Enabled
		);
		assert!(manager
			.install("notes", MigrationPolicy::default())
			.await
			.is_err());
	})
	.await;
}
