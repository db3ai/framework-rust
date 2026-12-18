//! App lifecycle hooks exercised through the durable app manager and shared trace.

#[path = "../../../testing/mod.rs"]
mod support;

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use db3_app::apps::{
	AppAction, AppDefinition, AppLifecycle, AppManagementError, AppManager, AppManifest, Apps,
	InstallationState, ManagedGeneration, ManagedHost, ManagedHostError,
};
use db3_app::db::migrations::{
	Migration, MigrationPolicy, MigrationSafety, MigrationScope, MigrationSet,
};
use serde::Deserialize;
use support::{with_database, TestResult};
use tokio::sync::Notify;

#[derive(Deserialize)]
struct LifecycleFixture {
	version: u32,
	dependency: String,
	feature: String,
	trace: Vec<String>,
}

/// Reads the portable dependency order and partial-start observations.
fn fixture() -> Result<LifecycleFixture, Box<dyn std::error::Error + Send + Sync>> {
	let raw = read_fixture("app-lifecycle-v1.json")?;
	let fixture: LifecycleFixture = serde_json::from_slice(&raw)?;
	assert_eq!(fixture.version, 1);
	Ok(fixture)
}

/// Reads versioned fixtures from the shared checkout used by conformance tests.
fn read_fixture(name: &str) -> std::io::Result<Vec<u8>> {
	let root = std::env::var_os("DB3_CONTRACTS_DIR")
		.map(PathBuf::from)
		.unwrap_or_else(|| {
			PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../contracts")
		});
	std::fs::read(root.join("fixtures").join(name))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManagementFixture {
	version: u32,
	action: String,
	competing_action: String,
	refusal: String,
}

/// Checks competing processes, admission during draining and recovery after an authored refusal.
#[tokio::test]
async fn managed_host_drains_and_restores() -> TestResult {
	with_database("managed_apps", |database| async move {
		let fixture: ManagementFixture =
			serde_json::from_slice(&read_fixture("app-management-v1.json")?)?;
		assert_eq!(fixture.version, 1);
		let action = AppAction::parse(&fixture.action).expect("shared action");
		let competing = AppAction::parse(&fixture.competing_action).expect("competing action");
		let stopped = Arc::new(AtomicUsize::new(0));
		let mut definition = AppDefinition::new(AppManifest::new("reports", "Reports", "1.0.0")?);
		definition.lifecycle = AppLifecycle::default()
			.start({
				let stopped = stopped.clone();
				move |startup| {
					let stopped = stopped.clone();
					Box::pin(async move {
						startup.defer(move || {
							stopped.fetch_add(1, Ordering::SeqCst);
							async { Ok(()) }
						});
						Ok(())
					})
				}
			})
			.before_uninstall(move |_| {
				let refusal = fixture.refusal.clone();
				Box::pin(async move { Err(std::io::Error::other(refusal).into()) })
			});
		let manager = Arc::new(AppManager::new(database, Apps::new(vec![definition])?));
		manager.initialize().await?;
		manager
			.install("reports", MigrationPolicy::default())
			.await?;
		let first = manager.start_runtime().await?;
		let quiescing = Arc::new(Notify::new());
		let host = ManagedHost::new(
			ManagedGeneration {
				manager: manager.clone(),
				runtime: first.clone(),
				service: first.clone(),
				dispose: None,
				quiesce: Some(Arc::new({
					let quiescing = quiescing.clone();
					move || {
						quiescing.notify_one();
						Box::pin(async { Ok(()) })
					}
				})),
			},
			{
				let manager = manager.clone();
				move || {
					let manager = manager.clone();
					Box::pin(async move {
						let runtime = manager.start_runtime().await?;
						Ok(ManagedGeneration {
							manager,
							runtime: runtime.clone(),
							service: runtime,
							quiesce: None,
							dispose: None,
						})
					})
				}
			},
			Duration::from_secs(5),
		);
		let checked = async {
			let second = manager.start_runtime().await?;
			let rejected = host.manage(action, "reports").await;
			second.close().await?;
			assert!(matches!(
				rejected,
				Err(ManagedHostError::Operation(
					AppManagementError::RuntimesPresent
				))
			));
			let active = host.acquire()?;
			let changing = tokio::spawn({
				let host = host.clone();
				async move { host.manage(action, "reports").await }
			});
			tokio::time::timeout(Duration::from_secs(5), quiescing.notified()).await?;
			assert!(matches!(host.acquire(), Err(ManagedHostError::Unavailable)));
			assert!(matches!(
				manager.expand("reports").await,
				Err(AppManagementError::MaintenanceBusy)
			));
			assert!(matches!(
				host.manage(competing, "reports").await,
				Err(ManagedHostError::Busy)
			));
			let nested = active.service().enter()?;
			assert_eq!(active.service().id(), first.id());
			assert_eq!(
				active.service().active_apps().describe()[0].path.as_str(),
				"reports"
			);
			assert_eq!(stopped.load(Ordering::SeqCst), 1);
			drop(nested);
			drop(active);
			assert!(matches!(
				changing.await?,
				Err(ManagedHostError::Operation(AppManagementError::Lifecycle {
					phase: "before uninstall",
					..
				}))
			));
			assert_eq!(stopped.load(Ordering::SeqCst), 2);
			let replacement = host.acquire()?;
			assert_ne!(replacement.service().id(), first.id());
			assert_eq!(
				replacement.service().active_apps().describe()[0]
					.path
					.as_str(),
				"reports"
			);
			Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
		}
		.await;
		let closed = host.close().await;
		checked?;
		closed?;
		Ok(())
	})
	.await
}

/// Checks transactional setup, an explicit offline upgrade and a recoverable uninstall refusal.
#[tokio::test]
async fn maintenance_hooks_commit_with_the_app_state() -> TestResult {
	with_database("hook_install", |database| async move {
		let attempts = Arc::new(AtomicUsize::new(0));
		let refuse = Arc::new(AtomicBool::new(true));
		let mut app = AppDefinition::new(AppManifest::new("reports", "Reports", "1.0.0")?);
		app.migrations = Some(MigrationSet::new(
			MigrationScope::new("reports")?,
			"1.0.0".parse()?,
			vec![Migration::new(
				"20261212000100_create_reports_setup",
				b"CREATE TABLE reports_setup (id INT PRIMARY KEY, setting VARCHAR(24) NOT NULL) ENGINE=InnoDB".to_vec(),
				None,
				MigrationSafety::Additive,
			)?],
		)?);
		app.lifecycle = AppLifecycle::default()
			.after_install({
				let attempts = Arc::clone(&attempts);
				move |connection| {
					let attempt = attempts.fetch_add(1, Ordering::SeqCst);
					Box::pin(async move {
						sqlx::query("INSERT INTO reports_setup VALUES (1,'hourly') ON DUPLICATE KEY UPDATE setting='hourly'")
							.execute(connection)
							.await?;
						if attempt == 0 {
							return Err(std::io::Error::other("setup interrupted").into());
						}
						Ok(())
					})
				}
			})
			.before_uninstall({
				let refuse = Arc::clone(&refuse);
				move |connection| {
					let refuse = refuse.load(Ordering::SeqCst);
					Box::pin(async move {
						if refuse {
							sqlx::query("UPDATE reports_setup SET setting='withdrawing' WHERE id=1")
								.execute(connection)
								.await?;
							return Err(std::io::Error::other("the reports app is still in use").into());
						}
						Ok(())
					})
				}
			});
		let manager = AppManager::new(database.clone(), Apps::new(vec![app.clone()])?);
		manager.initialize().await?;
		assert!(matches!(
			manager.install("reports", MigrationPolicy::default()).await,
			Err(AppManagementError::Lifecycle { phase: "after install", .. })
		));
		assert_eq!(manager.status().await?[0].state, InstallationState::Failed);
		let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM reports_setup")
			.fetch_one(database.pool()).await?;
		assert_eq!(rows, 0);
		let inactive = manager.start_runtime().await?;
		assert!(inactive.active_apps().describe().is_empty());
		inactive.close().await?;
		manager.install("reports", MigrationPolicy::default()).await?;
		assert_eq!(attempts.load(Ordering::SeqCst), 2);

		let mut candidate = app.clone();
		candidate.manifest.version = "1.1.0".into();
		let original = app.migrations.as_ref().expect("declared migration set");
		candidate.migrations = Some(MigrationSet::new(
			original.scope().clone(),
			"1.1.0".parse()?,
			original.migrations().to_vec(),
		)?);
		let next = AppManager::new(database.clone(), Apps::new(vec![candidate])?);
		assert!(matches!(
			next.expand("reports").await,
			Err(AppManagementError::OfflineSetupRequired(owner)) if owner == "reports"
		));
		assert!(matches!(
			manager.uninstall("reports").await,
			Err(AppManagementError::Lifecycle { phase: "before uninstall", .. })
		));
		assert_eq!(manager.status().await?[0].state, InstallationState::Enabled);
		refuse.store(false, Ordering::SeqCst);
		manager.uninstall("reports").await?;
		let setting: String = sqlx::query_scalar("SELECT setting FROM reports_setup WHERE id=1")
			.fetch_one(database.pool()).await?;
		assert_eq!(setting, "hourly");
		Ok(())
	}).await
}

/// Appends one observable start or cleanup event without retaining the lock across I/O.
fn record(trace: &Mutex<Vec<String>>, event: String) {
	trace.lock().expect("test trace lock").push(event);
}

/// Asserts the same startup trace as the TypeScript and Go editions, then retries one failed cleanup.
#[tokio::test]
async fn resource_hooks_share_dependency_order_and_guard_shutdown() -> TestResult {
	with_database("hook_resources", |database| async move {
		let fixture = fixture()?;
		let trace = Arc::new(Mutex::new(Vec::new()));
		let fail_start = Arc::new(AtomicBool::new(true));
		let fail_cleanup = Arc::new(AtomicBool::new(false));
		let mut base = AppDefinition::new(AppManifest::new(&fixture.dependency, "Base", "1.0.0")?);
		base.lifecycle = AppLifecycle::default().start({
			let trace = Arc::clone(&trace);
			move |startup| {
				let trace = Arc::clone(&trace);
				Box::pin(async move {
					record(&trace, format!("start {}", startup.owner));
					let stopped = format!("stop {}", startup.owner);
					startup.defer(move || {
						record(&trace, stopped.clone());
						async { Ok(()) }
					});
					Ok(())
				})
			}
		});
		let mut feature =
			AppDefinition::new(AppManifest::new(&fixture.feature, "Reports", "1.0.0")?);
		feature
			.manifest
			.requires
			.insert(fixture.dependency.clone(), 1);
		feature.lifecycle = AppLifecycle::default().start({
			let trace = Arc::clone(&trace);
			let fail_start = Arc::clone(&fail_start);
			let fail_cleanup = Arc::clone(&fail_cleanup);
			move |startup| {
				let trace = Arc::clone(&trace);
				let fail_start = fail_start.load(Ordering::SeqCst);
				let fail_cleanup = Arc::clone(&fail_cleanup);
				Box::pin(async move {
					record(&trace, format!("start {}", startup.owner));
					let cache = format!("stop {} cache", startup.owner);
					let listener = format!("stop {} listener", startup.owner);
					let cache_trace = Arc::clone(&trace);
					startup.defer(move || {
						record(&cache_trace, cache.clone());
						async { Ok(()) }
					});
					startup.defer(move || {
						record(&trace, listener.clone());
						let fail = fail_cleanup.load(Ordering::SeqCst);
						async move {
							if fail {
								return Err(
									std::io::Error::other("listener cleanup needs retry").into()
								);
							}
							Ok(())
						}
					});
					if fail_start {
						return Err(std::io::Error::other("listener startup rejected").into());
					}
					Ok(())
				})
			}
		});
		let manager = AppManager::new(database.clone(), Apps::new(vec![feature, base])?);
		manager.initialize().await?;
		manager
			.install(&fixture.dependency, MigrationPolicy::default())
			.await?;
		manager
			.install(&fixture.feature, MigrationPolicy::default())
			.await?;
		assert!(trace.lock().expect("trace").is_empty());
		assert!(matches!(
			manager.start_runtime().await,
			Err(AppManagementError::Lifecycle { phase: "start", .. })
		));
		assert_eq!(*trace.lock().expect("trace"), fixture.trace);
		assert!(manager.runtime_ids().await?.is_empty());
		trace.lock().expect("trace").clear();
		fail_start.store(false, Ordering::SeqCst);
		let runtime = manager.start_runtime().await?;
		let work = runtime.enter()?;
		// Poll the close future once while the permit is held, then cancel that attempt.
		let mut close = Box::pin(runtime.close());
		assert!(matches!(
			std::future::poll_fn(|context| std::task::Poll::Ready(close.as_mut().poll(context)))
				.await,
			std::task::Poll::Pending
		));
		drop(close);
		assert_eq!(*trace.lock().expect("trace"), fixture.trace[..2]);
		drop(work);
		fail_cleanup.store(true, Ordering::SeqCst);
		assert!(matches!(
			runtime.close().await,
			Err(AppManagementError::Lifecycle {
				phase: "cleanup",
				..
			})
		));
		assert_eq!(*trace.lock().expect("trace"), fixture.trace);
		assert_eq!(manager.runtime_ids().await?, [runtime.id()]);
		assert!(matches!(
			manager.uninstall(&fixture.feature).await,
			Err(AppManagementError::RuntimesPresent)
		));
		fail_cleanup.store(false, Ordering::SeqCst);
		runtime.close().await?;
		let mut expected = fixture.trace;
		expected.push(format!("stop {} listener", fixture.feature));
		assert_eq!(*trace.lock().expect("trace"), expected);
		manager.uninstall(&fixture.feature).await?;
		Ok(())
	})
	.await
}

/// Cancelling a partially started runtime invokes its registered cleanup and releases the actual process lock.
#[tokio::test]
async fn cancelled_boot_releases_registered_resources() -> TestResult {
	with_database("hook_cancel", |database| async move {
		let entered = Arc::new(Notify::new());
		let stopped = Arc::new(AtomicBool::new(false));
		let mut feature = AppDefinition::new(AppManifest::new("reports", "Reports", "1.0.0")?);
		feature.lifecycle = AppLifecycle::default().start({
			let entered = Arc::clone(&entered);
			let stopped = Arc::clone(&stopped);
			move |startup| {
				let entered = Arc::clone(&entered);
				let stopped = Arc::clone(&stopped);
				Box::pin(async move {
					startup.defer(move || {
						stopped.store(true, Ordering::SeqCst);
						async { Ok(()) }
					});
					entered.notify_one();
					std::future::pending().await
				})
			}
		});
		let manager = Arc::new(AppManager::new(database.clone(), Apps::new(vec![feature])?));
		manager.initialize().await?;
		manager
			.install("reports", MigrationPolicy::default())
			.await?;
		let boot = tokio::spawn({
			let manager = Arc::clone(&manager);
			async move { manager.start_runtime().await }
		});
		tokio::time::timeout(Duration::from_secs(3), entered.notified()).await?;
		let lock: String =
			sqlx::query_scalar("SELECT CAST(lock_name AS CHAR) FROM db3_app_runtimes")
				.fetch_one(database.pool())
				.await?;
		boot.abort();
		assert!(boot.await.err().expect("boot cancelled").is_cancelled());
		// Wait on the registered process's actual lock. Close deletes the marker before releasing it.
		let mut connection = database.pool().acquire().await?;
		let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 3)")
			.bind(&lock)
			.fetch_one(&mut *connection)
			.await?;
		assert_eq!(acquired, Some(1));
		sqlx::query("SELECT RELEASE_LOCK(?)")
			.bind(&lock)
			.execute(&mut *connection)
			.await?;
		assert!(stopped.load(Ordering::SeqCst));
		assert!(manager.runtime_ids().await?.is_empty());
		Ok(())
	})
	.await
}
