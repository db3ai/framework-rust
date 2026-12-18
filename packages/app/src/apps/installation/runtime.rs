//! Runtime admission permits that fence offline maintenance until work has drained.

use sqlx::MySqlConnection;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify};

use super::super::lifecycle::DeferredCleanup;
use super::super::ActiveApps;
use super::storage::MaintenanceGuard;
use super::AppManagementError;
use crate::db::Database;
use crate::queue::QueueWakeups;

/// Live process registration and installed app snapshot sharing one host database.
///
/// A session owns one dedicated advisory-lock connection for its process lifetime,
/// not one connection per operation. Dropping it without `close` intentionally
/// retains the durable marker, so uncertain process exit cannot authorize DDL.
pub struct RuntimeSession {
	id: String,
	database: Database,
	queue_wakeups: Arc<QueueWakeups>,
	active_apps: ActiveApps,
	connection: AsyncMutex<Option<MySqlConnection>>,
	state: Mutex<PermitState>,
	drained: Notify,
	close_lock: AsyncMutex<()>,
	cleanups: AsyncMutex<Vec<Option<DeferredCleanup>>>,
}

/// Tracks new admission and operations still allowed to access the installed schema.
struct PermitState {
	closing: bool,
	operations: usize,
}

/// A cancelled startup transfers this session to bounded asynchronous cleanup.
struct StartupCleanup(Option<Arc<RuntimeSession>>);

impl Drop for StartupCleanup {
	/// Drains any acquired resources when the caller loses the startup future.
	fn drop(&mut self) {
		if let (Some(runtime), Ok(handle)) = (self.0.take(), tokio::runtime::Handle::try_current())
		{
			handle.spawn(async move {
				let _ = tokio::time::timeout(Duration::from_secs(5), runtime.close()).await;
			});
		}
	}
}

impl RuntimeSession {
	/// Captures a persisted runtime marker and its dedicated lock-owning connection.
	pub(super) fn new(
		id: String,
		database: Database,
		active_apps: ActiveApps,
		connection: MySqlConnection,
	) -> Self {
		Self {
			id,
			database,
			queue_wakeups: Arc::new(QueueWakeups::default()),
			active_apps,
			connection: AsyncMutex::new(Some(connection)),
			state: Mutex::new(PermitState {
				closing: false,
				operations: 0,
			}),
			drained: Notify::new(),
			close_lock: AsyncMutex::new(()),
			cleanups: AsyncMutex::new(Vec::new()),
		}
	}

	/// Starts the admitted app resources and cleans up the partial process on error.
	pub(super) async fn start(self: Arc<Self>) -> Result<Arc<Self>, AppManagementError> {
		let mut startup = StartupCleanup(Some(self));
		let runtime = startup.0.as_ref().expect("startup owns the session");
		let result = {
			let mut cleanups = runtime.cleanups.lock().await;
			runtime
				.active_apps
				.start_resources(&runtime.database, &mut cleanups)
				.await
		};
		if let Err(error) = result {
			let cleanup = runtime.close().await;
			startup.0.take();
			return match cleanup {
				Ok(()) => Err(error),
				Err(cleanup) => Err(AppManagementError::LifecycleFailures(vec![error, cleanup])),
			};
		}
		Ok(startup.0.take().expect("startup owns the session"))
	}

	/// Returns the durable marker identity used by explicit recovery tools.
	pub fn id(&self) -> &str {
		&self.id
	}

	/// Returns the host's bounded shared database pool, not the marker connection.
	pub fn database(&self) -> &Database {
		&self.database
	}

	/// Shares one queue wakeup source across every admitted handle and worker pool.
	pub fn queue_wakeups(&self) -> &Arc<QueueWakeups> {
		&self.queue_wakeups
	}

	/// Returns only installed and checksum-validated app contributions.
	pub fn active_apps(&self) -> &ActiveApps {
		&self.active_apps
	}

	/// Admits one operation without holding a lock while it awaits application I/O.
	///
	/// HTTP actions, commands, workers and scheduler ticks must retain the returned
	/// permit until all schema-dependent work has completed. Nested permits are
	/// counters, so dispatch inside a worker or scheduler cannot deadlock.
	pub fn enter(self: &Arc<Self>) -> Result<RuntimePermit, AppManagementError> {
		let mut state = self.state.lock().expect("runtime permit state poisoned");
		if state.closing {
			return Err(AppManagementError::RuntimeClosing);
		}
		state.operations = state.operations.checked_add(1).ok_or_else(|| {
			AppManagementError::Invalid("runtime operation count overflow".into())
		})?;
		Ok(RuntimePermit {
			session: Arc::clone(self),
		})
	}

	/// Stops admission, drains all permits and app resources, then unregisters the process.
	///
	/// This may be cancelled and retried. Cancellation leaves the runtime closed to
	/// new work and retains its durable marker until deletion is safe. The caller
	/// should stop worker/scheduler loops before awaiting this drain.
	pub async fn close(&self) -> Result<(), AppManagementError> {
		let _closing = self.close_lock.lock().await;
		{
			let mut state = self.state.lock().expect("runtime permit state poisoned");
			state.closing = true;
		}
		loop {
			let notified = self.drained.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self
				.state
				.lock()
				.expect("runtime permit state poisoned")
				.operations == 0
			{
				break;
			}
			notified.await;
		}
		self.close_resources().await?;
		let mut owned = self.connection.lock().await;
		if owned.is_none() {
			return Ok(());
		}
		// Keep the admission mutex off the long-lived process connection. Cancellation
		// drops this guard while retaining the runtime's process lock and permits a
		// fresh close attempt without recursively acquiring the same named mutex.
		let mut guard = MaintenanceGuard::acquire_runtime(&self.database).await?;
		let result = async {
			sqlx::query("DELETE FROM db3_app_runtimes WHERE id=?")
				.bind(&self.id)
				.execute(guard.connection())
				.await?;
			Ok(())
		}
		.await;
		guard.finish(result).await?;
		// Closing the transport releases the session lock. The connection can already
		// be dead after an outage, even when the durable unregister succeeded.
		drop(owned.take());
		Ok(())
	}

	/// Runs all pending cleanups in reverse order and retains each failed callback for retry.
	async fn close_resources(&self) -> Result<(), AppManagementError> {
		let mut pending = self.cleanups.lock().await;
		let mut failures = Vec::new();
		for entry in pending.iter_mut().rev() {
			let Some(cleanup) = entry else { continue };
			match (cleanup.run)().await {
				Ok(()) => *entry = None,
				Err(error) => {
					failures.push(AppManagementError::hook(&cleanup.app, "cleanup", error))
				}
			}
		}
		pending.retain(Option::is_some);
		match failures.len() {
			0 => Ok(()),
			1 => Err(failures.pop().expect("one cleanup failure")),
			_ => Err(AppManagementError::LifecycleFailures(failures)),
		}
	}
}

/// In-flight schema-use permit; dropping it allows a closing runtime to finish draining.
pub struct RuntimePermit {
	session: Arc<RuntimeSession>,
}

impl Drop for RuntimePermit {
	/// Releases one admission count and wakes shutdown after the final operation.
	fn drop(&mut self) {
		let mut state = self
			.session
			.state
			.lock()
			.expect("runtime permit state poisoned");
		state.operations -= 1;
		if state.operations == 0 {
			self.session.drained.notify_waiters();
		}
	}
}
