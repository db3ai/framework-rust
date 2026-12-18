//! App-owned setup and resource hooks alongside durable lifecycle admission.

use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use sqlx::MySqlConnection;

use super::AppPath;
use crate::db::Database;

/// Result of app-owned lifecycle work. Keep diagnostics appropriate for a trusted operator.
pub type LifecycleResult = Result<(), Box<dyn Error + Send + Sync>>;

/// Sendable completion of a lifecycle hook that may borrow its input.
pub type LifecycleFuture<'a> = Pin<Box<dyn Future<Output = LifecycleResult> + Send + 'a>>;

type MaintenanceHook =
	Arc<dyn for<'a> Fn(&'a mut MySqlConnection) -> LifecycleFuture<'a> + Send + Sync>;
type StartHook =
	Arc<dyn for<'a, 'b> Fn(&'a mut AppStartContext<'b>) -> LifecycleFuture<'a> + Send + Sync>;

/// Optional executable contributions run only by the installed app manager.
#[derive(Clone, Default)]
pub struct AppLifecycle {
	pub(crate) after_install: Option<MaintenanceHook>,
	pub(crate) before_uninstall: Option<MaintenanceHook>,
	pub(crate) start: Option<StartHook>,
}

impl AppLifecycle {
	/// Runs retry-safe data setup after migration verification and before enabling.
	///
	/// The connection is already in the transaction that will publish the app.
	/// Put schema changes in migrations and use this connection for hook writes.
	pub fn after_install<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection) -> LifecycleFuture<'a> + Send + Sync + 'static,
	{
		self.after_install = Some(Arc::new(hook));
		self
	}

	/// Checks whether the app can be uninstalled after the queue has been checked.
	///
	/// Hook writes and scheduled retirement commit with the new app state.
	pub fn before_uninstall<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection) -> LifecycleFuture<'a> + Send + Sync + 'static,
	{
		self.before_uninstall = Some(Arc::new(hook));
		self
	}

	/// Starts resources in an admitted process after its dependencies have started.
	pub fn start<F>(mut self, hook: F) -> Self
	where
		F: for<'a, 'b> Fn(&'a mut AppStartContext<'b>) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.start = Some(Arc::new(hook));
		self
	}
}

/// Start hook access to the process database and a failure-safe stack of acquired resources.
pub struct AppStartContext<'a> {
	/// App whose compiled hooks are starting.
	pub owner: &'a AppPath,
	/// Bounded host database pool shared by the admitted apps.
	pub database: &'a Database,
	pub(super) cleanups: &'a mut Vec<Option<DeferredCleanup>>,
}

impl AppStartContext<'_> {
	/// Registers a retry-safe cleanup immediately after acquiring a resource.
	pub fn defer<F, Fut>(&mut self, cleanup: F)
	where
		F: Fn() -> Fut + Send + Sync + 'static,
		Fut: Future<Output = LifecycleResult> + Send + 'static,
	{
		self.cleanups.push(Some(DeferredCleanup {
			app: self.owner.as_str().into(),
			run: Box::new(move || Box::pin(cleanup())),
		}));
	}
}

/// Retains a registered cleanup and the owner used in any shutdown diagnostic.
pub(super) struct DeferredCleanup {
	pub(super) app: String,
	pub(super) run: Box<dyn Fn() -> LifecycleFuture<'static> + Send + Sync>,
}
