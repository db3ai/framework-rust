//! Durable scoped availability independent of the host's authentication and membership policy.

pub(super) mod storage;
mod view;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::http::PathParameters;
use serde::Serialize;
use sqlx::{Connection, MySql, MySqlConnection, Transaction};

use super::{
	AppDefinition, AppManagementError, AppManifest, AppPath, LifecycleFuture, MaintenanceGuard,
	RuntimePermit, RuntimeSession,
};
use view::PluginView;

/// A feature switch at the scope named by its declaration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PluginSpec {
	/// Scope type, such as organization or app.
	pub scope: String,
	/// Initial availability until an operator records an explicit switch.
	pub default_on: bool,
}

impl PluginSpec {
	/// Checks that the scope can be used as a named route parameter and persisted.
	pub(super) fn valid(&self) -> bool {
		valid_scope_type(&self.scope)
	}
}

/// One host-owned scope identified by its type and opaque ID.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize)]
pub struct PluginScope {
	/// Declared scope type.
	#[serde(rename = "type")]
	pub kind: String,
	/// Application-owned resource identifier.
	pub id: String,
}

impl PluginScope {
	/// Builds a scope from independently verified host inputs.
	pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Self {
		Self {
			kind: kind.into(),
			id: id.into(),
		}
	}

	/// Checks the exact stored size of the type and resource identifier.
	fn valid(&self) -> bool {
		valid_scope_type(&self.kind) && valid_id(&self.id)
	}
}

/// Effective state at the plugin's own scope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginState {
	/// Installed app path.
	pub app_id: String,
	/// Scope at which this feature is switched.
	pub scope: PluginScope,
	/// Effective availability after checking requirements.
	pub active: bool,
}

/// Pending scoped transition attributed to the trusted host's actor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginChange {
	/// New scoped state.
	#[serde(flatten)]
	pub state: PluginState,
	/// Identity authenticated and authorized by the host.
	pub actor_id: String,
}

/// Scope resolution may use the same connection as the availability snapshot.
pub type PluginParentFuture<'a> =
	Pin<Box<dyn Future<Output = Result<Option<PluginScope>, AppManagementError>> + Send + 'a>>;

type Parent =
	Arc<dyn for<'a> Fn(&'a mut MySqlConnection, &'a str) -> PluginParentFuture<'a> + Send + Sync>;
type Hook = Arc<
	dyn for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a> + Send + Sync,
>;

/// App-owned effects of scoped availability transitions.
#[derive(Clone, Default)]
pub struct PluginHooks {
	activating: Option<Hook>,
	activated: Option<Hook>,
	deactivated: Option<Hook>,
}

impl PluginHooks {
	/// Registers an app preflight that can refuse the pending activation.
	pub fn activating<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.activating = Some(Arc::new(hook));
		self
	}

	/// Registers the effect of a changed activation in the same transaction.
	pub fn activated<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.activated = Some(Arc::new(hook));
		self
	}

	/// Registers the effect of a changed withdrawal in the same transaction.
	pub fn deactivated<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.deactivated = Some(Arc::new(hook));
		self
	}

	/// Reports whether the compiled app declared any scoped effects.
	pub(super) fn present(&self) -> bool {
		self.activating.is_some() || self.activated.is_some() || self.deactivated.is_some()
	}
}

/// Host-controlled scope ancestry, activation preflights and change effects.
#[derive(Default)]
pub struct PluginOptions {
	parents: BTreeMap<String, Parent>,
	checks: Vec<Hook>,
	changed: Option<Hook>,
}

impl PluginOptions {
	/// Resolves the next enclosing scope for a source type, such as app to organization.
	pub fn parent<F>(mut self, kind: &str, resolve: F) -> Result<Self, PluginError>
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a str) -> PluginParentFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		if !valid_scope_type(kind) {
			return Err(PluginError::InvalidScope);
		}
		self.parents.insert(kind.into(), Arc::new(resolve));
		Ok(self)
	}

	/// Adds a host activation preflight before any write.
	pub fn check<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.checks.push(Arc::new(hook));
		self
	}

	/// Runs a host change effect after app effects and before committing the scoped switch.
	pub fn changed<F>(mut self, hook: F) -> Self
	where
		F: for<'a> Fn(&'a mut MySqlConnection, &'a PluginChange) -> LifecycleFuture<'a>
			+ Send
			+ Sync
			+ 'static,
	{
		self.changed = Some(Arc::new(hook));
		self
	}
}

/// A refusal or infrastructure failure while reading or changing scoped availability.
#[derive(Debug)]
pub enum PluginError {
	/// The installed plugin is unavailable in this runtime.
	Unavailable,
	/// The supplied scope or actor does not satisfy the operation's contract.
	InvalidScope,
	/// The plugin dependency graph prevents this change.
	Dependency(String),
	/// App maintenance, scoped callback or SQL failed.
	Operation(AppManagementError),
}

impl std::fmt::Display for PluginError {
	/// Returns a diagnostic suitable for trusted app integration.
	fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Unavailable => output.write_str("plugin unavailable"),
			Self::InvalidScope => output.write_str("invalid plugin scope or actor"),
			Self::Dependency(message) => output.write_str(message),
			Self::Operation(error) => write!(output, "{error}"),
		}
	}
}

impl std::error::Error for PluginError {
	/// Retains the application or database error for trusted callers.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Operation(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for PluginError {
	/// Keeps SQL diagnostics in the existing protected app-management error.
	fn from(error: sqlx::Error) -> Self {
		Self::Operation(error.into())
	}
}

impl From<AppManagementError> for PluginError {
	/// Preserves process admission and maintenance failures.
	fn from(error: AppManagementError) -> Self {
		Self::Operation(error)
	}
}

/// Reads and changes scoped availability for an admitted process.
pub struct Plugins {
	runtime: Arc<RuntimeSession>,
	options: PluginOptions,
}

impl Plugins {
	/// Binds a process snapshot to host-owned scope policy without reading the database.
	pub fn new(runtime: Arc<RuntimeSession>, options: PluginOptions) -> Self {
		Self { runtime, options }
	}

	/// Collects navigation at a host-authorized scope, including its active plugins.
	pub async fn navigation(&self, actor_id: &str, scope: &PluginScope) -> Result<super::NavigationResult, PluginError> {
		if actor_id.trim().is_empty() {
			return Err(PluginError::InvalidScope);
		}
		let _permit = self.runtime.enter()?;
		let active = self.list(scope).await?.into_iter()
			.filter(|state| state.active).map(|state| state.app_id).collect();
		Ok(super::navigation::collect(&self.runtime, actor_id, Some(scope), &active).await)
	}

	/// Checks the admitted app, its own switch and every required plugin.
	pub async fn is_active(&self, id: &str, scope: &PluginScope) -> Result<bool, PluginError> {
		let id = AppPath::new(id).map_err(|_| PluginError::Unavailable)?;
		let (_permit, mut transaction) = self.read(scope).await?;
		let result = PluginView::new(self, &mut transaction)
			.active(&id, scope)
			.await?;
		transaction.commit().await?;
		Ok(result)
	}

	/// Checks a route's scope capture after the host has authenticated and authorized the route.
	pub async fn allows(
		&self,
		id: &AppPath,
		parameters: &PathParameters,
	) -> Result<bool, PluginError> {
		let Some(app) = self.runtime.active_apps().definition(id) else {
			return Ok(false);
		};
		let Some(plugin) = &app.manifest.plugin else {
			let _permit = self.runtime.enter()?;
			return Ok(true);
		};
		let Some(key) = parameters.get(&plugin.scope).filter(|id| valid_id(id)) else {
			return Ok(false);
		};
		self.is_active(id.as_str(), &PluginScope::new(&plugin.scope, key))
			.await
	}

	/// Lists admitted plugins that reach the scope, in dependency order.
	pub async fn list(&self, scope: &PluginScope) -> Result<Vec<PluginState>, PluginError> {
		let (_permit, mut transaction) = self.read(scope).await?;
		let mut view = PluginView::new(self, &mut transaction);
		let mut states = Vec::new();
		for (id, app) in self.runtime.active_apps().definitions() {
			let Some(plugin) = &app.manifest.plugin else {
				continue;
			};
			if let Some(at) = view.at(scope, &plugin.scope).await? {
				let active = view.active(id, &at).await?;
				states.push(PluginState {
					app_id: id.as_str().into(),
					scope: at,
					active,
				});
			}
		}
		transaction.commit().await?;
		Ok(states)
	}

	/// Changes a plugin at its own scope using the host-authorized actor.
	///
	/// App and host effects participate in the transaction. External effects must tolerate retries.
	pub async fn set_active(
		&self,
		id: &str,
		scope: PluginScope,
		actor: &str,
		active: bool,
	) -> Result<PluginState, PluginError> {
		let _permit = self.runtime.enter()?;
		let owner = AppPath::new(id).map_err(|_| PluginError::Unavailable)?;
		let app = self
			.runtime
			.active_apps()
			.definition(&owner)
			.ok_or(PluginError::Unavailable)?;
		let spec = app
			.manifest
			.plugin
			.as_ref()
			.ok_or(PluginError::Unavailable)?;
		if !scope.valid() || scope.kind != spec.scope || !valid_id(actor) {
			return Err(PluginError::InvalidScope);
		}
		let change = PluginChange {
			state: PluginState {
				app_id: id.into(),
				scope,
				active,
			},
			actor_id: actor.into(),
		};
		let mut guard = MaintenanceGuard::acquire_runtime(self.runtime.database()).await?;
		let changed = self
			.change(guard.connection(), &owner, app, spec, &change)
			.await;
		let closed = guard.close().await;
		changed?;
		closed?;
		Ok(change.state)
	}

	/// Reads availability while keeping the runtime admitted for the operation.
	async fn read(
		&self,
		scope: &PluginScope,
	) -> Result<(RuntimePermit, Transaction<'static, MySql>), PluginError> {
		if !scope.valid() {
			return Err(PluginError::InvalidScope);
		}
		let permit = self.runtime.enter()?;
		let transaction = self
			.runtime
			.database()
			.pool()
			.begin_with("START TRANSACTION READ ONLY")
			.await?;
		Ok((permit, transaction))
	}

	/// Serializes preflight, scoped writes and app effects within one pending switch.
	async fn change(
		&self,
		connection: &mut MySqlConnection,
		owner: &AppPath,
		app: &AppDefinition,
		spec: &PluginSpec,
		change: &PluginChange,
	) -> Result<(), PluginError> {
		// A failed hook must roll back both application data writes and the scoped switch.
		let mut transaction = connection.begin().await?;
		let scope = &change.state.scope;
		let active = change.state.active;
		let mut view = PluginView::new(self, &mut transaction);
		let current = view.own(owner, spec, scope).await?;
		if active {
			view.require_dependencies(owner, &app.manifest, scope)
				.await?;
		}
		if current == active {
			transaction.rollback().await?;
			return Ok(());
		}
		if active {
			for check in &self.options.checks {
				run_hook(
					&mut transaction,
					change,
					Some(check),
					"plugin activation check",
				)
				.await?;
			}
			run_hook(
				&mut transaction,
				change,
				app.plugin_hooks.activating.as_ref(),
				"plugin activating",
			)
			.await?;
		} else {
			view.check_dependants(owner, scope).await?;
		}
		storage::switch(&mut transaction, change).await?;
		let effect = if active {
			app.plugin_hooks.activated.as_ref()
		} else {
			app.plugin_hooks.deactivated.as_ref()
		};
		run_hook(&mut transaction, change, effect, "plugin change").await?;
		run_hook(
			&mut transaction,
			change,
			self.options.changed.as_ref(),
			"host plugin change",
		)
		.await?;
		transaction.commit().await?;
		Ok(())
	}
}

/// Runs an optional scoped callback while preserving the underlying error.
async fn run_hook(
	connection: &mut MySqlConnection,
	change: &PluginChange,
	hook: Option<&Hook>,
	phase: &'static str,
) -> Result<(), PluginError> {
	if let Some(hook) = hook {
		hook(connection, change)
			.await
			.map_err(|error| AppManagementError::hook(&change.state.app_id, phase, error))?;
	}
	Ok(())
}

/// Validates a persistable and routable lower-case scope name.
fn valid_scope_type(kind: &str) -> bool {
	let mut bytes = kind.bytes();
	kind.len() <= 24
		&& bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
		&& bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Bounds an opaque UTF-8 identifier to the exact persisted size.
fn valid_id(id: &str) -> bool {
	!id.is_empty() && id.len() <= 120
}

/// Finds explicitly required apps and the implicit parent while preserving their order.
pub(super) fn required(owner: &AppPath, manifest: &AppManifest) -> Vec<AppPath> {
	let mut required: Vec<_> = manifest
		.requires
		.keys()
		.map(|id| AppPath::new(id).expect("validated app dependency"))
		.collect();
	if let Some(parent) = owner
		.parent()
		.filter(|parent| !manifest.requires.contains_key(parent.as_str()))
	{
		required.push(parent);
	}
	required
}
