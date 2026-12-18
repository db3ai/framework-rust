//! Immutable app catalogue validation and explicit contribution snapshots.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::sync::Arc;

use crate::cli::CommandRegistry;
use crate::db::migrations::MigrationSet;
use crate::db::{Database, Model};
use crate::http::{
	HttpError, PathPattern, Request, RequestHandler, Response, RouteHandler, Router,
	StreamingHandler, StreamingRequest, StreamingResponse,
};
use crate::App;

use super::lifecycle::DeferredCleanup;
use super::path::validate_local_name;
use super::{
	AppDefinition, AppError, AppManagementError, AppManifest, AppPath, AppStartContext, ClientEntry,
	PublishedClient,
};

/// Formats a described action's public error before a response stream starts.
fn route_refusal(error: HttpError) -> Response {
	let mut response = Response::json(error.status, serde_json::json!({"message": error.message}).to_string());
	response.headers.insert("cache-control".into(), "no-store".into());
	response
}

/// Detached metadata suitable for command discovery and browser build tooling.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppDescription {
	/// Absolute canonical app identity.
	pub path: AppPath,
	/// Validated public release and dependency metadata.
	pub manifest: AppManifest,
	/// Optional public client entry, with no executable server handlers.
	pub client: Option<ClientEntry>,
}

/// Named, app-owned database model selected for a runtime composition.
#[derive(Clone)]
pub struct RegisteredModel {
	/// App responsible for this model and its migrations.
	pub owner: AppPath,
	/// Fully qualified public identity, such as `crm.reports.Report`.
	pub name: String,
	/// Existing field-defined model definition.
	pub model: Arc<Model>,
}

/// Immutable migration assets associated with their explicit feature-app owner.
#[derive(Clone, Debug)]
pub struct RegisteredMigrations {
	/// Canonical app path that owns these migration assets and ledger.
	pub owner: AppPath,
	/// Validated immutable release assets; execution requires a separate installer.
	pub migrations: MigrationSet,
}

/// Versioned job declaration, without a delivery backend or executable worker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisteredJob {
	/// App owning the payload contract.
	pub owner: AppPath,
	/// Fully qualified serialized job identity.
	pub name: String,
	/// Exact payload generation accepted by compatible job handlers.
	pub payload_version: u32,
}

/// Recurrence metadata checked against a registered versioned job.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisteredSchedule {
	/// App responsible for durable occurrence state once a runner is configured.
	pub owner: AppPath,
	/// Fully qualified schedule identity.
	pub name: String,
	/// Fully qualified target job identity.
	pub job: String,
	/// Exact payload generation declared by the target job.
	pub payload_version: u32,
	/// Positive interval; this record never starts a timer by itself.
	pub interval_seconds: u64,
	/// Exact local daily recurrence, mutually exclusive with a positive interval.
	pub daily: Option<crate::scheduler::DailySchedule>,
}

/// One validated definition and its derived namespace.
struct RegisteredApp {
	path: AppPath,
	definition: AppDefinition,
}

impl RegisteredApp {
	/// Copies only metadata into an independently owned catalogue record.
	fn describe(&self) -> AppDescription {
		AppDescription {
			path: self.path.clone(),
			manifest: self.definition.manifest.clone(),
			client: self.definition.client.clone(),
		}
	}
}

/// Validated compiled app catalogue, independent of installation and activation.
///
/// Constructing or inspecting it never executes actions, connects databases,
/// applies migrations, or starts app resources. All metadata is checked together
/// before callers can select contributions.
pub struct Apps {
	entries: BTreeMap<AppPath, Arc<RegisteredApp>>,
}

impl Apps {
	/// Validates all definitions, ownership, and dependency edges atomically.
	pub fn new(definitions: Vec<AppDefinition>) -> Result<Self, AppError> {
		let mut entries = BTreeMap::new();
		for definition in definitions {
			collect(definition, None, &mut entries)?;
		}
		let apps = Self { entries };
		apps.validate_contributions()?;
		apps.validate_dependencies()?;
		let all = apps.entries.keys().cloned().collect();
		apps.ordered(&all)?;
		Ok(apps)
	}

	/// Returns detached public metadata in deterministic app-path order.
	pub fn describe(&self) -> Vec<AppDescription> {
		self.entries
			.values()
			.map(|entry| entry.describe())
			.collect()
	}

	/// Reads browser-safe contribution metadata from each compiled feature.
	pub(super) fn inventory(&self) -> BTreeMap<String, super::InventoryMetadata> {
		self.entries.iter().map(|(path, entry)| {
			(path.to_string(), super::InventoryMetadata::compile(path, &entry.definition))
		}).collect()
	}

	/// Resolves immutable compiled contributions for the owning installation service.
	pub(crate) fn definition(&self, owner: &AppPath) -> Option<&AppDefinition> {
		self.entries.get(owner).map(|entry| &entry.definition)
	}

	/// Selects enabled paths with explicit parent and required-dependency closure.
	///
	/// Selection is an immutable in-process snapshot. It does not persist an
	/// installation, migrate SQL, stop another snapshot, or drain running work.
	pub fn activate(&self, paths: &[&str]) -> Result<ActiveApps, AppError> {
		let mut selected = BTreeSet::new();
		for path in paths {
			let path = AppPath::new(*path)?;
			if !self.entries.contains_key(&path) {
				return Err(AppError::new(format!("unknown app selected: {path}")));
			}
			if !selected.insert(path.clone()) {
				return Err(AppError::new(format!(
					"app selected more than once: {path}"
				)));
			}
		}
		for path in &selected {
			let app = &self.entries[path];
			if let Some(parent) = path.parent() {
				if !selected.contains(&parent) {
					return Err(AppError::new(format!(
						"app {path} requires enabled parent {parent}"
					)));
				}
			}
			for required in app.definition.manifest.requires.keys() {
				if !selected.contains(&AppPath::new(required)?) {
					return Err(AppError::new(format!(
						"app {path} requires enabled app {required}"
					)));
				}
			}
		}
		Ok(ActiveApps {
			entries: self.ordered(&selected)?,
		})
	}

	/// Rejects local and global identity collisions before exposing the catalogue.
	fn validate_contributions(&self) -> Result<(), AppError> {
		let mut routes = HashSet::new();
		let mut tables = HashSet::new();
		for app in self.entries.values() {
			let definition = &app.definition;
			for action in &definition.actions {
				action.validate()?;
				if action.contract().is_some_and(|contract| contract.app_id != app.path.as_str()) {
					return Err(AppError::new(format!("described route belongs to another app: {}", app.path)));
				}
				let path = action.route_path(&app.path);
				if let Some(plugin) = &definition.manifest.plugin {
					if !path
						.split('/')
						.any(|segment| segment.strip_prefix(':') == Some(plugin.scope.as_str()))
					{
						return Err(AppError::new(format!(
							"plugin action {path} requires its :{} scope capture",
							plugin.scope
						)));
					}
				}
				let shape = PathPattern::new(path.clone())
					.map_err(|error| AppError::new(error.to_string()))?
					.shape();
				if !routes.insert((action.method, shape)) {
					return Err(AppError::new(format!("duplicate action route: {path}")));
				}
			}
			let mut commands = HashSet::new();
			for command in &definition.commands {
				validate_local_name(command.name())?;
				command
					.scoped(&app.path.command_prefix())
					.map_err(|error| AppError::new(error.to_string()))?;
				if !commands.insert(command.name()) {
					return Err(AppError::new(format!("duplicate command in {}", app.path)));
				}
			}
			let mut models = HashSet::new();
			for model in &definition.models {
				let name = &model.name;
				let table = model.model.table();
				let prefix = app.path.table_prefix();
				let local_table = table.strip_prefix(&prefix).unwrap_or("");
				let prefixed = local_table.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
					&& local_table.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
					&& !local_table.contains("__");
				// Root apps may bind a validated portable file's declared physical name.
				let portable = model.model.is_file_design()
					&& !app.path.as_str().contains('/')
					&& definition.manifest.plugin.is_none();
				if !name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
					|| !name
						.bytes()
						.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
					|| !models.insert(name)
					|| table.len() > 64
					|| !(prefixed || portable)
					|| !tables.insert(table)
				{
					return Err(AppError::new(format!(
						"invalid or duplicate model/table ownership in {}",
						app.path
					)));
				}
			}
			let mut jobs = BTreeMap::new();
			for job in &definition.jobs {
				validate_local_name(&job.name)?;
				if job.payload_version == 0 || jobs.insert(&job.name, job.payload_version).is_some()
				{
					return Err(AppError::new(format!(
						"invalid or duplicate job in {}",
						app.path
					)));
				}
			}
			let mut schedules = HashSet::new();
			for schedule in &definition.schedules {
				validate_local_name(&schedule.name)?;
				validate_local_name(&schedule.job)?;
				if (schedule.interval_seconds == 0) != schedule.daily.is_some()
					|| schedule.queue.is_empty()
					|| schedule.queue.len() > 64
					|| !schedule.queue.bytes().all(|byte| {
						byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
					}) || jobs.get(&schedule.job) != Some(&schedule.payload_version)
					|| !schedules.insert(&schedule.name)
				{
					return Err(AppError::new(format!(
						"invalid schedule or unknown job/version in {}",
						app.path
					)));
				}
			}
			if let Some(client) = &definition.client {
				client.validate()?;
			}
			if let Some(migrations) = &definition.migrations {
				if migrations.scope().owner() != app.path.as_str()
					|| migrations.release().to_string() != definition.manifest.version
				{
					return Err(AppError::new(format!(
						"migration owner/release mismatch for {}",
						app.path
					)));
				}
			}
		}
		Ok(())
	}

	/// Checks declared generations and required availability without invoking code.
	fn validate_dependencies(&self) -> Result<(), AppError> {
		for app in self.entries.values() {
			let manifest = &app.definition.manifest;
			if manifest.plugin.is_none() && app.definition.plugin_hooks.present() {
				return Err(AppError::new(format!(
					"{} needs a plugin declaration before registering scoped effects",
					app.path
				)));
			}
			if let Some(plugin) = manifest.plugin.as_ref().filter(|plugin| plugin.default_on) {
				for dependency in super::plugins::required(&app.path, manifest) {
					let scope = self
						.definition(&dependency)
						.and_then(|app| app.manifest.plugin.as_ref());
					if scope.is_some_and(|required| required.scope != plugin.scope) {
						return Err(AppError::new(format!(
							"default-on plugin {} requires {dependency} at another scope",
							app.path
						)));
					}
				}
			}
			for (dependency, generation) in manifest.requires.iter().chain(&manifest.optional) {
				let dependency_path = AppPath::new(dependency)?;
				match self.entries.get(&dependency_path) {
					Some(dependency_app)
						if dependency_app.definition.manifest.api_version == *generation => {}
					Some(_) => {
						return Err(AppError::new(format!(
							"incompatible API generation for {dependency} required by {}",
							app.path
						)))
					}
					None if manifest.requires.contains_key(dependency) => {
						return Err(AppError::new(format!(
							"missing dependency {dependency} required by {}",
							app.path
						)))
					}
					None => {}
				}
			}
		}
		Ok(())
	}

	/// Orders selected contributions after parents and enabled dependency apps.
	fn ordered(&self, selected: &BTreeSet<AppPath>) -> Result<Vec<Arc<RegisteredApp>>, AppError> {
		let mut visiting = BTreeSet::new();
		let mut visited = BTreeSet::new();
		let mut ordered = Vec::new();
		for path in selected {
			self.visit(path, selected, &mut visiting, &mut visited, &mut ordered)?;
		}
		Ok(ordered)
	}

	/// Detects dependency cycles while producing one deterministic traversal.
	fn visit(
		&self,
		path: &AppPath,
		selected: &BTreeSet<AppPath>,
		visiting: &mut BTreeSet<AppPath>,
		visited: &mut BTreeSet<AppPath>,
		ordered: &mut Vec<Arc<RegisteredApp>>,
	) -> Result<(), AppError> {
		if visited.contains(path) {
			return Ok(());
		}
		if !visiting.insert(path.clone()) {
			return Err(AppError::new(format!(
				"app dependency cycle involving {path}"
			)));
		}
		let entry = &self.entries[path];
		let dependencies = entry
			.definition
			.manifest
			.requires
			.keys()
			.chain(entry.definition.manifest.optional.keys());
		let mut preceding = BTreeSet::new();
		if let Some(parent) = path.parent() {
			preceding.insert(parent);
		}
		for dependency in dependencies {
			preceding.insert(AppPath::new(dependency)?);
		}
		for dependency in preceding {
			if selected.contains(&dependency) {
				self.visit(&dependency, selected, visiting, visited, ordered)?;
			}
		}
		visiting.remove(path);
		visited.insert(path.clone());
		ordered.push(Arc::clone(entry));
		Ok(())
	}
}

/// Flattens recursive declarations while retaining one structured namespace owner.
fn collect(
	mut definition: AppDefinition,
	parent: Option<&AppPath>,
	entries: &mut BTreeMap<AppPath, Arc<RegisteredApp>>,
) -> Result<(), AppError> {
	definition.manifest.validate()?;
	let path = match parent {
		Some(parent) => parent.child(&definition.manifest.id)?,
		None => AppPath::new(&definition.manifest.id)?,
	};
	super::model_migrations::bind(&mut definition, &path)?;
	let children = std::mem::take(&mut definition.children);
	if entries
		.insert(
			path.clone(),
			Arc::new(RegisteredApp {
				path: path.clone(),
				definition,
			}),
		)
		.is_some()
	{
		return Err(AppError::new(format!("duplicate app path: {path}")));
	}
	for child in children {
		collect(child, Some(&path), entries)?;
	}
	Ok(())
}

/// Immutable selected app contributions, ordered after their required services.
///
/// Existing mounted routes remain attached to their snapshot. Build a new
/// router and drain the old runtime before changing active app selections.
pub struct ActiveApps {
	entries: Vec<Arc<RegisteredApp>>,
}

impl ActiveApps {
	/// Lists linked browser resources of globally admitted features.
	/// Scoped plugins use the host's additional scope authorization.
	pub fn browser_clients(&self) -> Vec<PublishedClient> {
		self.clients_at("/assets/app-clients/", false)
	}

	/// Supplies admitted plugin routes at a trusted host prefix ending in a slash.
	/// The host checks scope authorization and activation before publishing or serving them.
	pub fn scoped_browser_clients(&self, root: &str) -> Vec<PublishedClient> {
		self.clients_at(root, true)
	}

	/// Binds compiled resources to their app paths and the chosen route namespace.
	fn clients_at(&self, root: &str, scoped: bool) -> Vec<PublishedClient> {
		self.definitions()
			.filter(|(_, definition)| definition.manifest.plugin.is_some() == scoped)
			.filter_map(|(path, definition)| {
				let client = definition.browser_client.as_ref()?;
				Some(client.publish(root, path, &definition.manifest.name, &definition.manifest.version))
			})
			.collect()
	}

	/// Resolves the executable definition for an admitted plugin or dependency.
	pub(super) fn definition(&self, path: &AppPath) -> Option<&AppDefinition> {
		self.entries
			.iter()
			.find(|entry| entry.path == *path)
			.map(|entry| &entry.definition)
	}

	/// Visits admitted app definitions in dependency order.
	pub(super) fn definitions(&self) -> impl Iterator<Item = (&AppPath, &AppDefinition)> {
		self.entries
			.iter()
			.map(|entry| (&entry.path, &entry.definition))
	}

	/// Starts only the admitted definitions in dependency order, capturing their cleanup as they run.
	pub(super) async fn start_resources(
		&self,
		database: &Database,
		cleanups: &mut Vec<Option<DeferredCleanup>>,
	) -> Result<(), AppManagementError> {
		for app in &self.entries {
			if let Some(start) = &app.definition.lifecycle.start {
				let mut context = AppStartContext {
					owner: &app.path,
					database,
					cleanups,
				};
				start(&mut context)
					.await
					.map_err(|error| AppManagementError::hook(app.path.as_str(), "start", error))?;
			}
		}
		Ok(())
	}

	/// Returns selected metadata in parent/dependency order without invoking code.
	pub fn describe(&self) -> Vec<AppDescription> {
		self.entries.iter().map(|entry| entry.describe()).collect()
	}

	/// Mounts all selected actions atomically behind an explicit host policy.
	///
	/// The guard receives the owning app, request and existing host; it must
	/// authenticate/authorize as appropriate and return the accepted request.
	/// Returning an error prevents the business handler from running. A public
	/// app deliberately supplies a permissive guard; metadata grants no access.
	pub fn mount_routes<G, Fut>(&self, router: &mut Router, guard: G) -> Result<(), AppError>
	where
		G: Fn(AppPath, Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Request, HttpError>> + Send + 'static,
	{
		if self
			.definitions()
			.any(|(_, app)| app.manifest.plugin.is_some() && !app.actions.is_empty())
		{
			return Err(AppError::new(
				"mount scoped plugin routes through the installed runtime",
			));
		}
		self.mount_action_batch(router, guard)
	}

	/// Mounts the full contribution set using the transport's composed host and plugin authorization.
	pub(super) fn mount_action_batch<G, Fut>(
		&self,
		router: &mut Router,
		guard: G,
	) -> Result<(), AppError>
	where
		G: Fn(AppPath, Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Request, HttpError>> + Send + 'static,
	{
		let guard = Arc::new(guard);
		let mut routes = Vec::new();
		for entry in &self.entries {
			for action in &entry.definition.actions {
				let path = action.route_path(&entry.path);
				let owner = entry.path.clone();
				let described = action.contract().is_some();
				let secret_input = action.contract().is_some_and(|route| route.input.secret_input);
				let guard = Arc::clone(&guard);
				if let Some((stream, body_limit)) = &action.streaming {
					let stream = Arc::clone(stream);
					let handler: StreamingHandler = Arc::new(move |request, app| {
						let owner = owner.clone();
						let guard = Arc::clone(&guard);
						let stream = Arc::clone(&stream);
						Box::pin(async move {
							let result = async {
								let metadata = guard(owner, request.metadata, Arc::clone(&app)).await?;
								stream(StreamingRequest { metadata, body: request.body }, app).await
							}.await;
							match result {
								Err(error) if described && (400..500).contains(&error.status) => {
									Ok(StreamingResponse::buffered(route_refusal(error)))
								}
								other => other,
							}
						})
					});
					routes.push((action.method, path, RequestHandler::Streaming { handler, body_limit: *body_limit, secret_input }));
					continue;
				}
				let action_handler = Arc::clone(&action.handler);
				let handler: RouteHandler = Arc::new(move |request, app| {
					let owner = owner.clone();
					let guard = Arc::clone(&guard);
					let action_handler = Arc::clone(&action_handler);
					Box::pin(async move {
						let result = async {
							let request = guard(owner, request, Arc::clone(&app)).await?;
							action_handler(request, app).await
						}.await;
						match result {
							Err(error) if described && (400..500).contains(&error.status) => {
								Ok(route_refusal(error))
							}
							other => other,
						}
					})
				});
				routes.push((action.method, path, RequestHandler::Buffered { handler, body_limit: None, secret_input }));
			}
		}
		router.register_routes(routes).map_err(AppError::new)
	}

	/// Builds a namespaced command registry without executing any command handler.
	pub fn commands(&self) -> Result<CommandRegistry, AppError> {
		let mut commands = CommandRegistry::new();
		for entry in &self.entries {
			for command in &entry.definition.commands {
				commands
					.register(
						command
							.scoped(&entry.path.command_prefix())
							.map_err(|error| AppError::new(error.to_string()))?,
					)
					.map_err(|error| AppError::new(error.to_string()))?;
			}
		}
		Ok(commands)
	}

	/// Resolves selected public model identities to their existing model definitions.
	pub fn models(&self) -> Vec<RegisteredModel> {
		self.entries
			.iter()
			.flat_map(|entry| {
				entry.definition.models.iter().map(|model| RegisteredModel {
					owner: entry.path.clone(),
					name: format!("{}.{}", entry.path.resource_prefix(), model.name),
					model: Arc::clone(&model.model),
				})
			})
			.collect()
	}

	/// Returns selected versioned job declarations without claiming dispatch support.
	pub fn jobs(&self) -> Vec<RegisteredJob> {
		self.entries
			.iter()
			.flat_map(|entry| {
				entry.definition.jobs.iter().map(|job| RegisteredJob {
					owner: entry.path.clone(),
					name: format!("{}.{}", entry.path.resource_prefix(), job.name),
					payload_version: job.payload_version,
				})
			})
			.collect()
	}

	/// Collects the run factories owned by the selected versioned job declarations.
	pub(crate) fn recorded_jobs(&self) -> BTreeMap<String, crate::queue::RecordedJobFactory> {
		self.entries
			.iter()
			.flat_map(|entry| {
				entry.definition.jobs.iter().filter_map(|job| {
					job.recorded_run.as_ref().map(|factory| {
						let name = format!("{}.{}", entry.path.resource_prefix(), job.name);
						(name, factory.clone())
					})
				})
			})
			.collect()
	}

	/// Collects executable handlers from selected apps under their canonical names.
	///
	/// Metadata-only declarations remain useful for producers. Workers validate
	/// executable compatibility separately; this never serializes or runs a callback.
	pub fn job_handlers(&self) -> Result<crate::queue::HandlerRegistry, AppError> {
		let mut registry = crate::queue::HandlerRegistry::new();
		for entry in &self.entries {
			for job in &entry.definition.jobs {
				if let Some(handler) = &job.handler {
					registry
						.register_bound(
							format!("{}.{}", entry.path.resource_prefix(), job.name),
							job.payload_version,
							crate::queue::RegisteredJobHandler {
								execute: Arc::clone(handler),
								recover_exhausted: job.exhausted_recovery.clone(),
							},
						)
						.map_err(|error| AppError::new(error.to_string()))?;
				}
			}
		}
		Ok(registry)
	}

	/// Builds namespaced scheduler payload bindings contributed by selected app definitions.
	pub fn schedule_bindings(&self) -> Vec<crate::scheduler::ScheduleBinding> {
		self.entries
			.iter()
			.flat_map(|entry| {
				entry.definition.schedules.iter().map(|schedule| {
					let mut binding = crate::scheduler::ScheduleBinding::new(
						format!("{}.{}", entry.path.resource_prefix(), schedule.name),
						schedule.data.clone(),
					);
					binding.queue = schedule.queue.clone();
					binding
				})
			})
			.collect()
	}

	/// Returns selected migration assets for explicit inspection or installer planning.
	pub fn migrations(&self) -> Vec<RegisteredMigrations> {
		self.entries
			.iter()
			.filter_map(|entry| {
				entry
					.definition
					.migrations
					.as_ref()
					.map(|migrations| RegisteredMigrations {
						owner: entry.path.clone(),
						migrations: migrations.clone(),
					})
			})
			.collect()
	}

	/// Returns selected recurrence declarations without starting schedule workers.
	pub fn schedules(&self) -> Vec<RegisteredSchedule> {
		self.entries
			.iter()
			.flat_map(|entry| {
				entry
					.definition
					.schedules
					.iter()
					.map(|schedule| RegisteredSchedule {
						owner: entry.path.clone(),
						name: format!("{}.{}", entry.path.resource_prefix(), schedule.name),
						job: format!("{}.{}", entry.path.resource_prefix(), schedule.job),
						payload_version: schedule.payload_version,
						interval_seconds: schedule.interval_seconds,
						daily: schedule.daily.clone(),
					})
			})
			.collect()
	}
}
