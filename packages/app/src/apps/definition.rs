//! Inspectable feature-app metadata and explicit executable contributions.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use crate::cli::CommandDefinition;
use crate::db::migrations::MigrationSet;
use crate::db::Model;
use crate::http::{
	HttpError, Method, PathPattern, Request, Response, RouteHandler, StreamingHandler,
	StreamingRequest, StreamingResponse,
};
use crate::queue::{JobContext, JobHandler, JobOutcome};
use crate::App;

use super::path::{validate_local_name, validate_relative_path, validate_segment};
use super::{AppError, AppLifecycle, AppMenuItem, AppPath, Navigation, NavigationProvider, PluginHooks, PluginSpec};

/// Public identity and compatible API generations for one reusable app.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppManifest {
	/// Local identifier; parents supply the rest of the absolute namespace.
	pub id: String,
	/// Human-readable name safe to render as text, never as raw HTML.
	pub name: String,
	/// Optional plain-text description for the app catalogue.
	pub description: Option<String>,
	/// Optional relative source path identifying the public service contract.
	pub contract: Option<String>,
	/// Optional browser-safe icon label.
	pub icon: Option<String>,
	/// Static links that can be inspected without invoking an app provider.
	pub navigation: Option<Vec<AppMenuItem>>,
	/// Stable release version in canonical `major.minor.patch` form.
	pub version: String,
	/// Positive public API generation, independent of the release version.
	pub api_version: u32,
	/// Required absolute app paths mapped to exact public API generations.
	pub requires: BTreeMap<String, u32>,
	/// Optional absolute app paths checked when present and ordered when enabled.
	pub optional: BTreeMap<String, u32>,
	/// Scoped activation declaration for an independently managed feature.
	pub plugin: Option<PluginSpec>,
}

impl AppManifest {
	/// Creates validated metadata with API generation one and no dependencies.
	pub fn new(
		id: impl Into<String>,
		name: impl Into<String>,
		version: impl Into<String>,
	) -> Result<Self, AppError> {
		let manifest = Self {
			id: id.into(),
			name: name.into(),
			description: None,
			contract: None,
			icon: None,
			navigation: None,
			version: version.into(),
			api_version: 1,
			requires: BTreeMap::new(),
			optional: BTreeMap::new(),
			plugin: None,
		};
		manifest.validate()?;
		Ok(manifest)
	}

	/// Revalidates mutable metadata before constructing a trusted catalogue.
	pub(crate) fn validate(&self) -> Result<(), AppError> {
		validate_segment(&self.id)?;
		let parts: Vec<_> = self.version.split('.').collect();
		if self.name.trim().is_empty()
			|| parts.len() != 3
			|| parts.iter().any(|part| {
				part.is_empty()
					|| (part.len() > 1 && part.starts_with('0'))
					|| !part.bytes().all(|byte| byte.is_ascii_digit())
					|| part.parse::<u64>().is_err()
			}) || self.api_version == 0
		{
			return Err(AppError::new(
				"app name, release version, or API generation is invalid",
			));
		}
		if let Some(items) = &self.navigation {
			Navigation { items: items.clone(), ..Navigation::default() }.validate()?;
		}
		if self.contract.as_ref().is_some_and(|path| {
			path.contains([':', '\\', '\0']) ||
				path.split('/').any(|segment| matches!(segment, "" | "." | ".."))
		}) {
			return Err(AppError::new("app contract needs a relative source path"));
		}
		for (path, generation) in self.requires.iter().chain(&self.optional) {
			AppPath::new(path)?;
			if *generation == 0 {
				return Err(AppError::new("dependency API generations must be positive"));
			}
		}
		if self
			.requires
			.keys()
			.any(|path| self.optional.contains_key(path))
		{
			return Err(AppError::new(
				"dependency cannot be both required and optional",
			));
		}
		if self.plugin.as_ref().is_some_and(|plugin| !plugin.valid()) {
			return Err(AppError::new("invalid plugin scope type"));
		}
		Ok(())
	}
}

/// Explicit controller action; no model method is exposed through reflection.
#[derive(Clone)]
pub struct ActionDefinition {
	/// Declared HTTP verb.
	pub method: Method,
	/// App-local controller name.
	pub controller: String,
	/// App-local action name.
	pub action: String,
	/// Buffered business handler executed after the host mounting guard succeeds.
	pub handler: RouteHandler,
	pub(super) streaming: Option<(StreamingHandler, Option<usize>)>,
	pub(super) upload_continuation: bool,
	path: Option<PathPattern>,
	contract: Option<super::RouteContract>,
}

impl ActionDefinition {
	/// Declares one transport-neutral controller action without invoking it.
	pub fn new<F, Fut>(
		method: Method,
		controller: impl Into<String>,
		action: impl Into<String>,
		handler: F,
	) -> Result<Self, AppError>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Response, HttpError>> + Send + 'static,
	{
		let definition = Self {
			method,
			controller: controller.into(),
			action: action.into(),
			handler: Arc::new(move |request, app| Box::pin(handler(request, app))),
			streaming: None,
			upload_continuation: false,
			path: None,
			contract: None,
		};
		definition.validate()?;
		Ok(definition)
	}

	/// Overrides the action's relative route with a validated, optionally scoped pattern.
	pub fn at(mut self, path: impl Into<String>) -> Result<Self, AppError> {
		self.path = Some(PathPattern::new(path).map_err(|error| AppError::new(error.to_string()))?);
		self.contract = None;
		Ok(self)
	}

	/// Mounts a described route under /api/apps using its declared method and path.
	pub fn described<F, Fut>(contract: super::RouteContract, handler: F) -> Result<Self, AppError>
	where
		F: Fn(Request, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Response, HttpError>> + Send + 'static,
	{
		PathPattern::new(&contract.path).map_err(|error| AppError::new(error.to_string()))?;
		let mut action = Self::new(contract.method, "api", "route", handler)?;
		action.contract = Some(contract);
		Ok(action)
	}

	/// Describes a streamed action under the same authentication, plugin and lifecycle rules.
	pub fn described_stream<F, Fut>(
		contract: super::RouteContract,
		body_limit: Option<usize>,
		handler: F,
	) -> Result<Self, AppError>
	where
		F: Fn(StreamingRequest, Arc<App>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<StreamingResponse, HttpError>> + Send + 'static,
	{
		if body_limit == Some(0) {
			return Err(AppError::new("stream body limit must be positive"));
		}
		let body_limit = body_limit.or_else(|| contract.upload.as_ref().map(|upload| {
			// Leave a bounded chunk of room for the media validator to report its public size error.
			usize::try_from(upload.transport_limit()).unwrap_or(usize::MAX).saturating_add(64 * 1024)
		}));
		let mut action = Self::described(contract, |_request, _app| async {
			Err(HttpError { status: 500, message: "Streaming action requires a streaming transport.".into() })
		})?;
		let stream: StreamingHandler = Arc::new(move |request, app| Box::pin(handler(request, app)));
		action.streaming = Some((stream, body_limit));
		Ok(action)
	}

	/// Returns the contract carried by an explicitly described action.
	pub fn contract(&self) -> Option<&super::RouteContract> {
		self.contract.as_ref()
	}

	/// Associates a transport operation with its parent upload in the public catalogue.
	/// The operation remains mounted with its own authorization and lifecycle checks.
	pub fn upload_continuation(mut self) -> Result<Self, AppError> {
		self.upload_continuation = true;
		self.validate()?;
		Ok(self)
	}

	/// Resolves the full route beneath the owning app's namespace.
	pub(crate) fn route_path(&self, owner: &AppPath) -> String {
		if let Some(contract) = &self.contract {
			return contract.path_at("");
		}
		let prefix = owner.route_prefix();
		match &self.path {
			Some(path) => format!("{prefix}{}", path.source()),
			None => format!("{prefix}/{}/{}", self.controller, self.action),
		}
	}

	/// Validates path components before deriving the canonical controller URL.
	pub(crate) fn validate(&self) -> Result<(), AppError> {
		if self.upload_continuation && (self.streaming.is_none()
			|| self.contract.is_none()
			|| !matches!(self.method, Method::Head | Method::Patch | Method::Delete))
		{
			return Err(AppError::new("an upload continuation requires a described HEAD, PATCH or DELETE stream"));
		}
		if self.contract.as_ref().is_some_and(|contract| contract.method != self.method) {
			return Err(AppError::new("described action method disagrees with its route"));
		}
		validate_local_name(&self.controller)?;
		validate_local_name(&self.action)
	}
}

/// App-owned model associated with a namespaced public registry name.
#[derive(Clone)]
pub struct ModelDefinition {
	/// Local model name, for example `Contact`.
	pub name: String,
	/// Existing runtime field-defined model definition.
	pub model: Arc<Model>,
}

impl ModelDefinition {
	/// Associates a model with its public local name without connecting a database.
	pub fn new(name: impl Into<String>, model: Arc<Model>) -> Self {
		Self {
			name: name.into(),
			model,
		}
	}
}

/// Versioned job declaration and optional executable handler contributed by an app crate.
#[derive(Clone)]
pub struct JobDefinition {
	/// Local job name; the app namespace is supplied by the catalogue.
	pub name: String,
	/// Positive payload contract version required by compatible workers.
	pub payload_version: u32,
	/// Executable code is kept out of detached metadata and durable job payloads.
	pub(crate) handler: Option<JobHandler>,
	/// Optional recovery code for an over-budget claim after a worker loss.
	pub(crate) exhausted_recovery: Option<JobHandler>,
	/// Optional factory for retaining ordinary named dispatches.
	pub(crate) recorded_run: Option<crate::queue::RecordedJobFactory>,
}

impl JobDefinition {
	/// Declares a versioned job without starting or pretending to enqueue work.
	pub fn new(name: impl Into<String>, payload_version: u32) -> Self {
		Self {
			name: name.into(),
			payload_version,
			handler: None,
			exhausted_recovery: None,
			recorded_run: None,
		}
	}

	/// Converts dispatch data into authorized run ownership, input, and initial progress.
	/// Factories run before acceptance and can run again on retries, so keep them free of side effects.
	pub fn recorded<F>(mut self, prepare: F) -> Self
	where
		F: Fn(&serde_json::Value) -> Result<crate::queue::NewJobRun, crate::queue::QueueError>
			+ Send + Sync + 'static,
	{
		self.recorded_run = Some(Arc::new(prepare));
		self
	}

	/// Attaches application execution code without running it or starting a worker.
	pub fn handle<F, Fut>(mut self, handler: F) -> Self
	where
		F: Fn(JobContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = JobOutcome> + Send + 'static,
	{
		self.handler = Some(Arc::new(move |context| Box::pin(handler(context))));
		self
	}

	/// Settles an abandoned final attempt for jobs dispatched with the strict expiry policy.
	///
	/// The callback runs with the replacement lease. Make its writes idempotent and do
	/// only recovery work. Success settles the delivery as failed. An error reschedules
	/// recovery using the existing retry delay with a 100 ms minimum, keeping the
	/// ordinary budget exhausted.
	pub fn recover_exhausted<F, Fut>(mut self, settle: F) -> Self
	where
		F: Fn(JobContext) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), String>> + Send + 'static,
	{
		self.exhausted_recovery = Some(Arc::new(move |context| {
			let recovery = settle(context);
			Box::pin(async move {
				recovery
					.await
					.map_or_else(JobOutcome::Retry, |_| JobOutcome::Success)
			})
		}));
		self
	}
}

/// Recurring-work declaration checked against the same app's job catalogue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleDefinition {
	/// Local stable occurrence identity.
	pub name: String,
	/// Local job name; cross-app work belongs behind public service APIs.
	pub job: String,
	/// Exact payload version declared by the target job.
	pub payload_version: u32,
	/// Positive recurrence interval; no timer or durable occurrence runner is started.
	pub interval_seconds: u64,
	/// Optional local daily recurrence; its presence requires a zero interval.
	pub daily: Option<crate::scheduler::DailySchedule>,
	/// Explicit JSON data supplied to each occurrence; it must be safe for this job.
	pub data: serde_json::Value,
	/// Named queue used by the default app-owned schedule binding.
	pub queue: String,
}

impl ScheduleDefinition {
	/// Declares an interval schedule for a local versioned job.
	pub fn new(
		name: impl Into<String>,
		job: impl Into<String>,
		payload_version: u32,
		interval_seconds: u64,
	) -> Self {
		Self {
			name: name.into(),
			job: job.into(),
			payload_version,
			interval_seconds,
			daily: None,
			data: serde_json::Value::Null,
			queue: "default".into(),
		}
	}

	/// Declares a portable minute schedule whose interval divides a UTC hour.
	pub fn every_minutes(
		name: impl Into<String>,
		job: impl Into<String>,
		payload_version: u32,
		minutes: u64,
	) -> Result<Self, crate::scheduler::SchedulerError> {
		if minutes == 0 || minutes > 30 || 60 % minutes != 0 {
			return Err(crate::scheduler::SchedulerError::Definition(
				"a minute interval must divide 60 and be between 1 and 30".into(),
			));
		}
		Ok(Self::new(name, job, payload_version, minutes * 60))
	}

	/// Declares an occurrence at the first minute of each UTC hour.
	pub fn hourly(name: impl Into<String>, job: impl Into<String>, payload_version: u32) -> Self {
		Self::new(name, job, payload_version, 3_600)
	}

	/// Declares a local daily occurrence with exact timezone and daylight-saving semantics.
	pub fn daily_at(
		name: impl Into<String>,
		job: impl Into<String>,
		payload_version: u32,
		time: &str,
		timezone: &str,
	) -> Result<Self, crate::scheduler::SchedulerError> {
		let mut schedule = Self::new(name, job, payload_version, 0);
		schedule.daily = Some(crate::scheduler::DailySchedule::new(time, timezone)?);
		Ok(schedule)
	}
	/// Supplies the immutable payload shared by this version of the recurring definition.
	pub fn with_data(mut self, data: serde_json::Value) -> Self {
		self.data = data;
		self
	}

	/// Routes occurrences to a named worker queue without creating another runtime.
	pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
		self.queue = queue.into();
		self
	}
}

/// Browser-safe navigation metadata; visibility never authorizes an action.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct NavigationItem {
	/// Stable local navigation identity.
	pub id: String,
	/// Label rendered as text by the client.
	pub label: String,
	/// Empty for the app root, otherwise a safe app-relative route.
	pub path: String,
}

impl NavigationItem {
	/// Declares a navigation item for validation during catalogue construction.
	pub fn new(id: impl Into<String>, label: impl Into<String>, path: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			label: label.into(),
			path: path.into(),
		}
	}
}

/// Client build entry and public navigation belonging to one app package.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientEntry {
	/// Package-relative browser entry; never a server source entry or remote URL.
	pub entry: String,
	/// Static navigation links; hosts can apply verified-viewer policy separately.
	pub navigation: Vec<NavigationItem>,
}

impl ClientEntry {
	/// Creates a validated package-relative entry with no navigation links.
	pub fn new(entry: impl Into<String>) -> Result<Self, AppError> {
		let client = Self {
			entry: entry.into(),
			navigation: Vec::new(),
		};
		client.validate()?;
		Ok(client)
	}

	/// Rejects traversal, URL syntax, duplicate links, and empty display labels.
	pub(crate) fn validate(&self) -> Result<(), AppError> {
		validate_relative_path(&self.entry, false)?;
		let mut ids = HashSet::new();
		for item in &self.navigation {
			validate_local_name(&item.id)?;
			validate_relative_path(&item.path, true)?;
			if item.label.trim().is_empty() || !ids.insert(&item.id) {
				return Err(AppError::new(
					"navigation labels and identities must be nonempty and unique",
				));
			}
		}
		Ok(())
	}
}

/// Reusable feature definition with the same shape at every nesting level.
///
/// Definitions are inert declarations. The host owns runtime services; child
/// definitions do not construct another host, pool, authentication or queue.
#[derive(Clone)]
pub struct AppDefinition {
	/// Public package identity and dependency contracts.
	pub manifest: AppManifest,
	/// Nested feature apps scoped beneath this definition.
	pub children: Vec<AppDefinition>,
	/// Explicit controller actions requiring a host guard at mounting time.
	pub actions: Vec<ActionDefinition>,
	/// Local console commands; the registry supplies the full command namespace.
	pub commands: Vec<CommandDefinition>,
	/// Public names of app-owned models; table ownership is validated separately.
	pub models: Vec<ModelDefinition>,
	/// Immutable app-owned migration assets; boot never applies them implicitly.
	pub migrations: Option<MigrationSet>,
	/// Reviewed model history for an editable feature whose release the host compiles.
	pub model_migrations: Option<super::ModelMigrations>,
	/// Hooks for explicit maintenance and the lifecycle of an admitted process.
	pub lifecycle: AppLifecycle,
	/// Optional effects of this feature's scoped availability changes.
	pub plugin_hooks: PluginHooks,
	/// Versioned durable job declarations and optional app-owned execution callbacks.
	pub jobs: Vec<JobDefinition>,
	/// Recurring interval definitions and payloads used by the durable scheduler.
	pub schedules: Vec<ScheduleDefinition>,
	/// Optional browser entry; backend-only apps omit it.
	pub client: Option<ClientEntry>,
	/// Linked browser assets served by the admitted application's host.
	pub browser_client: Option<super::BrowserClientBundle>,
	/// Optional viewer-specific navigation callback.
	pub navigation: Option<NavigationProvider>,
}

impl AppDefinition {
	/// Creates an empty app definition; contributions remain explicit and inspectable.
	pub fn new(manifest: AppManifest) -> Self {
		Self {
			manifest,
			children: Vec::new(),
			actions: Vec::new(),
			commands: Vec::new(),
			models: Vec::new(),
			migrations: None,
			model_migrations: None,
			lifecycle: AppLifecycle::default(),
			plugin_hooks: PluginHooks::default(),
			jobs: Vec::new(),
			schedules: Vec::new(),
			client: None,
			browser_client: None,
			navigation: None,
		}
	}

	/// Links a browser bundle and exposes its validated entry in catalogue descriptions.
	pub fn with_browser_client(mut self, client: super::BrowserClientBundle) -> Self {
		self.client = Some(client.entry().clone());
		self.browser_client = Some(client);
		self
	}

	/// Requires every generated history in a packaged feature to be embedded in its release.
	pub fn validate_packaged_migrations(&self) -> Result<(), AppError> {
		if self
			.model_migrations
			.as_ref()
			.is_some_and(|history| history.assets.is_none())
		{
			return Err(AppError::new(format!(
				"packaged app {:?} must expose reviewed migration assets",
				self.manifest.id
			)));
		}
		for child in &self.children {
			child.validate_packaged_migrations()?;
		}
		Ok(())
	}
}
