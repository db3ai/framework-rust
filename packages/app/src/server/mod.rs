//! Framework application composition and service ownership.

mod lifecycle;
mod request_context;
mod request_memo;

pub use lifecycle::{Lifecycle, ShutdownError};
pub use request_context::{RequestContext, RequestLoadError, RequestValues};
pub(crate) use request_memo::RequestMemo;

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use crate::apps::AppPath;
use crate::config::{Config, Env};
use crate::db::{Database, DbError, MySqlSettings};
use crate::events::Events;
use crate::health::Health;
use crate::security::{ScryptPasswordHash, Security, SecurityError};
use crate::url::{UrlError, UrlGenerator, UrlOptions};

type ServiceValue = Arc<dyn Any + Send + Sync>;
type ServiceKey = (Option<AppPath>, TypeId);

/// One service identity with independent initialization admission for factories and provision.
#[derive(Default)]
struct ServiceSlot {
	value: OnceLock<ServiceValue>,
	initialization: Mutex<()>,
}
impl ServiceSlot {
	/// Serializes first construction while allowing retry after an unpublished factory panic.
	fn begin_initialization(&self) -> std::sync::MutexGuard<'_, ()> {
		self.initialization
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
	}
}

/// A service requiring application configuration has not been provided at bootstrap.
#[derive(Clone, Debug)]
pub struct ServiceUnavailable(pub &'static str);
impl std::fmt::Display for ServiceUnavailable {
	/// Identifies the missing service without exposing provider configuration.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{} service is not configured", self.0)
	}
}
impl std::error::Error for ServiceUnavailable {}

/// Configuration and optional application root supplied at bootstrap.
#[derive(Default)]
pub struct AppOptions {
	/// Root used for conventional application paths.
	pub directory: Option<PathBuf>,
	/// Explicit configuration values, separate from environment fallback.
	pub config: HashMap<String, String>,
	/// Optional nested typed configuration; explicit flat entries override matching root keys.
	pub config_values: Option<serde_json::Value>,
	/// Public origin or local browser port used for canonical links.
	pub url: UrlOptions,
	/// MariaDB or MySQL URL. Common database configuration supplies the fallback.
	pub database_url: Option<String>,
	/// Explicit pool cap, taking precedence over the application's environment settings.
	pub database_connections: Option<u32>,
	/// Explicit encryption key; APP_KEY configuration is used when absent.
	pub security_key: Option<String>,
}

/// Lazy service hub for one application instance.
///
/// Services own their own behavior; this type only creates and shares them.
pub struct App {
	directory: PathBuf,
	config: OnceLock<Config>,
	events: OnceLock<Events>,
	health: OnceLock<Health>,
	url: OnceLock<Result<UrlGenerator, UrlError>>,
	database: tokio::sync::OnceCell<Arc<Database>>,
	security: OnceLock<Result<Arc<Security>, SecurityError>>,
	passwords: OnceLock<Arc<ScryptPasswordHash>>,
	lifecycle: Lifecycle,
	request_context: RequestContext,
	services: Mutex<HashMap<ServiceKey, Arc<ServiceSlot>>>,
	options: AppOptions,
}

impl App {
	/// Creates an application rooted at the supplied path or current directory.
	pub fn new(options: AppOptions) -> std::io::Result<Self> {
		if options
			.config_values
			.as_ref()
			.is_some_and(|value| !value.is_object())
		{
			return Err(std::io::Error::other(
				"application configuration must be an object",
			));
		}
		let directory = match &options.directory {
			Some(path) if path.is_absolute() => path.clone(),
			Some(path) => std::env::current_dir()?.join(path),
			None => std::env::current_dir()?,
		};
		Ok(Self {
			directory,
			config: OnceLock::new(),
			events: OnceLock::new(),
			health: OnceLock::new(),
			url: OnceLock::new(),
			database: tokio::sync::OnceCell::new(),
			security: OnceLock::new(),
			passwords: OnceLock::new(),
			lifecycle: Lifecycle::new(),
			request_context: RequestContext::new(),
			services: Mutex::new(HashMap::new()),
			options,
		})
	}

	/// Returns the application root captured during construction.
	pub fn directory(&self) -> &std::path::Path {
		&self.directory
	}

	/// Returns the shared immutable configuration repository.
	pub fn config(&self) -> &Config {
		self.config.get_or_init(|| {
			let mut values = self
				.options
				.config_values
				.clone()
				.unwrap_or_else(|| serde_json::json!({}));
			for (key, value) in &self.options.config {
				values
					.as_object_mut()
					.expect("validated config object")
					.insert(key.clone(), serde_json::Value::String(value.clone()));
			}
			Config::from_json(values).expect("validated config object")
		})
	}

	/// Returns the shared in-process event dispatcher.
	pub fn events(&self) -> &Events {
		self.events.get_or_init(Events::new)
	}

	/// Returns the shared health check registry.
	pub fn health(&self) -> &Health {
		self.health.get_or_init(Health::new)
	}

	/// Returns the canonical URL generator, independent of any HTTP adapter.
	pub fn url(&self) -> Result<&UrlGenerator, &UrlError> {
		self.url
			.get_or_init(|| UrlGenerator::new(&self.options.url, self.config()))
			.as_ref()
	}

	/// Resolves the application encryption service from an explicit persistent key.
	///
	/// Missing keys fail explicitly; the service never invents an ephemeral key that
	/// would make persisted ciphertext unreadable after a restart.
	pub fn security(&self) -> Result<Arc<Security>, SecurityError> {
		self.security
			.get_or_init(|| {
				let key = self
					.options
					.security_key
					.clone()
					.or_else(|| self.config().get_or_env("APP_KEY"))
					.ok_or(SecurityError::InvalidKey)?;
				Security::from_key(&key).map(Arc::new)
			})
			.clone()
	}

	/// Shares the compatible, bounded asynchronous password provider with model fields.
	pub fn passwords(&self) -> Arc<ScryptPasswordHash> {
		Arc::clone(
			self.passwords
				.get_or_init(|| Arc::new(ScryptPasswordHash::default())),
		)
	}

	/// Lazily connects the application database and registers pool shutdown.
	pub async fn db(&self) -> Result<Arc<Database>, DbError> {
		let database = self
			.database
			.get_or_try_init(|| async {
				let config = self.config().clone();
				let env = Env::from_source(move |name| {
					if config.has(name) {
						config.get(name).map(str::to_owned)
					} else {
						std::env::var(name).ok()
					}
				});
				let settings = MySqlSettings::with_overrides(
					&env, self.options.database_url.as_deref(), self.options.database_connections,
				).map_err(|error| DbError::Definition(error.to_string()))?;
				let database = Arc::new(Database::connect_with_settings(&settings).await?);
				let closing = Arc::clone(&database);
				if self
					.on_close(move || async move {
						closing.close().await;
						Ok(())
					})
					.is_err()
				{
					database.close().await;
					return Err(DbError::Definition("application is closing".into()));
				}
				Ok(database)
			})
			.await?;
		Ok(Arc::clone(database))
	}

	/// Registers a resource cleanup callback for application shutdown.
	pub fn on_close<F, Fut>(&self, cleanup: F) -> Result<(), ShutdownError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
	{
		self.lifecycle.on_close(cleanup)
	}

	/// Clears event admission and awaits the shared, cancellation-safe resource drain.
	pub async fn close(&self) -> Result<(), ShutdownError> {
		if let Some(events) = self.events.get() {
			events.clear();
		}
		self.lifecycle.close().await
	}

	/// Returns the request-scoped value store owned by this application.
	pub fn request_context(&self) -> &RequestContext {
		&self.request_context
	}

	/// Publishes an explicitly configured service once during application bootstrap.
	///
	/// Cache, Log, WebSockets and HttpEventDispatcher receive application-owned
	/// shutdown hooks before becoming visible. Provision and fallback construction
	/// share one concrete type slot; duplicates and provision after close fail
	/// without taking ownership of the rejected service.
	pub fn provide<T: Any + Send + Sync>(&self, service: Arc<T>) -> Result<(), &'static str> {
		let slot = self.service_slot::<T>(None);
		let _initializing = slot.begin_initialization();
		if slot.value.get().is_some() {
			return Err("application service was already initialized");
		}
		self.publish_service(&slot, service)
	}

	/// Retrieves an explicitly configured service without invoking a fallback factory.
	pub fn provided<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
		let slot = self
			.services
			.lock()
			.expect("service registry lock")
			.get(&(None, TypeId::of::<T>()))
			.cloned()?;
		Arc::downcast::<T>(Arc::clone(slot.value.get()?)).ok()
	}

	/// Returns a configured AI service; providers are never implicitly enabled with live credentials.
	pub fn ai(&self) -> Result<Arc<crate::ai::Ai>, crate::ai::AiError> {
		self.provided().ok_or_else(|| {
			crate::ai::AiError::new(
				crate::ai::ErrorKind::Configuration,
				"AI providers have not been configured",
			)
		})
	}

	/// Returns an explicitly configured cache or creates the default bounded memory cache.
	pub fn cache(&self) -> Result<Arc<crate::cache::Cache>, crate::cache::CacheError> {
		let slot = self.service_slot::<crate::cache::Cache>(None);
		let _initializing = slot.begin_initialization();
		if let Some(value) = slot.value.get() {
			return Ok(Arc::downcast::<crate::cache::Cache>(Arc::clone(value))
				.unwrap_or_else(|_| panic!("service registry type mismatch")));
		}
		let cache = Arc::new(crate::cache::Cache::memory(1000)?);
		self.publish_service(&slot, Arc::clone(&cache))
			.map_err(|error| crate::cache::CacheError(error.into()))?;
		Ok(cache)
	}

	/// Returns the configured storage service without inventing a provider or root directory.
	pub fn storage(&self) -> Result<Arc<crate::storage::Storage>, crate::storage::StorageError> {
		self.provided()
			.ok_or(crate::storage::StorageError::UnknownDisk)
	}

	/// Resolves the configured authentication service without applying schema changes.
	pub fn auth(&self) -> Result<Arc<crate::auth::Auth>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("auth"))
	}
	/// Resolves the configured mail transport without sending or enabling a provider.
	pub fn mail(&self) -> Result<Arc<crate::mail::Mail>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("mail"))
	}
	/// Resolves the configured durable inbox and its scope policies.
	pub fn in_app(&self) -> Result<Arc<crate::in_app::InApp>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("in_app"))
	}
	/// Resolves the configured notification coordinator.
	pub fn notifications(
		&self,
	) -> Result<Arc<crate::notifications::Notifications>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("notifications"))
	}
	/// Resolves the configured Web Push service without initiating delivery.
	#[cfg(feature = "web-push")]
	pub fn push(&self) -> Result<Arc<crate::push::Push>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("push"))
	}
	/// Resolves the configured media library service and its storage policy.
	pub fn media(&self) -> Result<Arc<crate::media::Media>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("media"))
	}
	/// Resolves the configured durable flow runtime and block registry.
	pub fn flows(&self) -> Result<Arc<crate::flows::Flows>, ServiceUnavailable> {
		self.provided().ok_or(ServiceUnavailable("flows"))
	}
	/// Shares the allowlisted portable serializer registry across the application.
	pub fn serializer(&self) -> Arc<crate::serialization::Serializer> {
		self.service(crate::serialization::Serializer::default)
	}

	/// Returns the configured application logger, including the application's destination policy.
	pub fn log(&self) -> Result<Arc<crate::logging::Log>, crate::logging::LogError> {
		self.provided().ok_or_else(|| {
			crate::logging::LogError("log destinations have not been configured".into())
		})
	}

	/// Opens the selected logging destinations and gives the application ownership of their drain.
	pub async fn configure_logging(
		&self,
		options: crate::logging::LogOptions,
	) -> Result<Arc<crate::logging::Log>, crate::logging::LogError> {
		self.own_log(crate::logging::Log::configured(options).await?).await
	}

	/// Opens an explicit destination list and gives the application ownership of its drain.
	pub async fn configure_logging_with_transports(
		&self,
		options: crate::logging::LogOptions,
		routes: Vec<crate::logging::LogRoute>,
	) -> Result<Arc<crate::logging::Log>, crate::logging::LogError> {
		self.own_log(crate::logging::Log::configured_with_transports(options, routes).await?).await
	}

	/// Closes an unused logger when another service already owns the logging slot.
	async fn own_log(
		&self,
		log: crate::logging::Log,
	) -> Result<Arc<crate::logging::Log>, crate::logging::LogError> {
		let log = Arc::new(log);
		if let Err(error) = self.provide(Arc::clone(&log)) {
			let _ = log.close().await;
			return Err(crate::logging::LogError(error.into()));
		}
		Ok(log)
	}

	/// Creates or returns an application-owned service of one concrete type.
	///
	/// The factory runs once even when callers race. It runs outside the registry
	/// lock, so it may resolve other service types. A factory must not recursively
	/// request its own type or form a dependency cycle.
	pub fn service<T, F>(&self, factory: F) -> Arc<T>
	where
		T: Any + Send + Sync,
		F: FnOnce() -> T,
	{
		self.resolve_service(None, factory)
	}

	/// Resolves one custom service instance within a feature app's namespace.
	///
	/// Reusing a service type in two feature apps does not share mutable product
	/// state. Framework connections and services still belong to this host. This
	/// identity lookup neither activates an app nor grants access to its methods;
	/// the caller supplies a validated owner and owns any required authorization.
	/// Factories must not recursively resolve the same owner/type or form cycles.
	pub fn app_service<T, F>(&self, owner: &AppPath, factory: F) -> Arc<T>
	where
		T: Any + Send + Sync,
		F: FnOnce() -> T,
	{
		self.resolve_service(Some(owner.clone()), factory)
	}

	/// Initializes one host or feature-owned typed slot without holding the registry lock.
	fn resolve_service<T, F>(&self, owner: Option<AppPath>, factory: F) -> Arc<T>
	where
		T: Any + Send + Sync,
		F: FnOnce() -> T,
	{
		let slot = self.service_slot::<T>(owner);
		let _initializing = slot.begin_initialization();
		let service = Arc::clone(slot.value.get_or_init(|| Arc::new(factory())));
		Arc::downcast::<T>(service).unwrap_or_else(|_| panic!("service registry type mismatch"))
	}

	/// Retrieves one independent initialization slot without constructing a service under the registry lock.
	fn service_slot<T: Any + Send + Sync>(&self, owner: Option<AppPath>) -> Arc<ServiceSlot> {
		let mut services = self
			.services
			.lock()
			.expect("service registry lock poisoned");
		Arc::clone(
			services
				.entry((owner, TypeId::of::<T>()))
				.or_insert_with(|| Arc::new(ServiceSlot::default())),
		)
	}

	/// Registers owned resource shutdown before publishing a reserved, uninitialized service slot.
	fn publish_service<T: Any + Send + Sync>(
		&self,
		slot: &ServiceSlot,
		service: Arc<T>,
	) -> Result<(), &'static str> {
		let service: ServiceValue = service;
		let closing = Arc::clone(&service);
		self.lifecycle
			.on_close_before_publish(
				move || close_managed_service(closing),
				|| {
					assert!(
						slot.value.set(service).is_ok(),
						"reserved service slot changed"
					);
				},
			)
			.map_err(|_| "application is closing")
	}
}

/// Releases framework-owned typed resources while ordinary provided services need no implicit teardown.
async fn close_managed_service(service: ServiceValue) -> Result<(), String> {
	if let Ok(cache) = Arc::downcast::<crate::cache::Cache>(Arc::clone(&service)) {
		cache.close().await.map_err(|error| error.to_string())
	} else if let Ok(log) = Arc::downcast::<crate::logging::Log>(Arc::clone(&service)) {
		log.close().await.map_err(|error| error.to_string())
	} else if let Ok(sockets) = Arc::downcast::<crate::websocket::WebSockets>(Arc::clone(&service))
	{
		sockets.close().await;
		Ok(())
	} else if let Ok(dispatcher) = Arc::downcast::<crate::devtools::HttpEventDispatcher>(service) {
		dispatcher.close().await;
		Ok(())
	} else {
		Ok(())
	}
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
