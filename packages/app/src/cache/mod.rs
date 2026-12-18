//! Bounded cache storage, cancellation-safe local coalescing and fenced invalidation.

mod config;
mod drivers;
mod value;
use crate::config::trim_ecmascript;
pub use config::{CacheConfig, CacheStoreConfig, RedisFailurePolicy};
pub use drivers::MemoryDriver;
#[cfg(feature = "redis-cache")]
mod redis_driver;
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
#[cfg(feature = "redis-cache")]
pub use redis_driver::RedisDriver;
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
pub use value::SharedValue;
use value::{StoredEntry, StoredValue};

/// Safe backing-store or factory failure without automatic private-data diagnostics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CacheError(pub String);
impl std::fmt::Display for CacheError {
	/// Formats the safe operational category only.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}
impl std::error::Error for CacheError {}
/// Sendable completion for a configured storage driver.
pub type CacheFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, CacheError>> + Send + 'a>>;
/// A hit includes its remaining lifetime; explicit JSON null is not a miss.
#[derive(Clone, Debug)]
pub struct Entry {
	pub value: Value,
	pub remaining: Option<Duration>,
}
/// Framework storage boundary for one selected cache namespace.
pub trait CacheDriver: Send + Sync {
	/// Retrieves detached data and remaining lifetime.
	fn get<'a>(&'a self, key: &'a str) -> CacheFuture<'a, Option<Entry>>;
	/// Stores an owned JSON value with optional expiry; None means no expiry.
	fn set<'a>(&'a self, key: &'a str, value: Value, ttl: Option<Duration>) -> CacheFuture<'a, ()>;
	/// Removes one normalized key and reports whether the driver removed a stored entry.
	fn forget<'a>(&'a self, key: &'a str) -> CacheFuture<'a, bool>;
	/// Clears only this driver's owned map or remote namespace.
	fn clear(&self) -> CacheFuture<'_, ()>;
	/// Releases owned provider resources during explicit shutdown.
	fn close(&self) -> CacheFuture<'_, ()>;
}
/// Simple per-operation policy; an explicit zero TTL disables expiry like Cache Manager.
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheOptions {
	pub ttl: Option<Duration>,
	pub refresh_threshold: Option<Duration>,
}
/// Value-derived TTL and refresh policies matching the reference's functional options.
#[derive(Clone, Default)]
pub struct ValueCacheOptions {
	pub options: CacheOptions,
	pub ttl: Option<DurationPolicy>,
	pub refresh_threshold: Option<DurationPolicy>,
}
/// A value-derived lifetime policy applied by the cache service.
pub type DurationPolicy = Arc<dyn Fn(&Value) -> Duration + Send + Sync>;

type Flight = Shared<BoxFuture<'static, Result<StoredValue, CacheError>>>;
/// Shared shutdown completion retained for every concurrent close caller.
type CloseResult = Shared<BoxFuture<'static, Result<(), CacheError>>>;
/// Same-key coordination survives while operations/factories need it, without an unbounded key ledger.
struct KeyState {
	generation: AtomicU64,
	write: tokio::sync::Mutex<()>,
}
/// Published flight identity prevents an older task removing a replacement flight after invalidation.
struct FlightEntry {
	id: u64,
	result: Flight,
}
/// A refresh may have its own factory even when a subsequent lookup misses.
#[derive(Clone, Eq, Hash, PartialEq)]
struct FlightKey {
	name: String,
	refresh: bool,
}
/// State shared by host handles, with independent key writes and global clear/shutdown exclusion.
struct State {
	driver: Arc<dyn CacheDriver>,
	shared_memory: Option<Arc<MemoryDriver>>,
	flights: Mutex<HashMap<FlightKey, FlightEntry>>,
	keys: Mutex<HashMap<String, Weak<KeyState>>>,
	epoch: AtomicU64,
	sequence: AtomicU64,
	closed: AtomicBool,
	clients: AtomicUsize,
	capacity: tokio::sync::Semaphore,
	writes: tokio::sync::RwLock<()>,
	tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
	closing: Mutex<Option<CloseResult>>,
	allow_in_flight_writes: bool,
}

impl State {
	/// Reads either an in-process handle or an owned snapshot through the selected driver.
	async fn read(&self, key: &str) -> Result<Option<StoredEntry>, CacheError> {
		if let Some(memory) = &self.shared_memory {
			return memory.read(key);
		}
		Ok(self.driver.get(key).await?.map(|entry| StoredEntry {
			value: StoredValue::Snapshot(entry.value),
			remaining: entry.remaining,
		}))
	}

	/// Publishes data while retaining handles only when the store shares values.
	async fn write(
		&self,
		key: &str,
		value: StoredValue,
		ttl: Option<Duration>,
	) -> Result<(), CacheError> {
		if let Some(memory) = &self.shared_memory {
			return memory.write(key, value, ttl);
		}
		self.driver.set(key, value.into_snapshot(), ttl).await
	}

	/// Resolves the process-local driver required for synchronized handle operations.
	fn shared_memory(&self) -> Result<&MemoryDriver, CacheError> {
		self.shared_memory
			.as_deref()
			.ok_or_else(|| CacheError("shared cache values are disabled".into()))
	}
}
/// Cache-through service; factory coalescing is process-local, never a distributed lock.
pub struct Cache {
	state: Arc<State>,
	default_ttl: Option<Duration>,
}
impl Clone for Cache {
	/// Retains an application handle independently of owned background factory tasks.
	fn clone(&self) -> Self {
		self.state.clients.fetch_add(1, Ordering::Relaxed);
		Self {
			state: self.state.clone(),
			default_ttl: self.default_ttl,
		}
	}
}
impl Drop for Cache {
	/// Cancels owned factories when the last caller drops an otherwise unclosed cache.
	fn drop(&mut self) {
		if self.state.clients.fetch_sub(1, Ordering::AcqRel) == 1 {
			self.state.closed.store(true, Ordering::Release);
			self.state.capacity.close();
			for task in self.state.tasks.lock().expect("cache task lock").iter() {
				task.abort();
			}
		}
	}
}
impl Cache {
	/// Selects one concrete driver and bounds concurrently executing factories to 64.
	pub fn new(driver: Arc<dyn CacheDriver>, default_ttl: Option<Duration>) -> Self {
		Self::with_driver(driver, None, default_ttl)
	}

	/// Creates the common lifecycle state for snapshot and shared-value stores.
	fn with_driver(
		driver: Arc<dyn CacheDriver>,
		shared_memory: Option<Arc<MemoryDriver>>,
		default_ttl: Option<Duration>,
	) -> Self {
		Self {
			state: Arc::new(State {
				driver,
				shared_memory,
				flights: Mutex::new(HashMap::new()),
				keys: Mutex::new(HashMap::new()),
				epoch: AtomicU64::new(0),
				sequence: AtomicU64::new(0),
				closed: AtomicBool::new(false),
				clients: AtomicUsize::new(1),
				capacity: tokio::sync::Semaphore::new(64),
				writes: tokio::sync::RwLock::new(()),
				tasks: Mutex::new(vec![]),
				closing: Mutex::new(None),
				allow_in_flight_writes: false,
			}),
			default_ttl,
		}
	}
	/// Builds a bounded process-local LRU cache without external connections.
	pub fn memory(max_entries: usize) -> Result<Self, CacheError> {
		Self::open_memory(max_entries, None, false)
	}

	/// Allows accepted loads to publish after invalidation, replacement or clearing.
	/// Select the policy when constructing the cache, before sharing it or starting loads.
	pub fn with_in_flight_writes(mut self) -> Result<Self, CacheError> {
		let state = Arc::get_mut(&mut self.state)
			.ok_or_else(|| CacheError("cache load policy must be selected before sharing the store".into()))?;
		state.allow_in_flight_writes = true;
		Ok(self)
	}

	/// Opens one bounded memory driver with its selected ownership mode.
	fn open_memory(
		max_entries: usize,
		ttl: Option<Duration>,
		share: bool,
	) -> Result<Self, CacheError> {
		let driver = Arc::new(MemoryDriver::new(max_entries)?);
		let shared = share.then(|| Arc::clone(&driver));
		Ok(Self::with_driver(driver, shared, ttl))
	}

	/// Reports whether this store accepts shared-value operations.
	pub fn shares_values(&self) -> bool {
		self.state.shared_memory.is_some()
	}
	/// Normalizes cache keys and rejects use after shutdown admission closes.
	fn key<'a>(&self, key: &'a str) -> Result<&'a str, CacheError> {
		self.stored_key(trim_ecmascript(key))
	}
	/// Checks an already selected logical identity and the cache's lifetime.
	fn stored_key<'a>(&self, key: &'a str) -> Result<&'a str, CacheError> {
		if self.state.closed.load(Ordering::Acquire) {
			Err(CacheError("cache is closed".into()))
		} else if key.is_empty() {
			Err(CacheError("cache keys must be non-empty strings".into()))
		} else {
			Ok(key)
		}
	}
	/// Acquires weakly indexed per-key state and removes entries no live operation owns.
	fn key_state(&self, key: &str) -> Arc<KeyState> {
		let mut keys = self.state.keys.lock().expect("cache key lock");
		keys.retain(|_, value| value.strong_count() > 0);
		if let Some(state) = keys.get(key).and_then(Weak::upgrade) {
			return state;
		}
		let state = Arc::new(KeyState {
			generation: AtomicU64::new(0),
			write: tokio::sync::Mutex::new(()),
		});
		keys.insert(key.into(), Arc::downgrade(&state));
		state
	}
	/// Returns detached data, preserving null/false/zero/empty-string hits.
	pub async fn get(&self, key: &str) -> Result<Option<Value>, CacheError> {
		self.get_stored(trim_ecmascript(key)).await
	}

	/// Reads an exact logical key supplied by trusted retained metadata.
	pub async fn get_stored(&self, key: &str) -> Result<Option<Value>, CacheError> {
		let key = self.stored_key(key)?;
		Ok(self.state.driver.get(key).await?.map(|entry| entry.value))
	}

	/// Reads the current process-local handle, preserving null as a hit.
	pub async fn get_shared(&self, key: &str) -> Result<Option<SharedValue>, CacheError> {
		let key = self.key(key)?;
		self.state
			.shared_memory()?
			.read(key)?
			.map(|entry| entry.value.into_shared())
			.transpose()
	}

	/// Publishes an explicit write after fencing older same-key factories.
	pub async fn set(
		&self,
		key: &str,
		value: Value,
		ttl: Option<Duration>,
	) -> Result<(), CacheError> {
		self.set_value(key, StoredValue::prepare(value, self.shares_values()), ttl)
			.await
	}

	/// Stores the same handle for later process-local reads.
	pub async fn set_shared(
		&self,
		key: &str,
		value: SharedValue,
		ttl: Option<Duration>,
	) -> Result<(), CacheError> {
		self.state.shared_memory()?;
		self.set_value(key, StoredValue::Shared(value), ttl).await
	}

	/// Publishes an explicit value with the configured policy for pending writes.
	async fn set_value(
		&self,
		key: &str,
		value: StoredValue,
		ttl: Option<Duration>,
	) -> Result<(), CacheError> {
		let key = self.key(key)?;
		let state = self.key_state(key);
		let _global = self.state.writes.read().await;
		let _key = state.write.lock().await;
		self.key(key)?;
		self.detach_load(key, &state);
		self.state
			.write(
				key,
				value,
				ttl.or(self.default_ttl).filter(|ttl| !ttl.is_zero()),
			)
			.await
	}
	/// Joins a single factory on a miss or returns a stale hit while a bounded refresh runs.
	pub async fn get_or_set<F, Fut>(
		&self,
		key: &str,
		factory: F,
		options: CacheOptions,
	) -> Result<Value, CacheError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<Value, CacheError>> + Send + 'static,
	{
		self.get_or_set_with_policy(
			key,
			factory,
			ValueCacheOptions {
				options,
				..ValueCacheOptions::default()
			},
		)
		.await
	}
	/// Evaluates value-derived TTL/refresh policy without changing stored JSON representations.
	pub async fn get_or_set_with_policy<F, Fut>(
		&self,
		key: &str,
		factory: F,
		options: ValueCacheOptions,
	) -> Result<Value, CacheError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<Value, CacheError>> + Send + 'static,
	{
		let share = self.shares_values();
		self.load_value(
			key,
			move || async move { Ok(StoredValue::prepare(factory().await?, share)) },
			options,
		)
		.await
		.map(StoredValue::into_snapshot)
	}

	/// Shares one handle with same-key callers and replaces it when a refresh succeeds.
	pub async fn get_or_set_shared<F, Fut>(
		&self,
		key: &str,
		factory: F,
		options: ValueCacheOptions,
	) -> Result<SharedValue, CacheError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<SharedValue, CacheError>> + Send + 'static,
	{
		self.state.shared_memory()?;
		self.load_value(
			key,
			move || async move { Ok(StoredValue::Shared(factory().await?)) },
			options,
		)
		.await?
		.into_shared()
	}

	/// Joins the same factory and refresh state for snapshot and shared callers.
	async fn load_value<F, Fut>(
		&self,
		key: &str,
		factory: F,
		options: ValueCacheOptions,
	) -> Result<StoredValue, CacheError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<StoredValue, CacheError>> + Send + 'static,
	{
		let key = self.key(key)?;
		if let Some(entry) = self.state.read(key).await? {
			let threshold = options
				.refresh_threshold
				.as_ref()
				.map(|policy| entry.value.duration(policy))
				.or(options.options.refresh_threshold);
			if !matches!((threshold, entry.remaining), (Some(threshold), Some(remaining)) if remaining < threshold)
			{
				return Ok(entry.value);
			}
			let _refresh = self.flight(key, true, factory, options)?;
			return Ok(entry.value);
		}
		self.flight(key, false, factory, options)?.await
	}
	/// Starts a caller-cancellation-safe owned factory without holding locks while awaiting application work.
	fn flight<F, Fut>(
		&self,
		key: &str,
		refresh: bool,
		factory: F,
		options: ValueCacheOptions,
	) -> Result<Flight, CacheError>
	where
		F: FnOnce() -> Fut + Send + 'static,
		Fut: Future<Output = Result<StoredValue, CacheError>> + Send + 'static,
	{
		let mut flights = self.state.flights.lock().expect("cache flight lock");
		self.key(key)?;
		let key = FlightKey {
			name: key.into(),
			refresh: refresh && self.state.allow_in_flight_writes,
		};
		if let Some(entry) = flights.get(&key) {
			return Ok(entry.result.clone());
		}
		if flights.len() >= 1024 {
			return Err(CacheError("cache factory admission is full".into()));
		}
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let result = async move {
			receiver
				.await
				.unwrap_or_else(|_| Err(CacheError("cache factory task stopped".into())))
		}
		.boxed()
		.shared();
		let id = self.state.sequence.fetch_add(1, Ordering::Relaxed);
		flights.insert(
			key.clone(),
			FlightEntry {
				id,
				result: result.clone(),
			},
		);
		let state = self.state.clone();
		let key_state = self.key_state(&key.name);
		let generation = key_state.generation.load(Ordering::Acquire);
		let epoch = state.epoch.load(Ordering::Acquire);
		let default_ttl = self.default_ttl;
		let task = tokio::spawn(async move {
			let work = std::panic::AssertUnwindSafe(async {
				let _permit = state
					.capacity
					.acquire()
					.await
					.map_err(|_| CacheError("cache is closed".into()))?;
				if state.closed.load(Ordering::Acquire) {
					return Err(CacheError("cache is closed".into()));
				}
				let value = factory().await?;
				let ttl = options
					.ttl
					.as_ref()
					.map(|policy| value.duration(policy))
					.or(options.options.ttl)
					.or(default_ttl)
					.filter(|ttl| !ttl.is_zero());
				let _global = state.writes.read().await;
				let _key = key_state.write.lock().await;
				if state.epoch.load(Ordering::Acquire) == epoch
					&& key_state.generation.load(Ordering::Acquire) == generation
					&& !state.closed.load(Ordering::Acquire)
				{
					state.write(&key.name, value.clone(), ttl).await?;
				}
				Ok(value)
			})
			.catch_unwind()
			.await
			.unwrap_or_else(|_| Err(CacheError("cache factory panicked".into())));
			let mut flights = state.flights.lock().expect("cache flight lock");
			if flights.get(&key).is_some_and(|entry| entry.id == id) {
				flights.remove(&key);
			}
			drop(flights);
			let _ = sender.send(work);
		});
		let mut tasks = self.state.tasks.lock().expect("cache tasks lock");
		tasks.retain(|task| !task.is_finished());
		tasks.push(task);
		Ok(result)
	}
	/// Acknowledges invalidation of a key, including an absent key or a bypassed provider failure.
	/// The configured policy governs whether already accepted factories can publish afterwards.
	pub async fn forget(&self, key: &str) -> Result<bool, CacheError> {
		self.forget_stored(trim_ecmascript(key)).await
	}

	/// Acknowledges invalidation of an exact key from trusted retained metadata.
	pub async fn forget_stored(&self, key: &str) -> Result<bool, CacheError> {
		let key = self.stored_key(key)?;
		let state = self.key_state(key);
		let _global = self.state.writes.read().await;
		let _key = state.write.lock().await;
		self.stored_key(key)?;
		self.detach_load(key, &state);
		self.state.driver.forget(key).await?;
		Ok(true)
	}

	/// Fences a pending publication when the service protects concurrent writes.
	fn detach_load(&self, key: &str, state: &KeyState) {
		if !self.state.allow_in_flight_writes {
			state.generation.fetch_add(1, Ordering::AcqRel);
			self.state.flights.lock().expect("cache flight lock").remove(&FlightKey {
				name: key.into(),
				refresh: false,
			});
		}
	}
	/// Clears the configured store and applies the selected policy to pending publications.
	pub async fn clear(&self) -> Result<(), CacheError> {
		self.key("clear")?;
		let _global = self.state.writes.write().await;
		self.key("clear")?;
		if !self.state.allow_in_flight_writes {
			self.state.epoch.fetch_add(1, Ordering::AcqRel);
			self.state.flights.lock().expect("cache flight lock").clear();
		}
		self.state.driver.clear().await
	}
	/// Shares one owned shutdown operation across concurrent callers and boundedly drains factories.
	pub async fn close(&self) -> Result<(), CacheError> {
		self.close_with_timeout(Duration::from_secs(5)).await
	}
	/// Bounds shutdown; cancellation of one close caller cannot abandon cleanup or unblock another early.
	pub async fn close_with_timeout(&self, timeout: Duration) -> Result<(), CacheError> {
		if timeout.is_zero() || tokio::time::Instant::now().checked_add(timeout).is_none() {
			return Err(CacheError("cache shutdown timeout is invalid".into()));
		}
		let result = {
			let mut closing = self.state.closing.lock().expect("cache closing lock");
			if let Some(result) = closing.as_ref() {
				result.clone()
			} else {
				let (sender, receiver) = tokio::sync::oneshot::channel();
				let result = async move {
					receiver
						.await
						.unwrap_or_else(|_| Err(CacheError("cache shutdown task stopped".into())))
				}
				.boxed()
				.shared();
				*closing = Some(result.clone());
				{
					let _flights = self.state.flights.lock().expect("cache flight lock");
					self.state.closed.store(true, Ordering::Release);
					self.state.capacity.close();
				}
				let state = self.state.clone();
				tokio::spawn(async move {
					let tasks = std::mem::take(&mut *state.tasks.lock().expect("cache tasks lock"));
					let deadline = tokio::time::Instant::now() + timeout;
					let mut expired = false;
					for mut task in tasks {
						if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
							task.abort();
							let _ = task.await;
							expired = true;
						}
					}
					state.flights.lock().expect("cache flight lock").clear();
					let mut outcome = tokio::time::timeout(timeout, async {
						let _global = state.writes.write().await;
						state.driver.close().await
					})
					.await
					.unwrap_or_else(|_| Err(CacheError("cache driver shutdown timed out".into())));
					if expired && outcome.is_ok() {
						outcome = Err(CacheError("cache factory drain timed out".into()));
					}
					let _ = sender.send(outcome);
				});
				result
			}
		};
		result.await
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
