//! Bounded process-local cache storage.

use super::value::{StoredEntry, StoredValue};
use super::{CacheDriver, CacheError, CacheFuture, Entry};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// One owned memory entry with monotonic expiry and LRU sequence.
struct MemoryEntry {
	value: StoredValue,
	expires: Option<Instant>,
	used: u64,
}
/// Memory cache protected only during short, non-awaiting map operations.
pub struct MemoryDriver {
	entries: Mutex<(HashMap<String, MemoryEntry>, u64)>,
	max: usize,
	closed: AtomicBool,
}
impl MemoryDriver {
	/// Requires positive capacity so memory use remains bounded.
	pub fn new(max: usize) -> Result<Self, CacheError> {
		if max == 0 {
			return Err(CacheError("cache capacity must be positive".into()));
		}
		Ok(Self {
			entries: Mutex::new((HashMap::new(), 0)),
			max,
			closed: AtomicBool::new(false),
		})
	}
	/// Rejects operations after explicit driver shutdown.
	fn check(&self) -> Result<(), CacheError> {
		if self.closed.load(Ordering::Acquire) {
			Err(CacheError("cache driver is closed".into()))
		} else {
			Ok(())
		}
	}
	/// Reads the current value and promotes its entry without locking shared data.
	pub(super) fn read(&self, key: &str) -> Result<Option<StoredEntry>, CacheError> {
		let mut state = self.entries.lock().expect("memory cache lock");
		self.check()?;
		state.1 = state.1.wrapping_add(1);
		let used = state.1;
		let now = Instant::now();
		if state
			.0
			.get(key)
			.is_some_and(|entry| entry.expires.is_some_and(|expires| expires <= now))
		{
			state.0.remove(key);
		}
		Ok(state.0.get_mut(key).map(|entry| {
			entry.used = used;
			StoredEntry {
				value: entry.value.clone(),
				remaining: entry
					.expires
					.map(|expires| expires.saturating_duration_since(now)),
			}
		}))
	}
	/// Writes a snapshot or shared handle to the same bounded LRU map.
	pub(super) fn write(
		&self,
		key: &str,
		value: StoredValue,
		ttl: Option<Duration>,
	) -> Result<(), CacheError> {
		let mut state = self.entries.lock().expect("memory cache lock");
		self.check()?;
		let now = Instant::now();
		let expires = ttl
			.map(|ttl| {
				now.checked_add(ttl)
					.ok_or_else(|| CacheError("cache TTL exceeds clock bounds".into()))
			})
			.transpose()?;
		state.1 = state.1.wrapping_add(1);
		let used = state.1;
		state
			.0
			.retain(|_, entry| entry.expires.is_none_or(|expires| expires > now));
		if !state.0.contains_key(key) && state.0.len() >= self.max {
			if let Some(oldest) = state
				.0
				.iter()
				.min_by_key(|(_, entry)| entry.used)
				.map(|(key, _)| key.clone())
			{
				state.0.remove(&oldest);
			}
		}
		state.0.insert(
			key.into(),
			MemoryEntry {
				value,
				expires,
				used,
			},
		);
		Ok(())
	}
}
impl CacheDriver for MemoryDriver {
	/// Retrieves detached data and lazily evicts expired entries.
	fn get<'a>(&'a self, key: &'a str) -> CacheFuture<'a, Option<Entry>> {
		Box::pin(async move {
			Ok(self.read(key)?.map(|entry| Entry {
				value: entry.value.into_snapshot(),
				remaining: entry.remaining,
			}))
		})
	}
	/// Inserts owned JSON and evicts the least-recently-used entry when full.
	fn set<'a>(&'a self, key: &'a str, value: Value, ttl: Option<Duration>) -> CacheFuture<'a, ()> {
		Box::pin(async move { self.write(key, StoredValue::Snapshot(value), ttl) })
	}
	/// Removes one entry, returning whether it existed.
	fn forget<'a>(&'a self, key: &'a str) -> CacheFuture<'a, bool> {
		Box::pin(async move {
			self.check()?;
			Ok(self
				.entries
				.lock()
				.expect("memory cache lock")
				.0
				.remove(key)
				.is_some())
		})
	}
	/// Clears this driver's owned map only.
	fn clear(&self) -> CacheFuture<'_, ()> {
		Box::pin(async move {
			self.check()?;
			self.entries.lock().expect("memory cache lock").0.clear();
			Ok(())
		})
	}
	/// Drops owned values and closes the store.
	fn close(&self) -> CacheFuture<'_, ()> {
		Box::pin(async move {
			self.closed.store(true, Ordering::Release);
			self.entries.lock().expect("memory cache lock").0.clear();
			Ok(())
		})
	}
}
