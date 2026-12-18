//! Storage and in-progress lookup coordination shared by request context and auth.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::error::Error;
use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::request_context::RequestLoadError;

type Key = (TypeId, String);
type StoredValue = Arc<dyn Any + Send + Sync>;
type Outcome = Result<StoredValue, RequestLoadError>;

/// Seed values with no pending work.
#[derive(Clone, Default)]
pub(super) struct Values(HashMap<Key, StoredValue>);

impl Values {
	/// Stores one value under its type and key.
	pub(super) fn set<T: Any + Send + Sync>(&mut self, key: String, value: T) {
		self.0.insert((TypeId::of::<T>(), key), Arc::new(value));
	}
}

enum Slot {
	Ready(StoredValue),
	Pending(Arc<Flight>),
}

#[derive(Clone)]
enum Progress {
	Pending,
	Finished(Outcome),
	Abandoned,
}

struct Flight {
	progress: watch::Sender<Progress>,
}

impl Flight {
	/// Starts a lookup with no result and permits any number of waiters.
	fn new() -> Self {
		Self {
			progress: watch::channel(Progress::Pending).0,
		}
	}

	/// Waits for the shared result or for the loading caller to be dropped.
	async fn wait(&self) -> Option<Outcome> {
		let mut receiver = self.progress.subscribe();
		loop {
			let state = receiver.borrow_and_update().clone();
			match state {
				Progress::Pending => receiver.changed().await.expect("lookup owns its sender"),
				Progress::Finished(result) => return Some(result),
				Progress::Abandoned => return None,
			}
		}
	}
}

enum Lookup {
	Ready(StoredValue),
	Loading(Arc<Flight>),
	Start(Arc<Flight>),
}

/// Stores and coalesces values for one request, with no work outside its owning future.
#[derive(Default)]
pub(crate) struct RequestMemo {
	values: Mutex<HashMap<Key, Slot>>,
}

impl RequestMemo {
	/// Creates a store filled with initial completed values.
	pub(super) fn with_values(values: Values) -> Self {
		Self {
			values: Mutex::new(
				values
					.0
					.into_iter()
					.map(|(key, value)| (key, Slot::Ready(value)))
					.collect(),
			),
		}
	}

	/// Reads a typed, completed value.
	pub(super) fn get<T: Any + Send + Sync>(&self, key: &str) -> Option<Arc<T>> {
		match self
			.values
			.lock()
			.expect("request values")
			.get(&(TypeId::of::<T>(), key.to_owned()))
		{
			Some(Slot::Ready(value)) => Some(Self::typed(value.clone())),
			_ => None,
		}
	}

	/// Finds both completed and in-progress values.
	pub(super) fn has<T: Any + Send + Sync>(&self, key: &str) -> bool {
		self.values
			.lock()
			.expect("request values")
			.contains_key(&(TypeId::of::<T>(), key.to_owned()))
	}

	/// Replaces a value without waiting for an earlier load.
	pub(super) fn set<T: Any + Send + Sync>(&self, key: String, value: T) -> Arc<T> {
		let value = Arc::new(value);
		let old = self
			.values
			.lock()
			.expect("request values")
			.insert((TypeId::of::<T>(), key), Slot::Ready(value.clone()));
		drop(old);
		value
	}

	/// Removes a value and leaves any existing waiters attached to their original load.
	pub(super) fn delete<T: Any + Send + Sync>(&self, key: &str) -> bool {
		let old = self
			.values
			.lock()
			.expect("request values")
			.remove(&(TypeId::of::<T>(), key.to_owned()));
		old.is_some()
	}

	/// Allocates a completed slot for a service that coordinates its own typed errors.
	pub(crate) fn get_or_insert<T: Any + Send + Sync>(&self, key: &str, value: T) -> Arc<T> {
		let mut values = self.values.lock().expect("request values");
		let slot = values
			.entry((TypeId::of::<T>(), key.to_owned()))
			.or_insert_with(|| Slot::Ready(Arc::new(value)));
		let Slot::Ready(value) = slot else {
			unreachable!("service-owned slots contain completed values");
		};
		Self::typed(value.clone())
	}

	/// Removes all completed and pending entries from future reads.
	pub(crate) fn clear(&self) {
		let old = std::mem::take(&mut *self.values.lock().expect("request values"));
		drop(old);
	}

	/// Reuses an active load or starts one under the calling scope.
	pub(super) async fn remember<T, E, F, Fut>(
		&self,
		key: &str,
		load: F,
	) -> Result<Arc<T>, RequestLoadError>
	where
		T: Any + Send + Sync,
		E: Error + Send + Sync + 'static,
		F: FnOnce() -> Fut,
		Fut: Future<Output = Result<T, E>>,
	{
		let key = (TypeId::of::<T>(), key.to_owned());
		let outcome = loop {
			match self.lookup(&key) {
				Lookup::Ready(value) => break Ok(value),
				Lookup::Loading(flight) => {
					if let Some(result) = flight.wait().await {
						break result;
					}
				}
				Lookup::Start(flight) => {
					let pending = Pending {
						memo: self,
						key: &key,
						flight,
					};
					let result = load()
						.await
						.map(|value| Arc::new(value) as StoredValue)
						.map_err(|error| Arc::new(error) as RequestLoadError);
					pending.finish(&result);
					break result;
				}
			}
		};
		outcome.map(Self::typed)
	}

	/// Atomically selects a completed, pending or newly owned lookup.
	fn lookup(&self, key: &Key) -> Lookup {
		let mut values = self.values.lock().expect("request values");
		match values.get(key) {
			Some(Slot::Ready(value)) => Lookup::Ready(value.clone()),
			Some(Slot::Pending(flight)) => Lookup::Loading(flight.clone()),
			None => {
				let flight = Arc::new(Flight::new());
				values.insert(key.clone(), Slot::Pending(flight.clone()));
				Lookup::Start(flight)
			}
		}
	}

	/// Reclaims only the slot still owned by this load.
	fn retire(&self, key: &Key, flight: &Arc<Flight>, value: Option<StoredValue>) {
		let mut values = self.values.lock().expect("request values");
		if matches!(values.get(key), Some(Slot::Pending(current)) if Arc::ptr_eq(current, flight)) {
			match value {
				Some(value) => {
					values.insert(key.clone(), Slot::Ready(value));
				}
				None => {
					values.remove(key);
				}
			}
		}
	}

	/// Restores the type used to construct the key.
	fn typed<T: Any + Send + Sync>(value: StoredValue) -> Arc<T> {
		value
			.downcast::<T>()
			.expect("request value matches key type")
	}
}

/// Retires an abandoned lookup on cancellation or unwind and wakes its waiters.
struct Pending<'a> {
	memo: &'a RequestMemo,
	key: &'a Key,
	flight: Arc<Flight>,
}

impl Pending<'_> {
	/// Shares the result with callers even if its key was replaced during the load.
	fn finish(self, outcome: &Outcome) {
		self.memo
			.retire(self.key, &self.flight, outcome.as_ref().ok().cloned());
		self.flight
			.progress
			.send_replace(Progress::Finished(outcome.clone()));
	}
}

impl Drop for Pending<'_> {
	/// Allows waiting callers to retry when the owner is dropped before finishing.
	fn drop(&mut self) {
		if matches!(*self.flight.progress.borrow(), Progress::Pending) {
			self.memo.retire(self.key, &self.flight, None);
			self.flight.progress.send_replace(Progress::Abandoned);
		}
	}
}
