//! Ordered asynchronous process-local event dispatch with atomic one-shot listeners.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A listener failure reported to the dispatching application operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventError(pub String);
impl std::fmt::Display for EventError {
	/// Formats the caller-owned event failure without adding event data.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}
impl std::error::Error for EventError {}
/// Sendable listener completion; listeners run in registration order.
pub type EventFuture = Pin<Box<dyn Future<Output = Result<(), EventError>> + Send>>;
type Listener = Arc<dyn Fn(Arc<dyn Any + Send + Sync>) -> EventFuture + Send + Sync>;
/// Immutable listener snapshot entry with independent atomic one-shot admission.
struct Entry {
	id: u64,
	callback: Listener,
	once: bool,
	claimed: AtomicBool,
}
/// Application-owned registry of exact-type event listeners.
#[derive(Default)]
pub struct Events {
	listeners: Mutex<HashMap<TypeId, Vec<Arc<Entry>>>>,
	next_id: AtomicU64,
}
impl Events {
	/// Creates an empty, process-local dispatcher.
	pub fn new() -> Self {
		Self::default()
	}
	/// Adapts a synchronous listener into the ordered asynchronous lifecycle.
	pub fn listen<E, F>(&self, callback: F) -> u64
	where
		E: Any + Send + Sync,
		F: Fn(&E) + Send + Sync + 'static,
	{
		self.listen_async::<E, _, _>(move |event| {
			callback(&event);
			async { Ok(()) }
		})
	}
	/// Registers an asynchronous listener for one exact concrete type.
	pub fn listen_async<E, F, Fut>(&self, callback: F) -> u64
	where
		E: Any + Send + Sync,
		F: Fn(Arc<E>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), EventError>> + Send + 'static,
	{
		self.register(callback, false)
	}
	/// Registers a listener admitted once across nested and overlapping dispatches.
	pub fn once<E, F, Fut>(&self, callback: F) -> u64
	where
		E: Any + Send + Sync,
		F: Fn(Arc<E>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), EventError>> + Send + 'static,
	{
		self.register(callback, true)
	}
	/// Stores a type-erased listener while retaining exact Rust type identity.
	fn register<E, F, Fut>(&self, callback: F, once: bool) -> u64
	where
		E: Any + Send + Sync,
		F: Fn(Arc<E>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<(), EventError>> + Send + 'static,
	{
		let id = self.next_id.fetch_add(1, Ordering::Relaxed);
		let callback: Listener = Arc::new(move |event| {
			Box::pin(callback(
				Arc::downcast::<E>(event).expect("registered event type"),
			))
		});
		self.listeners
			.lock()
			.expect("event registry lock")
			.entry(TypeId::of::<E>())
			.or_default()
			.push(Arc::new(Entry {
				id,
				callback,
				once,
				claimed: AtomicBool::new(false),
			}));
		id
	}
	/// Removes one listener without cancelling a dispatch's existing snapshot.
	pub fn forget<E: Any>(&self, id: u64) {
		let mut registry = self.listeners.lock().expect("event registry lock");
		if let Some(entries) = registry.get_mut(&TypeId::of::<E>()) {
			entries.retain(|entry| entry.id != id);
			if entries.is_empty() {
				registry.remove(&TypeId::of::<E>());
			}
		}
	}
	/// Removes every registration for one exact event type.
	pub fn forget_all<E: Any>(&self) {
		self.listeners
			.lock()
			.expect("event registry lock")
			.remove(&TypeId::of::<E>());
	}
	/// Clears all listeners during explicit teardown or host shutdown.
	pub fn clear(&self) {
		self.listeners.lock().expect("event registry lock").clear();
	}
	/// Reports active registrations for an exact event type.
	pub fn has_listeners<E: Any>(&self) -> bool {
		self.listeners
			.lock()
			.expect("event registry lock")
			.get(&TypeId::of::<E>())
			.is_some_and(|entries| !entries.is_empty())
	}
	/// Awaits a registration snapshot in order and stops at the first listener failure.
	pub async fn dispatch<E: Any + Send + Sync>(&self, event: E) -> Result<(), EventError> {
		let entries = self
			.listeners
			.lock()
			.expect("event registry lock")
			.get(&TypeId::of::<E>())
			.cloned()
			.unwrap_or_default();
		let event: Arc<dyn Any + Send + Sync> = Arc::new(event);
		for entry in entries {
			if entry.once {
				if entry.claimed.swap(true, Ordering::AcqRel) {
					continue;
				}
				self.forget::<E>(entry.id);
			}
			(entry.callback)(Arc::clone(&event)).await?;
		}
		Ok(())
	}
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
