//! Runtime-attached ActiveRecord behavior hooks.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use super::{ActiveRecord, DbError};

/// Future returned by one asynchronous record behavior hook.
pub type BehaviorFuture<'a> = Pin<Box<dyn Future<Output = Result<(), DbError>> + Send + 'a>>;

/// Composable behavior that can inspect or change a record before a write.
///
/// Behaviors may be attached to a model or a single record at runtime. A
/// failing hook stops the write before SQL runs. Hooks run in registration
/// order, with record-level names replacing matching model-level names.
/// Unlike Yii, a behavior cannot inject new Rust methods or fields into a
/// compiled type; use explicit traits or `get`/`set` for those capabilities.
pub trait RecordBehavior: Send + Sync {
	/// Runs after an insert ULID is generated and before field validation.
	fn before_save<'a>(&'a self, _record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async { Ok(()) })
	}

	/// Runs before a persisted row is deleted.
	fn before_delete<'a>(&'a self, _record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async { Ok(()) })
	}
}

/// One named, shareable behavior registration.
#[derive(Clone)]
pub(crate) struct NamedBehavior {
	pub(crate) name: String,
	pub(crate) behavior: Arc<dyn RecordBehavior>,
}

/// Thread-safe registry whose dispatch uses a stable registration snapshot.
#[derive(Default)]
pub(crate) struct BehaviorRegistry {
	entries: RwLock<Vec<NamedBehavior>>,
}

impl BehaviorRegistry {
	/// Attaches a unique, nonempty named behavior.
	pub(crate) fn attach(
		&self,
		name: impl Into<String>,
		behavior: Arc<dyn RecordBehavior>,
	) -> Result<(), DbError> {
		let name = name.into();
		if name.trim().is_empty() {
			return Err(DbError::Definition("behavior name cannot be empty".into()));
		}
		let mut entries = self
			.entries
			.write()
			.expect("behavior registry lock poisoned");
		if entries.iter().any(|entry| entry.name == name) {
			return Err(DbError::Definition(format!(
				"behavior already attached: {name}"
			)));
		}
		entries.push(NamedBehavior { name, behavior });
		Ok(())
	}

	/// Detaches a behavior by name and reports whether one was present.
	pub(crate) fn detach(&self, name: &str) -> bool {
		let mut entries = self
			.entries
			.write()
			.expect("behavior registry lock poisoned");
		let count = entries.len();
		entries.retain(|entry| entry.name != name);
		entries.len() != count
	}

	/// Clones registrations so hooks never run under the registry lock.
	pub(crate) fn snapshot(&self) -> Vec<NamedBehavior> {
		self.entries
			.read()
			.expect("behavior registry lock poisoned")
			.clone()
	}
}
