//! Constructor-state registration shared by producers and durable agent workers.

use super::{Agent, AiError, AiFuture, ErrorKind, QueuedRun};
use crate::db::{Database, Model};
use crate::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

/// Exports registered state and rebuilds the executable agent for an admitted run.
pub trait QueuedAgentState: Serializable {
	/// Resolves current authorization and application dependencies before provider execution.
	fn resolve<'a>(&'a self, run: &'a QueuedRun) -> AiFuture<'a, Arc<Agent>>;
}

type Restore = Box<
	dyn for<'a> Fn(&'a Value, &'a Database, &'a QueuedRun) -> AiFuture<'a, Arc<Agent>>
		+ Send
		+ Sync,
>;

#[derive(Default)]
pub(super) struct QueuedConstructors {
	serializer: Serializer,
	roots: BTreeMap<String, Restore>,
}

impl QueuedConstructors {
	/// Registers one concrete constructor and its typed execution callback.
	pub(super) fn register<T: QueuedAgentState>(
		&mut self,
		name: &str,
		constructor: impl Fn(RuntimeValue) -> Result<T, SerializationError> + Send + Sync + 'static,
	) -> Result<(), AiError> {
		self.serializer
			.registry
			.register::<T>(name, constructor)
			.map_err(constructor_failure)?;
		let name = name.trim_matches(|value: char| {
			value == '\u{feff}' || value.is_whitespace() && value != '\u{85}'
		});
		self.roots.entry(name.to_owned()).or_insert_with(|| {
			let serializer = self.serializer.clone();
			Box::new(move |wire, database, run| {
				let serializer = serializer.clone();
				Box::pin(async move {
					let state = serializer
						.deserialize::<T>(wire, database)
						.await
						.map_err(constructor_failure)?;
					state.resolve(run).await
				})
			})
		});
		Ok(())
	}

	/// Binds a canonical model to the serializer's explicit reference allowlist.
	pub(super) fn register_model(&self, name: &str, model: Arc<Model>) -> Result<(), AiError> {
		self.serializer
			.registry
			.register_model(name, model)
			.map_err(constructor_failure)
	}

	/// Captures a registered root before changing admission state.
	pub(super) fn prepare<T: QueuedAgentState>(
		&self,
		agent: &str,
		instance: &T,
	) -> Result<String, AiError> {
		if !self.roots.contains_key(agent) {
			return Err(invalid_state());
		}
		let wire = self
			.serializer
			.serialize(instance)
			.map_err(constructor_failure)?;
		if wire["name"].as_str() != Some(agent) {
			return Err(invalid_state());
		}
		Ok(wire.to_string())
	}

	/// Rebuilds the exact name in the admission row after checking the saved envelope.
	pub(super) async fn restore(
		&self,
		body: &str,
		database: &Database,
		run: &QueuedRun,
	) -> Result<Arc<Agent>, AiError> {
		let wire: Value = serde_json::from_str(body).map_err(|_| invalid_state())?;
		if wire["name"].as_str() != Some(&run.agent) {
			return Err(invalid_state());
		}
		let restore = self.roots.get(&run.agent).ok_or_else(invalid_state)?;
		restore(&wire, database, run).await
	}
}

/// Separates an unavailable database from a permanently invalid constructor or reference.
fn constructor_failure(error: SerializationError) -> AiError {
	match error.code {
		"active_record_restore_failed" => AiError::new(
			ErrorKind::Persistence,
			"Queued agent record could not be loaded.",
		),
		"active_record_not_found" => {
			AiError::new(ErrorKind::Ownership, "Queued agent record is unavailable.")
		}
		_ => invalid_state(),
	}
}

/// Keeps persisted failure receipts free of private constructor values.
pub(super) fn invalid_state() -> AiError {
	AiError::new(
		ErrorKind::Configuration,
		"Queued agent constructor state is invalid.",
	)
}
