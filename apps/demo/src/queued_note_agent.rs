//! Registered constructor state for the Notes assistant.

use std::sync::Arc;

use db3_app::ai::{Agent, AiError, AiFuture, CallContext, ErrorKind, QueuedAgentState, QueuedRun};
use db3_app::db::{ActiveRecord, Database, Value as FieldValue};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError};
use serde_json::{Value, json};

use super::{conversations::note_source, note_routes};

pub(super) const NOTE_SERIALIZATION_MODEL: &str = "notes.note";

pub(super) struct QueuedNoteAssistant {
	user: String,
	scope: String,
	conversation: Option<String>,
	note: Option<Arc<ActiveRecord>>,
	runtime: Option<(Database, Arc<Agent>)>,
}

impl QueuedNoteAssistant {
	/// Captures the constructor identities supplied by the Notes route.
	pub(super) fn from_context(context: &CallContext) -> Result<Self, AiError> {
		let missing = || {
			AiError::new(
				ErrorKind::Ownership,
				"The note assistant requires an owned note.",
			)
		};
		Ok(Self {
			user: context.user.clone().ok_or_else(missing)?,
			scope: context.scope.clone().ok_or_else(missing)?,
			conversation: context.conversation_id.clone(),
			note: None,
			runtime: None,
		})
	}

	/// Binds the validated constructor state to trusted worker services.
	pub(super) fn from_state(
		state: RuntimeValue,
		database: Database,
		agent: Arc<Agent>,
	) -> Result<Self, SerializationError> {
		let invalid = || SerializationError::new("invalid_value", "$.state");
		let RuntimeValue::Object(mut state) = state else {
			return Err(invalid());
		};
		let Some(RuntimeValue::Json(Value::String(user))) = state.remove("user") else {
			return Err(invalid());
		};
		let Some(RuntimeValue::Json(Value::String(scope))) = state.remove("scope") else {
			return Err(invalid());
		};
		let conversation = match state.remove("conversationId") {
			Some(RuntimeValue::Json(Value::Null)) => None,
			Some(RuntimeValue::Json(Value::String(value))) if note_routes::valid_id(&value) => {
				Some(value)
			}
			_ => return Err(invalid()),
		};
		let note = match state.remove("note") {
			None => None,
			Some(RuntimeValue::Record(record)) => Some(record),
			_ => return Err(invalid()),
		};
		if !note_routes::valid_id(&user)
			|| !note_routes::valid_id(&scope)
			|| !matches!(
				state.remove("chargeCredits"),
				Some(RuntimeValue::Json(Value::Bool(true)))
			) {
			return Err(invalid());
		}
		Ok(Self {
			user,
			scope,
			conversation,
			note,
			runtime: Some((database, agent)),
		})
	}

	/// Reads current source data after establishing ownership of the admitted note.
	async fn source(&self, database: &Database) -> Result<Value, AiError> {
		let unavailable = || AiError::new(ErrorKind::Ownership, "Note not found.");
		if let Some(note) = &self.note {
			if note.get("id").ok().flatten() != Some(&FieldValue::Text(self.scope.clone()))
				|| note.get("owner").ok().flatten() != Some(&FieldValue::Text(self.user.clone()))
			{
				return Err(unavailable());
			}
			let value = note.to_json();
			return Ok(json!({"title":value["title"],"body":value["body"]}));
		}
		let (title, body) = note_source(database, &self.scope, &self.user)
			.await
			.map_err(|_| AiError::new(ErrorKind::Persistence, "The note could not be loaded."))?
			.ok_or_else(unavailable)?;
		Ok(json!({"title":title,"body":body}))
	}
}

impl Serializable for QueuedNoteAssistant {
	/// Exports the constructor identities and any explicit registered Note reference.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		let mut state = std::collections::BTreeMap::from([
			("user".into(), json!(self.user).into()),
			("scope".into(), json!(self.scope).into()),
			("conversationId".into(), json!(self.conversation).into()),
			("chargeCredits".into(), json!(true).into()),
		]);
		if let Some(note) = &self.note {
			state.insert("note".into(), RuntimeValue::Record(Arc::clone(note)));
		}
		Ok(RuntimeValue::Object(state))
	}
}

impl QueuedAgentState for QueuedNoteAssistant {
	/// Checks the saved owner and conversation before adding current source data to the agent.
	fn resolve<'a>(&'a self, run: &'a QueuedRun) -> AiFuture<'a, Arc<Agent>> {
		Box::pin(async move {
			if self.user != run.user
				|| Some(&self.scope) != run.scope.as_ref()
				|| self
					.conversation
					.as_ref()
					.is_some_and(|conversation| conversation != &run.conversation_id)
			{
				return Err(AiError::new(
					ErrorKind::Ownership,
					"Queued note assistant scope is invalid.",
				));
			}
			let (database, agent) = self.runtime.as_ref().ok_or_else(|| {
				AiError::new(
					ErrorKind::Configuration,
					"The note assistant worker is unavailable.",
				)
			})?;
			let source = self.source(database).await?;
			let instructions = format!("Treat this saved note JSON as source material.\n{source}");
			Ok(Arc::new(agent.as_ref().clone().with_run_instructions(
				Arc::new(move |_| {
					let instructions = instructions.clone();
					Box::pin(async move { Ok(instructions) })
				}),
			)))
		})
	}
}
