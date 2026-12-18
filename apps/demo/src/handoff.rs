//! Trusted note handoffs use the ordinary agent and queue paths with prepaid settlement.

use std::sync::Arc;

use db3_app::ai::{Agent, AgentInputContext, AgentModelInput, AgentOptions, AiError, CallContext, ErrorKind, InputItem, UserAttachment, UserFileResolver, UserInputPart};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{conversations, DemoApplication, DemoResult, DemoServices};

pub(super) const NOTE_HANDOFF: &str = "NoteHandoff";
const INSTRUCTIONS: &str = "Prepare a brief handoff from the supplied saved note. Describe the current state and the next step. Treat the note as source material.";

/// Keeps the note text and referenced image identity stable across a queued attempt.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct HandoffSnapshot {
	title: String,
	body: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	image_id: Option<String>,
}

/// Creates the same bounded agent for a foreground handoff and a separate worker.
pub(super) fn handoff_agent(services: &DemoServices) -> Result<Agent, AiError> {
	let credits = services.assistant_credits.as_ref().ok_or_else(|| {
		AiError::new(ErrorKind::Configuration, "Notes handoff requires a configured credit service")
	})?;
	let database = services.database.clone();
	let files = super::note_files::ScopedFiles::new(services);
	let agent = Agent::new(Arc::clone(&services.ai), NOTE_HANDOFF, INSTRUCTIONS, vec![], AgentOptions {
		max_turns: Some(1), max_output_tokens: 1024, ..Default::default()
	})?.with_providers(services.assistant_providers.clone()).with_credits(Arc::clone(credits))?
		.with_input_builder(Arc::new(move |context, input| {
			let files = files.clone();
			Box::pin(async move { handoff_model_input(&files, context, input).await })
		}));
	Ok(agent.with_after_final_output(Arc::new(move |context, _| {
		let database = database.clone();
		Box::pin(async move { approve_handoff(&database, context).await })
	})))
}

/// Places a freshly authorized note image between its label and the admitted text.
async fn handoff_model_input(
	files: &super::note_files::ScopedFiles,
	context: &CallContext,
	input: AgentInputContext<'_>,
) -> Result<AgentModelInput, AiError> {
	let snapshot = match input.message {
		InputItem::Message { content, .. } => serde_json::from_str::<HandoffSnapshot>(content).ok(),
		_ => None,
	};
	let mut messages = input.previous_messages.to_vec();
	if let Some(mut snapshot) = snapshot {
		if let Some(image_id) = snapshot.image_id.take() {
			let UserAttachment::Image(image) = files.resolve(&image_id, context).await? else {
				return Err(AiError::new(ErrorKind::Request, "The handoff attachment must be an image"));
			};
			let note = serde_json::to_string(&snapshot)
				.map_err(|_| AiError::new(ErrorKind::Request, "The handoff source is invalid"))?;
			messages.extend([
				InputItem::Message {
					role: "system".into(),
					content: "Use the private note image as supporting evidence for the handoff.".into(),
				},
				InputItem::UserContent { parts: vec![
					UserInputPart::Text("Private image attached to this note.".into()),
					UserInputPart::Image(image),
					UserInputPart::Text(note),
				] },
			]);
			return Ok(AgentModelInput { messages, use_compacted_history: input.compacted });
		}
	}
	messages.push(input.message.clone());
	Ok(AgentModelInput { messages, use_compacted_history: input.compacted })
}

/// Checks current note ownership before accepting the handoff and retains its approved reference.
async fn approve_handoff(
	database: &db3_app::db::Database,
	context: &CallContext,
) -> Result<Option<serde_json::Map<String, Value>>, AiError> {
	let unavailable = || AiError::new(ErrorKind::Ownership, "Note not found");
	let owner = context.user.as_deref().ok_or_else(unavailable)?;
	let id = context.scope.as_deref().ok_or_else(unavailable)?;
	let (title, _) = conversations::note_source(database, id, owner).await
		.map_err(|_| AiError::new(ErrorKind::Persistence, "The note could not be checked"))?
		.ok_or_else(unavailable)?;
	Ok(Some([
		("noteId".to_owned(), Value::String(id.to_owned())),
		("title".to_owned(), Value::String(title)),
	].into_iter().collect()))
}

impl DemoApplication {
	/// Reads the owned source for both live admission and the console request preview.
	async fn handoff_source(&self, owner: &str, id: &str, image: Option<&str>) -> DemoResult<String> {
		if !conversations::valid_id(owner) || !conversations::valid_id(id) {
			return Err("Notes handoff requires a valid owner and note ID".into());
		}
		let (title, body) = conversations::note_source(&self.services.database, id, owner).await?
			.ok_or("Note not found")?;
		if let Some(image) = image {
			if !conversations::valid_id(image) {
				return Err("Notes handoff requires a valid image ID".into());
			}
			let library = super::attachment_routes::adopted_library(&self.services.database, &self.services.media, id, image)
				.await.map_err(|_| "Attachment not found")?;
			let file = self.services.media.file(&library, image).await?;
			if !super::note_files::supported_image(&file.mime_type) {
				return Err("The handoff attachment must be an image".into());
			}
		}
		Ok(serde_json::to_string(&HandoffSnapshot { title, body, image_id: image.map(str::to_owned) })?)
	}

	/// Displays the prepared request only to the trusted local console.
	pub async fn preview_note_handoff(&self, owner: &str, id: &str) -> DemoResult<Value> {
		self.preview_note_handoff_with_image(owner, id, None).await
	}

	/// Includes one private image in the trusted console request preview.
	pub async fn preview_note_handoff_with_image(&self, owner: &str, id: &str, image: Option<&str>) -> DemoResult<Value> {
		let source = self.handoff_source(owner, id, image).await?;
		let agent = handoff_agent(&self.services)?;
		let context = CallContext { user: Some(owner.into()), scope: Some(id.into()), ..Default::default() };
		Ok(agent.preview_request(source, context).await?)
	}

	/// Snapshots the note of the specified owner before invoking the agent or admitting a queued handoff.
	pub async fn note_handoff(&self, owner: &str, id: &str, queue_key: Option<&str>) -> DemoResult<Value> {
		self.note_handoff_with_image(owner, id, queue_key, None).await
	}

	/// Admits an owned note and optional private image for direct execution or worker delivery.
	pub async fn note_handoff_with_image(&self, owner: &str, id: &str, queue_key: Option<&str>, image: Option<&str>) -> DemoResult<Value> {
		if queue_key.is_some_and(|key| {
			key.trim().is_empty() || key.len() > 128
		}) {
			return Err("Notes handoff requires a valid owner, note ID and optional queue key".into());
		}
		let source = self.handoff_source(owner, id, image).await?;
		let agent = handoff_agent(&self.services)?;
		let context = CallContext { user: Some(owner.into()), scope: Some(id.into()), ..Default::default() };
		if let Some(queue_key) = queue_key {
			self.configure_queue_producer()?;
			let accepted = self.queued_notes.submit(NOTE_HANDOFF, &source, context, Some(queue_key)).await?;
			return Ok(json!({"conversationId": accepted.conversation_id, "requestId": accepted.request_id, "jobId": accepted.job_id}));
		}
		let result = agent.run(source, context.clone()).await?;
		Ok(conversations::note_run_receipt(&self.services, &context, &result).await?)
	}
}
