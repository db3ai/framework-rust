//! App-owned Notes agent declarations and portable local tools.

use db3_app::ai::{
	Agent, AgentCatalog, AgentInstructions, AgentSpec, AgentSpecInput, AgentTools, AiError,
	AiFuture, CallContext, CatalogTool, ErrorKind, FileAgentStore, Tool, ToolContext,
	ToolDefinition,
};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

/// Lists the Notes assistant, the review policy and independently selectable Notes tools.
pub fn agent_catalog(files: &FileAgentStore) -> Result<AgentCatalog, AiError> {
	let mut agents = files.describe_agents(&[note_review_spec()])?;
	agents.push(super::conversations::assistant_description());
	if super::note_file_editor::workspace().is_some() {
		agents.push(super::note_file_editor::description());
	}
	Ok(AgentCatalog::new(
		agents,
		vec![CatalogTool {
			definition: NoteWordCount.definition(),
			title: "Count words".into(),
		}],
	))
}

impl super::DemoServices {
	/// Resolves code, file and saved-note agents through the same bindings used by the app.
	pub async fn bind_console_agent(
		&self,
		name: &str,
		files: &FileAgentStore,
		context: &CallContext,
		values: &Map<String, Value>,
	) -> Result<Agent, AiError> {
		if name == super::conversations::NOTE_ASSISTANT {
			return super::conversations::bind_console_assistant(self, context).await;
		}
		if name == super::note_file_editor::NAME {
			let root = super::note_file_editor::workspace().ok_or_else(|| {
				AiError::new(
					ErrorKind::Configuration,
					"configure DB3_NOTES_CODING_ROOT to use the file editor",
				)
			})?;
			return super::note_file_editor::bind(self.ai.clone(), &root).await;
		}
		files
			.bind_agent(
				name,
				&[note_review_spec()],
				self.ai.clone(),
				values,
				&note_file_tools(),
			)
			.await
	}

	/// Resolves file-defined workflow agents with the app's approved excerpt tool.
	pub(super) async fn bind_workflow_agent(
		&self,
		name: &str,
		values: &Map<String, Value>,
	) -> Result<Agent, AiError> {
		FileAgentStore::new("db3/agents")
			.bind_agent(name, &[], self.ai.clone(), values, &note_file_tools())
			.await
	}
}

/// Shares the trusted tool registry without assigning an interactive workspace to a workflow.
fn note_file_tools() -> HashMap<String, Arc<dyn Tool>> {
	let tool = Arc::new(NoteWordCount) as Arc<dyn Tool>;
	HashMap::from([(tool.definition().name, tool)])
}

/// Applies app-owned reply and tool policy to the editable review files.
pub fn note_review_spec() -> AgentSpec {
	AgentSpec {
		name: "note-review".into(),
		from: Some("note-review".into()),
		instructions: Some(AgentInstructions::Build(Arc::new(note_review_instructions))),
		tools: Some(AgentTools::Select(Arc::new(note_review_tools))),
		..AgentSpec::default()
	}
}

/// Appends the reply policy to the latest rendered file prompt.
fn note_review_instructions<'a>(input: AgentSpecInput<'a, &'a str>) -> AiFuture<'a, String> {
	Box::pin(async move {
		Ok(format!(
			"{}\nWhen asked for a count, begin with the number.",
			input.base
		))
	})
}

/// Keeps the excerpt review limited to the registered word-count tool.
fn note_review_tools(input: AgentSpecInput<'_, Vec<Arc<dyn Tool>>>) -> Vec<Arc<dyn Tool>> {
	input
		.base
		.into_iter()
		.find(|tool| tool.definition().name == "note_word_count")
		.into_iter()
		.collect()
}

/// Counts words in caller-supplied text without reading workspace state.
pub struct NoteWordCount;

impl Tool for NoteWordCount {
	/// Declares the portable text input schema.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "note_word_count".into(),
			description: "Count words separated by ASCII whitespace in the supplied text.".into(),
			parameters: json!({
				"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
				"properties":{"text":{"type":"string","maxLength":20000}},
				"required":["text"],"additionalProperties":false
			}),
		}
	}

	/// Names the word-count tool in the app's conversation stream.
	fn title(&self) -> Option<&str> {
		Some("Count words")
	}

	/// Validates the submitted excerpt and counts ASCII-whitespace-delimited words.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let text = arguments
				.as_object()
				.filter(|fields| fields.len() == 1)
				.and_then(|fields| fields.get("text"))
				.and_then(Value::as_str)
				.filter(|text| text.encode_utf16().count() <= 20_000)
				.ok_or_else(|| {
					AiError::new(ErrorKind::Request, "note_word_count requires bounded text")
				})?;
			let words = text
				.split(|ch| matches!(ch, '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' '))
				.filter(|word| !word.is_empty())
				.count();
			Ok(json!({"count":words}))
		})
	}
}
