//! File-backed agents from a capability-confined application directory.

use super::agent_edits::{agent_conflict, edit, listed_agent_names, read_stored, recover};
use super::defined_agent::{format_agent_instructions, valid_agent_name};
use super::{
	parse_agent_definition, render_agent_instructions, Agent, AgentDefinition, AgentDescription,
	AgentOptions, Ai, AiError, ErrorKind, Tool,
};
use cap_std::{ambient_authority, fs::Dir};
use serde::Serialize;
use serde_json::ser::{PrettyFormatter, Serializer};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) const DEFINITION_FILE: &str = "agent.json";
pub(super) const PROMPT_FILE: &str = "instructions.md";

/// The definition files selected for one catalogue entry or run.
#[derive(Debug)]
pub struct StoredAgentDefinition {
	pub definition: AgentDefinition,
	pub instructions: String,
	pub revision: String,
	pub path: String,
}

/// Version 1 bytes ready to save as one repository change.
#[derive(Debug)]
pub struct FormattedAgentFiles {
	pub json: String,
	pub instructions: String,
	pub revision: String,
}

/// Validates and formats a definition and prompt for an editor or Git host.
pub fn format_agent_files(
	definition: &[u8],
	instructions: &str,
) -> Result<FormattedAgentFiles, AiError> {
	format_agent_definition(parse_agent_definition(definition)?, instructions)
}

/// Formats an already-checked definition using the version 1 file order.
fn format_agent_definition(
	mut definition: AgentDefinition,
	instructions: &str,
) -> Result<FormattedAgentFiles, AiError> {
	definition.title = definition.title.filter(|text| !text.is_empty());
	definition.description = definition.description.filter(|text| !text.is_empty());
	definition.model = definition.model.filter(|text| !text.is_empty());
	for field in &mut definition.context {
		field.description = field.description.take().filter(|text| !text.is_empty());
		field.browser = field.browser.filter(|enabled| *enabled);
	}
	let mut serializer =
		Serializer::with_formatter(Vec::new(), PrettyFormatter::with_indent(b"\t"));
	definition.serialize(&mut serializer).map_err(|error| {
		AiError::new(
			ErrorKind::Configuration,
			format!("format agent definition: {error}"),
		)
	})?;
	let mut output = serializer.into_inner();
	output.push(b'\n');
	let json = String::from_utf8(output)
		.map_err(|_| AiError::new(ErrorKind::Configuration, "agent definition must be UTF-8"))?;
	let instructions = format_agent_instructions(instructions);
	let revision = agent_file_revision(json.as_bytes(), instructions.as_bytes());
	Ok(FormattedAgentFiles {
		json,
		instructions,
		revision,
	})
}

impl StoredAgentDefinition {
	/// Projects a file entry using the existing release catalogue types.
	pub fn description(&self) -> AgentDescription {
		let source = &self.definition;
		AgentDescription {
			name: source.name.clone(),
			kind: "files".into(),
			title: source.title.clone(),
			description: source.description.clone(),
			model: source.model.clone(),
			max_turns: source.max_turns,
			reasoning_effort: source.reasoning_effort.map(|effort| effort.as_str().into()),
			context: source.context.clone(),
			tools: source.tools.iter().map(|tool| tool.name.clone()).collect(),
			instructions: Some(self.instructions.clone()),
			path: Some(format!("db3/agents/{}", self.path)),
			revision: Some(self.revision.clone()),
			..AgentDescription::default()
		}
	}

	/// Creates a standard runtime agent from trusted context and registered tools.
	pub fn bind(
		&self,
		ai: Arc<Ai>,
		context: &Map<String, Value>,
		registered: &HashMap<String, Arc<dyn Tool>>,
	) -> Result<Agent, AiError> {
		let definition = &self.definition;
		let tools = self.registered_tools(registered, false)?;
		let options = AgentOptions {
			max_turns: Some(definition.max_turns.unwrap_or(8)),
			..AgentOptions::default()
		};
		Ok(Agent::new(
			ai,
			&definition.name,
			render_agent_instructions(&self.instructions, context),
			tools,
			options,
		)?
		.with_model(definition.model.clone())
		.with_reasoning_effort(definition.reasoning_effort))
	}

	/// Resolves file references with the same registry used by plain and code-backed agents.
	pub(super) fn registered_tools(
		&self,
		registered: &HashMap<String, Arc<dyn Tool>>,
		allow_missing: bool,
	) -> Result<Vec<Arc<dyn Tool>>, AiError> {
		let definition = &self.definition;
		let mut tools = Vec::with_capacity(definition.tools.len());
		for reference in &definition.tools {
			let selected = registered
				.get(&reference.name)
				.filter(|tool| tool.definition().name == reference.name);
			match selected {
				Some(tool) => tools.push(Arc::clone(tool)),
				None if allow_missing => continue,
				None => {
					return Err(AiError::new(
						ErrorKind::Configuration,
						format!(
							"agent {:?} uses unregistered tool {:?}",
							definition.name, reference.name
						),
					))
				}
			}
		}
		Ok(tools)
	}
}

/// Reads a pair of UTF-8 files and hashes their exact bytes for revision matching.
pub fn agent_from_files(
	name: &str,
	definition: &[u8],
	instructions: &[u8],
) -> Result<StoredAgentDefinition, AiError> {
	let parsed = parse_agent_definition(definition)?;
	if parsed.name != name {
		return Err(AiError::new(
			ErrorKind::Configuration,
			"the agent folder and definition name must match",
		));
	}
	let text = std::str::from_utf8(instructions)
		.map_err(|_| AiError::new(ErrorKind::Configuration, "agent instructions must be UTF-8"))?;
	Ok(StoredAgentDefinition {
		definition: parsed,
		instructions: text.into(),
		revision: agent_file_revision(definition, instructions),
		path: name.into(),
	})
}

/// Hashes the exact definition and prompt separated by a NUL byte.
fn agent_file_revision(definition: &[u8], instructions: &[u8]) -> String {
	let mut hash = Sha256::new();
	hash.update(definition);
	hash.update([0]);
	hash.update(instructions);
	format!("{:x}", hash.finalize())
}

/// Reads and edits the app's db3/agents directory on demand.
pub struct FileAgentStore {
	root: PathBuf,
}

impl FileAgentStore {
	/// Selects the trusted app directory that contains the named agent folders.
	pub fn new(path: impl Into<PathBuf>) -> Self {
		Self { root: path.into() }
	}

	/// Reads one named agent. An absent folder or definition returns None.
	pub fn read(&self, name: &str) -> Result<Option<StoredAgentDefinition>, AiError> {
		if !valid_agent_name(name) {
			return Ok(None);
		}
		let Some(root) = self.open()? else {
			return Ok(None);
		};
		read_stored(&root, name)
	}

	/// Creates an agent with no expected revision or replaces the selected revision.
	pub fn write(
		&self,
		definition: &[u8],
		instructions: &str,
		expected_revision: Option<&str>,
	) -> Result<StoredAgentDefinition, AiError> {
		let definition = parse_agent_definition(definition)?;
		let files = format_agent_definition(definition.clone(), instructions)?;
		std::fs::create_dir_all(&self.root).map_err(file_error)?;
		let root = Dir::open_ambient_dir(&self.root, ambient_authority()).map_err(file_error)?;
		edit(&root, &definition.name, expected_revision, Some(&files))?;
		Ok(StoredAgentDefinition {
			path: definition.name.clone(),
			definition,
			instructions: files.instructions,
			revision: files.revision,
		})
	}

	/// Removes the selected revision and its agent folder.
	pub fn remove(&self, name: &str, expected_revision: &str) -> Result<(), AiError> {
		let root = self.open()?.ok_or_else(agent_conflict)?;
		edit(&root, name, Some(expected_revision), None)
	}

	/// Restores the previous revision of an abandoned edit while the caller owns the workspace exclusively.
	pub fn recover(&self, name: &str) -> Result<bool, AiError> {
		if !valid_agent_name(name) {
			return Err(agent_conflict());
		}
		match self.open()? {
			Some(root) => recover(&root, name),
			None => Ok(false),
		}
	}

	/// Traverses real agent directories in name order and omits missing definitions.
	pub fn list(&self) -> Result<Vec<StoredAgentDefinition>, AiError> {
		let Some(root) = self.open()? else {
			return Ok(vec![]);
		};
		let mut agents = vec![];
		for name in listed_agent_names(&root)? {
			if let Some(agent) = read_stored(&root, &name)? {
				agents.push(agent);
			}
		}
		Ok(agents)
	}

	/// Captures a capability for the selected root without requiring listed agents to exist.
	fn open(&self) -> Result<Option<Dir>, AiError> {
		optional_file(Dir::open_ambient_dir(&self.root, ambient_authority()))
	}
}

/// Accepts regular definitions and prompts inside the agent's directory capability.
pub(super) fn read_agent_file(root: &Dir, path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
	if !root.symlink_metadata(path.as_ref())?.is_file() {
		return Err(io::Error::new(
			io::ErrorKind::InvalidData,
			"agent files must be regular files",
		));
	}
	root.read(path)
}

/// Separates absent agent files from other local I/O failures.
pub(super) fn optional_file<T>(result: io::Result<T>) -> Result<Option<T>, AiError> {
	match result {
		Ok(value) => Ok(Some(value)),
		Err(error)
			if matches!(
				error.kind(),
				io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
			) =>
		{
			Ok(None)
		}
		Err(error) => Err(file_error(error)),
	}
}

/// Reports the kind of read failure without including file contents.
pub(super) fn file_error(error: io::Error) -> AiError {
	AiError::new(
		ErrorKind::Persistence,
		format!("could not access agent files: {error}"),
	)
}
