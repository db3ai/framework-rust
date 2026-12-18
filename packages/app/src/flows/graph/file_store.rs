//! Revision-checked version 2 graph files inside one app-owned source directory.

use std::collections::BTreeSet;
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::path::PathBuf;

use cap_std::{ambient_authority, fs::Dir};
use serde::Serialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::GraphDefinition;
use crate::{flows::FlowError, storage::StorageError};

const EDIT_DIRECTORY: &str = ".db3-flow-write.lock";

/// A version 2 source graph, its relative path, and its exact content revision.
#[derive(Clone, Debug, Serialize)]
pub struct StoredGraphDefinition {
	/// The exact authored JSON structure, including optional field presence and step order.
	pub definition: Value,
	/// The parsed graph used by the native compiler and worker.
	#[serde(skip)]
	pub graph: GraphDefinition,
	pub path: String,
	pub revision: String,
}

/// Revision and initial path for the source write.
#[derive(Clone, Debug, Default)]
pub struct GraphDefinitionWriteOptions {
	/// Requires the existing file's SHA-256 revision to match.
	pub expected_revision: Option<String>,
	/// Requires the source ID to be absent.
	pub create_only: bool,
	/// Overrides the relative path for a new definition.
	pub path: Option<String>,
	/// Refuses another definition with the same name in this source set.
	pub unique_name: bool,
}

/// File-backed version 2 source storage. Hosts can run its blocking I/O on a blocking task.
#[derive(Clone, Debug)]
pub struct FileGraphDefinitionStore {
	directory: PathBuf,
	max_bytes: Option<u64>,
	top_level_only: bool,
}

impl FileGraphDefinitionStore {
	/// Selects an app-owned directory containing named `.flow.json` definitions.
	pub fn new(directory: impl Into<PathBuf>) -> Self {
		Self {
			directory: directory.into(),
			max_bytes: None,
			top_level_only: false,
		}
	}

	/// Bounds local file reads and the bytes of a committed definition.
	pub fn with_max_bytes(mut self, maximum: u64) -> Self {
		self.max_bytes = Some(maximum);
		self
	}

	/// Limits the local catalogue and writes to direct children of the root.
	pub fn top_level_only(mut self) -> Self {
		self.top_level_only = true;
		self
	}

	/// Reads the current source set in name order. An absent directory is an empty set.
	pub fn list(&self) -> Result<Vec<StoredGraphDefinition>, FlowError> {
		match self.open_root() {
			Ok(root) => list_definitions(&root, self),
			Err(error) if error.kind() == ErrorKind::NotFound => Ok(Vec::new()),
			Err(error) => Err(file_error(error)),
		}
	}

	/// Looks up a stored definition by stable ID.
	pub fn read(&self, id: &str) -> Result<Option<StoredGraphDefinition>, FlowError> {
		Ok(self
			.list()?
			.into_iter()
			.find(|stored| stored.graph.id == id))
	}

	/// Holds the shared directory guard from the revision check through atomic publication.
	pub fn write(
		&self,
		definition: Value,
		options: GraphDefinitionWriteOptions,
	) -> Result<StoredGraphDefinition, FlowError> {
		let graph = parse_definition(&definition)?;
		fs::create_dir_all(&self.directory).map_err(file_error)?;
		let root = self.open_root().map_err(file_error)?;
		let _guard = EditGuard::acquire(&root)?;
		write_definition(&root, definition, graph, options, self)
	}

	/// Opens the application-configured root for directory-relative operations.
	fn open_root(&self) -> io::Result<Dir> {
		Dir::open_ambient_dir(&self.directory, ambient_authority())
	}
}

/// Walks ordinary flow files in path order and returns a catalogue ordered by name.
fn list_definitions(
	root: &Dir,
	store: &FileGraphDefinitionStore,
) -> Result<Vec<StoredGraphDefinition>, FlowError> {
	let mut definitions = Vec::new();
	let mut seen = BTreeSet::new();
	collect_definitions(root, "", &mut definitions, &mut seen, store)?;
	definitions.sort_by(|left, right| left.graph.name.cmp(&right.graph.name));
	Ok(definitions)
}

/// Loads one subtree while rejecting duplicate flow IDs across the source set.
fn collect_definitions(
	root: &Dir,
	directory: &str,
	definitions: &mut Vec<StoredGraphDefinition>,
	seen: &mut BTreeSet<String>,
	store: &FileGraphDefinitionStore,
) -> Result<(), FlowError> {
	let relative = if directory.is_empty() { "." } else { directory };
	let entries = root.read_dir(relative).map_err(file_error)?;
	let mut entries = entries.collect::<Result<Vec<_>, _>>().map_err(file_error)?;
	entries.sort_by_key(|entry| entry.file_name());
	for entry in entries {
		let file_type = entry.file_type().map_err(file_error)?;
		let name = entry.file_name();
		let Some(name) = name.to_str() else {
			continue;
		};
		let path = if directory.is_empty() {
			name.into()
		} else {
			format!("{directory}/{name}")
		};
		if file_type.is_dir() && name != EDIT_DIRECTORY && !store.top_level_only {
			collect_definitions(root, &path, definitions, seen, store)?;
		} else if file_type.is_file() && name.ends_with(".flow.json") {
			let contents = read_definition_file(root, &path, store.max_bytes)?;
			let definition = serde_json::from_slice(&contents).map_err(|_| invalid_file(&path))?;
			let graph = parse_definition(&definition).map_err(|_| invalid_file(&path))?;
			if !seen.insert(graph.id.clone()) {
				return Err(FlowError::Definition(format!(
					"flow id {:?} is duplicated",
					graph.id
				)));
			}
			definitions.push(StoredGraphDefinition {
				definition,
				graph,
				path,
				revision: revision(&contents),
			});
		}
	}
	Ok(())
}

/// Reads one local source under its store's optional byte budget.
fn read_definition_file(
	root: &Dir,
	path: &str,
	maximum: Option<u64>,
) -> Result<Vec<u8>, FlowError> {
	let Some(maximum) = maximum else {
		return root.read(path).map_err(file_error);
	};
	let mut contents = Vec::new();
	root.open(path)
		.map_err(file_error)?
		.take(maximum.saturating_add(1))
		.read_to_end(&mut contents)
		.map_err(file_error)?;
	if contents.len() as u64 > maximum {
		return Err(FlowError::Definition(format!(
			"flow definition {path:?} exceeds its source byte limit"
		)));
	}
	Ok(contents)
}

/// Checks the current revision and retains the path of an existing source file.
fn write_definition(
	root: &Dir,
	definition: Value,
	graph: GraphDefinition,
	options: GraphDefinitionWriteOptions,
	store: &FileGraphDefinitionStore,
) -> Result<StoredGraphDefinition, FlowError> {
	let all = list_definitions(root, store)?;
	let existing = all.iter().find(|stored| stored.graph.id == graph.id);
	if options.create_only && existing.is_some()
		|| options
			.expected_revision
			.as_deref()
			.filter(|expected| !expected.is_empty())
			.is_some_and(|expected| {
				existing.map(|stored| stored.revision.as_str()) != Some(expected)
			}) {
		return Err(FlowError::Revision);
	}
	let path = existing
		.map(|stored| stored.path.clone())
		.or(options.path)
		.unwrap_or_else(|| format!("{}.flow.json", graph.name));
	let path = normalize_path(&path)?;
	if store.top_level_only && path.contains('/') {
		return Err(FlowError::Definition(
			"flow definitions belong directly in the configured root".into(),
		));
	}
	if all.iter().any(|stored| {
		stored.graph.id != graph.id
			&& (stored.path == path || options.unique_name && stored.graph.name == graph.name)
	}) {
		return Err(FlowError::Revision);
	}
	prepare_destination(root, &path)?;
	let contents = serialize_definition(&definition, &graph)?;
	if store
		.max_bytes
		.is_some_and(|maximum| contents.len() as u64 > maximum)
	{
		return Err(FlowError::Definition(
			"flow definition exceeds its source byte limit".into(),
		));
	}
	let temporary = format!("{EDIT_DIRECTORY}/replacement");
	root.write(&temporary, &contents).map_err(file_error)?;
	root.rename(&temporary, root, &path).map_err(file_error)?;
	Ok(StoredGraphDefinition {
		definition,
		graph,
		path,
		revision: revision(&contents),
	})
}

/// Parses the stored envelope before a caller compiles the graph's block contracts.
fn parse_definition(definition: &Value) -> Result<GraphDefinition, FlowError> {
	let invalid =
		|| FlowError::Definition("expected a version 2 flow with an id and a name".into());
	let graph: GraphDefinition =
		serde_json::from_value(definition.clone()).map_err(|_| invalid())?;
	if graph.schema_version != 2 || graph.id.is_empty() || graph.name.is_empty() {
		return Err(invalid());
	}
	Ok(graph)
}

/// Normalizes a provider-relative path and limits it to portable flow files.
fn normalize_path(path: &str) -> Result<String, FlowError> {
	let portable = path.replace('\\', "/");
	let segments: Vec<_> = portable
		.split('/')
		.filter(|part| !part.is_empty() && *part != ".")
		.collect();
	if portable.starts_with('/')
		|| portable.contains('\0')
		|| segments.first().is_some_and(
			|part| matches!(part.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic()),
		) || segments
		.iter()
		.any(|part| *part == ".." || *part == EDIT_DIRECTORY)
	{
		return Err(FlowError::Definition(
			"flow definition path must be a safe relative path".into(),
		));
	}
	let path = segments.join("/");
	if !path.ends_with(".flow.json") {
		return Err(FlowError::Definition(
			"flow definition files end with .flow.json".into(),
		));
	}
	Ok(path)
}

/// Creates ordinary parent directories and verifies an existing target is a regular file.
fn prepare_destination(root: &Dir, target: &str) -> Result<(), FlowError> {
	let parts: Vec<_> = target.split('/').collect();
	for depth in 1..parts.len() {
		let parent = parts[..depth].join("/");
		match root.create_dir(&parent) {
			Ok(()) => (),
			Err(error) if error.kind() == ErrorKind::AlreadyExists => (),
			Err(error) => return Err(file_error(error)),
		}
		if !root.symlink_metadata(parent).map_err(file_error)?.is_dir() {
			return Err(FlowError::Definition(
				"a flow definition parent must be a regular directory".into(),
			));
		}
	}
	match root.symlink_metadata(target) {
		Ok(info) if info.is_file() => Ok(()),
		Ok(_) => Err(FlowError::Definition(
			"a flow definition must be a regular file".into(),
		)),
		Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
		Err(error) => Err(file_error(error)),
	}
}

/// Emits stable tabbed JSON while retaining authored nested values and step order.
fn serialize_definition(definition: &Value, graph: &GraphDefinition) -> Result<Vec<u8>, FlowError> {
	let mut ordered = Map::new();
	for key in [
		"schemaVersion",
		"id",
		"name",
		"title",
		"description",
		"inputs",
		"outputs",
		"triggers",
		"steps",
		"edges",
		"layout",
	] {
		if let Some(value) = definition.get(key) {
			let value = if key == "layout" {
				match value.as_object() {
					Some(positions) => Value::Object(
						positions
							.keys()
							.filter_map(|step| {
								let [x, y] = graph.layout.get(step)?;
								Some((
									step.clone(),
									Value::Array(vec![round_canvas(*x), round_canvas(*y)]),
								))
							})
							.collect(),
					),
					None => value.clone(),
				}
			} else {
				value.clone()
			};
			ordered.insert(key.into(), value);
		}
	}
	let mut bytes = Vec::new();
	let formatter = serde_json::ser::PrettyFormatter::with_indent(b"\t");
	ordered
		.serialize(&mut serde_json::Serializer::with_formatter(
			&mut bytes, formatter,
		))
		.map_err(|_| FlowError::Definition("source serialization failed".into()))?;
	bytes.push(b'\n');
	Ok(bytes)
}

/// Rounds half-way positions toward positive infinity, preserving ordinary integer JSON coordinates.
fn round_canvas(value: f64) -> Value {
	let whole = value.floor();
	let rounded = if value - whole >= 0.5 {
		whole + 1.0
	} else {
		whole
	};
	if rounded.abs() <= 9_007_199_254_740_991.0 {
		json!(rounded as i64)
	} else {
		json!(rounded)
	}
}

/// Graphed source revisions describe its exact file contents, including formatting changes.
fn revision(contents: &[u8]) -> String {
	format!("{:x}", Sha256::digest(contents))
}

/// Reports malformed files with a safe source-relative path for operator diagnostics.
fn invalid_file(path: &str) -> FlowError {
	FlowError::Definition(format!(
		"flow file {path:?} needs a version 2 definition with an id, name, steps and edges"
	))
}

/// Preserves the storage error for private diagnostics behind the flow error boundary.
fn file_error(error: io::Error) -> FlowError {
	StorageError::from(error).into()
}

/// Owns the interoperable write lock and its staging file until source publication finishes.
struct EditGuard<'a> {
	root: &'a Dir,
}

impl<'a> EditGuard<'a> {
	/// Acquires the directory created only by the winning editor process.
	fn acquire(root: &'a Dir) -> Result<Self, FlowError> {
		match root.create_dir(EDIT_DIRECTORY) {
			Ok(()) => Ok(Self { root }),
			Err(error) if error.kind() == ErrorKind::AlreadyExists => Err(FlowError::Revision),
			Err(error) => Err(file_error(error)),
		}
	}
}

impl Drop for EditGuard<'_> {
	/// Releases the owned staging directory on both completion and ordinary failure.
	fn drop(&mut self) {
		let _ = self.root.remove_dir_all(EDIT_DIRECTORY);
	}
}
