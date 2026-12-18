//! Revision-checked filesystem edits and recovery for the two-file agent format.

use super::agent_files::{
	file_error, optional_file, read_agent_file, DEFINITION_FILE, PROMPT_FILE,
};
use super::defined_agent::valid_agent_name;
use super::{agent_from_files, AiError, ErrorKind, FormattedAgentFiles, StoredAgentDefinition};
use cap_std::fs::{Dir, DirBuilder, OpenOptions};
#[cfg(unix)]
use cap_std::fs::{DirBuilderExt, OpenOptionsExt};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use ulid::Ulid;

const EDIT_DIRECTORY: &str = ".db3";

/// Preserves missing source files separately from empty ones during rollback.
#[derive(Deserialize, Serialize)]
struct Snapshot {
	folder: bool,
	definition: Option<String>,
	instructions: Option<String>,
}

impl Snapshot {
	/// Parses a saved snapshot if it includes a definition.
	fn stored(&self, name: &str) -> Result<Option<StoredAgentDefinition>, AiError> {
		self.definition
			.as_deref()
			.map(|definition| {
				agent_from_files(
					name,
					definition.as_bytes(),
					self.instructions.as_deref().unwrap_or_default().as_bytes(),
				)
			})
			.transpose()
	}
}

/// Keeps a unique generation and the last complete snapshot while files are being replaced.
#[derive(Deserialize, Serialize)]
struct EditState {
	version: u8,
	id: String,
	before: Option<Snapshot>,
}

/// Reports a changed or currently locked revision using the AI conflict category.
pub(super) fn agent_conflict() -> AiError {
	AiError::new(
		ErrorKind::Conflict,
		"agent definition changed or is being edited",
	)
}

/// Reads the prior snapshot during a save and rejects an inconsistent read across generations.
pub(super) fn read_stored(
	root: &Dir,
	name: &str,
) -> Result<Option<StoredAgentDefinition>, AiError> {
	for _ in 0..2 {
		let initial = read_state(root, name)?;
		let id = match initial {
			Some(EditState {
				before: Some(before),
				..
			}) => return before.stored(name),
			Some(state) => Some(state.id),
			None => None,
		};
		let snapshot = read_snapshot(root, name);
		let after = read_state(root, name)?;
		let after_id = match after {
			Some(EditState {
				before: Some(before),
				..
			}) => return before.stored(name),
			Some(state) => Some(state.id),
			None => None,
		};
		if id == after_id {
			return snapshot?.stored(name);
		}
	}
	Err(agent_conflict())
}

/// Applies a save or removal while one workspace-wide guard protects the revision comparison.
pub(super) fn edit(
	root: &Dir,
	name: &str,
	expected: Option<&str>,
	replacement: Option<&FormattedAgentFiles>,
) -> Result<(), AiError> {
	if !valid_agent_name(name) {
		return Err(agent_conflict());
	}
	ensure_dir(root, EDIT_DIRECTORY, true)?;
	let lock = edit_lock(name);
	match create_dir(root, &lock, true) {
		Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Err(agent_conflict()),
		result => result.map_err(file_error)?,
	}
	let mut retain_lock = false;
	let result = (|| {
		if read_state(root, name)?.is_some_and(|state| state.before.is_some()) {
			return Err(AiError::new(
				ErrorKind::Conflict,
				"an unfinished agent edit needs recovery",
			));
		}
		let before = read_snapshot(root, name)?;
		let existing = before.stored(name)?;
		if existing.as_ref().map(|agent| agent.revision.as_str()) != expected {
			return Err(agent_conflict());
		}
		if let Some(files) = replacement {
			stage_file(
				root,
				&lock.join(DEFINITION_FILE),
				files.json.as_bytes(),
				false,
			)?;
			stage_file(
				root,
				&lock.join(PROMPT_FILE),
				files.instructions.as_bytes(),
				false,
			)?;
		}
		let pending = EditState {
			version: 1,
			id: Ulid::new().to_string(),
			before: Some(before),
		};
		publish_state(root, name, &pending)?;
		let change = apply_edit(root, name, replacement.is_some())
			.and_then(|()| finish(root, name, &pending));
		if let Err(error) = change {
			if let Err(recovery) = rollback(root, name, &pending) {
				retain_lock = true;
				return Err(AiError::new(
					ErrorKind::Persistence,
					format!("{}; recovery pending: {}", error.message, recovery.message),
				));
			}
			return Err(error);
		}
		Ok(())
	})();
	if retain_lock {
		result
	} else {
		let cleanup = root.remove_dir_all(&lock).map_err(file_error);
		result.and(cleanup)
	}
}

/// Restores an abandoned transaction under the caller's exclusive workspace ownership.
pub(super) fn recover(root: &Dir, name: &str) -> Result<bool, AiError> {
	let lock = edit_lock(name);
	if !directory_exists(root, EDIT_DIRECTORY)? || !directory_exists(root, &lock)? {
		return Ok(false);
	}
	if let Some(state) = read_state(root, name)?.filter(|state| state.before.is_some()) {
		rollback(root, name, &state)?;
	}
	root.remove_dir_all(&lock).map_err(file_error)?;
	Ok(true)
}

/// Publishes a staged pair or moves the complete removed folder into the guard.
fn apply_edit(root: &Dir, name: &str, replace: bool) -> Result<(), AiError> {
	let lock = edit_lock(name);
	if !replace {
		return root
			.rename(name, root, lock.join("removed"))
			.map_err(file_error);
	}
	ensure_dir(root, name, false)?;
	let target = Path::new(name);
	root.rename(lock.join(PROMPT_FILE), root, target.join(PROMPT_FILE))
		.map_err(file_error)?;
	root.rename(
		lock.join(DEFINITION_FILE),
		root,
		target.join(DEFINITION_FILE),
	)
	.map_err(file_error)
}

/// Restores the removed directory or both previous files before publishing a completed generation.
fn rollback(root: &Dir, name: &str, state: &EditState) -> Result<(), AiError> {
	let before = state.before.as_ref().ok_or_else(agent_conflict)?;
	let lock = edit_lock(name);
	let removed = lock.join("removed");
	if directory_exists(root, &removed)? {
		if directory_exists(root, name)? {
			return Err(agent_conflict());
		}
		root.rename(removed, root, name).map_err(file_error)?;
	} else {
		let target = Path::new(name);
		restore_file(
			root,
			&lock,
			&target.join(PROMPT_FILE),
			before.instructions.as_deref(),
		)?;
		restore_file(
			root,
			&lock,
			&target.join(DEFINITION_FILE),
			before.definition.as_deref(),
		)?;
		if !before.folder {
			optional_file(root.remove_dir(name))?;
		}
	}
	finish(root, name, state)
}

/// Restores a file atomically, or removes a file that was absent in the older revision.
fn restore_file(
	root: &Dir,
	lock: &Path,
	destination: &Path,
	text: Option<&str>,
) -> Result<(), AiError> {
	if read_optional_text(root, destination)?.as_deref() == text {
		return Ok(());
	}
	let Some(text) = text else {
		optional_file(root.remove_file(destination))?;
		return Ok(());
	};
	let stage = lock.join(format!("restore-{}", Ulid::new()));
	stage_file(root, &stage, text.as_bytes(), false)?;
	root.rename(stage, root, destination).map_err(file_error)
}

/// Saves an exclusive temporary file before it can be renamed into its published location.
fn stage_file(root: &Dir, path: &Path, contents: &[u8], private: bool) -> Result<(), AiError> {
	let mut options = OpenOptions::new();
	options.create_new(true).write(true);
	#[cfg(unix)]
	if private {
		options.mode(0o600);
	}
	#[cfg(not(unix))]
	let _ = private;
	let mut file = root.open_with(path, &options).map_err(file_error)?;
	file.write_all(contents).map_err(file_error)?;
	file.sync_all().map_err(file_error)
}

/// Removes the previous snapshot while retaining the generation for concurrent readers.
fn finish(root: &Dir, name: &str, state: &EditState) -> Result<(), AiError> {
	publish_state(
		root,
		name,
		&EditState {
			version: 1,
			id: state.id.clone(),
			before: None,
		},
	)
}

/// Replaces the marker atomically so readers see one complete phase of the edit.
fn publish_state(root: &Dir, name: &str, state: &EditState) -> Result<(), AiError> {
	let bytes = serde_json::to_vec(state)
		.map_err(|_| AiError::new(ErrorKind::Persistence, "could not encode agent edit marker"))?;
	let stage = edit_lock(name).join(format!("state-{}", Ulid::new()));
	stage_file(root, &stage, &bytes, true)?;
	root.rename(stage, root, state_path(name))
		.map_err(file_error)
}

/// Reads an optional marker from the private store directory.
fn read_state(root: &Dir, name: &str) -> Result<Option<EditState>, AiError> {
	if !directory_exists(root, EDIT_DIRECTORY)? {
		return Ok(None);
	}
	let Some(data) = optional_file(read_agent_file(root, state_path(name)))? else {
		return Ok(None);
	};
	let state: EditState = serde_json::from_slice(&data).map_err(|_| invalid_marker())?;
	if state.version != 1
		|| state.id.is_empty()
		|| state.before.as_ref().is_some_and(|before| {
			!before.folder && (before.definition.is_some() || before.instructions.is_some())
		}) {
		return Err(invalid_marker());
	}
	Ok(Some(state))
}

/// Reports invalid local edit metadata without including saved instructions.
fn invalid_marker() -> AiError {
	AiError::new(ErrorKind::Persistence, "invalid agent edit marker")
}

/// Reads the physical pair, including the presence of a partially populated folder.
fn read_snapshot(root: &Dir, name: &str) -> Result<Snapshot, AiError> {
	let folder = directory_exists(root, name)?;
	let path = Path::new(name);
	if !folder {
		return Ok(Snapshot {
			folder,
			definition: None,
			instructions: None,
		});
	}
	Ok(Snapshot {
		folder,
		definition: read_optional_text(root, &path.join(DEFINITION_FILE))?,
		instructions: read_optional_text(root, &path.join(PROMPT_FILE))?,
	})
}

/// Reads regular UTF-8 text and preserves the distinction between missing and blank.
fn read_optional_text(root: &Dir, path: &Path) -> Result<Option<String>, AiError> {
	optional_file(read_agent_file(root, path))?
		.map(|bytes| {
			String::from_utf8(bytes).map_err(|_| {
				AiError::new(ErrorKind::Configuration, "agent source files must be UTF-8")
			})
		})
		.transpose()
}

/// Enumerates the live directories and keeps a pending removal visible until commit.
pub(super) fn listed_agent_names(root: &Dir) -> Result<BTreeSet<String>, AiError> {
	let mut names = BTreeSet::new();
	for entry in root.entries().map_err(file_error)? {
		let entry = entry.map_err(file_error)?;
		if let Ok(name) = entry.file_name().into_string() {
			if valid_agent_name(&name) && entry.file_type().map_err(file_error)?.is_dir() {
				names.insert(name);
			}
		}
	}
	if directory_exists(root, EDIT_DIRECTORY)? {
		for entry in root.read_dir(EDIT_DIRECTORY).map_err(file_error)? {
			let entry = entry.map_err(file_error)?;
			if let Ok(file_name) = entry.file_name().into_string() {
				if let Some(name) = file_name.strip_suffix(".lock") {
					if valid_agent_name(name) && entry.file_type().map_err(file_error)?.is_dir() {
						names.insert(name.into());
					}
				}
			}
		}
	}
	Ok(names)
}

/// Checks that a store entry is a directory without accepting symbolic links.
fn directory_exists(root: &Dir, path: impl AsRef<Path>) -> Result<bool, AiError> {
	let Some(metadata) = optional_file(root.symlink_metadata(path))? else {
		return Ok(false);
	};
	if !metadata.is_dir() {
		return Err(AiError::new(
			ErrorKind::Configuration,
			"an agent path must be a directory",
		));
	}
	Ok(true)
}

/// Creates the directory or verifies that an existing entry has the required type.
fn ensure_dir(root: &Dir, path: impl AsRef<Path>, private: bool) -> Result<(), AiError> {
	match create_dir(root, path.as_ref(), private) {
		Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
			if directory_exists(root, path)? {
				Ok(())
			} else {
				Err(file_error(error))
			}
		}
		result => result.map_err(file_error),
	}
}

/// Creates a directory with restrictive permissions for edit metadata on Unix.
fn create_dir(root: &Dir, path: &Path, private: bool) -> io::Result<()> {
	let mut options = DirBuilder::new();
	options.recursive(false);
	#[cfg(unix)]
	if private {
		options.mode(0o700);
	}
	#[cfg(not(unix))]
	let _ = private;
	root.create_dir_with(path, &options)
}

/// Returns the private exclusive guard path for a validated agent name.
fn edit_lock(name: &str) -> PathBuf {
	Path::new(EDIT_DIRECTORY).join(format!("{name}.lock"))
}

/// Returns the durable marker path for a validated agent name.
fn state_path(name: &str) -> PathBuf {
	Path::new(EDIT_DIRECTORY).join(format!("{name}.json"))
}
