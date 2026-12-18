//! Revision-checked table design files inside an application checkout.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use super::definition::{normalize, valid_table_design_name};
use super::models::normalize_table_set;
use super::{
	TableDefinition, TableDesignError, parse_table_definition, serialize_table_definition,
};

const EDIT_DIRECTORY: &str = ".db3-table-write.lock";

/// A parsed design, its relative path, and the revision of its exact file contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredTableDefinition {
	pub definition: TableDefinition,
	pub path: String,
	pub revision: String,
}

/// File-backed ownership for one application's portable table definitions.
#[derive(Clone, Debug)]
pub struct FileTableDefinitionStore {
	directory: PathBuf,
}

impl FileTableDefinitionStore {
	/// Selects the location of an app's db3/tables source files.
	pub fn new(directory: impl Into<PathBuf>) -> Self {
		Self {
			directory: directory.into(),
		}
	}

	/// Reads every design file in name order, verifying each filename and definition.
	pub fn list(&self) -> Result<Vec<StoredTableDefinition>, TableDesignError> {
		let mut entries = match fs::read_dir(&self.directory) {
			Ok(entries) => entries.collect::<Result<Vec<_>, _>>()?,
			Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
			Err(error) => return Err(error.into()),
		};
		entries.sort_by_key(fs::DirEntry::file_name);
		let mut definitions = Vec::new();
		for entry in entries {
			if entry.path().extension().and_then(|suffix| suffix.to_str()) != Some("json") {
				continue;
			}
			let name = entry
				.file_name()
				.into_string()
				.map_err(|_| TableDesignError::Invalid("table filenames must be UTF-8".into()))?;
			if !entry.file_type()?.is_file() {
				return Err(TableDesignError::Invalid(format!(
					"{name} must be a regular table file"
				)));
			}
			let content = fs::read(entry.path())?;
			let definition = parse_table_definition(&content).map_err(|error| {
				TableDesignError::Invalid(format!("table file {name}: {error}"))
			})?;
			if name != format!("{}.json", definition.name) {
				return Err(TableDesignError::Invalid(format!(
					"table file {name} defines {}; name it {}.json",
					definition.name, definition.name
				)));
			}
			definitions.push(StoredTableDefinition {
				definition,
				path: name,
				revision: revision(&content),
			});
		}
		Ok(definitions)
	}

	/// Reads a named table and its revision.
	pub fn read(&self, name: &str) -> Result<Option<StoredTableDefinition>, TableDesignError> {
		Ok(self
			.list()?
			.into_iter()
			.find(|table| table.definition.name == name))
	}

	/// Reads the validated complete source set for record and migration generation.
	pub fn definitions(&self) -> Result<Vec<TableDefinition>, TableDesignError> {
		normalize_table_set(&excluding_table(self.list()?, ""))
	}

	/// Creates a new design or replaces an existing design at the specified revision.
	pub fn write(
		&self,
		definition: TableDefinition,
		expected_revision: Option<&str>,
	) -> Result<StoredTableDefinition, TableDesignError> {
		let definition = normalize(definition)?;
		fs::create_dir_all(&self.directory)?;
		let guard = EditGuard::acquire(&self.directory, &definition.name)?;
		let all = self.list()?;
		let existing = all
			.iter()
			.find(|table| table.definition.name == definition.name);
		if existing.map(|table| table.revision.as_str()) != expected_revision {
			return Err(TableDesignError::Conflict(definition.name));
		}
		let mut next = excluding_table(all, &definition.name);
		next.push(definition.clone());
		normalize_table_set(&next)?;

		let content = serialize_table_definition(&definition)?;
		let name = format!("{}.json", definition.name);
		let temporary = guard.directory.join("replacement");
		fs::write(&temporary, &content)?;
		fs::rename(temporary, self.directory.join(&name))?;
		Ok(StoredTableDefinition {
			definition,
			path: name,
			revision: revision(&content),
		})
	}

	/// Removes the exact file revision after checking every remaining relation.
	pub fn remove(&self, name: &str, expected_revision: &str) -> Result<(), TableDesignError> {
		if !valid_table_design_name(name) {
			return Err(TableDesignError::Invalid(format!(
				"invalid table name {name}"
			)));
		}
		let _guard = EditGuard::acquire(&self.directory, name)?;
		let all = self.list()?;
		let existing = all
			.iter()
			.find(|table| table.definition.name == name)
			.filter(|table| table.revision == expected_revision)
			.ok_or_else(|| TableDesignError::Conflict(name.into()))?;
		let target = self.directory.join(&existing.path);
		normalize_table_set(&excluding_table(all, name))?;
		fs::remove_file(target)?;
		Ok(())
	}
}

/// Extracts definitions to validate a prospective edit of the table set.
fn excluding_table(all: Vec<StoredTableDefinition>, omitted: &str) -> Vec<TableDefinition> {
	all.into_iter()
		.map(|table| table.definition)
		.filter(|table| table.name != omitted)
		.collect()
}

/// The file digest changes whenever its source bytes change.
fn revision(content: &[u8]) -> String {
	format!("{:x}", Sha256::digest(content))
}

/// Serializes editor changes across the directory because links can span files.
struct EditGuard {
	directory: PathBuf,
}

impl EditGuard {
	/// Acquires the shared filesystem lock for one source mutation.
	fn acquire(root: &Path, name: &str) -> Result<Self, TableDesignError> {
		let directory = root.join(EDIT_DIRECTORY);
		match fs::create_dir(&directory) {
			Ok(()) => Ok(Self { directory }),
			Err(error)
				if matches!(error.kind(), ErrorKind::AlreadyExists | ErrorKind::NotFound) =>
			{
				Err(TableDesignError::Conflict(name.into()))
			}
			Err(error) => Err(error.into()),
		}
	}
}

impl Drop for EditGuard {
	/// Releases only the staging directory created by this edit.
	fn drop(&mut self) {
		let _ = fs::remove_dir_all(&self.directory);
	}
}
