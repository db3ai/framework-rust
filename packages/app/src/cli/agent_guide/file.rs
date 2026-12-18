use std::fs::{self, OpenOptions, Permissions};
use std::io::{self, Write};
use std::path::Path;

/// UTF-8 snapshot with permissions for safe replacement.
#[derive(Default, PartialEq)]
pub(super) struct InstructionFile {
	pub(super) content: String,
	permissions: Option<Permissions>,
}

/// Loads a regular instruction file, using an empty snapshot for a missing target.
pub(super) fn read(path: &Path) -> io::Result<InstructionFile> {
	let metadata = match fs::symlink_metadata(path) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == io::ErrorKind::NotFound => {
			return Ok(InstructionFile::default())
		}
		Err(error) => return Err(error),
	};
	if !metadata.is_file() {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			format!("{} must be a regular instruction file", path.display()),
		));
	}
	Ok(InstructionFile {
		content: fs::read_to_string(path)?,
		permissions: Some(metadata.permissions()),
	})
}

/// Publishes complete source after checking the original document again.
pub(super) fn publish(path: &Path, previous: &InstructionFile, content: &str) -> io::Result<()> {
	let temporary = path.with_file_name(format!(".db3-agents-{}", ulid::Ulid::new()));
	let mut handle = OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(&temporary)?;
	let result = (|| {
		handle.write_all(content.as_bytes())?;
		if let Some(permissions) = previous.permissions.as_ref() {
			handle.set_permissions(permissions.clone())?;
		}
		drop(handle);
		if read(path)? != *previous {
			return Err(io::Error::other(format!(
				"{} changed while preparing the instruction update",
				path.display()
			)));
		}
		if previous.permissions.is_some() {
			fs::rename(&temporary, path)
		} else {
			fs::hard_link(&temporary, path)
		}
	})();
	let _ = fs::remove_file(&temporary);
	result
}
