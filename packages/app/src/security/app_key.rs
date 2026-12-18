//! Bootstraps one persistent application key for a local environment file.

use regex::Regex;
use std::collections::HashMap;
use std::fs::{self, OpenOptions, Permissions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::LazyLock;

use crate::config::trim_ecmascript;
use crate::security::Security;

const APP_KEY: &str = "APP_KEY";
const DOTENV_SPACE: &str = r"[\x09-\x0D \x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]";

static APP_KEY_LINE: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"(?m)^(?:export[ \t]+)?APP_KEY[ \t]*=[^\r\n]*").expect("a valid app key line")
});
static GENERATED_APP_KEY: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"^base64:[A-Za-z0-9+/]{43}=$").expect("a valid generated key format")
});
static DOTENV_LINE: LazyLock<Regex> = LazyLock::new(|| {
	let space = DOTENV_SPACE;
	Regex::new(&format!(
		r#"(?m)^{space}*(?:export{space}+)?([A-Za-z0-9_.-]+)(?:{space}*={space}*?|:{space}+?)({space}*'(?:\\'|[^'])*'|{space}*"(?:\\"|[^"])*"|{space}*\x60(?:\\\x60|[^\x60])*\x60|[^#\r\n]+)?{space}*(?:#[^\r\n]*)?$"#,
	)).expect("a valid dotenv assignment pattern")
});

/// A complete settings snapshot and the permissions to preserve during replacement.
#[derive(Default)]
struct KeySettings {
	content: String,
	permissions: Option<Permissions>,
}

/// Reads inherited settings or the project's .env without creating a key.
pub fn read_app_key(directory: &Path) -> io::Result<Option<String>> {
	match std::env::var(APP_KEY) {
		Ok(key) => Ok(nonempty(&key)),
		Err(std::env::VarError::NotPresent) => Ok(persisted_key(
			&read_settings(&directory.join(".env"))?.content,
		)),
		Err(std::env::VarError::NotUnicode(_)) => Err(io::Error::new(
			io::ErrorKind::InvalidData,
			"APP_KEY is not UTF-8",
		)),
	}
}

/// Returns the inherited or persisted key, provisioning .env if necessary.
///
/// Use the returned value in application configuration. This helper does not
/// change the environment of the running Rust process.
pub fn ensure_app_key(directory: &Path) -> io::Result<String> {
	match std::env::var(APP_KEY) {
		Ok(key) => {
			if let Some(key) = nonempty(&key) {
				return Ok(key);
			}
		}
		Err(std::env::VarError::NotPresent) => (),
		Err(std::env::VarError::NotUnicode(_)) => {
			return Err(io::Error::new(
				io::ErrorKind::InvalidData,
				"APP_KEY is not UTF-8",
			))
		}
	}
	provision_key(&directory.join(".env")).map_err(|error| {
		io::Error::new(
			error.kind(),
			format!("application security could not persist APP_KEY to .env: {error}"),
		)
	})
}

/// Reads one regular settings file without exposing its contents to diagnostics.
fn read_settings(path: &Path) -> io::Result<KeySettings> {
	let metadata = match fs::metadata(path) {
		Ok(metadata) if metadata.is_file() => metadata,
		Ok(_) => {
			return Err(io::Error::new(
				io::ErrorKind::InvalidData,
				"expected a regular settings file",
			))
		}
		Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(KeySettings::default()),
		Err(error) => return Err(error),
	};
	let bytes = match fs::read(path) {
		Ok(bytes) => bytes,
		Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(KeySettings::default()),
		Err(error) => return Err(error),
	};
	Ok(KeySettings {
		content: String::from_utf8_lossy(&bytes).into_owned(),
		permissions: Some(metadata.permissions()),
	})
}

/// Shares one prepared key across callers until it is saved in .env.
fn provision_key(path: &Path) -> io::Result<String> {
	let file = match fs::symlink_metadata(path) {
		Ok(metadata) if metadata.is_symlink() => fs::canonicalize(path)?,
		Ok(_) => path.to_owned(),
		Err(error) if error.kind() == io::ErrorKind::NotFound => path.to_owned(),
		Err(error) => return Err(error),
	};
	let before = read_settings(&file)?;
	if let Some(key) = persisted_key(&before.content) {
		return Ok(key);
	}
	if before.permissions.is_some() {
		OpenOptions::new().write(true).open(&file)?;
	}
	let mut pending = file.as_os_str().to_os_string();
	pending.push(".db3-app-key.pending");
	let pending = std::path::PathBuf::from(pending);
	let mut prepared = read_settings(&pending)?.content;
	if prepared.is_empty() {
		let candidate = KeySettings {
			content: Security::generate_key().map_err(io::Error::other)?,
			permissions: None,
		};
		match write_settings(&pending, &candidate, |from, to| fs::hard_link(from, to)) {
			Ok(()) => (),
			Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
			Err(error) => return Err(error),
		}
		prepared = read_settings(&pending)?.content;
	}

	// A peer can retire the prepared file as soon as .env contains the stable key.
	let mut state = read_settings(&file)?;
	let key = if let Some(key) = persisted_key(&state.content) {
		key
	} else {
		if !GENERATED_APP_KEY.is_match(&prepared) {
			return Err(io::Error::new(
				io::ErrorKind::InvalidData,
				"the pending application key is invalid",
			));
		}
		state.content = insert_key(&state.content, &prepared);
		write_settings(&file, &state, |from, to| fs::rename(from, to))?;
		prepared
	};
	match fs::remove_file(pending) {
		Ok(()) => (),
		Err(error) if error.kind() == io::ErrorKind::NotFound => (),
		Err(error) => return Err(error),
	}
	Ok(key)
}

/// Flushes a private sibling before linking or replacing its destination.
fn write_settings(
	path: &Path,
	state: &KeySettings,
	publish: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
	let mut sibling = path.as_os_str().to_os_string();
	sibling.push(format!(".{:032x}", rand::random::<u128>()));
	let sibling = std::path::PathBuf::from(sibling);
	let mut options = OpenOptions::new();
	options.write(true).create_new(true);
	#[cfg(unix)]
	{
		use std::os::unix::fs::OpenOptionsExt;
		options.mode(0o600);
	}
	let mut output = options.open(&sibling)?;
	let written = (|| {
		output.write_all(state.content.as_bytes())?;
		if let Some(permissions) = &state.permissions {
			output.set_permissions(permissions.clone())?;
		}
		output.sync_all()
	})();
	drop(output);
	let result = written.and_then(|()| publish(&sibling, path));
	let _ = fs::remove_file(&sibling);
	result
}

/// Trims the same whitespace as the TypeScript configuration helper.
fn nonempty(value: &str) -> Option<String> {
	let value = trim_ecmascript(value);
	(!value.is_empty()).then(|| value.to_owned())
}

/// Returns the final usable APP_KEY setting from a dotenv snapshot.
fn persisted_key(content: &str) -> Option<String> {
	parse_settings(content)
		.get(APP_KEY)
		.and_then(|value| nonempty(value))
}

/// Replaces a simple blank assignment when all other values can be preserved.
fn insert_key(content: &str, key: &str) -> String {
	let line = format!("{APP_KEY}={key}");
	if let Some(assignment) = APP_KEY_LINE.find(content) {
		let updated = format!(
			"{}{line}{}",
			&content[..assignment.start()],
			&content[assignment.end()..]
		);
		let mut before = parse_settings(content);
		let mut after = parse_settings(&updated);
		before.remove(APP_KEY);
		if after.remove(APP_KEY).as_deref() == Some(key) && before == after {
			return updated;
		}
	}
	let separator = if !content.is_empty() && !content.ends_with('\n') {
		"\n"
	} else {
		""
	};
	format!("{content}{separator}{line}\n")
}

/// Recognizes dotenv quoting, multiline assignments and the final value for each setting.
fn parse_settings(content: &str) -> HashMap<String, String> {
	let normalized = content.replace("\r\n", "\n").replace('\r', "\n");
	DOTENV_LINE
		.captures_iter(&normalized)
		.map(|entry| {
			let mut value =
				trim_ecmascript(entry.get(2).map_or("", |value| value.as_str())).to_owned();
			let bytes = value.as_bytes();
			if bytes.len() >= 2
				&& matches!(bytes[0], b'\'' | b'"' | 0x60)
				&& bytes[0] == bytes[bytes.len() - 1]
			{
				let double_quoted = bytes[0] == b'"';
				value = value[1..value.len() - 1].to_owned();
				if double_quoted {
					value = value.replace("\\n", "\n").replace("\\r", "\r");
				}
			}
			(entry[1].to_owned(), value)
		})
		.collect()
}
