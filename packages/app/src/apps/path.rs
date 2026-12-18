//! Validated namespace identity shared by every feature-app contribution.

use super::AppError;

/// Absolute feature-app path, relative to the host, such as `crm/reports`.
///
/// Segments reserve double underscores for the injective SQL table mapping.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct AppPath(String);

impl AppPath {
	/// Parses a nonempty app path with no leading or trailing slash.
	pub fn new(path: impl Into<String>) -> Result<Self, AppError> {
		let path = path.into();
		for segment in path.split('/') {
			validate_segment(segment)?;
		}
		Ok(Self(path))
	}

	/// Returns the canonical slash-separated app identity.
	pub fn as_str(&self) -> &str {
		&self.0
	}

	/// Resolves a validated immediate child without accepting an absolute path.
	pub fn child(&self, id: &str) -> Result<Self, AppError> {
		validate_segment(id)?;
		Self::new(format!("{}/{id}", self.0))
	}

	/// Returns the owning parent when this app is nested.
	pub fn parent(&self) -> Option<Self> {
		self.0
			.rsplit_once('/')
			.map(|(parent, _)| Self(parent.into()))
	}

	/// Returns the canonical base URL for this app's controllers and client.
	pub fn route_prefix(&self) -> String {
		format!("/{}", self.0)
	}

	/// Returns the command namespace without a trailing separator.
	pub fn command_prefix(&self) -> String {
		self.0.replace('/', ":")
	}

	/// Returns the model, job, and schedule namespace without a trailing dot.
	pub fn resource_prefix(&self) -> String {
		self.0.replace('/', ".")
	}

	/// Returns the unambiguous prefix required for app-owned SQL tables.
	pub fn table_prefix(&self) -> String {
		format!("{}_", self.0.replace('/', "__"))
	}
}

impl std::fmt::Display for AppPath {
	/// Displays an app identity in its canonical slash-separated form.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(&self.0)
	}
}

/// Rejects ambiguous path segments and names reserved by the host framework.
pub(crate) fn validate_segment(id: &str) -> Result<(), AppError> {
	const RESERVED: &[&str] = &[
		"ai",
		"app",
		"apps",
		"auth",
		"cache",
		"cli",
		"config",
		"db",
		"db3",
		"devtools",
		"events",
		"flows",
		"health",
		"http",
		"in_app",
		"logging",
		"mail",
		"media",
		"network",
		"notifications",
		"queue",
		"scheduler",
		"security",
		"serialization",
		"server",
		"ssr",
		"storage",
		"url",
		"validation",
		"websocket",
	];
	if id.len() > 40
		|| !id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
		|| !id
			.bytes()
			.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
		|| id.ends_with('_')
		|| id.contains("__")
		|| id.starts_with("db3_")
		|| RESERVED.contains(&id)
	{
		return Err(AppError::new(format!(
			"invalid or reserved app identifier: {id}"
		)));
	}
	Ok(())
}

/// Validates one local route, command, job, or schedule name.
pub(crate) fn validate_local_name(name: &str) -> Result<(), AppError> {
	if !name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
		|| !name.bytes().all(|byte| {
			byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
		}) {
		return Err(AppError::new(format!(
			"invalid local contribution name: {name}"
		)));
	}
	Ok(())
}

/// Accepts portable relative asset/navigation paths without URL or traversal syntax.
pub(crate) fn validate_relative_path(path: &str, allow_empty: bool) -> Result<(), AppError> {
	if allow_empty && path.is_empty() {
		return Ok(());
	}
	if path.is_empty()
		|| path
			.split('/')
			.any(|segment| segment.is_empty() || segment == "." || segment == "..")
		|| !path
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'_' | b'-' | b'.'))
	{
		return Err(AppError::new(
			"client paths must be safe package/app-relative paths",
		));
	}
	Ok(())
}
