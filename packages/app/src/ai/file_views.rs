//! Validation shared by application file writes and agent view tools.

/// The maximum UTF-16 length of text a file write accepts.
pub const AGENT_FILE_CHARACTERS: usize = 1_000_000;

/// Returns a canonical absolute library path and MIME type for an allowlisted text file.
pub fn agent_file_target(value: &str) -> Option<(String, &'static str)> {
	if value.encode_utf16().count() > 300 {
		return None;
	}
	let raw = value.trim().replace('\\', "/");
	if raw.ends_with('/') {
		return None;
	}
	let mut path = String::new();
	for segment in raw.split('/') {
		if segment == ".."
			|| segment.len() > 255
			|| segment.trim() != segment
			|| segment.chars().any(char::is_control)
		{
			return None;
		}
		if !matches!(segment, "" | ".") {
			path.push('/');
			path.push_str(segment);
		}
	}
	let (_, name) = path.rsplit_once('/')?;
	let (stem, extension) = name.rsplit_once('.')?;
	if stem.is_empty() {
		return None;
	}
	let mime_type = match extension.to_ascii_lowercase().as_str() {
		"md" => "text/markdown",
		"html" => "text/html",
		"svg" => "image/svg+xml",
		"mmd" => "text/vnd.mermaid",
		"csv" => "text/csv",
		"json" => "application/json",
		"txt" => "text/plain",
		_ => return None,
	};
	Some((path, mime_type))
}
