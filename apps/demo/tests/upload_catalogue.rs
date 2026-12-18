//! Verifies the public managed upload presets in source and generated Notes projects.

use std::path::PathBuf;

use db3_app::media::{DOCUMENT_UPLOAD_TYPES, IMAGE_UPLOAD_TYPES, upload_accept};
use serde::Deserialize;

#[derive(Deserialize)]
struct Expected {
	version: u32,
	images: String,
	documents: String,
}

/// Checks both file chooser presets against the same contract used by TypeScript and Go.
#[test]
fn shared_upload_catalogue() -> Result<(), Box<dyn std::error::Error>> {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let fixture = PathBuf::from(root).join("fixtures/media-upload-types-v1.json");
	let expected: Expected = serde_json::from_slice(&std::fs::read(fixture)?)?;
	assert_eq!(expected.version, 1);
	assert_eq!(upload_accept(IMAGE_UPLOAD_TYPES), expected.images);
	assert_eq!(upload_accept(DOCUMENT_UPLOAD_TYPES), expected.documents);
	Ok(())
}
