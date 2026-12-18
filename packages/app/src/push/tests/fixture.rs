//! The versioned Web Push acceptance vector contains only synthetic key material.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::Value;
use std::path::PathBuf;

/// Loads the same fixture used by the Go and TypeScript acceptance gates.
pub fn load() -> Value {
	let directory = std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR");
	let path = PathBuf::from(directory).join("fixtures/web-push-v1.json");
	serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// Decodes one URL-safe test key or known ciphertext.
pub fn bytes(fixture: &Value, key: &str) -> Vec<u8> {
	URL_SAFE_NO_PAD.decode(string(fixture, key)).unwrap()
}

/// Retrieves a required textual property from the versioned fixture.
pub fn string<'a>(fixture: &'a Value, key: &str) -> &'a str {
	fixture[key].as_str().unwrap()
}
