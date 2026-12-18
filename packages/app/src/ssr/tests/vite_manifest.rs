//! Shared Vite production manifest vector for the native asset selector.

use serde::Deserialize;
use std::path::PathBuf;

use crate::ssr::{
	apply_vite_ssr_manifest, DocumentHead, HeadAttributes, ViteSsrManifest, ViteSsrManifestOptions,
};

/// Expected links and the rendered modules for a single request.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	manifest: ViteSsrManifest,
	modules: Vec<String>,
	head_links: Vec<HeadAttributes>,
	expected: Vec<HeadAttributes>,
}

/// Checks the same manifest order, asset mapping and policy as the other editions.
#[test]
#[ignore = "requires DB3_CONTRACTS_DIR for the shared manifest fixture"]
fn shared_vite_ssr_manifest_contract() {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("contract directory"));
	let bytes = std::fs::read(root.join("fixtures/vite-ssr-assets-v1.json")).unwrap();
	let fixture: Fixture = serde_json::from_slice(&bytes).unwrap();
	for preload_javascript in [true, false] {
		let mut head = DocumentHead {
			link: fixture.head_links.clone(),
			..Default::default()
		};
		apply_vite_ssr_manifest(
			&mut head,
			&fixture.manifest,
			fixture.modules.iter().map(String::as_str),
			ViteSsrManifestOptions { preload_javascript },
		);
		let expected: Vec<_> = fixture
			.expected
			.iter()
			.filter(|link| {
				preload_javascript
					|| link.get("rel").and_then(serde_json::Value::as_str) != Some("modulepreload")
			})
			.cloned()
			.collect();
		assert_eq!(head.link, expected);
	}
}
