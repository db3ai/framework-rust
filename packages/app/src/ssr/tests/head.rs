//! Shared metadata vectors used against the same input in all editions.

use std::path::PathBuf;

use serde_json::{from_value, Value};

use crate::ssr::{render_document_head, DocumentHead, HeadScript};

/// Verifies the cross-edition allowlist, URL policy, escaping and JSON round trip.
#[test]
#[ignore = "requires DB3_CONTRACTS_DIR for the shared head fixture"]
fn shared_document_head_contract() {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("contract directory"));
	let bytes = std::fs::read(root.join("fixtures/document-head-v1.json")).unwrap();
	let fixture: Value = serde_json::from_slice(&bytes).unwrap();
	let input = &fixture["head"];
	let head = DocumentHead {
		title: input["title"].as_str().unwrap().into(),
		meta: from_value(input["meta"].clone()).unwrap(),
		link: from_value(input["link"].clone()).unwrap(),
		script: input["script"]
			.as_array()
			.unwrap()
			.iter()
			.map(|script| HeadScript {
				attributes: from_value(script["attributes"].clone()).unwrap(),
				content: script["content"].as_str().unwrap_or_default().into(),
			})
			.collect(),
	};
	let rendered = render_document_head(&head);
	for expected in fixture["contains"].as_array().unwrap() {
		let expected = expected.as_str().unwrap();
		assert!(rendered.contains(expected), "missing {expected:?}");
	}
	for excluded in fixture["excludes"].as_array().unwrap() {
		let excluded = excluded.as_str().unwrap();
		assert!(!rendered.contains(excluded), "unexpected {excluded:?}");
	}
	let (_, json) = rendered
		.split_once("<script type=\"application/ld+json\">")
		.unwrap();
	let (json, _) = json.split_once("</script>").unwrap();
	assert_eq!(
		serde_json::from_str::<Value>(json).unwrap(),
		fixture["structuredData"]
	);
}
