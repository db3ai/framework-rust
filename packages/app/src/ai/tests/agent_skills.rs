use super::super::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, env, fs, path::PathBuf};

/// Applies the shared Agent Skills fixture to the model-facing Rust API.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and the shared Agent Skills fixture"]
async fn shared_agent_skills_contract() {
	let root = PathBuf::from(env::var("DB3_CONTRACTS_DIR").expect("shared fixture directory"));
	let raw =
		fs::read(root.join("fixtures/agent-skills-v1.json")).expect("read Agent Skills fixture");
	let fixture: Value = serde_json::from_slice(&raw).expect("parse Agent Skills fixture");
	assert_eq!(fixture["version"], 1);
	for entry in fixture["valid"].as_array().unwrap() {
		let parsed = parse_skill(
			entry["markdown"].as_str().unwrap(),
			entry["folder"].as_str(),
		)
		.unwrap();
		assert_eq!(serde_json::to_value(parsed).unwrap(), entry["expected"]);
	}
	for entry in fixture["invalid"].as_array().unwrap() {
		assert!(
			parse_skill(
				entry["markdown"].as_str().unwrap(),
				entry["folder"].as_str()
			)
			.is_err()
		);
	}

	let files: BTreeMap<String, String> = serde_json::from_value(fixture["files"].clone()).unwrap();
	let skill = skill_from_files("release-check", files.clone()).unwrap();
	let replacement = AgentSkill {
		name: fixture["replacement"]["name"].as_str().unwrap().into(),
		description: fixture["replacement"]["description"]
			.as_str()
			.unwrap()
			.into(),
		path: Some(fixture["replacement"]["path"].as_str().unwrap().into()),
		files: None,
	};
	let originals = [skill];
	let replacements = [replacement];
	let overridden = merge_skills([originals.as_slice(), replacements.as_slice()]);
	assert_eq!(overridden.len(), 1);
	assert_eq!(overridden[0].path, replacements[0].path);
	assert!(skill_tools(&overridden).unwrap().is_empty());
	assert!(skill_instructions(&overridden).contains(replacements[0].path.as_deref().unwrap()));
	assert!(!skill_instructions(&originals).contains(&files["references/checklist.md"]));
	let tools = skill_tools(&originals).unwrap();
	assert_eq!(tools.len(), 1);
	let unlisted = fixture["notes"]["unlisted"].as_str().unwrap();
	for (arguments, expected) in [
		(
			json!({"name":"release-check","file":null}),
			json!({"name":"release-check","file":"SKILL.md","content":files["SKILL.md"]}),
		),
		(
			json!({"name":"release-check","file":"references/checklist.md"}),
			json!({"name":"release-check","file":"references/checklist.md","content":files["references/checklist.md"]}),
		),
		(
			json!({"name":unlisted,"file":null}),
			json!({"error":format!("No skill is named \"{unlisted}\".")}),
		),
	] {
		let result = tools[0]
			.execute(
				arguments,
				ToolContext {
					call_id: "skill_fixture".into(),
					call: CallContext::default(),
				},
			)
			.await
			.unwrap();
		assert_eq!(result, expected);
	}
	let packaged = built_in_skills().unwrap();
	assert!(packaged.iter().any(|entry| {
		entry.name == fixture["notes"]["skill"].as_str().unwrap()
			&& entry
				.files
				.as_ref()
				.unwrap()
				.contains_key(fixture["notes"]["reference"].as_str().unwrap())
	}));
}
