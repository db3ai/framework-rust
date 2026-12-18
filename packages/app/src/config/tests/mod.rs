use std::collections::HashMap;

use super::Config;

/// Confirms explicit blank values cannot silently enable an environment value.
#[test]
fn explicit_blank_value_suppresses_fallback() {
	let config = Config::new(HashMap::from([("DB3_TEST_SETTING".into(), " ".into())]));
	assert_eq!(config.get_or_env("DB3_TEST_SETTING"), None);
	assert!(config.has("DB3_TEST_SETTING"));
}

/// Preserves nested types, explicit null, absence and path validation without leaking values.
#[test]
fn nested_typed_values_are_distinct_from_missing_settings() {
	let config = super::Config::from_json(
		serde_json::json!({"queue":{"concurrency":8,"label":"","disabled":null}}),
	)
	.unwrap();
	assert_eq!(config.read::<u32>("queue.concurrency").unwrap(), Some(8));
	assert_eq!(config.get("queue.label"), Some(""));
	assert!(config.contains("queue.disabled").unwrap());
	assert!(!config.contains("queue.absent").unwrap());
	assert!(config.value("queue..bad").is_err());
	assert!(config.read::<u32>("queue.label").is_err());
}

/// Raw presence, strict typed parsing and application fallbacks remain separate concerns.
#[test]
fn environment_readers_preserve_raw_and_typed_semantics() {
	let env = super::Env::new(std::collections::HashMap::from([
		("EMPTY".into(), "".into()),
		("SPACE".into(), "   ".into()),
		("BOOL".into(), " YeS ".into()),
		("INTEGER".into(), "1e3".into()),
		("HEX".into(), "0x10".into()),
		("ARRAY".into(), "one, two,, three ".into()),
		("JSON".into(), "{\"count\":2}".into()),
		("BAD".into(), "secret-invalid".into()),
	]));
	assert_eq!(env.string("EMPTY"), Some(String::new()));
	assert!(env.required("EMPTY").is_err());
	assert_eq!(env.required("SPACE").unwrap(), "   ");
	assert_eq!(env.boolean("SPACE").unwrap(), None);
	assert_eq!(env.boolean("BOOL").unwrap(), Some(true));
	assert_eq!(env.integer("INTEGER").unwrap(), Some(1000));
	assert_eq!(env.number("HEX").unwrap(), Some(16.0));
	assert_eq!(env.array("ARRAY").unwrap(), vec!["one", "two", "three"]);
	assert_eq!(
		env.json::<serde_json::Value>("JSON").unwrap().unwrap()["count"],
		2
	);
	let error = env.boolean("BAD").unwrap_err().to_string();
	assert!(error.contains("BAD"));
	assert!(!error.contains("secret-invalid"));
}

/// Live source callbacks observe new settings without changing an already constructed config snapshot.
#[test]
fn environment_source_reads_live_values_without_hot_reloading_snapshots() {
	let values = std::sync::Arc::new(std::sync::RwLock::new(std::collections::HashMap::from([(
		"VALUE".to_owned(),
		"first".to_owned(),
	)])));
	let live = values.clone();
	let env = super::Env::from_source(move |name| live.read().unwrap().get(name).cloned());
	let snapshot = env.string("VALUE");
	values
		.write()
		.unwrap()
		.insert("VALUE".into(), "second".into());
	assert_eq!(env.string("VALUE").as_deref(), Some("second"));
	assert_eq!(snapshot.as_deref(), Some("first"));
}

/// Checks actual app settings and environment readers against the shared edition cases.
#[test]
#[ignore = "requires the shared contracts checkout"]
fn shared_config_contract() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	use crate::{App, AppOptions};
	use serde_json::{Value, json};

	let root = std::path::PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("Set DB3_CONTRACTS_DIR")?);
	let fixture: Value = serde_json::from_reader(std::fs::File::open(root.join("fixtures/config-v1.json"))?)?;
	assert_eq!(fixture["version"], 1);
	let application = App::new(AppOptions {
		config_values: Some(fixture["settings"].clone()),
		..Default::default()
	})?;
	let settings = application.config();
	assert_eq!(&Value::Object(settings.all().clone()), &fixture["settings"]);
	for entry in fixture["lookup"].as_array().ok_or("Missing paths")? {
		let path = entry["path"].as_str().ok_or("A path must be a string")?;
		if entry["error"] == true {
			assert!(settings.value(path).is_err(), "{path}");
			assert!(settings.contains(path).is_err(), "{path}");
			assert!(settings.get_or(path, json!("fallback")).is_err(), "{path}");
			continue;
		}
		let expected = entry.get("value");
		assert_eq!(settings.value(path)?, expected, "{path}");
		assert_eq!(settings.contains(path)?, expected.is_some(), "{path}");
		assert_eq!(settings.get_or(path, json!("fallback"))?, expected.cloned().unwrap_or_else(|| json!("fallback")), "{path}");
	}
	for entry in fixture["environment"].as_array().ok_or("Missing environment cases")? {
		let reader = entry["reader"].as_str().ok_or("Missing reader")?;
		let values = entry["raw"].as_str().map(|raw| ("SETTING".to_owned(), raw.to_owned()));
		let env = super::Env::new(values.into_iter().collect());
		let result = match reader {
			"string" => Ok(env.string("SETTING").map(Value::String)),
			"required" => env.required("SETTING").map(|value| Some(Value::String(value))),
			"boolean" => env.boolean("SETTING").map(|value| value.map(Value::Bool)),
			"number" => env.number("SETTING").map(|value| value.map(|number| json!(number))),
			"integer" => env.integer_number("SETTING").map(|value| value.map(|number| json!(number))),
			"array" => Ok(env.array("SETTING").map(|values| json!(values))),
			"json" => env.json::<Value>("SETTING"),
			_ => return Err("Unrecognised environment reader".into()),
		};
		if entry["error"] == true {
			let error = result.expect_err("invalid environment value").to_string();
			assert!(error.contains("SETTING") && !error.contains("secret-config"), "{error}");
		} else {
			let actual = result?;
			let expected = entry.get("value");
			if matches!(reader, "number" | "integer") {
				assert_eq!(actual.as_ref().and_then(Value::as_f64), expected.and_then(Value::as_f64), "{entry}");
			} else {
				assert_eq!(actual.as_ref(), expected, "{entry}");
			}
		}
	}
	Ok(())
}
