//! Canonical links exercised through the public API in both source and installed projects.

use std::collections::HashMap;

use db3_app::config::Env;
use db3_app::url::{UrlError, UrlGenerator, UrlOptions};
use serde_json::Value;

/// Exercises canonical settings and reference resolution alongside the other editions.
#[test]
#[ignore = "requires the shared contract directory"]
fn shared_application_url_contract() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
	let root = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").ok_or("Set DB3_CONTRACTS_DIR")?,
	);
	let fixture: Value = serde_json::from_reader(std::fs::File::open(
		root.join("fixtures/application-url-v1.json"),
	)?)?;
	assert_eq!(fixture["version"], 1);
	for case in fixture["cases"].as_array().ok_or("Missing URL cases")? {
		let env = match case.get("environment") {
			Some(values) => Env::new(serde_json::from_value(values.clone())?),
			None => Env::new(HashMap::new()),
		};
		let config = &case["options"];
		let port = config
			.get("localPort")
			.cloned()
			.map(serde_json::from_value::<u16>);
		let result = match port.transpose() {
			Ok(local_port) => UrlGenerator::from_env(
				&UrlOptions {
					base_url: config["baseUrl"].as_str().map(str::to_owned),
					local_port,
				},
				&env,
			),
			Err(_) => Err(UrlError::InvalidLocalPort),
		};
		let name = case["name"].as_str().unwrap_or("URL case");
		if let Some(expected) = case["error"].as_str() {
			let error = match expected {
				"missing" => UrlError::MissingBaseUrl,
				"base" => UrlError::InvalidBaseUrl,
				"scheme" => UrlError::InvalidScheme,
				"port" => UrlError::InvalidLocalPort,
				_ => return Err("Unknown expected URL error".into()),
			};
			assert_eq!(result.err(), Some(error), "{name}");
			continue;
		}
		let links = result?;
		assert_eq!(Some(links.base_url()), case["base"].as_str(), "{name}");
		for link in case["links"].as_array().into_iter().flatten() {
			let reference = link["reference"].as_str().ok_or("Missing reference")?;
			let resolved = links.to(reference);
			if link["invalid"] == true {
				assert!(resolved.is_err(), "{name}: {reference}");
			} else {
				assert_eq!(
					Some(resolved?.as_str()),
					link["value"].as_str(),
					"{name}: {reference}"
				);
			}
		}
	}
	Ok(())
}
