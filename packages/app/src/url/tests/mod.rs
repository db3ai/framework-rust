use std::collections::HashMap;

use super::{UrlError, UrlGenerator, UrlOptions};
use crate::config::Config;

/// Resolves links from a public URL without depending on the request host.
#[test]
fn generates_canonical_links() {
	let config = Config::new(HashMap::new());
	let generator = UrlGenerator::new(
		&UrlOptions {
			base_url: Some("https://example.com/app/".into()),
			local_port: None,
		},
		&config,
	)
	.unwrap();
	assert_eq!(generator.base_url(), "https://example.com/app");
	assert_eq!(
		generator.to("/auth/reset").unwrap(),
		"https://example.com/auth/reset"
	);
	assert_eq!(
		generator.to("notes").unwrap(),
		"https://example.com/app/notes"
	);
}

/// Rejects missing or unsafe schemes and accepts an explicit local port.
#[test]
fn validates_configuration() {
	let config = Config::new(HashMap::from([
		("APP_URL".into(), "".into()),
		("PUBLIC_APP_URL".into(), "".into()),
	]));
	assert!(matches!(
		UrlGenerator::new(&UrlOptions::default(), &config),
		Err(UrlError::MissingBaseUrl)
	));
	assert!(matches!(
		UrlGenerator::new(
			&UrlOptions {
				base_url: Some("file:///tmp/data".into()),
				..Default::default()
			},
			&config
		),
		Err(UrlError::InvalidScheme)
	));
	let generator = UrlGenerator::new(
		&UrlOptions {
			local_port: Some(3001),
			..Default::default()
		},
		&config,
	)
	.unwrap();
	assert_eq!(
		generator.to("/health").unwrap(),
		"http://localhost:3001/health"
	);
}
