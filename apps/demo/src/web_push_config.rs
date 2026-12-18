//! Builds the Notes push transport from environment-owned application configuration.

use db3_app::{mail::Mail, push::Options};
use db3_demo::{DemoApplication, DemoResult};

/// Shares the signing key, contact and trusted provider configuration across both release roles.
pub(super) async fn configure(
	app: &DemoApplication,
	origin: Option<&url::Url>,
	sender: Option<Mail>,
) -> DemoResult {
	let app_origin = origin
		.ok_or("Notes Web Push requires APP_ORIGIN")?
		.origin()
		.ascii_serialization();
	let subject = std::env::var("DB3_NOTES_PUSH_SUBJECT")
		.ok()
		.filter(|value| !value.is_empty());
	let hosts = std::env::var("DB3_NOTES_PUSH_HOSTS")
		.ok()
		.and_then(|value| {
			let hosts: Vec<_> = value
				.split(',')
				.map(str::trim)
				.filter(|host| !host.is_empty())
				.map(str::to_owned)
				.collect();
			(!hosts.is_empty()).then_some(hosts)
		});
	let certificate =
		match std::env::var_os("DB3_NOTES_PUSH_CA_FILE").filter(|value| !value.is_empty()) {
			Some(path) => Some(tokio::fs::read(path).await?),
			None => None,
		};
	app.configure_web_push(
		sender,
		Options {
			app_origin,
			subject,
			hosts,
		},
		certificate.as_deref(),
	)
}
