//! Configures Google verification for Notes web launches.

use db3_app::auth::GoogleOptions;
use db3_demo::DemoResult;
use std::net::SocketAddr;

/// Reads trusted client IDs and permits fixture keys only on loopback web instances.
pub(super) fn options(
	origin: Option<&url::Url>,
	listener: SocketAddr,
) -> DemoResult<Option<GoogleOptions>> {
	let primary = std::env::var("GOOGLE_AUTH_CLIENT_ID").unwrap_or_default();
	let additional = std::env::var("GOOGLE_AUTH_CLIENT_IDS").unwrap_or_default();
	let ids: Vec<String> = std::iter::once(primary.as_str())
		.chain(additional.split(','))
		.map(str::trim)
		.filter(|value| !value.is_empty())
		.map(str::to_owned)
		.collect();
	let fixture = std::env::var("DB3_NOTES_GOOGLE_JWKS_URL").unwrap_or_default();
	let fixture = fixture.trim();
	if ids.is_empty() && fixture.is_empty() {
		return Ok(None);
	}
	let mut options = GoogleOptions {
		client_ids: ids,
		hosted_domain: std::env::var("GOOGLE_AUTH_HOSTED_DOMAIN").ok(),
		..Default::default()
	};
	if !fixture.is_empty() {
		let refused = "the Notes Google key fixture requires loopback app and provider addresses";
		let endpoint = url::Url::parse(fixture).map_err(|_| refused)?;
		if !listener.ip().is_loopback()
			|| !origin.is_none_or(super::loopback)
			|| !super::loopback(&endpoint)
		{
			return Err(refused.into());
		}
		options.jwks_url = fixture.into();
	}
	Ok(Some(options))
}
