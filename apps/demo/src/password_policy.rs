//! Sign-in configuration for the Notes reference application.

use std::{sync::Arc, time::Duration};

use db3_app::{
	auth::{
		Auth, AuthOptions, GoogleOptions, PasswordSuspensionPolicy, ProviderConfig,
		ProviderRegistry,
	},
	db::Database,
	security::ScryptPasswordHash,
};

use crate::DemoResult;

/// Declares the Notes login methods and applies explicit host password overrides.
pub(super) fn create_auth(
	database: Database,
	passwords: Arc<ScryptPasswordHash>,
	google: Option<GoogleOptions>,
) -> DemoResult<Auth> {
	let mut policy = PasswordSuspensionPolicy::default();
	if let Some(limit) = integer("AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS", 1, 1_000_000)? {
		policy.max_failed_attempts = limit;
	}
	if let Some(milliseconds) = integer("AUTH_PASSWORD_SUSPENSION_DURATION_MS", 1_000, 86_400_000)?
	{
		policy.duration = Duration::from_millis(milliseconds.into());
	}
	let options = AuthOptions::default();
	let model = crate::account_preferences::model(&options.identity_table)?;
	let mut providers =
		ProviderRegistry::from([("password".into(), ProviderConfig::Password(Some(policy)))]);
	if let Some(google) = google {
		providers.insert("google".into(), ProviderConfig::Google(google));
	}
	let auth = Auth::new(database, options, passwords)?
		.with_identity_model(model)?
		.with_provider_registry(providers)?;
	Ok(match reserved_admin_email() {
		Some(reserved) => auth.with_provider_registration_policy(move |email| email != reserved),
		None => auth,
	})
}

/// Loads the canonical host-managed address shared by the public registration paths.
pub(super) fn reserved_admin_email() -> Option<String> {
	std::env::var("APP_ADMIN_EMAIL")
		.ok()
		.map(|value| value.trim().to_lowercase())
		.filter(|value| !value.is_empty())
}

/// Reads a bounded integer independently of the locale or shell numeric format.
fn integer(name: &str, min: u32, max: u32) -> DemoResult<Option<u32>> {
	let value = std::env::var(name).unwrap_or_default();
	let value = value.trim();
	if value.is_empty() {
		return Ok(None);
	}
	value
		.parse::<u32>()
		.ok()
		.filter(|number| {
			value.bytes().all(|byte| byte.is_ascii_digit()) && (min..=max).contains(number)
		})
		.map(Some)
		.ok_or_else(|| format!("{name} must be an integer from {min} to {max}").into())
}
