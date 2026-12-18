//! Startup declarations for the host's enabled sign-in mechanisms.

use super::{AuthProvider, GoogleOptions};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Maps an application's durable sign-in namespace to its startup configuration.
pub type ProviderRegistry = BTreeMap<String, ProviderConfig>;

/// Selects the behavior of one configured sign-in mechanism.
#[derive(Clone)]
pub enum ProviderConfig {
	/// Enables the built-in password method with the current host policy.
	Enabled,
	/// Omits the method while preserving saved accounts, links and sessions.
	Disabled,
	/// Sets a password suspension policy. None disables failure tracking.
	Password(Option<PasswordSuspensionPolicy>),
	/// Builds a Google verifier for the host's accepted audiences.
	Google(GoogleOptions),
	/// Uses an application-owned proof verifier.
	Driver(Arc<dyn AuthProvider>),
}

/// Bounded failed-password policy for the built-in sign-in method.
#[derive(Clone)]
pub struct PasswordSuspensionPolicy {
	/// Number of consecutive failures permitted before suspension.
	pub max_failed_attempts: u32,
	/// Cooldown before the submitted identity may attempt another password proof.
	pub duration: Duration,
}

impl Default for PasswordSuspensionPolicy {
	/// Uses the built-in 20-failure threshold and 15-minute cooldown.
	fn default() -> Self {
		Self {
			max_failed_attempts: 20,
			duration: Duration::from_secs(15 * 60),
		}
	}
}
