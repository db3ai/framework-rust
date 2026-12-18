//! Typed public account, provider and revocable-session contracts.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Opaque proof of an accepted first factor. Debug output omits the challenge.
pub struct TwoFactorChallenge(pub String);

impl std::fmt::Debug for TwoFactorChallenge {
	/// Keeps the browser challenge out of diagnostic records.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str("TwoFactorChallenge")
	}
}

/// Private enrollment material for connecting an authenticator app.
#[derive(Serialize)]
pub struct TwoFactorSetup {
	pub secret: String,
	pub uri: String,
}

/// Safe status for the account's settings page.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TwoFactorStatus {
	pub enabled: bool,
	pub recovery_codes_left: usize,
}

/// A safe account projection without credentials or session secrets.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
	pub id: String,
	pub name: String,
	pub email: String,
	pub email_verified_at: Option<i64>,
	pub avatar_url: Option<String>,
}

/// A verified provider proof, never a request claiming an arbitrary account ID.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderProfile {
	pub provider: String,
	pub provider_user_id: String,
	pub email: Option<String>,
	pub email_verified_at: Option<i64>,
	pub name: Option<String>,
	pub avatar_url: Option<String>,
	pub label: Option<String>,
	pub profile: Option<Value>,
}

/// Settings-safe provider metadata omitting identifiers, raw profiles and password hashes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSummary {
	pub id: String,
	pub provider: String,
	pub label: Option<String>,
	pub email: Option<String>,
	pub avatar_url: Option<String>,
}

/// Account-owned session information omitting token hashes and raw user agents.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Session {
	pub id: String,
	pub name: Option<String>,
	pub ip_address: Option<String>,
	pub browser: Option<String>,
	pub operating_system: Option<String>,
	pub device: Option<String>,
	pub location: Option<String>,
	pub expires_at: Option<i64>,
	pub last_used_at: Option<i64>,
	pub created_at: i64,
}

/// Portable account settings projection, with UTC dates in the framework's HTTP format.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionData {
	pub id: String,
	pub name: Option<String>,
	pub ip_address: Option<String>,
	pub browser: Option<String>,
	pub operating_system: Option<String>,
	pub device: Option<String>,
	pub label: String,
	pub location: Option<String>,
	pub expires_at: Option<String>,
	pub last_used_at: Option<String>,
	pub created_at: Option<String>,
}

impl Session {
	/// Projects session details without including the credential digest or raw user agent.
	pub fn to_session_data(&self) -> SessionData {
		SessionData {
			id: self.id.clone(),
			name: self.name.clone(),
			ip_address: self.ip_address.clone(),
			browser: self.browser.clone(),
			operating_system: self.operating_system.clone(),
			device: self.device.clone(),
			label: super::session_label(self.name.as_deref(), self.browser.as_deref(), self.operating_system.as_deref(), self.device.as_deref()),
			location: self.location.clone(),
			expires_at: self.expires_at.and_then(session_timestamp),
			last_used_at: self.last_used_at.and_then(session_timestamp),
			created_at: session_timestamp(self.created_at),
		}
	}
}

/// Formats a stored timestamp in UTC with millisecond precision.
fn session_timestamp(milliseconds: i64) -> Option<String> {
	chrono::DateTime::from_timestamp_millis(milliseconds).map(|stamp| stamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// Explicit bearer-session options; None expiry creates a non-expiring session.
#[derive(Clone)]
pub struct TokenOptions {
	pub expires_in: Option<std::time::Duration>,
	pub name: Option<String>,
	pub ip_address: Option<String>,
	pub user_agent: Option<String>,
	pub browser: Option<String>,
	pub operating_system: Option<String>,
	pub device: Option<String>,
	pub location: Option<String>,
}

impl Default for TokenOptions {
	/// Uses the reference's thirty-day bearer lifetime.
	fn default() -> Self {
		Self {
			expires_in: Some(std::time::Duration::from_secs(30 * 24 * 60 * 60)),
			name: None,
			ip_address: None,
			user_agent: None,
			browser: None,
			operating_system: None,
			device: None,
			location: None,
		}
	}
}

/// A bearer secret returned once to the caller; deliberately has no Debug implementation.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedToken {
	/// Trusted insertion fact for application lifecycle hooks; omitted from bearer exchange JSON.
	#[serde(skip)]
	pub created_user: bool,
	pub token: String,
	pub expires_at: Option<i64>,
	pub user: Identity,
	pub session_id: String,
	pub new_device: bool,
}

/// A single-use password-recovery secret, deliberately excluded from Debug output.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedReset {
	pub token: String,
	pub expires_at: i64,
	pub user: Identity,
}

/// Lifetime policy for one recovery proof, independent of bearer session expiry.
#[derive(Clone, Copy, Debug, Default)]
pub enum PasswordResetExpiry {
	/// Uses the host's configured recovery lifetime.
	#[default]
	Default,
	/// Uses a fixed UTC deadline.
	Deadline(chrono::DateTime<chrono::Utc>),
	/// Uses a duration from issuance. Zero expires immediately.
	Lifetime(chrono::TimeDelta),
}

/// Trusted transition identifiers for a newly committed suspension occurrence.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Suspension {
	pub attempt_id: String,
	pub suspension_id: String,
}

/// Private password attempt state for trusted application recovery jobs.
#[derive(Debug, Clone)]
pub struct PasswordLoginAttempt {
	/// Stable ID of the normalized identity's attempt row.
	pub id: String,
	/// Normalized identity, when populated on the row.
	pub identity: Option<String>,
	/// Consecutive rejected password proofs.
	pub failed_attempts: u32,
	/// UTC Unix milliseconds when the latest suspension began.
	pub suspended_at: Option<i64>,
	/// Current opaque event ID, cleared by verified recovery or expiry processing.
	pub suspension_id: Option<String>,
}

/// Authentication configuration, with explicit persistence and suspension policy.
#[derive(Clone)]
pub struct AuthOptions {
	pub identity_table: String,
	pub min_password_length: usize,
	pub max_failed_attempts: Option<u32>,
	pub reset_lifetime: std::time::Duration,
}

impl Default for AuthOptions {
	/// Supplies default identity ownership and the built-in password suspension threshold.
	fn default() -> Self {
		Self {
			identity_table: "users".into(),
			min_password_length: 12,
			max_failed_attempts: Some(super::PasswordSuspensionPolicy::default().max_failed_attempts),
			reset_lifetime: std::time::Duration::from_secs(3600),
		}
	}
}
