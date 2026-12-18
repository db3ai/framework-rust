//! Application-selected storage for the Auth records that accompany an identity.

pub(super) const DEFAULT_SECOND_FACTORS: &str = "auth_two_factor";

/// Relations used for authentication records in the application's database.
///
/// Supply any alternative names before generating migrations or opening the
/// service. The application can extend these relations with its own columns.
#[derive(Clone, Debug)]
pub struct AuthTables {
	/// Provider links and password credentials.
	pub providers: String,
	/// Issued bearer sessions and their device metadata.
	pub sessions: String,
	/// Password recovery proofs and redemption state.
	pub password_resets: String,
	/// Encrypted authenticator state and recovery code digests.
	pub second_factors: String,
	/// Enrolled public passkey credentials and their revocation state.
	pub passkeys: String,
}

impl Default for AuthTables {
	/// Retains the established relations and migration SQL for existing applications.
	fn default() -> Self {
		Self {
			providers: "auth_providers".into(),
			sessions: "auth_tokens".into(),
			password_resets: "password_reset_tokens".into(),
			second_factors: DEFAULT_SECOND_FACTORS.into(),
			passkeys: "auth_passkeys".into(),
		}
	}
}

impl AuthTables {
	/// Lists every configured relation for binding validation.
	pub(super) fn names(&self) -> [&str; 5] {
		[&self.providers, &self.sessions, &self.password_resets, &self.second_factors, &self.passkeys]
	}
}
