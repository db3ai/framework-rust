//! Accounts, verified providers, revocable bearer sessions and atomic password recovery.

mod identity_model;
mod session_model;
mod persistence_tables;
mod provider_config;
mod provider_model;
mod providers;
mod service;
mod session_metadata;
mod totp;
mod types;

pub use identity_model::IdentityModel;
pub use session_model::SessionModel;
pub use persistence_tables::AuthTables;
pub use provider_config::{PasswordSuspensionPolicy, ProviderConfig, ProviderRegistry};
pub use provider_model::ProviderModel;
pub use service::password_reset_model::PasswordResetModel;
pub use service::two_factor_model::TwoFactorModel;
pub use providers::{AuthProvider, GoogleAuthProvider, GoogleOptions, ProviderFuture};
pub use service::merge::{MergeSessions, MergeUsersOptions, MoveAccountData};
pub(crate) use service::{bind_empty_auth_stream, run_empty_auth_scope};
pub use service::{Auth, AuthBoundStream};
#[cfg(feature = "passkeys")]
pub use service::passkeys::{PasskeyCeremony, PasskeyProof, PasskeySettings};
#[cfg(feature = "passkeys")]
pub use service::passkey_records::PasskeySummary;
pub use session_metadata::{UserAgentDescription, describe_user_agent, request_location, session_label};
pub use totp::totp_code;
pub use types::*;

/// Safe authentication failures; token/password values are never retained in messages.
#[derive(Debug)]
pub enum AuthError {
	InvalidInput,
	IdentityExists,
	/// A verified external subject is bound to an existing account.
	/// Hosts use the identifier for fresh source proof and keep it out of public responses.
	ProviderLinked {
		/// Name of the verified external provider.
		provider: String,
		/// Subject within the external provider.
		provider_user_id: String,
		/// Account whose sign-in currently owns the subject.
		user_id: String,
	},
	ProviderUnavailable,
	LastProvider,
	Unauthenticated,
	SessionStale,
	/// The application cannot move a resource while work is still active on the source.
	MergeBusy,
	TwoFactorRequired(TwoFactorChallenge),
	TwoFactorCode,
	TwoFactorExpired,
	TwoFactorLimited,
	TwoFactorUnavailable,
	TwoFactorEnabled,
	/// A passkey prompt or credential was refused.
	Passkey,
	/// This application has no configured passkey verifier.
	PasskeysUnavailable,
	Suspended { transition: Option<Suspension> },
	ProviderVerification,
	Database(sqlx::Error),
	Password,
}

impl std::fmt::Display for AuthError {
	/// Produces a safe public explanation without credentials or SQL details.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(match self {
			Self::InvalidInput => "invalid authentication input",
			Self::IdentityExists => "an account or provider identity already exists",
			Self::ProviderLinked { .. } => "sign-in provider is already connected",
			Self::ProviderUnavailable => "authentication provider is unavailable",
			Self::LastProvider => "the last sign-in provider cannot be removed",
			Self::Unauthenticated => "authentication is required",
			Self::SessionStale => "sign in again to manage sign-in providers",
			Self::MergeBusy => "account data is in use",
			Self::TwoFactorRequired(_) => "Enter the code from your authenticator app.",
			Self::TwoFactorCode => "That code is not right. Try the newest code from your authenticator app.",
			Self::TwoFactorExpired => "This sign-in has expired. Sign in again.",
			Self::TwoFactorLimited => "Too many two-factor attempts. Try again later.",
			Self::TwoFactorUnavailable => "Two-factor sign-in is unavailable.",
			Self::TwoFactorEnabled => "Two-factor sign-in is already on.",
			Self::Passkey => "That passkey did not work. Try again.",
			Self::PasskeysUnavailable => "Passkeys are not set up for this app.",
			Self::Suspended { .. } => {
				"Too many sign-in attempts. Try again later or use password recovery."
			}
			Self::ProviderVerification => "provider verification could not complete",
			Self::Database(_) => "authentication persistence failed",
			Self::Password => "password processing failed",
		})
	}
}

impl std::error::Error for AuthError {
	/// Returns the original database failure to trusted diagnostics.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Database(error) => Some(error),
			_ => None,
		}
	}
}

impl From<sqlx::Error> for AuthError {
	/// Maps duplicate identities to a stable domain refusal and preserves other SQL causes.
	fn from(error: sqlx::Error) -> Self {
		if error
			.as_database_error()
			.is_some_and(|error| error.is_unique_violation())
		{
			Self::IdentityExists
		} else {
			Self::Database(error)
		}
	}
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "tests/totp_contract.rs"]
mod totp_contract;
