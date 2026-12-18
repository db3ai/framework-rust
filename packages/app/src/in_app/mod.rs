//! Durable recipient-scoped inboxes with atomic acceptance and independent user state.

mod service;
mod types;
pub use service::{InApp, PendingAcceptance};
pub use types::*;

/// Safe inbox failures, with foreign and absent item IDs intentionally indistinguishable.
#[derive(Debug)]
pub enum InAppError {
	Invalid,
	Unauthenticated,
	Forbidden,
	Conflict,
	NotFound,
	Database(sqlx::Error),
}

impl std::fmt::Display for InAppError {
	/// Formats recipient-safe explanations without SQL, hashes or other account identities.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(match self {
			Self::Invalid => "invalid in-app message input",
			Self::Unauthenticated => "sign in to access your inbox",
			Self::Forbidden => "notification recipient or scope is unavailable",
			Self::Conflict => "this notification key already has different content",
			Self::NotFound => "inbox item not found",
			Self::Database(_) => "inbox persistence failed",
		})
	}
}

impl std::error::Error for InAppError {}
impl From<sqlx::Error> for InAppError {
	/// Preserves the trusted SQL cause without exposing it through public error text.
	fn from(error: sqlx::Error) -> Self {
		Self::Database(error)
	}
}

#[cfg(test)]
mod tests;
