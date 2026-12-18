//! Authenticated application encryption and bounded password hashing providers.
//!
//! Ciphertext and password hashes preserve db3's existing TypeScript wire formats.
//! Keys and plaintext are never included in diagnostic errors or derived `Debug`.

mod app_key;
mod encryption;
mod password;

pub use app_key::{ensure_app_key, read_app_key};
pub use encryption::Security;
pub use password::{PasswordHash, PasswordHashFuture, ScryptOptions, ScryptPasswordHash};

/// Checks a high-entropy service token against its lowercase hexadecimal SHA-256 digest.
pub fn verify_token_digest(token: &str, digest: &str) -> bool {
	use sha2::{Digest, Sha256};
	use subtle::ConstantTimeEq;

	let supplied = format!("{:x}", Sha256::digest(token.as_bytes()));
	bool::from(supplied.as_bytes().ct_eq(digest.as_bytes()))
}

/// A safe error category that never embeds keys, passwords, or encrypted values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SecurityError {
	/// Application key material is absent, malformed, or not exactly 32 bytes.
	InvalidKey,
	/// Key derivation needs a nonempty purpose and a length from 1 through 64 bytes.
	KeyPurpose,
	/// The versioned ciphertext envelope is malformed or unsupported.
	InvalidPayload,
	/// The key, ciphertext, or authenticated ownership context did not match.
	Authentication,
	/// A decrypted payload did not contain valid JSON.
	InvalidJson,
	/// Password parameters exceed the provider's supported resource bounds.
	PasswordParameters,
	/// A password derivation task could not complete.
	PasswordTask,
	/// The operating system could not supply cryptographic randomness.
	RandomUnavailable,
}

impl std::fmt::Display for SecurityError {
	/// Formats an operational explanation without protected input data.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter.write_str(match self {
			Self::InvalidKey => "application security requires a valid 32-byte key",
			Self::KeyPurpose => "key derivation requires a purpose and 1 to 64 bytes",
			Self::InvalidPayload => "encrypted payload format is malformed or unsupported",
			Self::Authentication => "encrypted payload authentication failed",
			Self::InvalidJson => "decrypted payload is not valid JSON",
			Self::PasswordParameters => "password hashing parameters exceed supported limits",
			Self::PasswordTask => "password derivation could not complete",
			Self::RandomUnavailable => "cryptographic randomness is unavailable",
		})
	}
}

impl std::error::Error for SecurityError {}

#[cfg(test)]
mod tests;
