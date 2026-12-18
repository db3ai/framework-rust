//! AES-256-GCM encryption using the established db3 text envelope.

use aes_gcm::aead::{AeadInPlace, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce, Tag};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use hkdf::Hkdf;
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::Sha256;
use zeroize::Zeroizing;

use super::SecurityError;

/// Central, immutable encryption service with an explicitly configured application key.
///
/// Keep one service per application and share it through `Arc<Security>` with fields.
/// Changing the key makes existing ciphertext unreadable; key rotation is a separate
/// migration operation and is never performed implicitly.
pub struct Security {
	key: Zeroizing<[u8; 32]>,
}

impl Security {
	/// Copies a validated raw AES-256 key into service-owned, zeroizing storage.
	pub fn new(key: [u8; 32]) -> Self {
		Self {
			key: Zeroizing::new(key),
		}
	}

	/// Resolves a `base64:` key or a trimmed UTF-8 key of exactly 32 bytes.
	pub fn from_key(input: &str) -> Result<Self, SecurityError> {
		let input = input.trim();
		let bytes = Zeroizing::new(match input.strip_prefix("base64:") {
			Some(encoded) => STANDARD
				.decode(encoded)
				.map_err(|_| SecurityError::InvalidKey)?,
			None => input.as_bytes().to_vec(),
		});
		let key: [u8; 32] = bytes
			.as_slice()
			.try_into()
			.map_err(|_| SecurityError::InvalidKey)?;
		Ok(Self::new(key))
	}

	/// Generates a fresh application key in the existing `APP_KEY` text format.
	pub fn generate_key() -> Result<String, SecurityError> {
		let mut key = Zeroizing::new([0_u8; 32]);
		OsRng
			.try_fill_bytes(key.as_mut())
			.map_err(|_| SecurityError::RandomUnavailable)?;
		Ok(format!("base64:{}", STANDARD.encode(key.as_ref())))
	}

	/// Derives 1 to 64 deterministic bytes for a trusted feature's distinct purpose.
	///
	/// Uses the established TypeScript HKDF-SHA256 key separation with no salt
	/// and a `db3:`-prefixed purpose. The caller should treat the result as secret.
	pub fn derive(&self, purpose: &str, length: usize) -> Result<Zeroizing<Vec<u8>>, SecurityError> {
		if purpose.trim().is_empty() || !(1..=64).contains(&length) {
			return Err(SecurityError::KeyPurpose);
		}
		let mut output = Zeroizing::new(vec![0; length]);
		Hkdf::<Sha256>::new(None, self.key.as_ref())
			.expand(format!("db3:{purpose}").as_bytes(), &mut output)
			.map_err(|_| SecurityError::KeyPurpose)?;
		Ok(output)
	}

	/// Encrypts bytes with a fresh nonce and authenticates caller-supplied ownership data.
	pub fn encrypt(
		&self,
		plaintext: &[u8],
		additional_data: &[u8],
	) -> Result<String, SecurityError> {
		let cipher =
			Aes256Gcm::new_from_slice(self.key.as_ref()).map_err(|_| SecurityError::InvalidKey)?;
		let mut iv = [0_u8; 12];
		OsRng
			.try_fill_bytes(&mut iv)
			.map_err(|_| SecurityError::RandomUnavailable)?;
		let mut ciphertext = plaintext.to_vec();
		let tag = cipher
			.encrypt_in_place_detached(Nonce::from_slice(&iv), additional_data, &mut ciphertext)
			.map_err(|_| SecurityError::Authentication)?;
		Ok(format!(
			"security:1:aes-256-gcm:{}:{}:{}",
			URL_SAFE_NO_PAD.encode(iv),
			URL_SAFE_NO_PAD.encode(tag),
			URL_SAFE_NO_PAD.encode(ciphertext)
		))
	}

	/// Authenticates and decrypts only the supported versioned AES-256-GCM envelope.
	pub fn decrypt(&self, payload: &str, additional_data: &[u8]) -> Result<Vec<u8>, SecurityError> {
		let parts: Vec<_> = payload.split(':').collect();
		if parts.len() != 6
			|| parts[0] != "security"
			|| parts[1] != "1"
			|| parts[2] != "aes-256-gcm"
		{
			return Err(SecurityError::InvalidPayload);
		}
		let iv = URL_SAFE_NO_PAD
			.decode(parts[3])
			.map_err(|_| SecurityError::InvalidPayload)?;
		let tag = URL_SAFE_NO_PAD
			.decode(parts[4])
			.map_err(|_| SecurityError::InvalidPayload)?;
		let mut plaintext = URL_SAFE_NO_PAD
			.decode(parts[5])
			.map_err(|_| SecurityError::InvalidPayload)?;
		if iv.len() != 12 || tag.len() != 16 {
			return Err(SecurityError::InvalidPayload);
		}
		let cipher =
			Aes256Gcm::new_from_slice(self.key.as_ref()).map_err(|_| SecurityError::InvalidKey)?;
		cipher
			.decrypt_in_place_detached(
				Nonce::from_slice(&iv),
				additional_data,
				&mut plaintext,
				Tag::from_slice(&tag),
			)
			.map_err(|_| SecurityError::Authentication)?;
		Ok(plaintext)
	}

	/// Serializes a decoded JSON value and encrypts its UTF-8 document.
	pub fn encrypt_json(
		&self,
		value: &serde_json::Value,
		additional_data: &[u8],
	) -> Result<String, SecurityError> {
		let serialized =
			Zeroizing::new(serde_json::to_vec(value).map_err(|_| SecurityError::InvalidJson)?);
		self.encrypt(&serialized, additional_data)
	}

	/// Decrypts a JSON document, rejecting invalid documents without echoing plaintext.
	pub fn decrypt_json(
		&self,
		payload: &str,
		additional_data: &[u8],
	) -> Result<serde_json::Value, SecurityError> {
		let plaintext = Zeroizing::new(self.decrypt(payload, additional_data)?);
		serde_json::from_slice(&plaintext).map_err(|_| SecurityError::InvalidJson)
	}
}
