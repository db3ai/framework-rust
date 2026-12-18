//! RFC 6238 primitives for the authenticator-app proof contract.

use data_encoding::BASE32_NOPAD;
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use rand::RngCore;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use super::AuthError;

const ENCODE_URI: &AsciiSet = &NON_ALPHANUMERIC
	.remove(b'-')
	.remove(b'_')
	.remove(b'.')
	.remove(b'~');

/// Generates the portable unpadded 160-bit authenticator seed.
pub(super) fn new_secret() -> Result<String, AuthError> {
	let mut bytes = Zeroizing::new([0_u8; 20]);
	rand::rngs::OsRng
		.try_fill_bytes(bytes.as_mut())
		.map_err(|_| AuthError::TwoFactorUnavailable)?;
	Ok(BASE32_NOPAD.encode(bytes.as_ref()))
}

/// Applies RFC 6238 dynamic truncation to the counter HMAC.
fn code(key: &[u8], step: i64) -> Option<String> {
	let mut mac = Hmac::<Sha1>::new_from_slice(key).ok()?;
	mac.update(&step.to_be_bytes());
	let digest = mac.finalize().into_bytes();
	let offset = usize::from(digest[19] & 15);
	let word = u32::from_be_bytes(digest.get(offset..offset + 4)?.try_into().ok()?);
	Some(format!("{:06}", (word & 0x7fff_ffff) % 1_000_000))
}

/// Calculates the six-digit authenticator code for a Base32 seed and 30-second step.
pub fn totp_code(secret: &str, step: i64) -> Result<String, AuthError> {
	let clean: String = secret
		.chars()
		.filter(|value| !value.is_whitespace() && *value != '=' && *value != '-')
		.map(|value| value.to_ascii_uppercase())
		.collect();
	let key = Zeroizing::new(
		BASE32_NOPAD
			.decode(clean.as_bytes())
			.map_err(|_| AuthError::InvalidInput)?,
	);
	if step < 0 || key.is_empty() {
		return Err(AuthError::InvalidInput);
	}
	code(&key, step).ok_or(AuthError::InvalidInput)
}

/// Checks the six digits with one step of drift and excludes previously used steps.
pub(super) fn match_totp(
	secret: &str,
	submitted: &str,
	after: Option<i64>,
	now_ms: i64,
) -> Option<i64> {
	let submitted: String = submitted
		.chars()
		.filter(|value| !value.is_whitespace())
		.collect();
	if submitted.len() != 6 || !submitted.bytes().all(|byte| byte.is_ascii_digit()) {
		return None;
	}
	let key = Zeroizing::new(BASE32_NOPAD.decode(secret.as_bytes()).ok()?);
	if key.len() != 20 {
		return None;
	}
	let current = now_ms.div_euclid(30_000);
	(current - 1..=current + 1).find(|step| {
		*step >= 0
			&& after.is_none_or(|last| *step > last)
			&& code(&key, *step)
				.is_some_and(|code| bool::from(code.as_bytes().ct_eq(submitted.as_bytes())))
	})
}

/// Supplies a scanner-ready authenticator address with the standard 30-second settings.
pub(super) fn uri(secret: &str, issuer: &str, account: &str) -> String {
	let label = format!("{issuer}:{account}");
	format!(
		"otpauth://totp/{}?secret={secret}&issuer={}&algorithm=SHA1&digits=6&period=30",
		utf8_percent_encode(&label, ENCODE_URI),
		utf8_percent_encode(issuer, ENCODE_URI)
	)
}

/// Issues ten independent 80-bit recovery codes and their persisted digests.
pub(super) fn recovery_codes() -> Result<(Vec<String>, Vec<String>), AuthError> {
	let mut codes = Vec::with_capacity(10);
	let mut hashes = Vec::with_capacity(10);
	for _ in 0..10 {
		let mut bytes = Zeroizing::new([0_u8; 10]);
		rand::rngs::OsRng
			.try_fill_bytes(bytes.as_mut())
			.map_err(|_| AuthError::TwoFactorUnavailable)?;
		let text = BASE32_NOPAD.encode(bytes.as_ref()).to_ascii_lowercase();
		let code = format!(
			"{}-{}-{}-{}",
			&text[..4],
			&text[4..8],
			&text[8..12],
			&text[12..]
		);
		hashes.push(recovery_hash(&code));
		codes.push(code);
	}
	Ok((codes, hashes))
}

/// Normalizes printable current and earlier recovery codes before hashing.
pub(super) fn recovery_hash(code: &str) -> String {
	let clean: String = code
		.chars()
		.filter(|value| !value.is_whitespace() && *value != '-')
		.flat_map(char::to_lowercase)
		.collect();
	hex::encode(Sha256::digest(clean.as_bytes()))
}
