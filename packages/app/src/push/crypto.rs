//! Encrypts and signs Web Push requests with the platform's crypto libraries.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes128Gcm, Nonce};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hkdf::Hkdf;
use p256::ecdsa::{signature::Signer, Signature, SigningKey};
use p256::elliptic_curve::sec1::ToEncodedPoint;
use p256::{ecdh, PublicKey, SecretKey};
use rand::{rngs::OsRng, RngCore};
use sha2::Sha256;
use zeroize::Zeroizing;

use super::PushError;

pub(super) const PAYLOAD_BYTES: usize = 3993;

/// The application's stable signing identity and the public key sent to browsers.
pub(super) struct Vapid {
	private: SigningKey,
	pub(super) public: String,
}

impl Vapid {
	/// Parses an app-derived P-256 signing key with the portable invalid-scalar retry.
	pub(super) fn from_seed(seed: &[u8]) -> Result<Self, PushError> {
		let mut attempt = SigningKey::from_slice(seed);
		let mut round = 0;
		while attempt.is_err() {
			let mut scalar = Zeroizing::new([0_u8; 32]);
			Hkdf::<Sha256>::new(None, seed)
				.expand(
					format!("db3 vapid retry {round}").as_bytes(),
					&mut scalar[..],
				)
				.map_err(|_| PushError::Crypto)?;
			attempt = SigningKey::from_slice(&scalar[..]);
			round += 1;
		}
		let private = attempt.map_err(|_| PushError::Crypto)?;
		let public =
			URL_SAFE_NO_PAD.encode(private.verifying_key().to_encoded_point(false).as_bytes());
		Ok(Self { private, public })
	}

	/// Signs a twelve-hour RFC 8292 assertion for one push endpoint origin.
	pub(super) fn authorization(&self, audience: &str, subject: &str, now: i64) -> String {
		let header = URL_SAFE_NO_PAD.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
		let claims = URL_SAFE_NO_PAD.encode(
			serde_json::json!({"aud":audience, "exp":now + 12 * 3600, "sub":subject}).to_string(),
		);
		let unsigned = format!("{header}.{claims}");
		let signature: Signature = self.private.sign(unsigned.as_bytes());
		format!(
			"vapid t={unsigned}.{}, k={}",
			URL_SAFE_NO_PAD.encode(signature.to_bytes()),
			self.public
		)
	}
}

/// Encrypts one notification with new key material for each device.
pub(super) fn encrypt(
	payload: &[u8],
	receiver: &PublicKey,
	auth: &[u8],
) -> Result<Vec<u8>, PushError> {
	let mut random = OsRng;
	let sender = SecretKey::random(&mut random);
	let mut salt = [0_u8; 16];
	random
		.try_fill_bytes(&mut salt)
		.map_err(|_| PushError::Crypto)?;
	seal(payload, receiver, auth, &sender, salt)
}

/// Builds one final RFC 8291 record and its RFC 8188 content-coding header.
pub(super) fn seal(
	payload: &[u8],
	receiver: &PublicKey,
	auth: &[u8],
	sender: &SecretKey,
	salt: [u8; 16],
) -> Result<Vec<u8>, PushError> {
	if payload.len() > PAYLOAD_BYTES || auth.len() != 16 {
		return Err(PushError::Invalid);
	}
	let sender_public = sender.public_key().to_encoded_point(false);
	let receiver_public = receiver.to_encoded_point(false);
	let shared = ecdh::diffie_hellman(sender.to_nonzero_scalar(), receiver.as_affine());
	let mut info = b"WebPush: info\0".to_vec();
	info.extend_from_slice(receiver_public.as_bytes());
	info.extend_from_slice(sender_public.as_bytes());
	let mut input_key = Zeroizing::new([0_u8; 32]);
	Hkdf::<Sha256>::new(Some(auth), shared.raw_secret_bytes())
		.expand(&info, &mut input_key[..])
		.map_err(|_| PushError::Crypto)?;
	let derive = Hkdf::<Sha256>::new(Some(&salt), &input_key[..]);
	let mut key = Zeroizing::new([0_u8; 16]);
	derive
		.expand(b"Content-Encoding: aes128gcm\0", &mut key[..])
		.map_err(|_| PushError::Crypto)?;
	let mut nonce = [0_u8; 12];
	derive
		.expand(b"Content-Encoding: nonce\0", &mut nonce)
		.map_err(|_| PushError::Crypto)?;
	let cipher = Aes128Gcm::new_from_slice(&key[..]).map_err(|_| PushError::Crypto)?;
	let mut record = Zeroizing::new(payload.to_vec());
	record.push(2);
	let encrypted = cipher
		.encrypt(&Nonce::from(nonce), record.as_slice())
		.map_err(|_| PushError::Crypto)?;
	let mut body = Vec::with_capacity(21 + sender_public.as_bytes().len() + encrypted.len());
	body.extend_from_slice(&salt);
	body.extend_from_slice(&4096_u32.to_be_bytes());
	body.push(65);
	body.extend_from_slice(sender_public.as_bytes());
	body.extend_from_slice(&encrypted);
	Ok(body)
}
