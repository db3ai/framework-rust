//! Cryptographic wire compatibility with the other framework editions.

mod fixture;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use p256::ecdsa::{signature::Verifier, Signature, VerifyingKey};
use p256::{PublicKey, SecretKey};
use serde_json::{json, Value};

use super::{crypto, Message};
use crate::security::Security;
use fixture::{bytes, load, string};

/// Checks the stable app identifier, verifiable JWT claims and portable encrypted record.
#[test]
#[ignore = "requires the shared Web Push contract fixture"]
fn shared_web_push_crypto_contract() {
	let fixture = load();
	let security = Security::from_key(string(&fixture, "applicationKey")).unwrap();
	let key = crypto::Vapid::from_seed(&security.derive("push.vapid", 32).unwrap()).unwrap();
	assert_eq!(key.public, string(&fixture, "publicKey"));
	assert_eq!(
		crypto::Vapid::from_seed(&[0; 32]).unwrap().public,
		string(&fixture, "zeroSeedPublicKey")
	);
	let audience = format!("https://{}", string(&fixture, "providerHost"));
	let subject = string(&fixture, "subject");
	let header = key.authorization(&audience, subject, 1700000000);
	let (jwt, public) = header
		.strip_prefix("vapid t=")
		.unwrap()
		.split_once(", k=")
		.unwrap();
	assert_eq!(public, key.public);
	let parts: Vec<_> = jwt.split('.').collect();
	assert_eq!(parts.len(), 3);
	let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
	assert_eq!(
		claims,
		json!({"aud": audience, "sub": subject, "exp": 1700043200})
	);
	let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(parts[2]).unwrap()).unwrap();
	let verifier = VerifyingKey::from_sec1_bytes(&bytes(&fixture, "publicKey")).unwrap();
	assert!(verifier
		.verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
		.is_ok());

	let message: Message = serde_json::from_value(fixture["message"].clone()).unwrap();
	let receiver = PublicKey::from_sec1_bytes(&bytes(&fixture, "receiverPublic")).unwrap();
	let sender = SecretKey::from_slice(&bytes(&fixture, "senderPrivate")).unwrap();
	let wire = crypto::seal(
		&serde_json::to_vec(&message).unwrap(),
		&receiver,
		&bytes(&fixture, "auth"),
		&sender,
		bytes(&fixture, "salt").try_into().unwrap(),
	)
	.unwrap();
	assert_eq!(wire, bytes(&fixture, "wire"));
}
