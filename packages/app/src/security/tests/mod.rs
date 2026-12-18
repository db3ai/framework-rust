//! Compatibility and failure-boundary tests for application cryptographic providers.

use serde_json::json;

use super::{ScryptOptions, ScryptPasswordHash, Security, SecurityError};

/// Decrypts a fixture generated independently by Node's `crypto` implementation.
#[test]
fn reads_existing_node_ciphertext_and_authenticates_context() {
	let security = Security::new([7; 32]);
	let payload = "security:1:aes-256-gcm:AAECAwQFBgcICQoL:ppKdqZH2n6gEijYlN05VRg:Y6OdH3Zst2tNkIP1miwZiIQRwuFzBxkTOuwG1O-1AWC6TXyW5bpUgA";
	assert_eq!(
		security
			.decrypt_json(payload, b"accounts:credentials")
			.unwrap(),
		json!({"token":"fixture-token","enabled":true})
	);
	assert_eq!(
		security.decrypt_json(payload, b"accounts:other"),
		Err(SecurityError::Authentication)
	);
	assert_eq!(
		Security::new([8; 32]).decrypt_json(payload, b"accounts:credentials"),
		Err(SecurityError::Authentication)
	);
}

/// Fresh nonces prevent deterministic ciphertext and tampering is always detected.
#[test]
fn encryption_is_randomized_and_tamper_evident() {
	let security = Security::new([7; 32]);
	let first = security
		.encrypt(b"provider credential", b"account:secret")
		.unwrap();
	let second = security
		.encrypt(b"provider credential", b"account:secret")
		.unwrap();
	assert_ne!(first, second);
	assert_eq!(
		security.decrypt(&first, b"account:secret").unwrap(),
		b"provider credential"
	);
	let mut parts: Vec<_> = first.split(':').map(str::to_owned).collect();
	let replacement = if parts[5].starts_with('A') { "B" } else { "A" };
	parts[5].replace_range(0..1, replacement);
	assert!(security
		.decrypt(&parts.join(":"), b"account:secret")
		.is_err());
	assert!(
		!format!("{}", security.decrypt("not ciphertext", b"").unwrap_err())
			.contains("not ciphertext")
	);
}

/// Encoded keys round-trip while invalid lengths and envelopes are rejected safely.
#[test]
fn validates_keys_and_envelopes_without_secret_diagnostics() {
	let encoded = Security::generate_key().unwrap();
	assert!(encoded.starts_with("base64:"));
	let security = Security::from_key(&encoded).unwrap();
	let cipher = security.encrypt_json(&json!(null), b"").unwrap();
	assert_eq!(security.decrypt_json(&cipher, b"").unwrap(), json!(null));
	assert!(Security::from_key("bad key").is_err());
	assert!(Security::from_key("base64:bad").is_err());
	for payload in [
		"",
		"security:2:aes-256-gcm:x:x:x",
		"security:1:aes-256-gcm:x:x:x",
		"security:1:aes-128-gcm:x:x:x",
	] {
		assert!(security.decrypt(payload, b"").is_err());
	}
}

/// TypeScript and Go run the same portable compatibility fixture.
#[tokio::test]
#[ignore = "run as part of the shared contract suite"]
async fn shared_security_contract() {
	let directory = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("DB3_CONTRACTS_DIR is required"),
	);
	let fixture: serde_json::Value = serde_json::from_slice(
		&std::fs::read(directory.join("fixtures/security-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	let password = &fixture["password"];
	let hashes = ScryptPasswordHash::default();
	let encoded = password["encoded"].as_str().unwrap();
	assert!(hashes.verify(password["valid"].as_str().unwrap(), encoded).await.unwrap());
	assert!(!hashes.verify(password["invalid"].as_str().unwrap(), encoded).await.unwrap());

	let encryption = &fixture["encryption"];
	let key = hex::decode(encryption["keyHex"].as_str().unwrap()).unwrap();
	let crypto = Security::new(key.try_into().unwrap());
	let encoded = encryption["encoded"].as_str().unwrap();
	let context = encryption["context"].as_str().unwrap().as_bytes();
	assert_eq!(crypto.decrypt_json(encoded, context).unwrap(), encryption["expected"]);
	assert_eq!(
		crypto.decrypt_json(encoded, encryption["wrongContext"].as_str().unwrap().as_bytes()),
		Err(SecurityError::Authentication),
	);
	assert_eq!(
		hex::encode(crypto.derive(encryption["derivationPurpose"].as_str().unwrap(), 32).unwrap().as_slice()),
		encryption["derivedKeyHex"].as_str().unwrap(),
	);
}

/// Derivation is stable for a purpose and separates different purposes.
#[test]
fn derives_distinct_feature_keys_and_validates_parameters() {
	let crypto = Security::new([7; 32]);
	assert_eq!(crypto.derive("signing", 32).unwrap().len(), 32);
	assert_ne!(crypto.derive("signing", 32).unwrap(), crypto.derive("other", 32).unwrap());
	assert_eq!(crypto.derive(" ", 32), Err(SecurityError::KeyPurpose));
	assert_eq!(crypto.derive("signing", 65), Err(SecurityError::KeyPurpose));
}

/// Verifies a real Node scrypt fixture, preserving the legacy hexadecimal text salt.
#[tokio::test]
async fn verifies_node_password_hash_and_rejects_wrong_password() {
	let provider = ScryptPasswordHash::default();
	let encoded = "scrypt$1$16384$8$1$64$000102030405060708090a0b0c0d0e0f$2d05cd998694307d09324d39091e7dc45d610b22758eed53785ff7350464575493564fea574b76976b7c97ba84a602b4c3cabfc988f8a9dec764aaf978f40d72";
	assert!(provider
		.verify("correct horse battery staple", encoded)
		.await
		.unwrap());
	assert!(!provider
		.verify("incorrect password", encoded)
		.await
		.unwrap());
}

/// New hashes use independent salts and malformed costs do not enter the CPU pool.
#[tokio::test]
async fn hashes_unique_salts_and_bounds_untrusted_parameters() {
	let provider = ScryptPasswordHash::new(ScryptOptions {
		cost: 1024,
		..ScryptOptions::default()
	})
	.unwrap();
	let first = provider.hash("long test password").await.unwrap();
	let second = provider.hash("long test password").await.unwrap();
	assert_ne!(first, second);
	assert!(provider.verify("long test password", &first).await.unwrap());
	for encoded in [
		"invalid",
		"scrypt$1$4294967295$8$1$64$00$00",
		"scrypt$1$1073741824$8$1$64$00$00",
		"scrypt$1$16384$8$1$999999999$00$00",
	] {
		assert!(!provider.verify("password", encoded).await.unwrap());
	}
	assert!(ScryptPasswordHash::new(ScryptOptions {
		cost: 3,
		..ScryptOptions::default()
	})
	.is_err());
}
