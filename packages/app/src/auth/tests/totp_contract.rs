use super::totp_code;
use serde_json::Value;

/// Checks the shared RFC 6238 authenticator vectors against the Rust API.
#[test]
#[ignore = "requires the shared contract directory"]
fn shared_totp_contract() {
	let root = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("contract directory"),
	);
	let fixture: Value =
		serde_json::from_slice(&std::fs::read(root.join("fixtures/two-factor-v1.json")).unwrap())
			.unwrap();
	let authenticator = &fixture["authenticator"];
	for vector in authenticator["vectors"].as_array().unwrap() {
		let step =
			vector["seconds"].as_i64().unwrap() / authenticator["stepSeconds"].as_i64().unwrap();
		assert_eq!(
			totp_code(authenticator["secret"].as_str().unwrap(), step).unwrap(),
			vector["code"].as_str().unwrap()
		);
	}
}
