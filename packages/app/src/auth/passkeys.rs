//! Discoverable WebAuthn ceremonies and atomic issuance of ordinary account sessions.

use std::{net::IpAddr, sync::Arc, time::Duration};

use chrono::Utc;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use webauthn_rs::prelude::{
	Credential, DiscoverableAuthentication, PasskeyRegistration, PublicKeyCredential,
	RegisterPublicKeyCredential, Uuid, Webauthn, WebauthnBuilder,
};

use super::{
	passkey_records::{passkey_label, PasskeySummary},
	Auth, AuthError, Identity, IssuedToken, TokenOptions,
};
use crate::security::Security;

const CEREMONY_LIFETIME: Duration = Duration::from_secs(5 * 60);
const REGISTER_CONTEXT: &[u8] = b"auth:passkey-register";
const SIGN_IN_CONTEXT: &[u8] = b"auth:passkey-sign-in";

/// Display name and exact browser origin of the application's relying party.
pub struct PasskeySettings {
	pub name: String,
	pub origin: String,
}

/// Public options and the sealed state that the browser returns after its prompt.
#[derive(Serialize)]
pub struct PasskeyCeremony {
	pub options: Value,
	pub state: String,
}

/// The browser's WebAuthn response and its matching opaque state.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PasskeyProof {
	pub state: String,
	pub response: Value,
}

pub(super) struct Passkeys {
	library: Webauthn,
	origin: String,
	security: Arc<Security>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Sealed<T> {
	ceremony: T,
	issued_at: i64,
	origin: String,
	account: Option<String>,
}

impl Auth {
	/// Enables passkeys once with the application's persistent key and exact relying party.
	pub fn set_passkey_security(
		&self,
		settings: PasskeySettings,
		security: Arc<Security>,
	) -> Result<(), AuthError> {
		let origin = url::Url::parse(&settings.origin).map_err(|_| AuthError::InvalidInput)?;
		let host = origin.host_str().ok_or(AuthError::InvalidInput)?;
		let loopback = host == "localhost"
			|| host
				.trim_matches(['[', ']'])
				.parse::<IpAddr>()
				.is_ok_and(|ip| ip.is_loopback());
		if settings.name.trim().is_empty()
			|| origin.origin().ascii_serialization() != settings.origin
			|| (origin.scheme() != "https" && !(origin.scheme() == "http" && loopback))
		{
			return Err(AuthError::InvalidInput);
		}
		let library = WebauthnBuilder::new(host, &origin)
			.map_err(|_| AuthError::InvalidInput)?
			.rp_name(&settings.name)
			.timeout(CEREMONY_LIFETIME)
			.build()
			.map_err(|_| AuthError::InvalidInput)?;
		self.passkeys
			.set(Passkeys {
				library,
				origin: settings.origin,
				security,
			})
			.map_err(|_| AuthError::InvalidInput)
	}

	/// Reports whether the host configured an origin and key for passkey ceremonies.
	pub fn passkeys_enabled(&self) -> bool {
		self.passkeys.get().is_some()
	}

	/// Creates a user-verified enrollment prompt for a previously authenticated account.
	pub async fn start_passkey_registration(
		&self,
		user: &Identity,
	) -> Result<PasskeyCeremony, AuthError> {
		let passkeys = self.passkey_service()?;
		let handle = Uuid::from_bytes(
			ulid::Ulid::from_string(&user.id)
				.map_err(|_| AuthError::Passkey)?
				.to_bytes(),
		);
		let excluded = self
			.passkey_records(&user.id)
			.await?
			.into_iter()
			.map(|record| record.key.cred_id().clone())
			.collect();
		let (options, ceremony) = passkeys
			.library
			.start_passkey_registration(handle, &user.email, &user.name, Some(excluded))
			.map_err(|_| AuthError::Passkey)?;
		let mut options =
			serde_json::to_value(options.public_key).map_err(|_| AuthError::Passkey)?;
		let selection = options
			.get_mut("authenticatorSelection")
			.and_then(Value::as_object_mut)
			.ok_or(AuthError::Passkey)?;
		// Keep the library's verified registration state and require discoverability on the device.
		selection.insert("residentKey".into(), json!("required"));
		selection.insert("requireResidentKey".into(), json!(true));
		let state = passkeys.seal(ceremony, Some(user.id.clone()), REGISTER_CONTEXT)?;
		Ok(PasskeyCeremony { options, state })
	}

	/// Verifies the enrolling account's signed response and saves its public key.
	pub async fn register_passkey(
		&self,
		user: &Identity,
		proof: PasskeyProof,
		label: Option<&str>,
	) -> Result<PasskeySummary, AuthError> {
		let passkeys = self.passkey_service()?;
		let state: Sealed<PasskeyRegistration> = passkeys.open(&proof.state, REGISTER_CONTEXT)?;
		let handle = Uuid::from_bytes(
			ulid::Ulid::from_string(&user.id)
				.map_err(|_| AuthError::Passkey)?
				.to_bytes(),
		);
		if state.account.as_deref() != Some(user.id.as_str())
			|| proof
				.response
				.pointer("/clientExtensionResults/credProps/rk")
				.and_then(Value::as_bool)
				== Some(false)
		{
			return Err(AuthError::Passkey);
		}
		let response: RegisterPublicKeyCredential =
			serde_json::from_value(proof.response).map_err(|_| AuthError::Passkey)?;
		let key = passkeys
			.library
			.finish_passkey_registration(&response, &state.ceremony)
			.map_err(|_| AuthError::Passkey)?;
		let name = passkey_label(label.unwrap_or_default());
		let name = if name.is_empty() {
			authenticator_name(&response.response.attestation_object)
		} else {
			&name
		};
		self.persist_passkey(&user.id, handle.as_bytes(), key, name)
			.await
	}

	/// Starts email-free sign-in using credentials discoverable by the browser.
	pub fn passkey_sign_in_options(&self) -> Result<PasskeyCeremony, AuthError> {
		let passkeys = self.passkey_service()?;
		let (options, ceremony) = passkeys
			.library
			.start_discoverable_authentication()
			.map_err(|_| AuthError::Passkey)?;
		let options = serde_json::to_value(options.public_key).map_err(|_| AuthError::Passkey)?;
		let state = passkeys.seal(ceremony, None, SIGN_IN_CONTEXT)?;
		Ok(PasskeyCeremony { options, state })
	}

	/// Consumes a user-verified assertion and returns the credential's current owner.
	pub async fn verify_passkey_sign_in(&self, proof: PasskeyProof) -> Result<Identity, AuthError> {
		self.claim_passkey(proof, None).await.map(|(user, _)| user)
	}

	/// Consumes a verified assertion in the same transaction as its ordinary session.
	pub async fn issue_token_for_passkey(
		&self,
		proof: PasskeyProof,
		options: TokenOptions,
	) -> Result<IssuedToken, AuthError> {
		let (_, issued) = self.claim_passkey(proof, Some(options)).await?;
		let issued = issued.ok_or(AuthError::Passkey)?;
		self.set_current(Some(issued.user.clone()), Some(issued.session_id.clone()));
		Ok(issued)
	}

	/// Verifies outside the transaction and conditionally claims the unchanged credential while issuing a session.
	async fn claim_passkey(
		&self,
		proof: PasskeyProof,
		options: Option<TokenOptions>,
	) -> Result<(Identity, Option<IssuedToken>), AuthError> {
		let passkeys = self.passkey_service()?;
		let state: Sealed<DiscoverableAuthentication> =
			passkeys.open(&proof.state, SIGN_IN_CONTEXT)?;
		let response: PublicKeyCredential =
			serde_json::from_value(proof.response).map_err(|_| AuthError::Passkey)?;
		let (handle, id) = passkeys
			.library
			.identify_discoverable_authentication(&response)
			.map_err(|_| AuthError::Passkey)?;
		let mut record = self.passkey_for_credential(id).await?;
		if handle.as_bytes().as_slice() != record.handle.as_slice() {
			return Err(AuthError::Passkey);
		}
		let credential: Credential = record.key.clone().into();
		let result = passkeys
			.library
			.finish_discoverable_authentication_v2(&response, state.ceremony, &record.key)
			.map_err(|_| AuthError::Passkey)?;
		let counter = result.counter();
		if !result.user_verified()
			|| ((credential.counter != 0 || counter != 0) && counter <= credential.counter)
		{
			return Err(AuthError::Passkey);
		}
		record
			.key
			.update_credential(&result)
			.ok_or(AuthError::Passkey)?;
		let encoded = serde_json::to_string(&record.key).map_err(|_| AuthError::Passkey)?;
		let table = &self.tables.passkeys;

		// Account locks and the conditional write reject a removed or moved credential and prevent
		// competing copies of the assertion from issuing two sessions. A failed session rolls back its claim.
		let mut transaction = self.database.pool().begin().await?;
		let user = self
			.read_user(&mut transaction, &record.owner, true)
			.await?
			.ok_or(AuthError::Passkey)?;
		let claimed = sqlx::query(&format!("UPDATE `{table}` SET credential=?,synced=?,last_challenge_at=?,last_used_at=UTC_TIMESTAMP(3)
			WHERE id=? AND user_id=? AND removed_at IS NULL AND last_challenge_at <=> ?
			AND (last_challenge_at IS NULL OR last_challenge_at<?)"))
			.bind(encoded).bind(result.backup_state()).bind(state.issued_at).bind(record.id).bind(&user.id)
			.bind(record.last_challenge_at).bind(state.issued_at).execute(&mut *transaction).await?;
		if claimed.rows_affected() != 1 {
			return Err(AuthError::Passkey);
		}
		let issued = match options {
			Some(options) => Some(
				self.insert_token(&mut transaction, user.clone(), options)
					.await?,
			),
			None => None,
		};
		transaction.commit().await?;
		Ok((user, issued))
	}

	/// Resolves the configured verifier without opening a database or creating a challenge.
	fn passkey_service(&self) -> Result<&Passkeys, AuthError> {
		self.passkeys.get().ok_or(AuthError::PasskeysUnavailable)
	}
}

impl Passkeys {
	/// Protects state that will return from the browser using the app key and its ceremony purpose.
	fn seal<T: Serialize>(
		&self,
		ceremony: T,
		account: Option<String>,
		purpose: &[u8],
	) -> Result<String, AuthError> {
		let state = serde_json::to_value(Sealed {
			ceremony,
			issued_at: Utc::now().timestamp_millis(),
			origin: self.origin.clone(),
			account,
		})
		.map_err(|_| AuthError::Passkey)?;
		self.security
			.encrypt_json(&state, purpose)
			.map_err(|_| AuthError::PasskeysUnavailable)
	}

	/// Opens and validates a short-lived prompt for this origin and ceremony purpose.
	fn open<T: DeserializeOwned>(
		&self,
		encoded: &str,
		purpose: &[u8],
	) -> Result<Sealed<T>, AuthError> {
		if encoded.len() > 16_384 {
			return Err(AuthError::Passkey);
		}
		let decoded = self
			.security
			.decrypt_json(encoded, purpose)
			.map_err(|_| AuthError::Passkey)?;
		let state: Sealed<T> = serde_json::from_value(decoded).map_err(|_| AuthError::Passkey)?;
		let age = Utc::now().timestamp_millis() - state.issued_at;
		if state.origin != self.origin || !(0..=CEREMONY_LIFETIME.as_millis() as i64).contains(&age)
		{
			return Err(AuthError::Passkey);
		}
		Ok(state)
	}
}

/// Gives known authenticator models a friendly label after the library verifies enrollment.
fn authenticator_name(attestation_object: &[u8]) -> &'static str {
	use serde_cbor_2::Value as Cbor;
	let Ok(Cbor::Map(attestation)) = serde_cbor_2::from_slice(attestation_object) else {
		return "Passkey";
	};
	let Some(Cbor::Bytes(data)) = attestation.get(&Cbor::Text("authData".into())) else {
		return "Passkey";
	};
	// Authenticator data starts with a 32-byte RP hash, flags and a four-byte counter.
	// The next sixteen bytes of an attested credential hold the display-only AAGUID.
	let Some(aaguid) = data.get(37..53) else {
		return "Passkey";
	};
	match hex::encode(aaguid).as_str() {
		"fbfc3007154e4ecc8c0b6e020557d7bd" | "dd4ec289e01d41c9bb8970fa845d4bf2" => {
			"iCloud Keychain"
		}
		"ea9b8d664d014d213ce4b6b48cb575d4" => "Google Password Manager",
		"adce000235bcc60a648b0b25f1f05503" => "Chrome on Mac",
		"bada5566a7aa401fbd9645619a55120d" => "1Password",
		"d548826e79b4db40a3d811116f7e8349" => "Bitwarden",
		"531126d6e717415c93203d9aa6981239" => "Dashlane",
		"08987058cdc44b81b6e130e50dcbe96"
		| "9ddd1817af5a4672a2b9e3dd95000a9"
		| "6028b017b1d44c02b4b3afcdafc96bb2" => "Windows Hello",
		"53414d53554e47000000000000000000" => "Samsung Pass",
		_ => "Passkey",
	}
}
