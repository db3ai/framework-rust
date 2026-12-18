//! Field-owned secret lifecycle tests using real crypto and independently generated fixtures.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::json;

use crate::db::fields::{
	BindMode, DbValue, EncryptedJsonField, FieldContext, FieldDefinition, FieldOptions,
	EmailField, Generation, PasswordField, PasswordState, UlidField, Value, WriteMode,
};
use crate::security::{ScryptOptions, ScryptPasswordHash, Security};

/// Binds a field to stable physical metadata matching the independent Node fixtures.
fn context(name: &str) -> FieldContext {
	FieldContext {
		name: name.into(),
		column: name.into(),
		table: "accounts".into(),
		options: FieldOptions {
			required: true,
			..FieldOptions::default()
		},
	}
}

/// Uses the same field inputs and expected storage values as TypeScript and Go.
#[tokio::test]
#[ignore = "run as part of the shared contract suite"]
async fn shared_field_contract() {
	let directory = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("DB3_CONTRACTS_DIR is required"),
	);
	let fixture: serde_json::Value = serde_json::from_slice(
		&std::fs::read(directory.join("fixtures/field-values-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	let email = &fixture["email"];
	let mut field = EmailField::default().bind(context("email"), BindMode::Create);
	field.set(Value::Text(email["input"].as_str().unwrap().into())).unwrap();
	assert!(field.validate(WriteMode::Insert).await.unwrap().is_empty());
	assert_eq!(
		field.prepare_write(WriteMode::Insert).await.unwrap()["email"],
		DbValue::Text(email["stored"].as_str().unwrap().into()),
	);
	field.set(Value::Text(email["invalid"].as_str().unwrap().into())).unwrap();
	assert!(field.validate(WriteMode::Insert).await.unwrap().iter().any(|error| error.code == "email"));

	let avatar = &fixture["avatar"];
	let definition = UlidField::default().generated(Generation::None).required(false).primary(false);
	let mut settings = context("avatar");
	settings.options.required = false;
	let mut field = definition.bind(settings, BindMode::Create);
	field.set(Value::Text(avatar["input"].as_str().unwrap().into())).unwrap();
	assert_eq!(field.value(), Some(&Value::Text(avatar["stored"].as_str().unwrap().into())));
	field.set(Value::Null).unwrap();
	assert_eq!(field.value(), Some(&Value::Null));
	field.set(Value::Text(avatar["invalid"].as_str().unwrap().into())).unwrap();
	assert!(field.validate(WriteMode::Insert).await.unwrap().iter().any(|error| error.code == "ulid"));
}

/// Uses lower-cost real scrypt for lifecycle tests; default-cost compatibility is tested separately.
fn password_definition() -> PasswordField {
	PasswordField::new(Arc::new(
		ScryptPasswordHash::new(ScryptOptions {
			cost: 1024,
			..ScryptOptions::default()
		})
		.unwrap(),
	))
}

/// Pending passwords stay secret and retryable until SQL success commits their hash.
#[tokio::test]
async fn password_prepare_is_private_retryable_and_committed_only_on_success() {
	let definition = password_definition();
	let mut field = definition.bind(context("password"), BindMode::Create);
	assert_eq!(field.value(), Some(&Value::Null));
	assert!(field.display().is_none());
	assert_eq!(
		field.validate(WriteMode::Insert).await.unwrap()[0].code,
		"required"
	);
	field
		.set(Value::Text("original long password".into()))
		.unwrap();
	assert!(field.validate(WriteMode::Insert).await.unwrap().is_empty());
	let prepared = field.prepare_write(WriteMode::Insert).await.unwrap();
	let DbValue::Text(hash) = &prepared["password"] else {
		panic!("expected hash storage")
	};
	assert!(hash.starts_with("scrypt$1$"));
	assert!(!hash.contains("original long password"));
	assert!(field.dirty());
	assert!(!field
		.as_any()
		.downcast_ref::<PasswordState>()
		.unwrap()
		.verify_password("original long password")
		.await
		.unwrap());
	assert_eq!(
		prepared,
		field.prepare_write(WriteMode::Insert).await.unwrap()
	);
	field.mark_clean();
	assert!(!field.dirty());
	assert!(field
		.as_any()
		.downcast_ref::<PasswordState>()
		.unwrap()
		.verify_password("original long password")
		.await
		.unwrap());
	assert!(field
		.prepare_write(WriteMode::Update)
		.await
		.unwrap()
		.is_empty());
	assert!(field.display().is_none());

	field
		.set(Value::Text("replacement long password".into()))
		.unwrap();
	field.prepare_write(WriteMode::Update).await.unwrap();
	field.set(Value::Null).unwrap();
	assert!(field.prepare_write(WriteMode::Update).await.unwrap().is_empty());
	field.mark_clean();
	assert!(field
		.as_any()
		.downcast_ref::<PasswordState>()
		.unwrap()
		.verify_password("original long password")
		.await
		.unwrap());
	assert!(!field
		.as_any()
		.downcast_ref::<PasswordState>()
		.unwrap()
		.verify_password("replacement long password")
		.await
		.unwrap());
}

/// Password state is isolated per record, safely validated, and never directly queryable.
#[tokio::test]
async fn password_validation_projection_and_state_are_isolated() {
	let definition = password_definition();
	let mut first = definition.bind(context("password"), BindMode::Create);
	let second = definition.bind(context("password"), BindMode::Create);
	first.set(Value::Text("short".into())).unwrap();
	let errors = first.validate(WriteMode::Insert).await.unwrap();
	assert_eq!(errors[0].code, "minLength");
	assert!(!format!("{errors:?}").contains("short"));
	assert!(!second.dirty());
	assert!(definition
		.query_value(&context("password"), Value::Text("secret".into()))
		.is_err());

	let mut unloaded = definition.bind(context("password"), BindMode::Hydrate);
	unloaded.hydrate(&BTreeMap::new()).await.unwrap();
	assert!(!unloaded.loaded());
	assert!(unloaded.value().is_none());
	assert!(unloaded
		.validate(WriteMode::Update)
		.await
		.unwrap()
		.is_empty());
	assert!(unloaded
		.prepare_write(WriteMode::Update)
		.await
		.unwrap()
		.is_empty());
}

/// Encrypted JSON is decoded for trusted reads while all public output remains omitted.
#[tokio::test]
async fn encrypted_json_is_hidden_randomized_and_context_bound() {
	let security = Arc::new(Security::new([7; 32]));
	let definition = EncryptedJsonField::new(Arc::clone(&security));
	let mut field = definition.bind(context("credentials"), BindMode::Create);
	field
		.set(Value::Json(json!({"token":"provider-token"})))
		.unwrap();
	assert_eq!(
		field.value(),
		Some(&Value::Json(json!({"token":"provider-token"})))
	);
	assert!(field.display().is_none());
	let first = field.prepare_write(WriteMode::Insert).await.unwrap();
	let second = field.prepare_write(WriteMode::Insert).await.unwrap();
	assert_ne!(first, second);
	let DbValue::Text(ciphertext) = &first["credentials"] else {
		panic!("expected ciphertext storage")
	};
	assert!(!ciphertext.contains("provider-token"));
	assert_eq!(
		security
			.decrypt_json(ciphertext, b"accounts:credentials")
			.unwrap(),
		json!({"token":"provider-token"})
	);
	assert!(field.dirty());
	field.mark_clean();
	assert!(!field.dirty());
	assert!(field
		.prepare_write(WriteMode::Update)
		.await
		.unwrap()
		.is_empty());

	let mut hydrated = definition.bind(context("credentials"), BindMode::Hydrate);
	hydrated.hydrate(&first).await.unwrap();
	assert_eq!(hydrated.value(), field.value());
	assert!(!hydrated.dirty());
	assert!(hydrated.display().is_none());
	let mut moved = definition.bind(context("other"), BindMode::Hydrate);
	let failure = moved
		.hydrate(&BTreeMap::from([(
			"other".into(),
			DbValue::Text(ciphertext.clone()),
		)]))
		.await
		.unwrap_err();
	assert!(!format!("{failure:?}").contains(ciphertext));
	assert!(!format!("{failure:?}").contains("provider-token"));
	assert!(definition
		.query_value(&context("credentials"), Value::Null)
		.is_err());
}

/// Unselected encrypted columns are neither decrypted, overwritten, nor required on update.
#[tokio::test]
async fn encrypted_json_projection_defaults_and_nulls_are_explicit() {
	let definition = EncryptedJsonField::new(Arc::new(Security::new([7; 32])));
	let mut field = definition.bind(context("credentials"), BindMode::Hydrate);
	field.hydrate(&BTreeMap::new()).await.unwrap();
	assert!(!field.loaded());
	assert!(field.validate(WriteMode::Update).await.unwrap().is_empty());
	assert!(field
		.prepare_write(WriteMode::Update)
		.await
		.unwrap()
		.is_empty());
	field
		.hydrate(&BTreeMap::from([("credentials".into(), DbValue::Null)]))
		.await
		.unwrap();
	assert!(field.loaded());
	assert_eq!(field.value(), Some(&Value::Null));
	assert_eq!(
		field.validate(WriteMode::Update).await.unwrap()[0].code,
		"required"
	);
	let mut invalid = context("credentials");
	invalid.options.index = true;
	assert!(definition.schema(&invalid).is_err());
	let failure = field
		.set(Value::Text("invalid protected input".into()))
		.unwrap_err();
	assert!(!format!("{failure:?}").contains("invalid protected input"));
	field.set(Value::Boolean(true)).unwrap();
	assert_eq!(field.value(), Some(&Value::Json(json!(true))));
	field.set(Value::Text("null".into())).unwrap();
	assert_eq!(field.value(), Some(&Value::Null));
	assert_eq!(
		field.prepare_write(WriteMode::Update).await.unwrap()["credentials"],
		DbValue::Null
	);
}
