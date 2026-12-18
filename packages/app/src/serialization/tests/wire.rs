//! Constructor-state round trips and validation before reconstruction or SQL.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use db3_app::db::{Database, Field, Model, fields::UlidField};
use db3_app::serialization::{RuntimeValue, Serializable, SerializationError, Serializer};
use serde_json::{Value as Json, json};

/// A root with explicit constructor state for the shared wire cases.
struct Request {
	state: RuntimeValue,
}
impl Serializable for Request {
	/// Exports complete state once, preserving explicit model-reference values.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(self.state.clone())
	}
}

/// Represents a different constructor that cannot replace the registered request.
struct AlternateRequest;

impl Serializable for AlternateRequest {
	/// Supplies empty constructor state for the alternate type.
	fn constructor_state(&self) -> Result<RuntimeValue, SerializationError> {
		Ok(Json::Null.into())
	}
}

/// Reads the shared wire examples and checks Rust's diagnostic paths before any database work.
#[tokio::test]
#[ignore = "requires the shared contract directory"]
async fn shared_serialization() {
	let root = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("shared contracts directory"),
	);
	let fixture: Json = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/serialization-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	let scalar = &fixture["scalar"];
	let registration = &fixture["registration"];
	let root_name = registration["root"].as_str().unwrap();
	let model_name = registration["model"].as_str().unwrap();
	let alias = registration["alias"].as_str().unwrap();
	let serializer = Serializer::default();
	let registry = &serializer.registry;
	let construct = |state| {
		if matches!(&state, RuntimeValue::Json(Json::String(value)) if value == "reject") {
			return Err(SerializationError::new("fixture_refusal", "$"));
		}
		Ok(Request { state })
	};
	let model = Model::new(
		"contract_notes",
		"id",
		vec![Field::new("id", UlidField::default())],
	)
	.unwrap();
	for name in registration["invalidNames"].as_array().unwrap() {
		let name = name.as_str().unwrap();
		let root_error = registry.register::<Request>(name, construct).unwrap_err();
		let model_error = registry.register_model(name, model.clone()).unwrap_err();
		assert_eq!((root_error.code, root_error.path.as_str()), ("invalid_name", "$.name"), "{name:?}");
		assert_eq!((model_error.code, model_error.path.as_str()), ("invalid_name", "$.model"), "{name:?}");
	}
	registry.register::<Request>(root_name, construct).unwrap();
	registry.register_model(model_name, model.clone()).unwrap();
	registry
		.register::<Request>(scalar["name"].as_str().unwrap(), |_| {
			Err(SerializationError::new("unexpected_duplicate_constructor", "$"))
		})
		.unwrap();
	registry.register_model(fixture["records"]["model"].as_str().unwrap(), model.clone()).unwrap();
	let alternate_model = Model::new("alternate_notes", "id", vec![Field::new("id", UlidField::default())]).unwrap();
	for conflict in [
		registry.register::<Request>(alias, construct),
		registry.register::<AlternateRequest>(root_name, |_| Ok(AlternateRequest)),
		registry.register_model(alias, model),
		registry.register_model(model_name, alternate_model),
	] {
		assert_eq!(conflict.unwrap_err().code, "registration_conflict");
	}
	assert_eq!(
		serializer
			.serialize(&Request {
				state: scalar["state"].clone().into()
			})
			.unwrap(),
		*scalar
	);
	let database = lazy_database();
	let restored = serializer
		.deserialize::<Request>(scalar, &database)
		.await
		.unwrap();
	assert_eq!(restored.state.scalar_json().unwrap(), scalar["state"]);
	for case in fixture["invalid"].as_array().unwrap() {
		let error = serializer
			.deserialize::<Request>(&case["wire"], &database)
			.await
			.err()
			.expect("fixture rejection");
		assert_eq!(error.code, case["code"], "{}", case["id"]);
		assert_eq!(error.path, case["path"], "{}", case["id"]);
	}
	let error = serializer
		.serialize(&Request {
			state: fixture["reserved"].clone().into(),
		})
		.err()
		.unwrap();
	assert_eq!(error.code, "invalid_value");
	assert_eq!(error.path, "$.state.metadata.$platform");
	let mut fanout = scalar.clone();
	let limit = fixture["limits"]["references"].as_u64().unwrap() as usize;
	let marker = &fixture["records"]["wire"]["state"][0];
	fanout["state"] = json!(vec![marker.clone(); limit + 1]);
	let error = serializer
		.deserialize::<Request>(&fanout, &database)
		.await
		.err()
		.unwrap();
	assert_eq!(error.code, "invalid_payload");
	assert_eq!(error.path, "$.state[256]");
	let depth = fixture["limits"]["depth"].as_u64().unwrap() as usize;
	check_saved_diagnostics(&root, &serializer, scalar, &database, depth).await;
	check_saved_numbers(&root, &serializer, scalar, &database).await;
	check_saved_overflow(&root, &serializer, &database).await;
	check_saved_depth(&root, &serializer, &database, &fixture["records"]["wire"]["state"][0]).await;
}

/// Checks constructor and saved property order, escaping and path limits using shared diagnostics.
async fn check_saved_diagnostics(
	root: &std::path::Path,
	serializer: &Serializer,
	scalar: &Json,
	database: &Database,
	depth_limit: usize,
) {
	let fixture: Json = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/serialization-diagnostics-v1.json")).unwrap(),
	).unwrap();
	assert_eq!(fixture["version"], 1);
	for sample in fixture["invalid"].as_array().unwrap() {
		let mut wire = scalar.clone();
		wire["state"] = serde_json::from_str(sample["stateJson"].as_str().unwrap()).unwrap();
		let error = serializer.deserialize::<Request>(&wire, database).await.err().expect("fixture rejection");
		assert_eq!(error.code, sample["code"], "{}", sample["id"]);
		assert_eq!(error.path, sample["path"], "{}", sample["id"]);
	}
	for sample in fixture["constructorInvalid"].as_array().unwrap() {
		let properties: serde_json::Map<String, Json> =
			serde_json::from_str(sample["stateJson"].as_str().unwrap()).unwrap();
		let state = RuntimeValue::Object(
			properties.into_iter().map(|(key, value)| (key, value.into())).collect(),
		);
		let error = serializer.serialize(&Request { state }).expect_err("fixture rejection");
		assert_eq!(error.code, sample["code"], "{}", sample["id"]);
		assert_eq!(error.path, sample["path"], "{}", sample["id"]);
	}
	for sample in fixture["pathBounds"].as_array().unwrap() {
		let character = sample["character"].as_str().unwrap();
		let key = character.repeat(sample["repeat"].as_u64().unwrap() as usize);
		let path = format!("{}{}{}", sample["prefix"].as_str().unwrap(),
			character.repeat(sample["expectedRepeat"].as_u64().unwrap() as usize), sample["suffix"].as_str().unwrap());
		let mut wire = scalar.clone();
		wire["state"] = json!({ (key): -0.0 });
		let error = serializer.deserialize::<Request>(&wire, database).await.err().expect("fixture rejection");
		assert_eq!(error.code, "invalid_payload", "{}", sample["id"]);
		assert_eq!(error.path, path, "{}", sample["id"]);
	}
	for sample in fixture["valid"].as_array().unwrap() {
		let mut wire = scalar.clone();
		wire["state"] = serde_json::from_str(sample["stateJson"].as_str().unwrap()).unwrap();
		let restored = serializer.deserialize::<Request>(&wire, database).await.unwrap();
		assert_eq!(restored.state.scalar_json().unwrap(), sample["expected"], "{}", sample["id"]);
	}
	for depth in [depth_limit - 1, depth_limit] {
		let raw = format!("{}null{}", "[".repeat(depth), "]".repeat(depth));
		let mut wire = scalar.clone();
		wire["state"] = serde_json::from_str(&raw).unwrap();
		let result = serializer.deserialize::<Request>(&wire, database).await;
		if depth == depth_limit {
			let error = result.err().expect("depth limit rejection");
			assert_eq!(error.code, "invalid_payload");
			assert_eq!(error.path, format!("$.state{}", "[0]".repeat(depth)));
		} else {
			assert_eq!(result.unwrap().state.scalar_json().unwrap(), wire["state"]);
		}
	}
}

/// Checks restored binary64 values and rejects authored integers that would lose precision.
async fn check_saved_numbers(
	root: &std::path::Path,
	serializer: &Serializer,
	scalar: &Json,
	database: &Database,
) {
	let fixture: Json = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/serialization-numbers-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	for sample in fixture["restored"].as_array().unwrap() {
		let mut wire = scalar.clone();
		wire["state"] = serde_json::from_str(sample["stateJson"].as_str().unwrap()).unwrap();
		let restored = serializer.deserialize::<Request>(&wire, database).await.unwrap();
		assert_eq!(restored.state.scalar_json().unwrap(), sample["expected"], "{}", sample["id"]);
		assert_eq!(serializer.serialize(restored.as_ref()).unwrap()["state"], sample["expected"], "{}", sample["id"]);
	}
	for sample in fixture["invalid"].as_array().unwrap() {
		let mut wire = scalar.clone();
		wire["state"] = serde_json::from_str(sample["stateJson"].as_str().unwrap()).unwrap();
		let error = serializer.deserialize::<Request>(&wire, database).await.err().expect("fixture rejection");
		assert_eq!(error.code, sample["code"], "{}", sample["id"]);
		assert_eq!(error.path, sample["path"], "{}", sample["id"]);
	}
	for sample in fixture["nativeIntegers"].as_array().unwrap() {
		let integer: Json = serde_json::from_str(sample["value"].as_str().unwrap()).unwrap();
		let state = json!({ "value": integer });
		let result = serializer.serialize(&Request { state: state.clone().into() });
		if sample["exact"] == true {
			assert_eq!(result.unwrap()["state"], state, "{}", sample["value"]);
		} else {
			let error = result.expect_err("precision loss must be rejected on write");
			assert_eq!((error.code, error.path.as_str()), ("invalid_value", "$.state.value"), "{}", sample["value"]);
		}
	}
}

/// Verifies error locations from the bytes a worker reads, including overflow before SQL.
async fn check_saved_overflow(root: &std::path::Path, serializer: &Serializer, database: &Database) {
	let fixture: Json = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/serialization-overflow-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	for sample in fixture["invalid"].as_array().unwrap() {
		let wire = sample["wire"].as_str().unwrap();
		let error = serializer.deserialize_json::<Request>(wire.as_bytes(), database)
			.await.err().expect("fixture rejection");
		assert_eq!(error.code, sample["code"], "{}", sample["id"]);
		assert_eq!(error.path, sample["path"], "{}", sample["id"]);
	}
	for sample in fixture["valid"].as_array().unwrap() {
		let wire = sample["wire"].as_str().unwrap();
		let result = serializer.deserialize_json::<Request>(wire.as_bytes(), database).await.unwrap();
		assert_eq!(result.state.scalar_json().unwrap(), sample["state"], "{}", sample["id"]);
	}
	for sample in fixture["malformed"].as_array().unwrap() {
		let wire = sample.as_str().unwrap();
		let error = serializer.deserialize_json::<Request>(wire.as_bytes(), database)
			.await.err().expect("malformed document rejection");
		assert_eq!(error, SerializationError::new("invalid_payload", "$"));
	}
}

/// Exercises the portable depth path, parser precedence and overwritten deep values.
async fn check_saved_depth(root: &std::path::Path, serializer: &Serializer, database: &Database, record: &Json) {
	let fixture: Json = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/serialization-depth-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture["version"], 1);
	let limit = fixture["limit"].as_u64().unwrap() as usize;
	let levels = fixture["notesLevels"].as_u64().unwrap() as usize;
	let leaf = fixture["leaf"].to_string();
	for sample in fixture["cases"].as_array().unwrap() {
		let levels = sample["levels"].as_u64().unwrap() as usize;
		let opening = sample["open"].as_str().unwrap().repeat(levels);
		let closing = sample["close"].as_str().unwrap().repeat(levels);
		let wire = document(&format!("{opening}{leaf}{closing}"));
		let error = serializer.deserialize_json::<Request>(wire.as_bytes(), database)
			.await.err().expect("depth rejection");
		let path = format!("$.state{}", sample["pathPart"].as_str().unwrap().repeat(limit));
		assert_eq!(error, SerializationError::new("invalid_payload", &path), "{}", sample["id"]);
	}
	let nested = format!("{}{leaf}{}", "[".repeat(levels), "]".repeat(levels));
	let reference = format!("{}{record}{}", "[".repeat(limit - 2), "]".repeat(limit - 2));
	for (state, path) in [
		(format!(r#"{{"note":{reference},"branch key":{nested}}}"#), format!(r#"$.state["branch key"]{}"#, "[0]".repeat(limit - 1))),
		(format!(r#"{{"amount":1e400,"deep":{nested}}}"#), "$.state.amount".into()),
		(nested[..nested.len() - 1].into(), "$".into()),
	] {
		let wire = document(&state);
		let error = serializer.deserialize_json::<Request>(wire.as_bytes(), database)
			.await.err().expect("saved JSON rejection");
		assert_eq!(error, SerializationError::new("invalid_payload", &path));
	}
	let wire = document(&format!(r#"{{"value":{nested},"value":{leaf}}}"#));
	let restored = serializer.deserialize_json::<Request>(wire.as_bytes(), database).await.unwrap();
	assert_eq!(restored.state.scalar_json().unwrap(), json!({"value": fixture["leaf"]}));
}

/// Wraps literal state without changing JSON property order or numeric tokens.
fn document(state: &str) -> String {
	format!(r#"{{"format":"platform.serialized-object","version":1,"name":"contract.request","state":{state}}}"#)
}

/// Produces an unused lazy database; scalar construction must never acquire a connection.
fn lazy_database() -> Database {
	Database::from_pool(
		sqlx::mysql::MySqlPoolOptions::new()
			.connect_lazy("mysql://unused:unused@127.0.0.1:1/unused")
			.unwrap(),
	)
}

/// Registered constructors initialize private state across a real durable JSON boundary.
#[tokio::test]
async fn round_trip_reconstructs_registered_root() {
	let serializer = Serializer::default();
	let calls = Arc::new(AtomicUsize::new(0));
	let called = Arc::clone(&calls);
	serializer
		.registry
		.register::<Request>("report.request", move |state| {
			called.fetch_add(1, Ordering::SeqCst);
			Ok(Request { state })
		})
		.unwrap();
	let input = Request {
		state: json!({"count":3,"nested":[true,null,"text"]}).into(),
	};
	let envelope = serializer.serialize(&input).unwrap();
	let durable: Json = serde_json::from_slice(&serde_json::to_vec(&envelope).unwrap()).unwrap();
	let restored = serializer
		.deserialize::<Request>(&durable, &lazy_database())
		.await
		.unwrap();
	assert_eq!(
		restored.state.scalar_json().unwrap(),
		json!({"count":3,"nested":[true,null,"text"]})
	);
	assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Complete validation rejects reserved markers, excess budgets, and malformed versions.
#[tokio::test]
async fn validates_all_state_before_constructor_execution() {
	let serializer = Serializer::default();
	let calls = Arc::new(AtomicUsize::new(0));
	let called = Arc::clone(&calls);
	serializer
		.registry
		.register::<Request>("report.request", move |state| {
			called.fetch_add(1, Ordering::SeqCst);
			Ok(Request { state })
		})
		.unwrap();
	let invalid = Request {
		state: json!({"$platform":"active-record","model":"unknown","id":"x"}).into(),
	};
	assert_eq!(
		serializer.serialize(&invalid).err().unwrap().code,
		"invalid_value"
	);
	let mut value = Json::Null;
	for _ in 0..65 {
		value = json!([value]);
	}
	for state in [value, Json::String("x".repeat(4_000_001))] {
		let payload = json!({"format":"platform.serialized-object","version":1,"name":"report.request","state":state});
		assert!(
			serializer
				.deserialize::<Request>(&payload, &lazy_database())
				.await
				.is_err()
		);
	}
	let payload = json!({"format":"platform.serialized-object","version":2,"name":"report.request","state":{}});
	assert_eq!(
		serializer
			.deserialize::<Request>(&payload, &lazy_database())
			.await
			.err()
			.unwrap()
			.code,
		"unsupported_version"
	);
	assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// The entire reference fan-out budget fails before the lazy pool can issue any lookup.
#[tokio::test]
async fn reference_budget_and_unknown_models_fail_before_any_sql() {
	let serializer = Serializer::default();
	serializer
		.registry
		.register::<Request>("report.request", |state| Ok(Request { state }))
		.unwrap();
	let model = Model::new("users", "id", vec![Field::new("id", UlidField::default())]).unwrap();
	serializer
		.registry
		.register_model("app.user", model)
		.unwrap();
	let marker =
		json!({"$platform":"active-record","model":"app.user","id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"});
	let payload = json!({"format":"platform.serialized-object","version":1,"name":"report.request","state":vec![marker.clone();257]});
	assert_eq!(
		serializer
			.deserialize::<Request>(&payload, &lazy_database())
			.await
			.err()
			.unwrap()
			.code,
		"invalid_payload"
	);
	let payload = json!({"format":"platform.serialized-object","version":1,"name":"report.request","state":[marker,{"$platform":"active-record","model":"missing.model","id":"x"}]});
	assert_eq!(
		serializer
			.deserialize::<Request>(&payload, &lazy_database())
			.await
			.err()
			.unwrap()
			.code,
		"unregistered_model"
	);
}

/// Ambiguous root registration and malformed envelope extensions cannot change constructor identity.
#[tokio::test]
async fn registration_and_exact_envelope_keys_are_enforced() {
	let serializer = Serializer::default();
	serializer
		.registry
		.register::<Request>("report.request", |state| Ok(Request { state }))
		.unwrap();
	assert_eq!(
		serializer
			.registry
			.register::<Request>("different.name", |state| Ok(Request { state }))
			.err()
			.unwrap()
			.code,
		"registration_conflict"
	);
	let payload = json!({"format":"platform.serialized-object","version":1,"name":"report.request","state":{},"extra":true});
	assert_eq!(
		serializer
			.deserialize::<Request>(&payload, &lazy_database())
			.await
			.err()
			.unwrap()
			.code,
		"invalid_payload"
	);
	let negative = RuntimeValue::Json(serde_json::Value::Number(
		serde_json::Number::from_f64(-0.0).unwrap(),
	));
	assert_eq!(
		serializer
			.serialize(&Request { state: negative })
			.err()
			.unwrap()
			.code,
		"invalid_value"
	);
}
