//! Observable contracts for concrete scalar fields, without a database dependency.

use std::collections::BTreeMap;

use serde_json::json;

use crate::db::fields::{
	BigIncrementsField, BindMode, BooleanField, BoundField, CharUuidField, ChoiceStringField,
	DbValue, DecimalField, EmailField, FieldContext, FieldDefault, FieldDefinition, FieldOptions,
	Generation, IntegerField, JsonField, JsonStringField, StringField, StringListField, TextField,
	TimestampAuto, TimestampField, UlidField, UrlField, Value, VectorField, WriteMode,
};

/// Numeric client compatibility never changes exact decimal values, writes or the default wire contract.
#[tokio::test]
async fn decimal_numeric_json_preserves_exact_storage_and_nulls(){
	let exact=DecimalField::new(20,4);let numeric=DecimalField::new(20,4).json_number(true);
	let mut left=state(&exact,"amount");let mut right=state(&numeric,"amount");
	for field in [&mut left,&mut right]{field.set(Value::Decimal("123456789.1250".into())).unwrap();}
	assert_eq!(left.value(),right.value());assert_eq!(left.prepare_write(WriteMode::Insert).await.unwrap(),right.prepare_write(WriteMode::Insert).await.unwrap());
	assert_eq!(left.display(),Some(json!("123456789.125")));assert_eq!(right.display(),Some(json!(123456789.125)));
	right.set(Value::Null).unwrap();assert_eq!(right.display(),Some(serde_json::Value::Null));
}

/// Binds a definition's reusable defaults to a stable model/column identity.
fn context(field: &dyn FieldDefinition, name: &str) -> FieldContext {
	FieldContext {
		name: name.into(),
		column: format!("{name}_column"),
		table: "scalar_field_tests".into(),
		options: field.default_options(),
	}
}

/// Creates independent state for exercising the same path used by ActiveRecord construction.
fn state(field: &dyn FieldDefinition, name: &str) -> Box<dyn BoundField> {
	field.bind(context(field, name), BindMode::Create)
}

/// Returns validation codes without coupling tests to human-facing error wording.
async fn codes(state: &mut dyn BoundField) -> Vec<String> {
	state
		.validate(WriteMode::Insert)
		.await
		.unwrap()
		.into_iter()
		.map(|error| error.code)
		.collect()
}

/// ULIDs are distinct, canonical, clean, and immediately available before any database write.
#[tokio::test]
async fn ulids_generate_during_creation_and_never_during_hydration() {
	let field = UlidField::default();
	let mut first = state(&field, "id");
	let second = state(&field, "id");
	assert_ne!(first.value(), second.value());
	let Some(Value::Text(id)) = first.value() else {
		panic!("new ULID was not present");
	};
	assert!(id.parse::<::ulid::Ulid>().is_ok());
	assert!(!first.dirty());
	assert!(codes(first.as_mut()).await.is_empty());
	assert_eq!(
		first.prepare_write(WriteMode::Insert).await.unwrap().len(),
		1
	);
	let mut partial = field.bind(context(&field, "id"), BindMode::Hydrate);
	partial.hydrate(&BTreeMap::new()).await.unwrap();
	assert_eq!(partial.value(), None);
	assert!(!partial.loaded());
	assert_eq!(partial.display(), None);
	let manual = UlidField::default()
		.generated(Generation::None)
		.primary(false)
		.required(false);
	let mut assigned = state(&manual, "reference");
	assigned
		.set(Value::Text(" 01arz3ndektsv4rrffq69g5fav ".into()))
		.unwrap();
	assert_eq!(
		assigned.value(),
		Some(&Value::Text("01ARZ3NDEKTSV4RRFFQ69G5FAV".into()))
	);
	assert!(codes(assigned.as_mut()).await.is_empty());
	assigned.set(Value::Text("not-a-ulid".into())).unwrap();
	assert_eq!(codes(assigned.as_mut()).await, ["ulid"]);
}

/// Database generation omits empty input and cannot synthesize a false loaded identifier.
#[tokio::test]
async fn database_generated_fields_omit_empty_insert_values() {
	let ulid = UlidField::default().generated(Generation::Database);
	let mut id = state(&ulid, "id");
	assert!(codes(id.as_mut()).await.is_empty());
	assert!(id
		.prepare_write(WriteMode::Insert)
		.await
		.unwrap()
		.is_empty());
	id.set(Value::Null).unwrap();
	assert!(id
		.prepare_write(WriteMode::Insert)
		.await
		.unwrap()
		.is_empty());
	let increment = BigIncrementsField::default();
	let schema = increment.schema(&context(&increment, "id")).unwrap();
	assert!(schema.columns[0].auto_increment);
	assert!(schema.columns[0].primary);
	assert!(!schema.columns[0].nullable);
	let mut generated = state(&increment, "id");
	generated
		.hydrate(&BTreeMap::from([(
			"id_column".into(),
			DbValue::Unsigned(u64::MAX),
		)]))
		.await
		.unwrap();
	assert_eq!(generated.value(), Some(&Value::Unsigned(u64::MAX)));
	assert!(!generated.dirty());
}

/// Strings retain legacy coercion and UTF-16 length semantics while text has no implicit cap.
#[tokio::test]
async fn strings_normalize_and_validate_without_silent_length_truncation() {
	let field = StringField::new(3);
	let mut value = state(&field, "title");
	value.set(Value::Text("  test  ".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Text("test".into())));
	assert_eq!(codes(value.as_mut()).await, ["maxLength"]);
	value.set(Value::Text("😀😀".into())).unwrap();
	assert_eq!(codes(value.as_mut()).await, ["maxLength"]);
	value.set(Value::Integer(42)).unwrap();
	assert_eq!(value.value(), Some(&Value::Text("42".into())));
	value.set(Value::Text("  ".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Null));
	let defaults = StringField::default();
	assert_eq!(
		defaults
			.schema(&context(&defaults, "title"))
			.unwrap()
			.columns[0]
			.sql_type,
		"varchar(255)"
	);
	let long = TextField::default();
	let mut long_value = state(&long, "body");
	long_value.set(Value::Text("x".repeat(20_000))).unwrap();
	assert!(codes(long_value.as_mut()).await.is_empty());
	assert_eq!(
		long.schema(&context(&long, "body")).unwrap().columns[0].sql_type,
		"longtext"
	);
	assert_eq!(long.ui().props.get("rows"), Some(&json!(4)));
}

/// Email and URL query values use the same normalization policy as assignments.
#[tokio::test]
async fn email_url_and_uuid_types_own_their_conversion_and_format_validation() {
	let email = EmailField::default();
	let email_context = context(&email, "email");
	assert_eq!(
		email
			.query_value(&email_context, Value::Text(" ADMIN@EXAMPLE.COM ".into()))
			.unwrap(),
		DbValue::Text("admin@example.com".into())
	);
	let mut bad_email = state(&email, "email");
	bad_email.set(Value::Text("missing-at".into())).unwrap();
	assert_eq!(codes(bad_email.as_mut()).await, ["email"]);
	let url = UrlField::default();
	assert_eq!(
		url.query_value(
			&context(&url, "website"),
			Value::Text(" example.com ".into())
		)
		.unwrap(),
		DbValue::Text("https://example.com/".into())
	);
	assert_eq!(
		url.query_value(&context(&url, "website"), Value::Text("localhost".into()))
			.unwrap(),
		DbValue::Null
	);
	let local = UrlField::default()
		.require_public_hostname(false)
		.default_protocol("http://");
	assert_eq!(
		local
			.query_value(
				&context(&local, "website"),
				Value::Text("localhost:3000".into())
			)
			.unwrap(),
		DbValue::Text("http://localhost:3000/".into())
	);
	let local_file = UrlField::default()
		.allowed_protocols(["file:"])
		.require_public_hostname(false)
		.default_protocol("file://");
	assert_eq!(
		local_file
			.query_value(&context(&local_file, "reference"), Value::Text(" ".into()))
			.unwrap(),
		DbValue::Null
	);
	let uuid = CharUuidField::default();
	let mut uuid_state = state(&uuid, "uuid");
	assert_eq!(uuid_state.value(), None);
	uuid_state
		.set(Value::Text(" 550E8400-E29B-41D4-A716-446655440000 ".into()))
		.unwrap();
	assert!(codes(uuid_state.as_mut()).await.is_empty());
	assert_eq!(
		uuid_state.value(),
		Some(&Value::Text("550E8400-E29B-41D4-A716-446655440000".into()))
	);
	uuid_state
		.set(Value::Text("550e8400-e29b-71d4-a716-446655440000".into()))
		.unwrap();
	assert_eq!(codes(uuid_state.as_mut()).await, ["uuid"]);
}

/// Case-insensitive choices preserve declared spelling and explicit default fallback.
#[tokio::test]
async fn choices_canonicalize_and_fall_back_to_declared_defaults() {
	let choice = ChoiceStringField::new(["Draft", "Published"])
		.case_sensitive(false)
		.default_choice("Draft");
	let mut value = state(&choice, "state");
	assert_eq!(value.value(), Some(&Value::Text("Draft".into())));
	value.set(Value::Text("PUBLISHED".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Text("Published".into())));
	value.set(Value::Text("unknown".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Text("Draft".into())));
	assert!(codes(value.as_mut()).await.is_empty());
	assert!(ChoiceStringField::default()
		.schema(&context(&ChoiceStringField::default(), "state"))
		.is_err());
}

/// Integer text remains exact above JavaScript's safe-integer range and overflow never clamps.
#[tokio::test]
async fn integer_conversion_preserves_bits_and_rejects_storage_overflow() {
	let integer = IntegerField::default().big(true);
	let mut value = state(&integer, "count");
	value.set(Value::Text("9007199254740993".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Integer(9_007_199_254_740_993)));
	assert!(codes(value.as_mut()).await.is_empty());
	value.set(Value::Text("-19.99".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Integer(-19)));
	let old = value.value().cloned();
	assert!(value
		.set(Value::Text("9223372036854775808".into()))
		.is_err());
	assert_eq!(value.value(), old.as_ref());
	assert!(value
		.set(Value::Text("1e999999999999999999".into()))
		.is_err());
	let narrow = IntegerField::default();
	let mut narrow_state = state(&narrow, "count");
	narrow_state.set(Value::Integer(i64::MAX)).unwrap();
	assert_eq!(codes(narrow_state.as_mut()).await, ["integerRange"]);
	let unsigned = IntegerField::default().big(true).unsigned(true);
	let mut unsigned_state = state(&unsigned, "count");
	unsigned_state
		.set(Value::Text(u64::MAX.to_string()))
		.unwrap();
	assert_eq!(unsigned_state.value(), Some(&Value::Unsigned(u64::MAX)));
	assert!(unsigned_state.set(Value::Integer(-1)).is_err());
}

/// Decimals normalize exactly, retain all 65 SQL digits, and reject implicit SQL rounding.
#[tokio::test]
async fn decimal_conversion_is_exact_and_validates_scale_precision_and_bounds() {
	let decimal = DecimalField::default().min("-10.25").max("20.50");
	let mut value = state(&decimal, "amount");
	value.set(Value::Text("+001.2300e1".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Decimal("12.3".into())));
	assert_eq!(
		value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("amount_column"),
		Some(&DbValue::Text("12.3".into()))
	);
	value.set(Value::Text("20.5001".into())).unwrap();
	assert_eq!(codes(value.as_mut()).await, ["max"]);
	value.set(Value::Text("-10.2501".into())).unwrap();
	assert_eq!(codes(value.as_mut()).await, ["min"]);
	value.set(Value::Text("1.00001".into())).unwrap();
	assert_eq!(codes(value.as_mut()).await, ["scale"]);
	let wide = DecimalField::new(65, 0);
	let mut wide_state = state(&wide, "amount");
	let digits = "9".repeat(65);
	wide_state.set(Value::Text(digits.clone())).unwrap();
	assert_eq!(wide_state.value(), Some(&Value::Decimal(digits)));
	assert!(codes(wide_state.as_mut()).await.is_empty());
	assert!(wide_state.set(Value::Text("9".repeat(66))).is_err());
	assert!(DecimalField::new(2, 3)
		.schema(&context(&wide, "amount"))
		.is_err());
	let fractional = DecimalField::new(2, 2);
	let mut fractional_state = state(&fractional, "amount");
	fractional_state.set(Value::Text("0.12".into())).unwrap();
	assert!(codes(fractional_state.as_mut()).await.is_empty());
}

/// Boolean form coercion and numeric SQL defaults remain consistent with MariaDB.
#[tokio::test]
async fn booleans_coerce_forms_and_describe_numeric_defaults() {
	let field = BooleanField::default().with_options(FieldOptions {
		default: Some(FieldDefault::Value(Value::Boolean(true))),
		..FieldOptions::default()
	});
	let mut value = state(&field, "enabled");
	assert_eq!(value.value(), Some(&Value::Boolean(true)));
	for (input, expected) in [
		("on", Value::Boolean(true)),
		("0", Value::Boolean(false)),
		("YES", Value::Boolean(true)),
		("maybe", Value::Null),
	] {
		value.set(Value::Text(input.into())).unwrap();
		assert_eq!(value.value(), Some(&expected));
	}
	assert_eq!(
		field.schema(&context(&field, "enabled")).unwrap().columns[0].default,
		Some(DbValue::Integer(1))
	);
}

/// Literal schema defaults are validated before migration metadata can carry invalid values.
#[test]
fn invalid_literal_defaults_are_rejected_before_schema_generation() {
	let string = StringField::new(3);
	let mut string_context = context(&string, "title");
	string_context.options.default = Some(FieldDefault::Value(Value::Text("too long".into())));
	assert!(string.schema(&string_context).is_err());
	string_context.options.required = true;
	string_context.options.default = Some(FieldDefault::Value(Value::Null));
	assert!(string.schema(&string_context).is_err());
	let integer = IntegerField::default();
	let mut integer_context = context(&integer, "count");
	integer_context.options.default = Some(FieldDefault::Value(Value::Integer(i64::MAX)));
	assert!(integer.schema(&integer_context).is_err());
	let decimal = DecimalField::new(3, 2);
	let mut decimal_context = context(&decimal, "amount");
	decimal_context.options.default = Some(FieldDefault::Value(Value::Text("1.001".into())));
	assert!(decimal.schema(&decimal_context).is_err());
	string_context.options.default = Some(FieldDefault::Factory(std::sync::Arc::new(|| {
		Value::Text("ok".into())
	})));
	assert_eq!(
		string.schema(&string_context).unwrap().columns[0].default,
		None
	);
}

/// Email keeps literal defaults in the schema and validates their format when records are saved.
#[tokio::test]
async fn email_defaults_keep_literal_spelling_and_are_validated_on_save() {
	let email = EmailField::default().with_options(FieldOptions {
		default: Some(FieldDefault::Value(Value::Text("missing-at".into()))),
		..FieldOptions::default()
	});
	let mut value = state(&email, "contact");
	assert_eq!(codes(value.as_mut()).await, ["email"]);
	assert_eq!(
		email.schema(&context(&email, "contact")).unwrap().columns[0].default,
		Some(DbValue::Text("missing-at".into()))
	);
}

/// Timestamp conversion retains UTC milliseconds until the database applies column precision.
#[tokio::test]
async fn timestamps_preserve_utc_and_commit_only_representable_precision() {
	let field = TimestampField::default().precision(3);
	let mut value = state(&field, "published");
	value
		.set(Value::Text("2026-10-10T09:00:00.123987-04:00".into()))
		.unwrap();
	assert_eq!(
		value.value(),
		Some(&Value::Timestamp("2026-10-10T13:00:00.123Z".into()))
	);
	assert_eq!(
		value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("published_column"),
		Some(&DbValue::Text("2026-10-10 13:00:00.123".into()))
	);
	value
		.hydrate(&BTreeMap::from([(
			"published_column".into(),
			DbValue::Text("2026-10-10 13:00:00.123".into()),
		)]))
		.await
		.unwrap();
	assert_eq!(value.display(), Some(json!("2026-10-10T13:00:00.123Z")));
	assert!(!value.dirty());
	value.set(Value::Text("2026-02-30".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Null));
	let seconds = TimestampField::default();
	let mut seconds_value = state(&seconds, "published");
	seconds_value
		.set(Value::Text("2026-10-10T13:00:00.999Z".into()))
		.unwrap();
	assert_eq!(
		seconds_value.value(),
		Some(&Value::Timestamp("2026-10-10T13:00:00.999Z".into()))
	);
	assert_eq!(
		seconds_value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("published_column"),
		Some(&DbValue::Text("2026-10-10 13:00:00.999".into()))
	);
	let auto = TimestampField::default().auto(TimestampAuto::Both);
	let mut auto_value = state(&auto, "updated");
	assert_eq!(auto_value.value(), None);
	assert!(codes(auto_value.as_mut()).await.is_empty());
	assert!(!auto_value.dirty());
	assert_eq!(auto_value.value(), None);
	assert_eq!(
		auto_value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.len(),
		1
	);
	assert_eq!(auto_value.value(), None);
	auto_value.mark_clean();
	assert!(matches!(auto_value.value(), Some(Value::Timestamp(_))));
}

/// JSON retains scalar/object shapes, serializes only once, and preserves state after bad text.
#[tokio::test]
async fn json_fields_support_native_and_text_storage_without_double_encoding() {
	let json_field = JsonField::default();
	let mut value = state(&json_field, "metadata");
	value.set(Value::Text("{\"count\":2}".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Json(json!({"count": 2}))));
	assert_eq!(
		value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("metadata_column"),
		Some(&DbValue::Text("{\"count\":2}".into()))
	);
	assert!(value.set(Value::Text("{invalid".into())).is_err());
	assert_eq!(value.value(), Some(&Value::Json(json!({"count": 2}))));
	value
		.set(Value::Text("\"plain JSON string\"".into()))
		.unwrap();
	assert_eq!(
		value.value(),
		Some(&Value::Json(json!("plain JSON string")))
	);
	value.set(Value::Boolean(true)).unwrap();
	assert_eq!(value.value(), Some(&Value::Json(json!(true))));
	for (field, sql_type) in [
		(JsonStringField::default(), "json"),
		(JsonStringField::text(), "text"),
		(JsonStringField::long_text(), "longtext"),
	] {
		assert_eq!(
			field.schema(&context(&field, "payload")).unwrap().columns[0].sql_type,
			sql_type
		);
		assert_eq!(
			field
				.query_value(&context(&field, "payload"), Value::Json(json!([1, 2])))
				.unwrap(),
			DbValue::Text("[1,2]".into())
		);
	}
}

/// List defaults are independent; normalization, deduplication, cap and validation share one codec.
#[tokio::test]
async fn string_lists_normalize_consistently_and_preserve_uncapped_values() {
	let field = StringListField::default().max_items(3);
	let mut first = state(&field, "tags");
	let second = state(&field, "tags");
	first
		.set(Value::Json(json!([
			" Founders ",
			"Marketing   Teams",
			"founders",
			"",
			"Agencies",
			"Extra"
		])))
		.unwrap();
	assert_eq!(
		first.value(),
		Some(&Value::Json(json!([
			"Founders",
			"Marketing Teams",
			"Agencies"
		])))
	);
	assert_eq!(second.value(), Some(&Value::Json(json!([]))));
	assert_eq!(
		first
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("tags_column"),
		Some(&DbValue::Text(
			"[\"Founders\",\"Marketing Teams\",\"Agencies\"]".into()
		))
	);
	first
		.set(Value::Text("[\" SEO \",3,true,\"seo\",\"Agency\"]".into()))
		.unwrap();
	assert_eq!(first.value(), Some(&Value::Json(json!(["SEO", "3", "true"]))));
	let strict = StringListField::default().max_items(2).truncate(false);
	let mut strict_state = state(&strict, "tags");
	strict_state
		.set(Value::Text("one,two\nthree".into()))
		.unwrap();
	assert_eq!(codes(strict_state.as_mut()).await, ["maxItems"]);
	let unlimited = StringListField::default();
	let mut unlimited_state = state(&unlimited, "tags");
	unlimited_state
		.set(Value::Json(json!([
			"1", "2", "3", "4", "5", "6", "7", "8", "9"
		])))
		.unwrap();
	assert_eq!(
		unlimited_state.display().unwrap().as_array().unwrap().len(),
		9
	);
	assert!(codes(unlimited_state.as_mut()).await.is_empty());
}

/// Native vectors round-trip binary data and reject invalid floats before SQL construction.
#[tokio::test]
async fn vectors_decode_binary_and_own_native_index_and_selection_policy() {
	let field = VectorField::new(3);
	assert!(!field.default_options().selected_by_default);
	let mut value = state(&field, "embedding");
	value.set(Value::Text("[0.1,-0.2,0.3]".into())).unwrap();
	assert_eq!(value.value(), Some(&Value::Vector(vec![0.1, -0.2, 0.3])));
	assert_eq!(
		value
			.prepare_write(WriteMode::Insert)
			.await
			.unwrap()
			.get("embedding_column"),
		Some(&DbValue::Vector(vec![0.1, -0.2, 0.3]))
	);
	let bytes = [0.1_f32, -0.2, 0.3]
		.into_iter()
		.flat_map(f32::to_le_bytes)
		.collect();
	value
		.hydrate(&BTreeMap::from([(
			"embedding_column".into(),
			DbValue::Bytes(bytes),
		)]))
		.await
		.unwrap();
	assert_eq!(value.value(), Some(&Value::Vector(vec![0.1, -0.2, 0.3])));
	assert!(value.set(Value::Bytes(vec![1, 2, 3])).is_err());
	assert!(value.set(Value::Vector(vec![f32::INFINITY])).is_err());
	assert!(value.set(Value::Json(json!([1e100]))).is_err());
	value.set(Value::Vector(vec![1.0])).unwrap();
	assert_eq!(codes(value.as_mut()).await, ["dimensions"]);
	let mut required_context = context(&field, "embedding");
	required_context.options.required = true;
	let schema = field.schema(&required_context).unwrap();
	assert!(schema.indexes[0].vector);
	assert!(!schema.columns[0].nullable);
	let mut required = field.bind(required_context.clone(), BindMode::Create);
	required.set(Value::Vector(vec![])).unwrap();
	// TypeScript VectorField.collectErrors returns presence errors immediately for an empty value.
	assert_eq!(codes(required.as_mut()).await, ["required"]);
	required.set(Value::Vector(vec![1.0])).unwrap();
	assert_eq!(codes(required.as_mut()).await, ["dimensions"]);
	assert!(field
		.clone()
		.index(false)
		.schema(&required_context)
		.unwrap()
		.indexes
		.is_empty());
	assert!(VectorField::new(0)
		.schema(&context(&field, "embedding"))
		.is_err());
	assert!(VectorField::new(3)
		.index(true)
		.schema(&context(&field, "embedding"))
		.is_err());
}

/// All sixteen public scalar definitions provide real schema and frontend contracts.
#[test]
fn every_concrete_scalar_type_contributes_schema_and_ui() {
	let fields: Vec<Box<dyn FieldDefinition>> = vec![
		Box::new(StringField::default()),
		Box::new(TextField::default()),
		Box::new(EmailField::default()),
		Box::new(UrlField::default()),
		Box::new(CharUuidField::default()),
		Box::new(UlidField::default()),
		Box::new(ChoiceStringField::new(["draft", "published"])),
		Box::new(IntegerField::default()),
		Box::new(BigIncrementsField::default()),
		Box::new(DecimalField::default()),
		Box::new(BooleanField::default()),
		Box::new(TimestampField::default()),
		Box::new(JsonField::default()),
		Box::new(JsonStringField::default()),
		Box::new(StringListField::default()),
		Box::new(VectorField::new(3)),
	];
	assert_eq!(fields.len(), 16);
	for field in fields {
		let schema = field.schema(&context(field.as_ref(), "value")).unwrap();
		assert_eq!(schema.columns.len(), 1);
		assert!(!schema.columns[0].sql_type.is_empty());
		assert!(field.ui().form.is_some());
	}
}
