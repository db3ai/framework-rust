use super::{Rule, Rules, assert_valid, validate};
use serde_json::json;

/// Checks the public validations against the same input and failures as the other editions.
#[test]
#[ignore = "requires the shared contract directory"]
fn shared_request_validation() {
	#[derive(serde::Deserialize)]
	struct Fixture {
		version: u8,
		cases: Vec<Case>,
	}
	#[derive(serde::Deserialize)]
	struct Case {
		id: String,
		data: serde_json::Value,
		rules: std::collections::BTreeMap<String, Vec<Declaration>>,
		errors: Vec<serde_json::Value>,
	}
	#[derive(serde::Deserialize)]
	#[serde(untagged)]
	enum Declaration {
		Shorthand(String),
		Typed {
			#[serde(rename = "use")]
			name: Option<String>,
			choices: Option<Vec<serde_json::Value>>,
			message: Option<String>,
		},
	}
	let root = std::path::PathBuf::from(
		std::env::var_os("DB3_CONTRACTS_DIR").expect("shared contracts directory"),
	);
	let fixture: Fixture = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/request-validation-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture.version, 1);
	for scenario in fixture.cases {
		let rules: Rules = scenario
			.rules
			.into_iter()
			.map(|(field, declarations)| {
				let rules = declarations
					.into_iter()
					.map(|declaration| match declaration {
						Declaration::Shorthand(rule) => Rule::parse(&rule).unwrap(),
						Declaration::Typed {
							name,
							choices,
							message,
						} => {
							let rule = if let Some(choices) = choices {
								Rule::In(choices)
							} else {
								Rule::parse(&name.expect("typed rule name")).unwrap()
							};
							if let Some(message) = message {
								rule.message(message)
							} else {
								rule
							}
						}
					})
					.collect();
				(field, rules)
			})
			.collect();
		let result = validate(&scenario.data, &rules);
		assert_eq!(
			result.valid(),
			scenario.errors.is_empty(),
			"{}",
			scenario.id
		);
		assert_eq!(
			serde_json::to_value(&result.errors).unwrap(),
			json!(scenario.errors),
			"{}",
			scenario.id
		);
		assert_eq!(
			result.data,
			scenario.data.as_object().cloned().unwrap_or_default(),
			"{}",
			scenario.id
		);
		match assert_valid(&scenario.data, &rules) {
			Ok(data) => {
				assert!(result.valid(), "{}", scenario.id);
				assert_eq!(data, result.data, "{}", scenario.id);
			}
			Err(error) => {
				assert!(!result.valid(), "{}", scenario.id);
				assert_eq!(error.0, result.errors, "{}", scenario.id);
			}
		}
	}
}

/// Preserves input types, presence distinctions, UTF16length and safe errors.
#[test]
fn validates_without_coercion_or_secret_echo() {
	let rules = Rules::from([
		(
			"age".into(),
			vec![Rule::Required, Rule::Integer, Rule::Min(18.0)],
		),
		("email".into(), vec![Rule::Email]),
		("optional".into(), vec![Rule::Nullable, Rule::Url]),
		("title".into(), vec![Rule::MaxLength(2)]),
	]);
	let input = json!({"age":"42","email":"steve@example.com","optional":"","title":"😀"});
	let result = validate(&input, &rules);
	assert!(result.valid());
	assert_eq!(result.data["age"], "42");
	let result = validate(
		&json!({"age":null,"email":"private invalid value","title":"😀x"}),
		&rules,
	);
	assert_eq!(result.errors.len(), 3);
	assert!(!format!("{:?}", result.errors).contains("private invalid value"));
	assert!(assert_valid(&json!([]), &rules).is_err());
}

/// Covers the full rule set and rejects unknown or malformed shorthand at construction.
#[test]
fn typed_and_shorthand_rules_cover_formats_and_choices() {
	for rule in [
		"required",
		"nullable",
		"string",
		"number",
		"integer",
		"boolean",
		"email",
		"url",
		"array",
		"object",
		"ulid",
		"uuid",
		"min:1",
		"max:3",
		"minLength:1",
		"maxLength:4",
		"in:a,b",
		"regex:/^[a-z]+$/",
	] {
		assert!(Rule::parse(rule).is_ok(), "{rule}");
	}
	assert!(Rule::parse("unknown").is_err());
	assert!(Rule::parse("regex:[").is_err());
	let rules = Rules::from([
		("url".into(), vec![Rule::Url]),
		("uuid".into(), vec![Rule::Uuid]),
		("id".into(), vec![Rule::Ulid]),
		("enabled".into(), vec![Rule::Boolean]),
		(
			"choice".into(),
			vec![Rule::In(vec![json!(1), json!("two")])],
		),
	]);
	assert!(validate(&json!({"url":"example.com","uuid":"123e4567-e89b-12d3-a456-426614174000","id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","enabled":"yes","choice":"1"}),&rules).valid());
}

/// Model-derived rules protect hidden/generated fields and retain concrete string constraints.
#[test]
fn model_rules_follow_writable_request_policy() {
	use crate::db::fields::{StringField, UlidField};
	use crate::db::{Field, Model, RequestPolicy};
	let model = Model::new(
		"notes",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("title", StringField::new(3)).required(),
			Field::new("secret", StringField::new(20)).hidden(),
		],
	)
	.unwrap();
	let rules = model.validation_rules(&RequestPolicy::default()).unwrap();
	assert!(!rules.contains_key("id"));
	assert!(!rules.contains_key("secret"));
	assert!(!validate(&json!({"title":"long"}), &rules).valid());
}

/// Rule shorthand preserves finite numeric notation and stateless JavaScript regex flags.
#[test]
fn regex_flags_and_numeric_notation_follow_request_contracts() {
	let rules = std::collections::BTreeMap::from([
		(
			"slug".into(),
			vec![super::Rule::parse("regex:/^[a-z]+$/i").unwrap()],
		),
		(
			"number".into(),
			vec![super::Rule::Number, super::Rule::Integer],
		),
	]);
	let result = super::validate(&serde_json::json!({"slug":"HELLO","number":"0x10"}), &rules);
	assert!(result.valid());
	assert_eq!(result.data["number"], "0x10");
	assert!(super::Rule::parse("regex:/value/g").is_err());
	assert!(super::Rule::parse("regex:/value/ii").is_err());
}

/// Request email validation keeps the actual TypeScript ASCII/length boundary.
#[test]
fn email_rule_rejects_unicode_domains_and_overlong_local_data() {
	let rules = std::collections::BTreeMap::from([("email".into(), vec![super::Rule::Email])]);
	assert!(super::validate(&serde_json::json!({"email":"name+tag@example.com"}), &rules).valid());
	assert!(!super::validate(&serde_json::json!({"email":"name@例.com"}), &rules).valid());
	assert!(
		!super::validate(
			&serde_json::json!({"email":format!("{}@example.com","x".repeat(255))}),
			&rules
		)
		.valid()
	);
}
