//! Canonical URL storage with configurable protocol and hostname policy.

use serde_json::Value as JsonValue;

use super::core::*;
use super::string::{length_errors, primitive_input, text_input, text_storage, text_ui};
use crate::db::DbError;
use crate::validation::Rule;

/// An optional URL stored in LONGTEXT with explicit normalization policy.
#[derive(Clone)]
pub struct UrlField {
	max_length: Option<usize>,
	allowed_protocols: Vec<String>,
	default_protocol: String,
	require_dotted_hostname: bool,
	trim: bool,
	options: FieldOptions,
}

impl Default for UrlField {
	/// Defaults to HTTPS, HTTP(S)-only input, and the original dotted-hostname check.
	fn default() -> Self {
		Self {
			max_length: Some(2000),
			allowed_protocols: vec!["http".into(), "https".into()],
			default_protocol: "https".into(),
			require_dotted_hostname: true,
			trim: true,
			options: FieldOptions::default(),
		}
	}
}

impl UrlField {
	/// Sets the application maximum length while retaining LONGTEXT storage.
	pub fn max_length(mut self, max: usize) -> Self {
		self.max_length = Some(max);
		self
	}
	/// Removes the application length bound while retaining LONGTEXT storage.
	pub fn without_length_limit(mut self) -> Self {
		self.max_length = None;
		self
	}
	/// Controls removal of surrounding whitespace before normalization.
	pub fn trim(mut self, trim: bool) -> Self {
		self.trim = trim;
		self
	}
	/// Replaces the accepted schemes; trailing colons are accepted for TS-config compatibility.
	pub fn allowed_protocols(
		mut self,
		schemes: impl IntoIterator<Item = impl Into<String>>,
	) -> Self {
		self.allowed_protocols = schemes
			.into_iter()
			.map(|value| value.into().trim_end_matches(':').to_ascii_lowercase())
			.collect();
		self
	}
	/// Sets the scheme used for input lacking a scheme and authority separator.
	pub fn default_protocol(mut self, scheme: impl Into<String>) -> Self {
		self.default_protocol = scheme
			.into()
			.trim_end_matches("://")
			.trim_end_matches(':')
			.to_ascii_lowercase();
		self
	}
	/// Controls whether the parsed hostname must contain a dot.
	pub fn require_public_hostname(mut self, required: bool) -> Self {
		self.require_dotted_hostname = required;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Canonicalizes a URL and checks its configured scheme and hostname shape.
	fn normalize(&self, value: &str) -> Option<String> {
		let parsed = crate::url::parse_form(value, &self.default_protocol).ok()?;
		if !self
			.allowed_protocols
			.iter()
			.any(|scheme| scheme == parsed.scheme())
		{
			return None;
		}
		if self.require_dotted_hostname && !parsed.host_str().is_some_and(|host| host.contains('.'))
		{
			return None;
		}
		Some(parsed.to_string())
	}
}

impl ScalarCodec for UrlField {
	/// Returns reusable URL defaults.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Canonicalizes caller input and maps unparseable URLs to null.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		Ok(match text_input(value, self.trim, context)? {
			Value::Text(text) => self.normalize(&text).map_or(Value::Null, Value::Text),
			_ => Value::Null,
		})
	}
	/// Defaults carry the caller's literal application value.
	fn parse_default(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		match value {
			Value::Text(_) | Value::Null => Ok(value),
			other => self.parse(other, context),
		}
	}
	/// Preserves the exact stored URL text, including empty and legacy spellings.
	fn decode(&self, value: &DbValue, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(primitive_input(value))
	}
	/// Encodes nullable URL text without reprocessing saved defaults.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		text_storage(value, context)
	}
	/// Binds a fresh literal default or a null URL.
	fn initial_value(&self, context: &FieldContext) -> Option<Value> {
		Some(self.default_for_null(context).unwrap_or(Value::Null))
	}
	/// Evaluates the configured application default for SQL NULL.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Projects the configured default when the bound URL is empty.
	fn display_value(&self, value: &Value, context: &FieldContext) -> JsonValue {
		if value.is_empty() {
			if let Some(fallback) = self.default_for_null(context) {
				return self
					.parse_default(fallback, context)
					.unwrap_or(Value::Null)
					.to_json();
			}
		}
		value.to_json()
	}
	/// Validates the URL length and protocol/hostname policy.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		let mut errors = length_errors(value, self.max_length, context);
		if let Value::Text(value) = value {
			if !value.is_empty() && self.normalize(value).is_none() {
				errors.push(context.error("url", "value must be a valid URL"));
			}
		}
		errors
	}
	/// Canonicalizes query input without applying the current write length constraint.
	fn query_value(&self, context: &FieldContext, value: Value) -> Result<DbValue, DbError> {
		self.encode(&self.parse(value, context)?, context)
	}
	/// Publishes request rules in the same order as the TypeScript URL builder.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		let presence = if context.options.required {
			Rule::Required
		} else {
			Rule::Nullable
		};
		let mut rules = vec![presence, Rule::String];
		if let Some(maximum) = self.max_length {
			rules.push(Rule::MaxLength(maximum));
		}
		rules.push(Rule::Url);
		Ok(rules)
	}
	/// Describes LONGTEXT storage for full URLs.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		Ok(FieldSchema::column(context, "longtext", StorageType::Text))
	}
	/// Uses the database editor's URL control.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Url))
	}

	/// Publishes the URL-specific form hint and maximum length.
	fn ui(&self) -> FieldUi {
		text_ui("DomUrlInput", self.max_length)
	}
}
