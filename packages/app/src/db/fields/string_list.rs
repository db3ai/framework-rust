//! JSON-backed normalized lists with per-record defaults and explicit truncation.

use std::collections::HashSet;

use serde_json::{Value as JsonValue, value::RawValue};

use super::core::*;
use super::json::{JsonField, json_array};
use super::json_document::coerce_json_text;
use crate::config::{is_ecmascript_space, trim_ecmascript};
use crate::db::DbError;
use crate::validation::Rule;

/// A deduplicated list of strings serialized to JSON.
#[derive(Clone)]
pub struct StringListField {
	max_items: Option<usize>,
	truncate: bool,
	options: FieldOptions,
}

impl Default for StringListField {
	/// Creates an uncapped list with a detached empty-array default for each new record.
	fn default() -> Self {
		Self {
			max_items: None,
			truncate: true,
			options: FieldOptions {
				default: Some(FieldDefault::Value(Value::Json(serde_json::json!([])))),
				..FieldOptions::default()
			},
		}
	}
}

impl StringListField {
	/// Caps retained item count, or validation count when truncation is disabled.
	pub fn max_items(mut self, max: usize) -> Self {
		self.max_items = Some(max);
		self
	}
	/// Controls whether overflow is truncated or reported as a validation failure.
	pub fn truncate(mut self, truncate: bool) -> Self {
		self.truncate = truncate;
		self
	}
	/// Replaces reusable common defaults before model-level overrides.
	pub fn with_options(mut self, options: FieldOptions) -> Self {
		self.options = options;
		self
	}
	/// Validates JSON list syntax before lazily converting the retained items.
	fn parse_text(&self, text: &str, context: &FieldContext) -> Result<Value, DbError> {
		let text = trim_ecmascript(text);
		if !text.starts_with('[') {
			return self.normalize(text.split(['\n', ',']).map(|item| Ok(item.to_owned())));
		}
		let items: Vec<&RawValue> =
			serde_json::from_str(text).map_err(|_| invalid_list(context))?;
		self.normalize(
			items
				.into_iter()
				.map(|item| coerce_json_text(item, 0).ok_or_else(|| invalid_list(context))),
		)
	}
	/// Retains the first spelling of each normalized tag and applies the configured item cap.
	fn normalize(
		&self,
		items: impl IntoIterator<Item = Result<String, DbError>>,
	) -> Result<Value, DbError> {
		let mut seen = HashSet::new();
		let mut normalized = vec![];
		let mut items = items.into_iter();
		while !self.truncate || self.max_items.is_none_or(|max| normalized.len() < max) {
			let Some(item) = items.next() else { break };
			let item = item?;
			let item = item
				.split(is_ecmascript_space)
				.filter(|part| !part.is_empty())
				.collect::<Vec<_>>()
				.join(" ");
			if !item.is_empty() && seen.insert(item.to_lowercase()) {
				normalized.push(JsonValue::String(item));
			}
		}
		Ok(Value::Json(JsonValue::Array(normalized)))
	}
}

/// Reports malformed or non-coercible input without exposing any list items.
fn invalid_list(context: &FieldContext) -> DbError {
	DbError::Fields(vec![
		context.error("json", "list input must contain a valid JSON array"),
	])
}

impl ScalarCodec for StringListField {
	/// Returns common list defaults including independent empty JSON arrays.
	fn default_options(&self) -> FieldOptions {
		self.options.clone()
	}
	/// Normalizes whitespace, removes blanks and case-insensitive duplicates, then applies a cap.
	fn parse(&self, value: Value, context: &FieldContext) -> Result<Value, DbError> {
		match value {
			Value::Text(text) | Value::Json(JsonValue::String(text)) => {
				self.parse_text(&text, context)
			}
			Value::Json(JsonValue::Array(items)) => {
				self.normalize(items.into_iter().filter_map(|item| {
					if let JsonValue::String(text) = item {
						Some(Ok(text))
					} else {
						None
					}
				}))
			}
			_ => Ok(Value::Json(JsonValue::Array(vec![]))),
		}
	}
	/// Exposes configured defaults as supplied and normalizes them when written.
	fn parse_default(&self, value: Value, _context: &FieldContext) -> Result<Value, DbError> {
		Ok(if matches!(value, Value::Json(JsonValue::Null)) {
			Value::Null
		} else {
			value
		})
	}
	/// Applies the configured application default for older SQL NULL rows.
	fn default_for_null(&self, context: &FieldContext) -> Option<Value> {
		context.options.default.as_ref().map(FieldDefault::evaluate)
	}
	/// Hydrates persisted JSON arrays before applying list normalization.
	fn decode(&self, value: &DbValue, context: &FieldContext) -> Result<Value, DbError> {
		let value = JsonField::default().decode(value, context)?;
		self.parse(value, context)
	}
	/// Normalizes and serializes list content without sharing mutable array state.
	fn encode(&self, value: &Value, context: &FieldContext) -> Result<DbValue, DbError> {
		let value = self.parse(value.clone(), context)?;
		JsonField::default().encode(&value, context)
	}
	/// Reports excess item count when normalization has deliberately retained all entries.
	fn validate_value(&self, value: &Value, context: &FieldContext) -> Vec<FieldError> {
		if json_array(value)
			.is_some_and(|values| self.max_items.is_some_and(|max| values.len() > max))
		{
			vec![context.error(
				"maxItems",
				"list contains more than the configured maximum items",
			)]
		} else {
			vec![]
		}
	}
	/// Encodes a lookup without applying the write-only overflow rule.
	fn query_value(&self, context: &FieldContext, input: Value) -> Result<DbValue, DbError> {
		let value = self.parse(input, context)?;
		JsonField::default().encode(&value, context)
	}
	/// Checks the shape and raw item count of request data before model conversion.
	fn request_rules(&self, context: &FieldContext) -> Result<Vec<Rule>, DbError> {
		let presence = if context.options.required || context.options.primary {
			Rule::Required
		} else {
			Rule::Nullable
		};
		let mut rules = vec![presence, Rule::Array];
		if let Some(max_items) = self.max_items {
			rules.push(Rule::Max(max_items as f64));
		}
		Ok(rules)
	}
	/// Describes JSON array storage without a shared database default.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		Ok(FieldSchema::column(context, "json", StorageType::Text))
	}
	/// Describes the logical JSON array to the database editor.
	fn field_settings(&self) -> Option<crate::db::field_settings::FieldSetting> {
		use crate::db::field_settings::{FieldSetting, FieldSettingKind};
		Some(FieldSetting::typed(FieldSettingKind::Json))
	}

	/// Publishes the JSON list editor and configured item limit.
	fn ui(&self) -> FieldUi {
		let mut ui = FieldUi {
			form: Some("DomJsonListInput".into()),
			search: None,
			..FieldUi::default()
		};
		if let Some(max) = self.max_items {
			ui.props.insert("maxItems".into(), max.into());
		}
		ui
	}
}
