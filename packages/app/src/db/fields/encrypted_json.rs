//! Authenticated JSON field storage bound to its owning table and physical column.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use super::core::{
	BindMode, BoundField, DbRow, DbValue, DbWriteData, FieldContext, FieldDefinition, FieldError,
	FieldFuture, FieldOptions, FieldSchema, Generation, StorageType, Value, WriteMode,
};
use crate::db::DbError;
use crate::security::Security;

/// A decoded backend JSON value encrypted through the shared application service.
///
/// Encryption is randomized and authenticated with `table:column` ownership data.
/// The field is always omitted from public output and cannot be directly queried.
#[derive(Clone)]
pub struct EncryptedJsonField {
	security: Arc<Security>,
}

impl EncryptedJsonField {
	/// Reuses an explicitly configured security service without ambient global state.
	pub fn new(security: Arc<Security>) -> Self {
		Self { security }
	}
}

impl FieldDefinition for EncryptedJsonField {
	/// Leaves encrypted storage out of the database editor's code metadata.
	fn field_settings(
		&self,
		_schema: &FieldSchema,
	) -> Option<crate::db::field_settings::FieldSetting> {
		None
	}

	/// Keeps backend access available while excluding the field from public JSON.
	fn default_options(&self) -> FieldOptions {
		FieldOptions {
			hidden: true,
			..FieldOptions::default()
		}
	}

	/// Requires opt-in for derived request rules and keeps public projections private.
	fn always_hidden(&self) -> bool {
		true
	}

	/// Creates independently owned decoded values for this record binding.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		Box::new(EncryptedJsonState {
			context,
			security: Arc::clone(&self.security),
			value: None,
			original: None,
			assigned: false,
			loaded: mode == BindMode::Create,
		})
	}

	/// Declares ciphertext storage and rejects defaults or indexes over randomized data.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if context.options.default.is_some()
			|| context.options.index
			|| context.options.unique
			|| context.options.primary
			|| context.options.generated != Generation::None
		{
			return Err(DbError::Definition(
				"encrypted JSON fields cannot be defaulted, generated, primary, unique, or indexed"
					.into(),
			));
		}
		Ok(FieldSchema::column(context, "longtext", StorageType::Text))
	}

	/// Prevents predicates against randomized ciphertext or accidental plaintext bindings.
	fn query_value(&self, context: &FieldContext, _input: Value) -> Result<DbValue, DbError> {
		Err(DbError::Fields(vec![context.error(
			"query",
			"encrypted JSON fields cannot be queried directly",
		)]))
	}
}

/// Record-local secret data, intentionally without diagnostic value formatting.
struct EncryptedJsonState {
	context: FieldContext,
	security: Arc<Security>,
	value: Option<Value>,
	original: Option<Value>,
	assigned: bool,
	loaded: bool,
}

impl EncryptedJsonState {
	/// Supplies the exact ownership context authenticated by the TypeScript framework.
	fn additional_data(&self) -> String {
		format!("{}:{}", self.context.table, self.context.column)
	}

	/// Produces a sanitized field-scoped error without ciphertext or decoded JSON.
	fn failure(&self, code: &str, message: &str) -> DbError {
		DbError::Fields(vec![self.context.error(code, message)])
	}

	/// Keeps JSON null consistent with explicit empty field values and SQL NULL.
	fn normalized_json(value: serde_json::Value) -> Value {
		if value.is_null() {
			Value::Null
		} else {
			Value::Json(value)
		}
	}
}

impl BoundField for EncryptedJsonState {
	/// Allows explicit trusted backend reads of selected and decrypted JSON.
	fn value(&self) -> Option<&Value> {
		self.value.as_ref()
	}

	/// Parses decoded JSON or a JSON document without including invalid input in errors.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		let parsed = match value {
			Value::Null => Value::Null,
			Value::Text(text) if text.is_empty() => Value::Null,
			Value::Text(text) => {
				Self::normalized_json(serde_json::from_str(&text).map_err(|_| {
					self.failure("json", "encrypted field input must contain valid JSON")
				})?)
			}
			Value::Json(value) => Self::normalized_json(value),
			Value::Float(value) if !value.is_finite() => {
				return Err(self.failure(
					"json",
					"encrypted field input must contain finite JSON numbers",
				));
			}
			value => Self::normalized_json(value.to_json()),
		};
		self.value = Some(parsed);
		self.loaded = true;
		self.assigned = true;
		Ok(())
	}

	/// Reports explicit assignment or successful selection and decryption.
	fn loaded(&self) -> bool {
		self.loaded
	}

	/// Includes explicit equal-value assignment so requested re-encryption is possible.
	fn dirty(&self) -> bool {
		self.assigned || self.value != self.original
	}

	/// Decrypts selected ciphertext only and rejects values copied from other columns.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		Box::pin(async move {
			let Some(value) = row.get(&self.context.column) else {
				return Ok(());
			};
			let value = match value {
				DbValue::Null => Value::Null,
				DbValue::Text(text) if text.is_empty() => Value::Null,
				DbValue::Text(text) => Self::normalized_json(
					self.security
						.decrypt_json(text, self.additional_data().as_bytes())
						.map_err(|_| {
							self.failure(
								"decrypt",
								"encrypted JSON could not be authenticated and decrypted",
							)
						})?,
				),
				_ => {
					return Err(self.failure(
						"storage",
						"encrypted JSON storage must contain ciphertext text",
					));
				}
			};
			self.value = Some(value);
			self.loaded = true;
			self.mark_clean();
			Ok(())
		})
	}

	/// Validates only loaded secret data, preserving projected-out required fields on updates.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		Box::pin(async move {
			if mode == WriteMode::Update && !self.loaded {
				return Ok(vec![]);
			}
			let empty = self.value.as_ref().is_none_or(Value::is_empty)
				|| matches!(&self.value, Some(Value::Json(serde_json::Value::String(text))) if text.is_empty());
			if self.context.options.required && empty {
				Ok(vec![self.context.error("required", "value is required")])
			} else {
				Ok(vec![])
			}
		})
	}

	/// Encrypts a fresh payload while retaining decoded state if persistence later fails.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			if !self.loaded || (mode == WriteMode::Update && !self.dirty()) {
				return Ok(BTreeMap::new());
			}
			let Some(value) = &self.value else {
				return Ok(BTreeMap::new());
			};
			let stored = match value {
				Value::Null => DbValue::Null,
				Value::Json(value) => DbValue::Text(
					self.security
						.encrypt_json(value, self.additional_data().as_bytes())
						.map_err(|_| {
							self.failure("encrypt", "encrypted JSON could not be encrypted")
						})?,
				),
				_ => return Err(self.failure("type", "encrypted field input must be JSON")),
			};
			Ok(BTreeMap::from([(self.context.column.clone(), stored)]))
		})
	}

	/// Commits the decoded value's baseline only after successful persistence.
	fn mark_clean(&mut self) {
		self.original = self.value.clone();
		self.assigned = false;
	}

	/// Omits secrets regardless of any caller-supplied visibility options.
	fn display(&self) -> Option<serde_json::Value> {
		None
	}

	/// Provides the standard extension boundary without exposing private secret fields.
	fn as_any(&self) -> &dyn Any {
		self
	}

	/// Provides the standard mutable extension boundary without public secret state.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}
