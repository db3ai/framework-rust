//! Password fields with private, retry-safe pending and committed hash state.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use zeroize::Zeroizing;

use super::core::{
	BindMode, BoundField, DbRow, DbValue, DbWriteData, FieldContext, FieldDefinition, FieldError,
	FieldFuture, FieldOptions, FieldSchema, FieldUi, Generation, StorageType, Value, WriteMode,
};
use super::string::text_input;
use crate::db::DbError;
use crate::security::ScryptPasswordHash;

/// A password definition whose record state never exposes plaintext or hashes.
///
/// Password writes use the application-shared scrypt provider. Empty assignment
/// preserves an existing credential; changing a password requires nonempty text.
#[derive(Clone)]
pub struct PasswordField {
	provider: Arc<ScryptPasswordHash>,
	min_length: usize,
	length: u32,
}

impl Default for PasswordField {
	/// Uses the established minimum length and compatible scrypt parameters.
	fn default() -> Self {
		Self::new(Arc::new(ScryptPasswordHash::default()))
	}
}

impl PasswordField {
	/// Reuses the configured application password provider for every bound record.
	pub fn new(provider: Arc<ScryptPasswordHash>) -> Self {
		Self {
			provider,
			min_length: 12,
			length: 255,
		}
	}

	/// Sets the minimum plaintext length using db3-compatible UTF-16 code units.
	pub fn min_length(mut self, length: usize) -> Self {
		self.min_length = length;
		self
	}

	/// Sets the SQL varchar capacity used for the versioned password hash.
	pub fn length(mut self, length: u32) -> Self {
		self.length = length;
		self
	}
}

impl FieldDefinition for PasswordField {
	/// Always hides password data from ordinary record serialization.
	fn default_options(&self) -> FieldOptions {
		FieldOptions {
			hidden: true,
			..FieldOptions::default()
		}
	}

	/// Requires an explicit hidden-field policy before deriving credential request rules.
	fn always_hidden(&self) -> bool {
		true
	}

	/// Allocates custom state containing no shared plaintext between records.
	fn bind(&self, context: FieldContext, mode: BindMode) -> Box<dyn BoundField> {
		Box::new(PasswordState {
			context,
			provider: Arc::clone(&self.provider),
			min_length: self.min_length,
			hash: None,
			pending: None,
			prepared: None,
			assigned: false,
			loaded: mode == BindMode::Create,
		})
	}

	/// Declares hash storage and rejects value-generation settings that cannot be safe.
	fn schema(&self, context: &FieldContext) -> Result<FieldSchema, DbError> {
		if self.length == 0
			|| context.options.primary
			|| context.options.default.is_some()
			|| context.options.generated != Generation::None
		{
			return Err(DbError::Definition("password fields cannot be primary, generated, or defaulted and require nonzero storage length".into()));
		}
		Ok(FieldSchema::column(
			context,
			format!("varchar({})", self.length),
			StorageType::Text,
		))
	}

	/// Rejects predicates that could accidentally query plaintext or expose hash storage.
	fn query_value(&self, context: &FieldContext, _input: Value) -> Result<DbValue, DbError> {
		Err(DbError::Fields(vec![context.error(
			"query",
			"password fields cannot be queried directly",
		)]))
	}

	/// Leaves password storage out of the database editor's code metadata.
	fn field_settings(&self, _schema: &FieldSchema) -> Option<crate::db::field_settings::FieldSetting> {
		None
	}

	/// Publishes the password input component without enabling scalar search controls.
	fn ui(&self) -> FieldUi {
		FieldUi {
			form: Some("DomPasswordInput".into()),
			search: None,
			props: BTreeMap::from([("minLength".into(), self.min_length.into())]),
		}
	}
}

/// Private credential lifecycle exposed only for explicit password verification.
///
/// Pending plaintext is zeroized when replaced, successfully committed, or dropped.
/// No `Debug` implementation is provided for any secret-bearing state.
pub struct PasswordState {
	context: FieldContext,
	provider: Arc<ScryptPasswordHash>,
	min_length: usize,
	hash: Option<String>,
	pending: Option<Zeroizing<String>>,
	prepared: Option<String>,
	assigned: bool,
	loaded: bool,
}

impl PasswordState {
	/// Accepts a service-derived verifier without exposing it as an assignable application value.
	pub(crate) fn stage_prepared_hash(&mut self, hash: String) {
		self.pending = None;
		self.prepared = Some(hash);
		self.assigned = true;
		self.loaded = true;
	}

	/// Checks private committed state against the verifier owned by the calling service.
	pub(crate) fn stored_hash_matches(&self, expected: Option<&str>) -> bool {
		self.hash.as_deref() == expected
	}

	/// Verifies against the committed or hydrated credential, never an unsaved change.
	pub async fn verify_password(&self, plaintext: &str) -> Result<bool, DbError> {
		match &self.hash {
			Some(hash) => self
				.provider
				.verify(plaintext, hash)
				.await
				.map_err(|_| self.failure("verify", "password verification could not complete")),
			None => Ok(false),
		}
	}

	/// Creates a safe field-scoped failure without preserving protected values.
	fn failure(&self, code: &str, message: &str) -> DbError {
		DbError::Fields(vec![self.context.error(code, message)])
	}
}

impl BoundField for PasswordState {
	/// Hides both plaintext and the committed hash behind an explicit null value.
	fn value(&self) -> Option<&Value> {
		static HIDDEN: Value = Value::Null;
		self.loaded.then_some(&HIDDEN)
	}

	/// Replaces pending input while preserving the committed credential until save succeeds.
	fn set(&mut self, value: Value) -> Result<(), DbError> {
		let pending = match text_input(value, false, &self.context)? {
			Value::Null => None,
			Value::Text(value) => Some(Zeroizing::new(value)),
			_ => return Err(self.failure("string", "password input must be text")),
		};
		self.pending = pending;
		self.prepared = None;
		self.assigned = self.pending.is_some() || (self.context.options.required && self.hash.is_none());
		self.loaded = true;
		Ok(())
	}

	/// Distinguishes an unloaded credential from an explicitly populated password field.
	fn loaded(&self) -> bool {
		self.loaded
	}

	/// Reports a pending change or a missing required password assigned explicitly.
	fn dirty(&self) -> bool {
		self.assigned
	}

	/// Loads a stored hash and clears all pending input only for an actually selected column.
	fn hydrate<'a>(&'a mut self, row: &'a DbRow) -> FieldFuture<'a, ()> {
		Box::pin(async move {
			let Some(value) = row.get(&self.context.column) else {
				return Ok(());
			};
			self.hash = match value {
				DbValue::Null => None,
				DbValue::Text(value) if value.is_empty() => None,
				DbValue::Text(value) => Some(value.clone()),
				_ => {
					return Err(
						self.failure("storage", "password storage must contain a hash string")
					)
				}
			};
			self.pending = None;
			self.prepared = None;
			self.assigned = false;
			self.loaded = true;
			Ok(())
		})
	}

	/// Checks required and length rules without disclosing plaintext in validation failures.
	fn validate(&mut self, mode: WriteMode) -> FieldFuture<'_, Vec<FieldError>> {
		Box::pin(async move {
			if mode == WriteMode::Update && !self.loaded {
				return Ok(vec![]);
			}
			let mut errors = vec![];
			if self.context.options.required && self.hash.is_none() && self.pending.is_none() && self.prepared.is_none() {
				errors.push(self.context.error("required", "password is required"));
			}
			if self
				.pending
				.as_ref()
				.is_some_and(|value| value.encode_utf16().count() < self.min_length)
			{
				errors.push(
					self.context
						.error("minLength", "password does not meet the minimum length"),
				);
			}
			Ok(errors)
		})
	}

	/// Hashes pending input once and retains it across failed SQL writes for a safe retry.
	fn prepare_write(&mut self, mode: WriteMode) -> FieldFuture<'_, DbWriteData> {
		Box::pin(async move {
			if !self.loaded || (mode == WriteMode::Update && !self.assigned) {
				return Ok(BTreeMap::new());
			}
			if let Some(plaintext) = &self.pending {
				if self.prepared.is_none() {
					self.prepared = Some(self.provider.hash(plaintext).await.map_err(|_| {
						self.failure("hash", "password hashing could not complete")
					})?);
				}
			}
			let hash = if mode == WriteMode::Insert {
				self.prepared.as_ref().or(self.hash.as_ref())
			} else {
				self.prepared.as_ref()
			};
			Ok(match hash {
				Some(hash) => {
					BTreeMap::from([(self.context.column.clone(), DbValue::Text(hash.clone()))])
				}
				None => BTreeMap::new(),
			})
		})
	}

	/// Commits a prepared hash and clears plaintext only after successful persistence.
	fn mark_clean(&mut self) {
		if let Some(prepared) = self.prepared.take() {
			self.hash = Some(prepared);
		}
		self.pending = None;
		self.assigned = false;
	}

	/// Omits passwords regardless of user-supplied visibility options.
	fn display(&self) -> Option<serde_json::Value> {
		None
	}

	/// Supports explicit verification through `PasswordState` without exposing hash data.
	fn as_any(&self) -> &dyn Any {
		self
	}

	/// Supports typed lifecycle extensions without making private state public.
	fn as_any_mut(&mut self) -> &mut dyn Any {
		self
	}
}
