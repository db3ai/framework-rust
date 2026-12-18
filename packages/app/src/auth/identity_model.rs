//! Field-composed account models for application-owned identity attributes.

use std::sync::Arc;

use crate::db::fields::{EmailField, Generation, StringField, TimestampField, UlidField};
use crate::db::{DbError, Field, Model};

/// A model built from Auth-owned canonical fields and application-owned extensions.
#[derive(Clone)]
pub struct IdentityModel {
	records: Arc<Model>,
}

impl IdentityModel {
	/// Defines the Auth model on the service's configured table with additional application fields.
	pub fn define(
		table: impl Into<String>,
		additional_fields: Vec<Field>,
	) -> Result<Self, DbError> {
		let mut fields = vec![
			Field::new("id", UlidField::default().generated(Generation::None)),
			Field::new("name", StringField::new(255)).required(),
			Field::new("email", EmailField::default()).required(),
			Field::new("emailVerifiedAt", TimestampField::default().precision(3))
				.column("email_verified_at"),
			Field::new("avatarUrl", StringField::new(2048)).column("avatar_url"),
		];
		fields.extend(additional_fields);
		Ok(Self {
			records: Model::new(table, "id", fields)?,
		})
	}

	/// Returns the field model for adding record behavior and defining application migrations.
	pub fn records(&self) -> &Arc<Model> {
		&self.records
	}
}
