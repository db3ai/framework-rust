//! Database names and the native vector storage conventions owned by each dialect.

use super::{fields::DbValue, DbError};
use crate::config::{trim_ecmascript, ConfigError};

/// Dialect names used when declaring vector fields or inspecting database settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Dialect {
	/// MariaDB with native vector indexes and cosine distance.
	MariaDb,
	/// MySQL with native vector storage.
	MySql,
	/// PostgreSQL with the pgvector type.
	Postgres,
}

impl Dialect {
	/// Resolves the framework's database connection aliases.
	pub fn resolve(name: &str) -> Result<Self, ConfigError> {
		match trim_ecmascript(name).to_ascii_lowercase().as_str() {
			"mariadb" => Ok(Self::MariaDb),
			"mysql" | "mysql2" => Ok(Self::MySql),
			"postgres" | "pgsql" | "pg" => Ok(Self::Postgres),
			_ => Err(ConfigError("unsupported database dialect".into())),
		}
	}

	/// Returns the canonical dialect name.
	pub fn name(self) -> &'static str {
		match self {
			Self::MariaDb => "mariadb",
			Self::MySql => "mysql",
			Self::Postgres => "postgres",
		}
	}

	/// Returns the dimension limit for a declared vector.
	pub fn max_vector_dimensions(self) -> usize {
		match self {
			Self::MariaDb | Self::MySql => 16_383,
			Self::Postgres => 16_000,
		}
	}

	/// Reports whether the vector declaration contributes a native vector index.
	pub fn supports_vector_indexes(self) -> bool {
		self == Self::MariaDb
	}

	/// Reports whether the dialect defines a cosine similarity expression.
	pub fn supports_vector_similarity_search(self) -> bool {
		matches!(self, Self::MariaDb | Self::Postgres)
	}

	/// Renders a native vector declaration with optional explicit dimensions.
	pub fn vector_column_type(self, dimensions: Option<usize>) -> Result<String, DbError> {
		let limit = self.max_vector_dimensions();
		match dimensions {
			Some(value) if value == 0 || value > limit => Err(DbError::Definition(format!(
				"vector dimensions must be between 1 and {limit}"
			))),
			Some(value) => Ok(format!("vector({value})")),
			None => Ok("vector".into()),
		}
	}

	/// Returns MySQL float32 bytes or the JSON input used by MariaDB and pgvector.
	pub fn vector_value(self, vector: &[f32]) -> Result<DbValue, DbError> {
		if vector.len() > self.max_vector_dimensions()
			|| vector.iter().any(|number| !number.is_finite())
		{
			return Err(DbError::Validation(vec!["invalid native vector".into()]));
		}
		Ok(match self {
			Self::MySql => DbValue::Bytes(
				vector
					.iter()
					.flat_map(|number| number.to_le_bytes())
					.collect(),
			),
			Self::MariaDb | Self::Postgres => DbValue::Text(vector_text(vector)),
		})
	}
}

/// Serializes finite text-vector input with the JSON zero convention.
pub(super) fn vector_text(vector: &[f32]) -> String {
	let values: Vec<f64> = vector
		.iter()
		.map(|value| {
			if *value == 0.0 {
				0.0
			} else {
				f64::from(*value)
			}
		})
		.collect();
	serde_json::json!(values).to_string()
}
