//! Validated native cosine projections for field-owned MariaDB vectors.

use sqlx::QueryBuilder;
use sqlx::mysql::MySql;

use super::fields::DbValue;
use super::dialect::vector_text;
use super::{DbError, Model, Value};

/// Chooses the sort direction for a computed cosine distance.
#[derive(Clone, Copy)]
pub enum VectorOrder {
	/// Return the closest vectors first.
	Nearest,
	/// Return the farthest vectors first.
	Farthest,
}

/// Controls one distance projection and its optional inclusive cutoff.
pub struct VectorSimilarityOptions {
	/// Result alias used to read the projected distance.
	pub alias: String,
	/// Maximum accepted cosine distance.
	pub max_distance: Option<f64>,
	/// Direction for this distance, or None to preserve the caller's other ordering.
	pub order: Option<VectorOrder>,
}

impl Default for VectorSimilarityOptions {
	/// Projects `distance` and sorts closest first.
	fn default() -> Self {
		Self {
			alias: "distance".into(),
			max_distance: None,
			order: Some(VectorOrder::Nearest),
		}
	}
}

#[derive(Clone)]
pub(super) struct VectorProjection {
	pub alias: String,
	pub max_distance: Option<f64>,
	expression: String,
	vector: String,
}

impl VectorProjection {
	/// Resolves the logical vector field using its own parser and checks the projection name.
	pub(super) fn new(
		model: &Model,
		name: &str,
		input: Vec<f32>,
		options: VectorSimilarityOptions,
		existing: &[Self],
	) -> Result<Self, DbError> {
		let field = model.field(name)?;
		if let Some(dialect) = field.definition().vector_dialect() {
			if !dialect.supports_vector_similarity_search() {
				return Err(DbError::Definition(format!(
					"vector similarity search is unavailable for the {} dialect",
					dialect.name()
				)));
			}
		}
		let alias = options.alias;
		let valid_alias = alias.len() <= 64
			&& alias
				.bytes()
				.next()
				.is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
			&& alias
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
		if !valid_alias
			|| model
				.fields()
				.iter()
				.any(|field| field.name.eq_ignore_ascii_case(&alias))
			|| model
				.schemas()
				.iter()
				.flat_map(|schema| &schema.columns)
				.any(|column| column.name.eq_ignore_ascii_case(&alias))
			|| existing
				.iter()
				.any(|projection| projection.alias.eq_ignore_ascii_case(&alias))
		{
			return Err(DbError::Definition(
				"invalid or conflicting vector distance alias".into(),
			));
		}
		if input.is_empty() {
			return Err(DbError::Validation(vec!["query vector is empty".into()]));
		}
		if options
			.max_distance
			.is_some_and(|value| !value.is_finite() || value < 0.0)
		{
			return Err(DbError::Validation(vec![
				"maximum vector distance must be finite and nonnegative".into(),
			]));
		}
		let DbValue::Vector(vector) = field
			.definition()
			.query_value(&field.context(model.table()), Value::Vector(input))?
		else {
			return Err(DbError::Definition(format!("field {name} is not a vector")));
		};
		Ok(Self {
			alias,
			max_distance: options.max_distance,
			expression: format!(
				"VEC_DISTANCE_COSINE(`{}`.`{}`,VEC_FromText(",
				model.table(),
				field.column
			),
			vector: vector_text(&vector),
		})
	}

	/// Appends one bound distance expression for either a projection or its cutoff.
	pub(super) fn append(&self, sql: &mut QueryBuilder<'_, MySql>) {
		sql.push(&self.expression)
			.push_bind(self.vector.clone())
			.push("))");
	}
}
