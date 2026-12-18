//! Queries and persists real records for the scriptable console.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::db::{Database, Model, Value as FieldValue};

use super::Request;

/// Runs a logical-field query through the app's model and its field-owned serialization.
pub(super) async fn query(
	model: &Arc<Model>,
	database: &Database,
	request: Request,
) -> Result<Value, String> {
	let mut query = model.query(database);
	for filter in request.filters {
		query = query
			.where_eq(&filter.field, field_value(filter.value))
			.map_err(|error| error.to_string())?;
	}
	for ordering in request.order {
		let descending = match ordering.direction.to_ascii_lowercase().as_str() {
			"asc" => false,
			"desc" => true,
			_ => return Err("sort direction must be asc or desc".into()),
		};
		query = query
			.order_by(&ordering.field, descending)
			.map_err(|error| error.to_string())?;
	}
	if let Some(limit) = request.limit {
		query = query.limit(limit);
	}
	match request.result.as_str() {
		"all" if request.limit == Some(0) => Ok(json!([])),
		"first" if request.limit == Some(0) => Ok(Value::Null),
		"all" => query
			.all()
			.await
			.map(|rows| Value::Array(rows.iter().map(|row| row.to_json()).collect())),
		"first" => query
			.first()
			.await
			.map(|row| row.map_or(Value::Null, |row| row.to_json())),
		"count" => query.count().await.map(|count| json!(count)),
		"patch" => {
			let values = request
				.values
				.into_iter()
				.map(|(field, value)| (field, field_value(value)));
			query
				.patch(values.collect())
				.await
				.map(|count| json!(count))
		}
		_ => return Err("query result must be all, count, first or patch".into()),
	}
	.map_err(|error| error.to_string())
}

/// Applies changed logical fields to one new or freshly loaded record.
pub(super) async fn save(
	model: &Arc<Model>,
	database: &Database,
	request: Request,
) -> Result<Value, String> {
	let mut row = if let Some(key) = request.key {
		model
			.query(database)
			.where_eq(model.primary_key(), field_value(key))
			.map_err(|error| error.to_string())?
			.first_or_fail()
			.await
			.map_err(|error| error.to_string())?
	} else {
		model.create(database)
	};
	for (field, value) in request.values {
		row.set(&field, field_value(value))
			.map_err(|error| error.to_string())?;
	}
	row.save().await.map_err(|error| error.to_string())?;
	Ok(row.to_json())
}

/// Keeps JSON scalars typed for the owning field's validator and database codec.
fn field_value(value: Value) -> FieldValue {
	match value {
		Value::Null => FieldValue::Null,
		Value::Bool(value) => FieldValue::Boolean(value),
		Value::String(value) => FieldValue::Text(value),
		Value::Number(number) => {
			if let Some(value) = number.as_i64() {
				FieldValue::Integer(value)
			} else if let Some(value) = number.as_u64() {
				FieldValue::Unsigned(value)
			} else {
				FieldValue::Float(number.as_f64().expect("JSON number is finite"))
			}
		}
		value => FieldValue::Json(value),
	}
}
