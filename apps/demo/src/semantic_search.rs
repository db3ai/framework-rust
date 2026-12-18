//! Searches current, opted-in Notes embeddings with the field-owned native query.

use super::DemoServices;
use super::note_generation::generation_error;
use super::note_routes::valid_id;
use super::provider_routes::{error, response};
use db3_app::ai::CallContext;
use db3_app::db::fields::{StringField, UlidField, VectorField};
use db3_app::db::{Database, DbError, Field, Model, Value, VectorSimilarityOptions};
use db3_app::http::{Request, Response};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::sync::{Arc, OnceLock};

const DIMENSIONS: usize = 1536;
pub(super) const INDEX: &str = "/api/notes/:id/embedding-index";
pub(super) const RELATED: &str = "/api/notes/:id/related";

pub(super) const STORAGE: &str = "CREATE TABLE IF NOT EXISTS demo_note_embeddings (
	note_id CHAR(26) NOT NULL PRIMARY KEY,
	input_hash BINARY(32) NOT NULL,
	model VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
	embedding VECTOR(1536) NOT NULL,
	VECTOR INDEX note_cosine (embedding) DISTANCE=cosine,
	FOREIGN KEY (note_id) REFERENCES demo_notes(id) ON DELETE CASCADE
) ENGINE=InnoDB";

pub(super) const VIEW: &str = "CREATE OR REPLACE SQL SECURITY INVOKER VIEW demo_note_search AS
	SELECT note.id, note.owner, note.title, entry.model, entry.embedding
	FROM demo_notes AS note JOIN demo_note_embeddings AS entry ON entry.note_id=note.id
	WHERE entry.input_hash=UNHEX(SHA2(CONCAT(note.title,CHAR(10,10),note.body),256))";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IndexSelection {
	request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SearchSelection {
	request_id: String,
	limit: Option<u32>,
	max_distance: Option<f64>,
}

/// Uses the authorized note context and an exact retained receipt for indexing or search.
pub(super) async fn handle(
	services: &DemoServices,
	path: &str,
	request: &Request,
	model: &str,
	text: &str,
	context: &CallContext,
) -> Response {
	let (Some(owner), Some(note)) = (&context.user, &context.scope) else {
		return error(404, "Note not found.");
	};
	if request.body.len() > 32768 {
		return error(400, "Invalid related-note search options.");
	}
	let (request_id, limit, max_distance) = if path == INDEX {
		let Ok(selected) = serde_json::from_slice::<IndexSelection>(&request.body) else {
			return error(400, "Invalid embedding request identity.");
		};
		(selected.request_id, 10, None)
	} else {
		let Ok(selected) = serde_json::from_slice::<SearchSelection>(&request.body) else {
			return error(400, "Invalid related-note search options.");
		};
		(
			selected.request_id,
			selected.limit.unwrap_or(10),
			selected.max_distance,
		)
	};
	if !valid_id(&request_id)
		|| !(1..=20).contains(&limit)
		|| max_distance.is_some_and(|value| !(0.0..=2.0).contains(&value))
	{
		return error(400, "Invalid related-note search options.");
	}
	let Some(store) = services.ai.store() else {
		return error(503, "AI generation tracking is unavailable.");
	};
	let vector = match store
		.retained_embedding(&request_id, text, model, context)
		.await
	{
		Ok(result) => result.vector,
		Err(failure) => return generation_error(failure),
	};
	if vector.len() != DIMENSIONS
		|| vector.iter().any(|value| !value.is_finite())
		|| !vector.iter().any(|value| *value != 0.0)
	{
		return error(422, "Search needs a nonzero 1536-component embedding.");
	}
	if path == INDEX {
		return match index_embedding(&services.database, owner, note, text, model, &vector).await {
			Ok(()) => response(204, JsonValue::Null),
			Err(_) => error(500, "The request could not be completed."),
		};
	}
	match related(
		&services.database,
		owner,
		note,
		model,
		vector,
		limit,
		max_distance,
	)
	.await
	{
		Ok(notes) => response(200, json!({ "notes": notes })),
		Err(_) => error(500, "The request could not be completed."),
	}
}

/// Writes only when the live note still belongs to the caller and matches the embedding source.
async fn index_embedding(
	database: &Database,
	owner: &str,
	note: &str,
	text: &str,
	model: &str,
	vector: &[f32],
) -> Result<(), DbError> {
	sqlx::query("INSERT INTO demo_note_embeddings (note_id,input_hash,model,embedding)
		SELECT id,UNHEX(SHA2(?,256)),?,VEC_FromText(?) FROM demo_notes
		WHERE id=? AND owner=? AND UNHEX(SHA2(CONCAT(title,CHAR(10,10),body),256))=UNHEX(SHA2(?,256))
		ON DUPLICATE KEY UPDATE input_hash=VALUES(input_hash),model=VALUES(model),embedding=VALUES(embedding)")
		.bind(text).bind(model).bind(json!(vector).to_string()).bind(note).bind(owner).bind(text)
		.execute(database.executor()).await?;
	Ok(())
}

/// Binds the view to a query model whose vector stays out of ordinary output.
fn note_search_model() -> &'static Arc<Model> {
	static NOTE_SEARCH: OnceLock<Arc<Model>> = OnceLock::new();
	NOTE_SEARCH.get_or_init(|| {
		Model::new(
			"demo_note_search",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("owner", StringField::new(26)).required(),
				Field::new("title", StringField::new(120)).required(),
				Field::new("model", StringField::new(255)).required(),
				Field::new("embedding", VectorField::new(DIMENSIONS).index(false))
					.required()
					.hidden(),
			],
		)
		.expect("valid note search view definition")
	})
}

/// Projects only public identities, titles, and measured distances for current owned notes.
async fn related(
	database: &Database,
	owner: &str,
	note: &str,
	model: &str,
	vector: Vec<f32>,
	limit: u32,
	max_distance: Option<f64>,
) -> Result<Vec<JsonValue>, DbError> {
	let rows = note_search_model()
		.query(database)
		.where_eq("owner", Value::Text(owner.into()))?
		.where_eq("model", Value::Text(model.into()))?
		.where_not_eq("id", Value::Text(note.into()))?
		.where_vector_similar_to(
			"embedding",
			vector,
			VectorSimilarityOptions {
				max_distance,
				..Default::default()
			},
		)?
		.order_by("id", false)?
		.select(&["id", "title"])?
		.limit(limit)
		.all()
		.await?;
	let mut matches = Vec::with_capacity(rows.len());
	for row in rows {
		if let Some(distance) = row.vector_distance("distance") {
			matches.push(json!({
				"id": row.get("id")?.map(Value::to_json),
				"title": row.get("title")?.map(Value::to_json),
				"distance": distance,
			}));
		}
	}
	Ok(matches)
}
