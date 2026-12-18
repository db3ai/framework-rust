//! Owner-scoped read model for a note and one ready attachment.

use std::sync::Arc;

use db3_app::db::{
	fields::{StringField, UlidField},
	with_query_monitor_category, Field, ModelProjectionOptions, Projection, ProjectionField,
};
use db3_app::http::{path_parameters, record_http_error, Method, Router};
use serde_json::json;

use super::{
	attachment_routes::{KEY, SCOPE},
	note_routes::valid_id,
	provider_routes::{error, response},
	DemoResult, DemoServices,
};

/// Mounts a private joined overview and resolves its field codecs once during startup.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>) -> DemoResult {
	let mut fields = ModelProjectionOptions {
		fields: Some(&["id", "title"]),
		..Default::default()
	}
	.fields(&services.model);
	fields.extend([
		ProjectionField::from_model(&services.model, "createdAt")?.alias("note_created_at"),
		ProjectionField::new(
			Field::new("attachmentId", UlidField::default()).column("attachment_id"),
		),
		ProjectionField::new(
			Field::new("attachmentName", StringField::new(255)).column("attachment_name"),
		),
	]);
	let projection = Arc::new(Projection::new(fields)?);
	router.route(
		Method::Get,
		"/api/notes/:id/overview",
		move |request, host| {
			let services = Arc::clone(&services);
			let projection = Arc::clone(&projection);
			with_query_monitor_category("notes", async move {
				let result = async {
					let Some(user) = services.viewer(&request).await? else {
						return Ok(error(401, "Please sign in."));
					};
					let parameters = path_parameters(&host).unwrap_or_default();
					let Some(id) = parameters.get("id").filter(|id| valid_id(id)) else {
						return Ok(error(
							400,
							"Check the supplied fields and their length limits.",
						));
					};
					// Older installations give Notes and media tables different collations.
					// Compare their scope keys to the same bound identifier.
					let query = sqlx::query(
						"SELECT n.id,n.title,CAST(n.created_at AS CHAR) AS note_created_at,
					f.id AS attachment_id,f.name AS attachment_name
					FROM demo_notes n
					LEFT JOIN db3_media_files f ON f.id=(
						SELECT file.id FROM demo_note_attachments a
						JOIN db3_media_files file ON file.id=a.file_id AND file.status='ready'
						JOIN db3_media_libraries l ON l.id=file.library_id
						WHERE a.note_id=? AND l.scope_type=? AND l.scope_id=? AND l.library_key=?
						ORDER BY file.id DESC LIMIT 1
					)
					WHERE n.id=? AND n.owner=?",
					)
					.bind(id)
					.bind(SCOPE)
					.bind(id)
					.bind(KEY)
					.bind(id)
					.bind(&user.id);
					match query.fetch_optional(services.database.executor()).await? {
						Some(row) => Ok(response(
							200,
							json!({"overview":projection.from_mysql_row(&row).await?}),
						)),
						None => Ok(error(404, "Note not found.")),
					}
				}
				.await;
				Ok(
					result.unwrap_or_else(|failure: Box<dyn std::error::Error + Send + Sync>| {
						record_http_error(&host, failure);
						error(500, "The request could not be completed.")
					}),
				)
			})
		},
	)?;
	Ok(())
}
