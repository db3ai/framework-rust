//! App-owned account fields and a private preferences endpoint.

use std::sync::Arc;

use db3_app::auth::IdentityModel;
use db3_app::db::fields::StringField;
use db3_app::db::{ActiveRecord, BehaviorFuture, DbError, Field, RecordBehavior, Value};
use db3_app::http::{record_http_error, Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::json;

use super::provider_routes::{error, read_body, response};
use super::{DemoResult, DemoServices};

struct NotesLifecycle;

impl RecordBehavior for NotesLifecycle {
	/// Gives newly registered accounts their first private Notes lifecycle stage.
	fn before_save<'a>(&'a self, record: &'a mut ActiveRecord) -> BehaviorFuture<'a> {
		Box::pin(async move {
			if !record.persisted() {
				record.set("lifecycleStage", Value::Text("account_created".into()))?;
			}
			Ok(())
		})
	}
}

/// Extends the Auth account model with Notes fields and the registration behavior.
pub(super) fn model(table: &str) -> Result<IdentityModel, DbError> {
	let model = IdentityModel::define(
		table,
		vec![
			Field::new("noteView", StringField::new(4)).column("notes_view"),
			Field::new("lifecycleStage", StringField::new(32))
				.column("notes_lifecycle_stage")
				.hidden(),
		],
	)?;
	model
		.records()
		.attach_behavior("notes_account_creation", Arc::new(NotesLifecycle))?;
	Ok(model)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Preferences {
	note_view: String,
}

/// Mounts the preferences endpoint using the configured identity and current session.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	for method in [Method::Get, Method::Post] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		let limit = if method == Method::Post { 32 * 1024 } else { crate::NOTES_BODY_LIMIT };
		router.route_with_body_limit(method, "/api/account/preferences", limit, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method == Method::Post && request.headers.get("origin") != Some(&origin)
				{
					return Ok(error(403, "Request origin is not allowed."));
				}
				Ok(handle(&services, &request).await.unwrap_or_else(|failure| {
					record_http_error(&host, failure);
					error(500, "The request could not be completed.")
				}))
			}
		})?;
	}
	Ok(())
}

/// Reads or changes only the signed-in identity's app-owned view field.
async fn handle(services: &DemoServices, request: &Request) -> DemoResult<Response> {
	let Some(user) = services.viewer(request).await? else {
		return Ok(error(401, "Please sign in."));
	};
	let Some(mut record) = services.auth.identity_record(&user.id).await? else {
		return Ok(error(401, "Please sign in."));
	};
	if request.method == Method::Post {
		let Some(input) = read_body::<Preferences>(request)
			.filter(|data| matches!(data.note_view.as_str(), "list" | "grid"))
		else {
			return Ok(error(400, "Choose list or grid for the Notes view."));
		};
		record.set("noteView", Value::Text(input.note_view))?;
		record.save().await?;
	}
	let note_view = match record.get("noteView")? {
		Some(Value::Text(value)) if value == "grid" => "grid",
		_ => "list",
	};
	Ok(response(200, json!({"preferences":{"noteView":note_view}})))
}
