//! Owner-scoped Notes HTTP actions and committed WebSocket invalidations.

use super::{
	DemoResult, DemoServices, NoteCreated,
	provider_routes::{error, response},
};
use db3_app::App;
use db3_app::db::{ActiveRecord, DbError, Value as FieldValue, with_query_monitor_category};
use db3_app::http::{Method, Request, Response, Router, path_parameters, record_http_error};
use db3_app::logging::Level;
use db3_app::validation::{Rule, Rules, validate};
use db3_app::websocket::{SocketContext, WebSocketEndpoint, WebSocketError, WebSockets};
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use tokio::sync::Mutex;

const NOTES: &str = "/api/notes";
const NOTE: &str = "/api/notes/:id";
const SESSION_SOCKET: &str = "/ws/notes/session";
static NOTE_WRITE_RULES: LazyLock<Rules> = LazyLock::new(|| {
	Rules::from([
		("title".into(), vec![Rule::String, Rule::MaxLength(120)]),
		("body".into(), vec![Rule::String, Rule::MaxLength(20_000)]),
	])
});

/// Registers the portable Notes CRUD endpoints against the persisted application model.
pub(super) fn mount(router: &mut Router, services: Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path) in [
		(Method::Get, NOTES),
		(Method::Post, NOTES),
		(Method::Get, NOTE),
		(Method::Patch, NOTE),
		(Method::Delete, NOTE),
	] {
		let services = Arc::clone(&services);
		let origin = origin.to_owned();
		router.route(method, path, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			with_query_monitor_category("notes", async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let reply = match services.viewer(&request).await {
					Ok(Some(user)) => {
						let parameters = path_parameters(&host).unwrap_or_default();
						handle(
							&services,
							&host,
							&user.id,
							parameters.get("id").map(String::as_str),
							&request,
						)
						.await
					}
					Ok(None) => Ok(error(401, "Please sign in.")),
					Err(failure) => Err(failure),
				};
				Ok(reply.unwrap_or_else(|failure| {
					if matches!(failure.downcast_ref::<DbError>(), Some(DbError::NotFound)) {
						error(404, "Note not found.")
					} else {
						record_http_error(&host, failure);
						error(500, "The request could not be completed.")
					}
				}))
			})
		})?;
	}
	Ok(())
}

/// Reads or changes only the viewer's eligible records.
async fn handle(
	services: &DemoServices,
	host: &App,
	owner: &str,
	id: Option<&str>,
	request: &Request,
) -> DemoResult<Response> {
	if request.method == Method::Post {
		let Some((Some(title), Some(body))) = note_fields(request) else {
			return Ok(invalid());
		};
		let Some(note) = create(services, host, owner, &title, &body).await? else {
			return Ok(error(401, "Please sign in."));
		};
		return Ok(response(201, json!({"note": note})));
	}
	let Some(id) = id else {
		return super::note_listing::list(services, owner, request.query.as_deref()).await;
	};
	if !valid_id(id) {
		return Ok(invalid());
	}
	if request.method == Method::Get {
		return Ok(match find(services, owner, id).await? {
			Some(note) => response(200, json!({"note":note.to_json()})),
			None => error(404, "Note not found."),
		});
	}
	let fields = if request.method == Method::Patch {
		let Some(fields) = note_fields(request) else {
			return Ok(invalid());
		};
		Some(fields)
	} else {
		None
	};
	let note = match mutate_owned(services, owner, id, fields).await {
		Ok(Some(note)) => note,
		Ok(None) => return Ok(error(404, "Note not found.")),
		Err(DbError::Sql(failure)) if super::attachment_routes::is_foreign_key(&failure) => {
			return Ok(error(409, "Remove this note's attachments first."));
		}
		Err(failure) => return Err(failure.into()),
	};
	if request.method == Method::Delete {
		super::notes_stats::forget(host, owner).await;
		publish(services, owner, id, "deleted").await;
		return Ok(response(200, json!({"ok":true})));
	}
	publish(services, owner, id, "updated").await;
	Ok(response(200, json!({"note":note.to_json()})))
}

/// Rechecks current note ownership under the same row lock used for its mutation.
async fn mutate_owned(
	services: &DemoServices,
	owner: &str,
	id: &str,
	fields: Option<(Option<String>, Option<String>)>,
) -> Result<Option<ActiveRecord>, DbError> {
	services
		.database
		.transaction(|scope| async move {
			let note = services
				.model
				.query_in(&scope)
				.where_eq("id", FieldValue::Text(id.into()))?
				.where_eq("owner", FieldValue::Text(owner.into()))?
				.for_update()?
				.first()
				.await?;
			let Some(mut note) = note else {
				return Ok(None);
			};
			if let Some((title, body)) = fields {
				for (field, value) in [("title", title), ("body", body)] {
					if let Some(value) = value {
						note.set(field, FieldValue::Text(value))?;
					}
				}
				note.save().await?;
			} else {
				note.delete().await?;
			}
			Ok(Some(note))
		})
		.await
}

/// Keeps both HTTP surfaces on the same save, notification and invalidation path.
pub(super) async fn create(
	services: &DemoServices,
	host: &App,
	owner: &str,
	title: &str,
	body: &str,
) -> DemoResult<Option<Value>> {
	let accounts = format!(
		"SELECT id FROM `{}` WHERE id=? LOCK IN SHARE MODE",
		services.auth.identity_table()
	);
	// Keep the owner present through the insert so a merge either moves this note
	// or prevents the old account's request from creating it.
	let record = services
		.database
		.transaction(|scope| async move {
			if scope
				.fetch_optional(sqlx::query(&accounts).bind(owner))
				.await?
				.is_none()
			{
				return Ok(None);
			}
			let mut record = services.model.create_in(&scope);
			record
				.set("title", FieldValue::Text(title.into()))?
				.set("body", FieldValue::Text(body.into()))?
				.set("owner", FieldValue::Text(owner.into()))?
				.save()
				.await?;
			Ok(Some(record))
		})
		.await?;
	let Some(record) = record else {
		return Ok(None);
	};
	super::notes_stats::forget(host, owner).await;
	let note = record.to_json();
	let id = note["id"].as_str().ok_or("saved note is missing its ID")?;
	host.events()
		.dispatch(NoteCreated {
			user: owner.into(),
			id: id.into(),
			title: title.into(),
		})
		.await?;
	Ok(Some(note))
}

/// Uses the same owner condition for reads, writes and ongoing resource delivery.
pub(super) async fn find(
	services: &DemoServices,
	owner: &str,
	id: &str,
) -> Result<Option<ActiveRecord>, DbError> {
	services
		.model
		.query(&services.database)
		.where_eq("id", FieldValue::Text(id.into()))?
		.where_eq("owner", FieldValue::Text(owner.into()))?
		.first()
		.await
}

/// Checks the canonical uppercase ID format before using a caller-provided resource ID.
pub(super) fn valid_id(id: &str) -> bool {
	id.len() == 26 && id.bytes().all(|byte| {
		matches!(byte, b'0'..=b'9' | b'A'..=b'H' | b'J'..=b'K' | b'M'..=b'N' | b'P'..=b'T' | b'V'..=b'Z')
	})
}

/// Validates only the supplied mutable fields and retains omission for partial edits.
fn note_fields(request: &Request) -> Option<(Option<String>, Option<String>)> {
	if request.body.len() > 96 * 1024 {
		return None;
	}
	let value: Value = serde_json::from_slice(&request.body).ok()?;
	let fields = value.as_object()?;
	if fields.is_empty()
		|| fields.keys().any(|key| !NOTE_WRITE_RULES.contains_key(key))
		|| !validate(&value, &NOTE_WRITE_RULES).valid()
	{
		return None;
	}
	Some((
		note_text(fields.get("title"))?,
		note_text(fields.get("body"))?,
	))
}

/// Distinguishes absent text from null and applies the Notes trimming convention.
fn note_text(value: Option<&Value>) -> Option<Option<String>> {
	match value {
		None => Some(None),
		Some(value) => {
			let text = value.as_str()?.trim();
			(!text.is_empty()).then(|| Some(text.to_owned()))
		}
	}
}

/// Keeps rejected field responses uniform across owned Notes routes.
fn invalid() -> Response {
	error(400, "Check the supplied fields and their length limits.")
}

/// Invalidates committed snapshots. A delivery problem cannot change the saved record.
pub(super) async fn publish(services: &DemoServices, owner: &str, id: &str, operation: &str) {
	if let Some(sockets) = services.sockets.get() {
		let account = format!("notes:{owner}");
		let note = format!("note:{id}");
		let session = format!("notes-session:{owner}");
		let data = json!({"noteId":id,"operation":operation});
		let (account_send, note_send, session_send) = tokio::join!(
			sockets.publish(&account, "changed", data.clone()),
			sockets.publish(&note, "changed", data.clone()),
			sockets.publish_members(&session, json!({"type":"notes.changed","data":data})),
		);
		if account_send.is_err() || note_send.is_err() || session_send.is_err() {
			let _ = services.log.write(
				Level::Warn,
				"Could not publish committed Notes change",
				Default::default(),
			);
		}
	}
}

/// Mounts trusted account membership and exposes only each viewer's local connection count.
pub(super) fn mount_session(router: &mut Router, sockets: &Arc<WebSockets>) -> DemoResult {
	let service = Arc::downgrade(sockets);
	sockets.mount(
		router,
		SESSION_SOCKET,
		WebSocketEndpoint::new().on_open(move |context| {
			let service = service.clone();
			async move {
				let (Some(sockets), Some(owner)) = (service.upgrade(), context.user_id()) else {
					return Err(WebSocketError("Notes session is unavailable"));
				};
				let membership = sockets.join(&format!("notes-session:{owner}"), &context)?;
				let last = Arc::new(Mutex::new(0));
				let listener = sockets.on_presence(SESSION_SOCKET, {
					let context = context.clone();
					let last = Arc::clone(&last);
					move || {
						let (service, context, last) =
							(service.clone(), context.clone(), Arc::clone(&last));
						async move {
							if let Some(sockets) = service.upgrade() {
								send_presence(&sockets, &context, &last).await;
							}
						}
					}
				});
				send_presence(&sockets, &context, &last).await;
				let signal = context.signal().clone();
				tokio::spawn(async move {
					signal.cancelled().await;
					drop((listener, membership));
				});
				Ok(())
			}
		}),
	)?;
	Ok(())
}

/// Serializes fresh snapshots and emits only changes to the authenticated recipient's own count.
async fn send_presence(sockets: &WebSockets, context: &SocketContext, last: &Mutex<usize>) {
	let mut last = last.lock().await;
	let Some(user) = sockets
		.presence(SESSION_SOCKET)
		.into_iter()
		.find(|item| Some(item.user_id.as_str()) == context.user_id())
	else {
		return;
	};
	if *last != user.connections {
		*last = user.connections;
		context
			.send(json!({"type":"presence","users":[user]}))
			.await;
	}
}
