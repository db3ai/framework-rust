//! Notes inbox routes and current note-ownership policy.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};

use db3_app::http::{path_parameters, Method, Request, Response, Router};
use db3_app::in_app::{
	ChangedFuture, InAppError, InAppMessage, InboxChanged, InboxQuery, PolicyFuture, Presentation,
	Scope, ScopeOperation, ScopePolicy, SendOptions, Severity, Transition,
};
use db3_app::websocket::{WebSocketEndpoint, WebSocketError, WebSockets};
use serde::Deserialize;
use serde_json::json;

use super::provider_routes::{error, response};
use super::{note_routes, DemoResult, DemoServices};

/// Exposes the current app's note access and sends recipient-only invalidations after commit.
#[derive(Default)]
pub(super) struct Hooks(OnceLock<Weak<DemoServices>>);

impl Hooks {
	/// Binds app policy ownership without keeping its service graph alive through a cycle.
	pub(super) fn bind(&self, services: &Arc<DemoServices>) -> DemoResult {
		self.0
			.set(Arc::downgrade(services))
			.map_err(|_| "Notes inbox already bound")?;
		Ok(())
	}
}

impl ScopePolicy for Hooks {
	/// Checks note ownership at each receive, read and state-change boundary.
	fn authorize(
		&self,
		user: String,
		scope: Scope,
		_operation: ScopeOperation,
	) -> PolicyFuture<'_> {
		Box::pin(async move {
			if scope.kind == "account" {
				return true;
			}
			let (Some(services), Some(note)) =
				(self.0.get().and_then(Weak::upgrade), scope.id.as_deref())
			else {
				return false;
			};
			scope.kind == "note"
				&& note_routes::find(&services, &user, note)
					.await
					.is_ok_and(|record| record.is_some())
		})
	}
}

impl InboxChanged for Hooks {
	/// Sends a private refresh hint through the app's local WebSocket service.
	fn changed(&self, user: String) -> ChangedFuture<'_> {
		Box::pin(async move {
			if let Some(services) = self.0.get().and_then(Weak::upgrade) {
				if let Some(sockets) = services.sockets.get() {
					sockets
						.publish_members(&format!("inbox:{user}"), json!({"type":"inbox.changed"}))
						.await
						.map_err(|error| error.to_string())?;
				}
			}
			Ok(())
		})
	}
}

#[derive(Clone, Copy)]
enum Command {
	List,
	Demo,
	Read,
	Update,
}

/// Mounts the real inbox service on Notes' authenticated HTTP routes.
pub(super) fn mount(router: &mut Router, services: &Arc<DemoServices>, origin: &str) -> DemoResult {
	for (method, path, command) in [
		(Method::Get, "/api/inbox", Command::List),
		(Method::Post, "/api/inbox/demo", Command::Demo),
		(Method::Post, "/api/inbox/read", Command::Read),
		(Method::Post, "/api/inbox/:id", Command::Update),
	] {
		let services = Arc::clone(services);
		let origin = origin.to_owned();
		router.route(method, path, move |request, host| {
			let services = Arc::clone(&services);
			let origin = origin.clone();
			async move {
				if request.method != Method::Get && request.headers.get("origin") != Some(&origin) {
					return Ok(error(403, "Request origin is not allowed."));
				}
				let user = match services.viewer(&request).await {
					Ok(Some(user)) => user,
					Ok(None) => return Ok(error(401, "Please sign in.")),
					Err(_) => return Ok(error(500, "The inbox is unavailable.")),
				};
				let item = path_parameters(&host).and_then(|params| params.get("id").cloned());
				let user_id = user.id.clone();
				let result = services
					.auth
					.run_with_user(
						user,
						handle(&services, command, &request, &user_id, item.as_deref()),
					)
					.await;
				Ok(match result {
					Ok(response) => response,
					Err(failure) => inbox_error(failure),
				})
			}
		})?;
	}
	Ok(())
}

/// Assigns each accepted socket to a group chosen from the authenticated user ID.
pub(super) fn mount_socket(router: &mut Router, sockets: &Arc<WebSockets>) -> DemoResult {
	let service = Arc::downgrade(sockets);
	sockets.mount(
		router,
		"/ws/inbox",
		WebSocketEndpoint::new().on_open(move |context| {
			let service = service.clone();
			async move {
				let sockets = service
					.upgrade()
					.ok_or(WebSocketError("inbox sockets unavailable"))?;
				let user = context
					.user_id()
					.ok_or(WebSocketError("inbox identity unavailable"))?;
				let member = sockets.join(&format!("inbox:{user}"), &context)?;
				let signal = context.signal().clone();
				tokio::spawn(async move {
					signal.cancelled().await;
					drop(member);
				});
				context.send(json!({"type":"inbox.changed"})).await;
				Ok(())
			}
		}),
	)?;
	Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DemoRequest {
	presentation: Presentation,
	note_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadRequest {
	subject: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRequest {
	transition: Transition,
}

/// Selects either a receipt, a read mutation, or a safe page of the current user's content.
async fn handle(
	services: &DemoServices,
	command: Command,
	request: &Request,
	user: &str,
	item: Option<&str>,
) -> Result<Response, InAppError> {
	let allowed = match command {
		Command::List => &["noteId", "before", "limit", "view"][..],
		Command::Demo => &[][..],
		_ => &["noteId"][..],
	};
	let mut query = BTreeMap::new();
	for (name, value) in
		url::form_urlencoded::parse(request.query.as_deref().unwrap_or("").as_bytes())
	{
		if !allowed.contains(&name.as_ref())
			|| query
				.insert(name.into_owned(), value.into_owned())
				.is_some()
		{
			return Err(InAppError::Invalid);
		}
	}
	let scope = scope_for(query.remove("noteId"))?;
	match command {
		Command::List => {
			let view = query.remove("view");
			let (banners, unread) = match view.as_deref() {
				None | Some("inbox") => (false, false),
				Some("banners") => (true, false),
				Some("unread") => (false, true),
				_ => return Err(InAppError::Invalid),
			};
			let limit = match query.remove("limit") {
				Some(limit) => limit.parse().map_err(|_| InAppError::Invalid)?,
				None => 25,
			};
			let page = services
				.inbox
				.inbox(InboxQuery {
					scope,
					limit,
					before: query.remove("before"),
					banners,
					unread,
				})
				.await?;
			let items: Vec<_> = page.items.iter().map(|item| item.to_http_json()).collect();
			Ok(response(
				200,
				json!({"items":items,"unreadCount":page.unread_count,"nextBefore":page.next_before}),
			))
		}
		Command::Demo => {
			let input: DemoRequest = decode(request)?;
			let scope = scope_for(input.note_id)?;
			let scoped = scope.id.is_some();
			let presentation = match input.presentation {
				Presentation::Banner => "banner",
				Presentation::Toast => "toast",
				Presentation::Inbox => "inbox",
			};
			let options = SendOptions {
				kind: if scoped {
					"notes.review"
				} else {
					"demo.report-ready"
				}
				.into(),
				key: scope
					.id
					.as_ref()
					.map(|note| format!("{note}:{presentation}")),
				subject: scope.id.as_ref().map(|note| format!("note:{note}")),
				scope,
			};
			let message = InAppMessage {
				title: (if scoped {
					"Review your note"
				} else {
					"Your report is ready"
				})
				.into(),
				body: (if scoped {
					"Open the notebook to review your saved note."
				} else {
					"Your demo report has finished. This message is saved in your inbox."
				})
				.into(),
				presentation: input.presentation,
				severity: Severity::Success,
				action: Some(db3_app::in_app::Action {
					label: "View notebook".into(),
					href: "/#notebook".into(),
				}),
				context: scoped.then(|| BTreeMap::from([("app".into(), "notes".into())])),
				..Default::default()
			};
			let mut receipts = services
				.inbox
				.send(&[user.into()], message, options)
				.await?;
			let receipt = receipts.pop().ok_or(InAppError::NotFound)?;
			let status = if receipt.status == db3_app::in_app::AcceptanceStatus::Created {
				201
			} else {
				200
			};
			Ok(response(status, json!(receipt)))
		}
		Command::Read => {
			let input: ReadRequest = decode(request)?;
			let read = match input.subject {
				Some(subject) => services.inbox.read_subject(&subject, scope).await?,
				None => services.inbox.read_all(scope).await?,
			};
			Ok(response(200, json!({"read":read})))
		}
		Command::Update => {
			let input: UpdateRequest = decode(request)?;
			services
				.inbox
				.update(item.ok_or(InAppError::Invalid)?, input.transition, scope)
				.await?;
			Ok(response(200, json!({"ok":true})))
		}
	}
}

/// Maps the routing selector to a scope whose ownership is checked by the service policy.
fn scope_for(note: Option<String>) -> Result<Scope, InAppError> {
	match note {
		Some(note) if note_routes::valid_id(&note) && note.as_bytes()[0] <= b'7' => {
			Ok(Scope::named("note", note))
		}
		Some(_) => Err(InAppError::Invalid),
		None => Ok(Scope::account()),
	}
}

/// Limits small inbox commands before decoding their typed JSON payload.
fn decode<T: serde::de::DeserializeOwned>(request: &Request) -> Result<T, InAppError> {
	if request.body.len() > 4096 {
		return Err(InAppError::Invalid);
	}
	serde_json::from_slice(&request.body).map_err(|_| InAppError::Invalid)
}

/// Maps framework failures to the same safe HTTP boundaries as the Notes starter.
fn inbox_error(failure: InAppError) -> Response {
	let status = match failure {
		InAppError::Invalid => 400,
		InAppError::Unauthenticated => 401,
		InAppError::Forbidden => 403,
		InAppError::NotFound => 404,
		InAppError::Conflict => 409,
		InAppError::Database(_) => 500,
	};
	error(status, &failure.to_string())
}
