//! Public, account and grant-gated Notes rooms over trusted local WebSocket membership.

mod protocol;
mod storage;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use db3_app::db::Database;
use db3_app::http::{Method, Request, Response, Router};
use db3_app::websocket::{
	ChannelMembership, SocketContext, WebSocketEndpoint, WebSocketError, WebSockets,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::provider_routes::{error, read_body, response};
use super::{DemoResult, DemoServices};
use protocol::{event_id, trim_text, Chat, Command, Participant, Stroke};
pub(crate) use storage::{merge_studio_grant, ACCESS_SCHEMA, HISTORY_SCHEMA};

const JOIN_PATH: &str = "/api/rooms/studio/join";

/// A fixed interval beginning when the first action in the interval arrives.
struct Window {
	until: Instant,
	count: usize,
}

impl Window {
	/// Clears a previous window and records one action if capacity remains.
	fn take(&mut self, now: Instant, duration: Duration, limit: usize) -> bool {
		if now >= self.until {
			*self = Self {
				until: now + duration,
				count: 0,
			};
		}
		if self.count >= limit {
			return false;
		}
		self.count += 1;
		true
	}
}

/// Bounded local throttling for the demo studio code.
struct Admissions {
	sources: BTreeMap<Option<IpAddr>, Window>,
	sweep_after: Instant,
}

impl Admissions {
	/// Reclaims expired sources on demand and measures attempts by the transport address.
	fn take(&mut self, source: Option<IpAddr>, now: Instant) -> bool {
		let window = Duration::from_secs(60);
		if now >= self.sweep_after {
			self.sources.retain(|_, attempts| attempts.until > now);
			self.sweep_after = now + window;
		}
		if self.sources.len() >= 10_000 && !self.sources.contains_key(&source) {
			return false;
		}
		self.sources
			.entry(source)
			.or_insert(Window {
				until: now,
				count: 0,
			})
			.take(now, window, 10)
	}
}

/// One admitted live connection and its disconnect-owned group membership.
struct Member {
	participant: Participant,
	lifetime: db3_app::queue::Cancellation,
	rate: Window,
	_membership: ChannelMembership,
}

/// Orders history handoff, committed edits and presence updates within one room process.
struct Room {
	name: &'static str,
	group: String,
	database: Database,
	sockets: Weak<WebSockets>,
	members: tokio::sync::Mutex<BTreeMap<String, Member>>,
}

impl Room {
	/// Connects the framework's lifecycle to the room's strict actions and access policy.
	fn endpoint(self: &Arc<Self>) -> WebSocketEndpoint {
		let open = Arc::clone(self);
		let message = Arc::clone(self);
		let closed = Arc::clone(self);
		let endpoint = WebSocketEndpoint::new()
			.parse(|data| {
				Command::valid(&data)
					.then_some(data)
					.ok_or(WebSocketError("invalid room command"))
			})
			.on_open(move |context| {
				let room = Arc::clone(&open);
				async move { room.open(context).await }
			})
			.on_message(move |context, data| {
				let room = Arc::clone(&message);
				async move {
					let command = Command::deserialize(data)
						.map_err(|_| WebSocketError("invalid room command"))?;
					room.message(context, command).await
				}
			})
			.on_close(move |context| {
				let room = Arc::clone(&closed);
				async move { room.closed(&context.id).await }
			});
		match self.name {
			"lobby" => endpoint.public(),
			"studio" => {
				let database = self.database.clone();
				endpoint.authorize(move |access| {
					let database = database.clone();
					async move {
						let Some(id) = access.user_id else {
							return false;
						};
						storage::has_studio_grant(&database, &id).await
					}
				})
			}
			_ => endpoint,
		}
	}

	/// Replays a committed bounded snapshot before joining live room delivery.
	async fn open(&self, context: SocketContext) -> Result<(), WebSocketError> {
		let mut members = self.members.lock().await;
		if context.signal().is_cancelled() {
			return Ok(());
		}
		let contents = storage::open(&self.database, self.name).await?;
		let id = context.id().to_owned();
		if !context
			.send(json!({"type":"history-start","id":id,"messages":[]}))
			.await
		{
			return Ok(());
		}
		for message in contents.messages {
			if !context.send(json!({"type":"chat","message":message})).await {
				return Ok(());
			}
		}
		for stroke in contents.strokes {
			if !context.send(json!({"type":"stroke","stroke":stroke})).await {
				return Ok(());
			}
		}
		if !context.send(json!({"type":"history-end"})).await {
			return Ok(());
		}
		let mut departed = Vec::new();
		members.retain(|id, member| {
			let cancelled = member.lifetime.is_cancelled();
			if cancelled {
				departed.push((id.clone(), member.participant.name.clone()));
			}
			!cancelled
		});
		for (id, name) in departed {
			self.announce_departure(&id, &name).await;
		}
		let sockets = self
			.sockets
			.upgrade()
			.ok_or(WebSocketError("room transport is closed"))?;
		let membership = sockets.join(&self.group, &context)?;
		let name = context
			.access
			.user
			.as_ref()
			.map(|user| user.name.as_str())
			.filter(|name| !name.is_empty())
			.map(str::to_owned)
			.unwrap_or_else(|| format!("Guest {}", &id[..4]));
		let participant = Participant {
			id: id.clone(),
			user_id: context.access.user_id.clone(),
			name: name.clone(),
			color: "#6366f1".into(),
			cursor: None,
		};
		let added = json!({"type":"presence-upsert","participant":participant});
		members.insert(
			id,
			Member {
				participant,
				lifetime: context.signal().clone(),
				rate: Window {
					until: Instant::now(),
					count: 0,
				},
				_membership: membership,
			},
		);
		let participants: Vec<&Participant> =
			members.values().map(|member| &member.participant).collect();
		if context
			.send(json!({"type":"presence","participants":participants}))
			.await
		{
			self.publish(json!({"type":"joined","name":name})).await?;
			self.publish(added).await?;
		}
		Ok(())
	}

	/// Applies transient changes directly or hands a validated durable edit to the database.
	async fn message(
		&self,
		context: SocketContext,
		command: Command,
	) -> Result<(), WebSocketError> {
		let mut members = self.members.lock().await;
		let Some(member) = members.get_mut(context.id()) else {
			return Ok(());
		};
		if context.signal().is_cancelled() {
			return Ok(());
		}
		if !member.rate.take(Instant::now(), Duration::from_secs(1), 30) {
			context.close();
			return Ok(());
		}
		match command {
			Command::Profile { name, color } => {
				member.participant.name = context
					.access
					.user
					.as_ref()
					.map(|user| user.name.clone())
					.unwrap_or_else(|| trim_text(&name).to_owned());
				member.participant.color = color;
				self.publish(json!({"type":"presence-upsert","participant":member.participant}))
					.await
			}
			Command::Cursor { point } => {
				member.participant.cursor = point.position();
				self.publish(
					json!({"type":"cursor","id":context.id(),"point":member.participant.cursor}),
				)
				.await
			}
			_ => {
				self.commit(&context, command, &member.participant.name)
					.await
			}
		}
	}

	/// Makes the bounded edit durable before publishing it to the room.
	async fn commit(
		&self,
		context: &SocketContext,
		command: Command,
		author: &str,
	) -> Result<(), WebSocketError> {
		let event = storage::edit(&self.database, self.name, |contents| match command {
			Command::Chat { text } => {
				let message = Chat {
					id: event_id(),
					author: author.into(),
					text: trim_text(&text).into(),
					at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
				};
				let event = json!({"type":"chat","message":message});
				if contents.messages.len() == 50 {
					contents.messages.remove(0);
				}
				contents.messages.push(message);
				Some(event)
			}
			Command::Stroke { color, points } if contents.strokes.len() < 500 => {
				let stroke = Stroke {
					id: event_id(),
					author: author.into(),
					color,
					points,
				};
				let event = json!({"type":"stroke","stroke":stroke});
				contents.strokes.push(stroke);
				Some(event)
			}
			_ => None,
		})
		.await?;
		if let Some(event) = event {
			return self.publish(event).await;
		}
		context
			.send(
				json!({"type":"error","message":"This demo board has reached its 500-stroke limit."}),
			)
			.await;
		Ok(())
	}

	/// Removes the disconnected tab and broadcasts its departure only in the same room.
	async fn closed(&self, id: &str) {
		let mut members = self.members.lock().await;
		if let Some(Member { participant, .. }) = members.remove(id) {
			self.announce_departure(id, &participant.name).await;
		}
	}

	/// Updates existing members once whether close cleanup or a new join removes the departed tab.
	async fn announce_departure(&self, id: &str, name: &str) {
		let _ = self.publish(json!({"type":"left","name":name})).await;
		let _ = self
			.publish(json!({"type":"presence-remove","id":id}))
			.await;
	}

	/// Publishes through trusted local membership and the framework's fresh authorization.
	async fn publish(&self, data: Value) -> Result<(), WebSocketError> {
		let sockets = self
			.sockets
			.upgrade()
			.ok_or(WebSocketError("room transport is closed"))?;
		sockets.publish_members(&self.group, data).await?;
		Ok(())
	}
}

/// Request fields for a studio code proof. Grant keys are always server-derived.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinCode {
	code: String,
}

/// Applies the same-origin and authenticated studio join policy used by the room upgrade.
async fn join(
	services: &DemoServices,
	request: &Request,
	code: &str,
	limits: &Mutex<Admissions>,
) -> Response {
	let Ok(Some(user)) = services.viewer(request).await else {
		return error(401, "Please sign in.");
	};
	if !limits
		.lock()
		.expect("room code admission lock")
		.take(request.remote_address, Instant::now())
	{
		let mut rejected = error(429, "Too many room code attempts.");
		rejected.headers.insert("retry-after".into(), "60".into());
		return rejected;
	}
	let Some(input) =
		read_body::<JoinCode>(request).filter(|input| input.code.chars().count() <= 128)
	else {
		return error(400, "Invalid room code.");
	};
	if input.code != code {
		return error(403, "Incorrect room code.");
	}
	match storage::save_studio_grant(&services.database, &services.auth, &user.id).await {
		Ok(true) => response(200, json!({"ok":true})),
		Ok(false) => error(401, "Please sign in."),
		Err(_) => error(500, "Could not save room access."),
	}
}

/// Mounts the three Notes rooms and the authenticated grant endpoint on the application router.
pub(super) fn mount(
	router: &mut Router,
	sockets: &Arc<WebSockets>,
	services: &Arc<DemoServices>,
	origin: &str,
) -> DemoResult {
	for name in ["lobby", "members", "studio"] {
		let room = Arc::new(Room {
			name,
			group: format!("room:{name}"),
			database: services.database.clone(),
			sockets: Arc::downgrade(sockets),
			members: tokio::sync::Mutex::new(BTreeMap::new()),
		});
		sockets.mount(router, &format!("/ws/rooms/{name}"), room.endpoint())?;
	}
	let services = Arc::clone(services);
	let origin: Arc<str> = origin.into();
	let code: Arc<str> = std::env::var("DEMO_ROOM_CODE")
		.unwrap_or_else(|_| "draw-together".into())
		.into();
	let limits = Arc::new(Mutex::new(Admissions {
		sources: BTreeMap::new(),
		sweep_after: Instant::now(),
	}));
	router.route(Method::Post, JOIN_PATH, move |request, _| {
		let services = Arc::clone(&services);
		let code = Arc::clone(&code);
		let limits = Arc::clone(&limits);
		let same_origin =
			request.headers.get("origin").map(String::as_str) == Some(origin.as_ref());
		async move {
			if !same_origin {
				return Ok(error(403, "Request origin is not allowed."));
			}
			Ok(join(&services, &request, &code, &limits).await)
		}
	})?;
	Ok(())
}
