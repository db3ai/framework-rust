//! Read-only Notes machine access using a revocable application-owned grant.

use super::{note_routes::valid_id, DemoApplication, DemoResult, DemoServices};
use db3_app::db::Value as FieldValue;
use db3_app::http::Router;
use db3_app::security::verify_token_digest;
use db3_app::websocket::{
	AccessContext, SocketContext, WebSocketEndpoint, WebSocketError, WebSocketPrincipal,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::AsyncReadExt;

const MACHINE_PATH: &str = "/ws/notes/machine";
const GRANT_LIMIT: u64 = 4096;

/// On-disk grant read afresh for each service credential check.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MachineGrant {
	id: String,
	owner_id: String,
	token_hash: String,
	enabled: bool,
}

/// Scoped authorization data exposed to the verified connection.
struct MachinePolicy {
	owner_id: String,
	enabled: bool,
}

impl DemoApplication {
	/// Adds the optional machine endpoint to the already-configured Notes web role.
	pub fn mount_machine_socket(&self, router: &mut Router, grant_file: PathBuf) -> DemoResult {
		let sockets = self
			.services
			.sockets
			.get()
			.ok_or("Notes sockets are unavailable")?;
		let services = Arc::downgrade(&self.services);
		let endpoint = WebSocketEndpoint::new()
			.token(move |token, _request| {
				let grant_file = grant_file.clone();
				async move { authenticate_grant(&grant_file, &token).await }
			})
			.authorize(|access| async move { policy(&access).is_some_and(|grant| grant.enabled) })
			.on_open(announce_machine)
			.parse(parse_count_request)
			.on_message(move |context, owner| {
				let services = services.clone();
				async move {
					let services = services
						.upgrade()
						.ok_or(WebSocketError("Notes services unavailable"))?;
					machine_count(&services, context, owner).await
				}
			});
		sockets.mount(router, MACHINE_PATH, endpoint)?;
		Ok(())
	}
}

/// Checks the current grant and publishes only its principal ID and verified policy claims.
async fn authenticate_grant(
	path: &Path,
	token: &str,
) -> Result<Option<WebSocketPrincipal>, WebSocketError> {
	let file = match tokio::fs::File::open(path).await {
		Ok(file) => file,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
		Err(_) => return Err(WebSocketError("Notes machine grant unavailable")),
	};
	let mut bytes = Vec::new();
	file.take(GRANT_LIMIT + 1)
		.read_to_end(&mut bytes)
		.await
		.map_err(|_| WebSocketError("Notes machine grant unavailable"))?;
	if bytes.len() > GRANT_LIMIT as usize {
		return Ok(None);
	}
	let Ok(grant) = serde_json::from_slice::<MachineGrant>(&bytes) else {
		return Ok(None);
	};
	if !(1..=80).contains(&grant.id.len())
		|| !grant
			.id
			.bytes()
			.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
		|| !valid_owner(&grant.owner_id)
	{
		return Ok(None);
	}
	if !verify_token_digest(token, &grant.token_hash) {
		return Ok(None);
	}
	Ok(Some(WebSocketPrincipal::new(grant.id).with_claims(
		MachinePolicy {
			owner_id: grant.owner_id,
			enabled: grant.enabled,
		},
	)))
}

/// Requires a canonical Notes ULID within the 128-bit identifier range.
fn valid_owner(owner: &str) -> bool {
	valid_id(owner) && owner.as_bytes()[0] <= b'7'
}

/// Returns the Notes policy supplied by the current machine authenticator.
fn policy(access: &AccessContext) -> Option<&MachinePolicy> {
	access.principal.as_ref()?.claims::<MachinePolicy>()
}

/// Acknowledges a verified machine without exposing its grant.
async fn announce_machine(context: SocketContext) -> Result<(), WebSocketError> {
	let principal = context
		.principal()
		.ok_or(WebSocketError("Notes principal unavailable"))?;
	context
		.send(json!({"type":"machine.ready","principalId":principal.id}))
		.await;
	Ok(())
}

/// Accepts a single account-scoped command and forwards only the validated owner ID.
fn parse_count_request(value: Value) -> Result<Value, WebSocketError> {
	let owner = value.get("ownerId").and_then(Value::as_str);
	if value.as_object().is_some_and(|fields| fields.len() == 2)
		&& value.get("type").and_then(Value::as_str) == Some("notes.count")
	{
		if let Some(owner) = owner.filter(|owner| valid_owner(owner)) {
			return Ok(Value::String(owner.into()));
		}
	}
	Err(WebSocketError("invalid Notes machine command"))
}

/// Reads only the currently approved account and revalidates the grant before delivery.
async fn machine_count(
	services: &DemoServices,
	context: SocketContext,
	owner: Value,
) -> Result<(), WebSocketError> {
	let owner = owner
		.as_str()
		.ok_or(WebSocketError("invalid Notes owner"))?;
	if !policy(&context.access).is_some_and(|grant| grant.owner_id == owner) {
		context.send(json!({"type":"notes.denied"})).await;
		return Ok(());
	}
	let count = services
		.model
		.query(&services.database)
		.where_eq("owner", FieldValue::Text(owner.into()))
		.map_err(|_| WebSocketError("Notes machine count unavailable"))?
		.count()
		.await
		.map_err(|_| WebSocketError("Notes machine count unavailable"))?;
	let reply = json!({"type":"notes.count","ownerId":owner,"count":count});
	let owner = owner.to_owned();
	context
		.send_if(reply, move |fresh| {
			let allowed = policy(&fresh).is_some_and(|grant| grant.owner_id == owner);
			async move { allowed }
		})
		.await;
	Ok(())
}
