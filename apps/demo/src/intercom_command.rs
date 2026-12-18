//! Sends an explicit Notes operator notification to one saved account.

use db3_app::{
	auth::{Auth, AuthOptions},
	db::Database,
	intercom::{Error, Message, Metadata, Notifications, Options},
	security::ScryptPasswordHash,
};
use db3_demo::DemoResult;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
	io::{self, Read},
	sync::Arc,
};

const HELP: &str = "notes:intercom < notification.json";

/// Selects the canonical Notes user and the requested Intercom operation.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notification {
	user_id: String,
	#[serde(flatten)]
	delivery: Delivery,
}

/// The two explicit operations available to a Notes operator.
#[derive(Deserialize)]
#[serde(
	tag = "mode",
	rename_all = "lowercase",
	rename_all_fields = "camelCase"
)]
enum Delivery {
	Event {
		event_name: String,
		#[serde(default)]
		metadata: Metadata,
	},
	Message {
		message: Message,
	},
}

/// Loads a bounded operation from stdin and runs it without an HTTP or queue role.
pub(super) fn run() -> DemoResult {
	let args: Vec<_> = std::env::args_os().skip(2).collect();
	match args.as_slice() {
		[] => {}
		[help] if help == "--help" => {
			println!("{HELP}");
			return Ok(());
		}
		_ => return Err(HELP.into()),
	}
	let mut bytes = Vec::new();
	let limit = 96 * 1024;
	io::stdin().take(limit as u64 + 1).read_to_end(&mut bytes)?;
	if bytes.len() > limit {
		return Err("Provide one Intercom notification JSON object within 96 KiB.".into());
	}
	let invalid = "Choose one saved user and provide valid Intercom test content.";
	let request: Notification = serde_json::from_slice(&bytes).map_err(|_| invalid)?;
	if request.user_id.is_empty() {
		return Err(invalid.into());
	}
	let database_url = super::database_url()?;
	super::validate_database(&database_url, true)?;
	let result = tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()?
		.block_on(async {
			let database = Database::connect(&database_url, 2).await?;
			let result = deliver(database.clone(), request).await;
			database.close().await;
			result
		})?;
	println!("{result}");
	Ok(())
}

/// Resolves the saved account through Auth and submits the selected provider operation.
async fn deliver(database: Database, request: Notification) -> DemoResult<Value> {
	let users = Auth::new(
		database,
		AuthOptions::default(),
		Arc::new(ScryptPasswordHash::default()),
	)?;
	let recipient = users
		.find_user(&request.user_id)
		.await?
		.ok_or("The selected Notes user does not exist.")?;
	let options = intercom_options(&request.delivery)?;
	let client = match std::env::var_os("INTERCOM_EXTRA_CA_FILE") {
		Some(file) => Notifications::with_extra_ca(options, &std::fs::read(file)?)?,
		None => Notifications::new(options)?,
	};
	let result = match request.delivery {
		Delivery::Event {
			event_name,
			metadata,
		} => client
			.send(&recipient.id, &event_name, &metadata)
			.await
			.map(|()| json!({ "status": "accepted", "mode": "event" })),
		Delivery::Message { message } => {
			if let Some(action) = &message.action {
				check_action(&action.href)?;
			}
			client.send_message(&recipient.id, &message).await.map(
				|acceptance| json!({ "status": "accepted", "mode": "message", "id": acceptance.id }),
			)
		}
	};
	match result {
		Ok(receipt) => Ok(receipt),
		Err(refusal @ Error::Delivery { .. }) => Err(refusal.into()),
		Err(_) => Err("Intercom could not accept the test.".into()),
	}
}

/// Reads optional server configuration and applies the message-specific sender requirement.
fn intercom_options(delivery: &Delivery) -> DemoResult<Options> {
	let access_token = std::env::var("INTERCOM_ACCESS_TOKEN").unwrap_or_default();
	let admin_id = std::env::var("INTERCOM_ADMIN_ID")
		.ok()
		.filter(|value| !value.is_empty());
	if access_token.is_empty() || matches!(delivery, Delivery::Message { .. }) && admin_id.is_none()
	{
		return Err("Intercom delivery is not configured for this test.".into());
	}
	let timeout_ms = std::env::var_os("INTERCOM_TIMEOUT_MS")
		.map(|value| {
			value
				.to_str()
				.filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
				.and_then(|value| value.parse().ok())
				.ok_or("Intercom timeout must be between 1 and 30000 milliseconds.")
		})
		.transpose()?;
	Ok(Options {
		access_token,
		admin_id,
		timeout_ms,
	})
}

/// Accepts action links only within the configured public Notes origin.
fn check_action(href: &str) -> DemoResult {
	let origin = super::release_origin(super::Role::Web)?
		.unwrap_or(url::Url::parse("http://127.0.0.1:3000")?);
	let invalid = "Use an absolute link to this Notes application.";
	let action = url::Url::parse(href).map_err(|_| invalid)?;
	if !matches!(action.scheme(), "http" | "https")
		|| !action.username().is_empty()
		|| action.password().is_some()
		|| action.origin() != origin.origin()
	{
		return Err(invalid.into());
	}
	Ok(())
}
