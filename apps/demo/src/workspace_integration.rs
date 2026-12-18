//! Workspace-owned mail credentials and deliberate memo delivery.

use std::{collections::BTreeMap, sync::Arc};

use db3_app::auth::Identity;
use db3_app::db::fields::{EncryptedJsonField, StringField, TextField, UlidField};
use db3_app::db::{ActiveQuery, Database, Field, Model, Value};
use db3_app::http::{Request, Response};
use db3_app::mail::{Mail, MailAddress, MailMessage, ResendTransport};
use db3_app::security::Security;
use serde::Deserialize;
use serde_json::json;

use super::{
	provider_routes::{error, response},
	DemoResult,
};

/// The owner-only operations mounted by the workspace host.
#[derive(Clone, Copy)]
pub(super) enum Action {
	Status,
	Save,
	SendMemo,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SettingsInput {
	api_key: serde_json::Value,
}

/// Binds private workspace settings and the operator's sender configuration.
pub(super) struct WorkspaceIntegration {
	model: Arc<Model>,
	from: String,
	base_url: String,
}

impl WorkspaceIntegration {
	/// Shares the host's persistent key and selects the encrypted field only when needed.
	pub(super) fn new(security: Arc<Security>) -> DemoResult<Self> {
		let model = Model::new(
			"notes_workspaces",
			"id",
			vec![
				Field::new("id", UlidField::default()),
				Field::new("owner", StringField::new(26)).required(),
				Field::new("memo", TextField::default()).required(),
				Field::new("integrationSettings", EncryptedJsonField::new(security))
					.column("integration_settings")
					.selected_by_default(false),
			],
		)?;
		Ok(Self {
			model,
			from: std::env::var("DB3_NOTES_INTEGRATION_FROM")
				.unwrap_or_default()
				.trim()
				.into(),
			base_url: std::env::var("DB3_NOTES_INTEGRATION_BASE_URL")
				.unwrap_or_default()
				.trim()
				.into(),
		})
	}

	/// Runs an admitted operation with the owner's identity in each database predicate.
	pub(super) async fn handle(
		&self,
		database: &Database,
		action: Action,
		id: &str,
		actor: &Identity,
		request: &Request,
	) -> DemoResult<Response> {
		let scoped = self
			.model
			.query(database)
			.where_eq("id", Value::Text(id.into()))?
			.where_eq("owner", Value::Text(actor.id.clone()))?;
		match action {
			Action::Status => {
				let configured = scoped
					.where_not_null("integrationSettings")?
					.count()
					.await? > 0;
				Ok(response(200, json!({ "configured": configured })))
			}
			Action::Save => Self::save(scoped, id, request).await,
			Action::SendMemo => self.send_memo(scoped, id, &actor.email).await,
		}
	}

	/// Accepts a single key or null and patches only the encrypted document.
	async fn save(
		query: ActiveQuery,
		workspace_id: &str,
		request: &Request,
	) -> DemoResult<Response> {
		let Ok(input) = serde_json::from_slice::<SettingsInput>(&request.body) else {
			return Ok(error(400, "Enter a valid integration key or null."));
		};
		let settings = match input.api_key {
			serde_json::Value::Null => Value::Null,
			serde_json::Value::String(key) if valid_key(&key) => {
				Value::Json(json!({ "apiKey": key, "workspaceId": workspace_id }))
			}
			_ => return Ok(error(400, "Enter a valid integration key or null.")),
		};
		let configured = settings != Value::Null;
		let changed = query
			.clone()
			.patch(BTreeMap::from([("integrationSettings".into(), settings)]))
			.await?;
		if changed == 0 && query.count().await? == 0 {
			return Ok(error(404, "Workspace not found."));
		}
		Ok(response(200, json!({ "configured": configured })))
	}

	/// Takes a single authorized snapshot of the memo and the key before contacting the provider.
	async fn send_memo(
		&self,
		query: ActiveQuery,
		workspace_id: &str,
		email: &str,
	) -> DemoResult<Response> {
		if self.from.is_empty() {
			return Ok(error(503, "Workspace memo email is unavailable."));
		}
		let Some(record) = query
			.select(&["memo", "integrationSettings"])?
			.first()
			.await?
		else {
			return Ok(error(404, "Workspace not found."));
		};
		let key = match record.get("integrationSettings")? {
			Some(Value::Json(settings))
				if settings
					.get("workspaceId")
					.and_then(serde_json::Value::as_str)
					== Some(workspace_id) =>
			{
				settings
					.get("apiKey")
					.and_then(serde_json::Value::as_str)
					.filter(|key| valid_key(key))
			}
			_ => None,
		};
		let Some(key) = key else {
			return Ok(error(409, "Configure the workspace integration first."));
		};
		let Some(Value::Text(memo)) = record
			.get("memo")?
			.filter(|value| matches!(value, Value::Text(text) if !text.trim().is_empty()))
		else {
			return Ok(error(409, "Save a memo before sending it."));
		};
		if email.is_empty() {
			return Ok(error(409, "The workspace owner needs an email address."));
		}
		let sent = self.send(key, email, memo).await;
		Ok(if sent.is_ok() {
			response(202, json!({ "accepted": true }))
		} else {
			error(502, "The workspace memo could not be sent.")
		})
	}

	/// Submits a plain-text email through the existing application mail transport.
	async fn send(
		&self,
		key: &str,
		email: &str,
		memo: &str,
	) -> Result<(), db3_app::mail::MailError> {
		let base_url = if self.base_url.is_empty() {
			"https://api.resend.com"
		} else {
			&self.base_url
		};
		let transport = Arc::new(ResendTransport::new(key, base_url)?);
		let mail = Mail::new(MailAddress::Address(self.from.clone()), transport);
		mail.send(MailMessage {
			to: vec![email.into()],
			subject: "Workspace memo".into(),
			text: Some(memo.into()),
			..Default::default()
		})
		.await?;
		Ok(())
	}
}

/// Accepts non-space ASCII keys suitable for the provider's Authorization header.
fn valid_key(key: &str) -> bool {
	(1..=512).contains(&key.len()) && key.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
}
