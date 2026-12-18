//! Public inbox input/output contracts and explicit recipient/scope policy boundaries.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// Explicit account or application-owned scope; identifiers never grant authorization.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scope {
	#[serde(rename = "type")]
	pub kind: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub id: Option<String>,
}
impl Scope {
	/// Creates the account scope whose ownership derives from the authenticated user.
	pub fn account() -> Self {
		Self {
			kind: "account".into(),
			id: None,
		}
	}
	/// Creates an application scope that requires an explicit membership policy.
	pub fn named(kind: impl Into<String>, id: impl Into<String>) -> Self {
		Self {
			kind: kind.into(),
			id: Some(id.into()),
		}
	}
	/// Returns the fixed storage sentinel only for explicit account scope.
	pub(crate) fn storage_id(&self) -> &str {
		self.id.as_deref().unwrap_or("account")
	}
}

/// Message prominence metadata independent from durable inbox persistence.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Presentation {
	Inbox,
	#[default]
	Toast,
	Banner,
}
impl Presentation {
	/// Returns stable database storage spelling.
	pub(crate) fn storage(self) -> &'static str {
		match self {
			Self::Inbox => "inbox",
			Self::Toast => "toast",
			Self::Banner => "banner",
		}
	}
}

/// Recipient-facing severity independent of presentation and unread state.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
	#[default]
	Info,
	Success,
	Warning,
	Error,
}

/// Safe destination metadata; target authorization remains the destination's responsibility.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Action {
	pub label: String,
	pub href: String,
}

/// Trusted server-authored content; consumers must sanitize optional rich HTML before rendering.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InAppMessage {
	pub title: String,
	pub body: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub body_html: Option<String>,
	#[serde(default)]
	pub severity: Severity,
	#[serde(default)]
	pub presentation: Presentation,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub action: Option<Action>,
	/// Short application labels usable in unread feeds.
	#[serde(skip_serializing_if = "Option::is_none")]
	pub context: Option<BTreeMap<String, String>>,
}

/// Trusted dispatch metadata with an optional business retry identity.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SendOptions {
	pub scope: Scope,
	#[serde(rename = "type")]
	pub kind: String,
	pub key: Option<String>,
	/// The resource whose items can be marked read together.
	pub subject: Option<String>,
}

/// Durable per-recipient acceptance, never proof of browser delivery.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Acceptance {
	pub user_id: String,
	pub id: String,
	pub status: AcceptanceStatus,
}

/// Whether a retry identity created an item or matched identical stored content.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AcceptanceStatus {
	Created,
	Existing,
}

/// Public recipient-facing item, excluding routing and deduplication hashes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Item {
	pub id: String,
	#[serde(rename = "type")]
	pub kind: String,
	pub subject: Option<String>,
	pub message: InAppMessage,
	pub created_at: i64,
	pub read_at: Option<i64>,
	pub dismissed_at: Option<i64>,
	pub archived_at: Option<i64>,
}

impl Item {
	/// Projects the shared HTTP inbox item with UTC ISO 8601 timestamps.
	pub fn to_http_json(&self) -> serde_json::Value {
		serde_json::json!({
			"id": self.id, "type": self.kind, "subject": self.subject, "message": self.message,
			"createdAt": iso_timestamp(Some(self.created_at)), "readAt": iso_timestamp(self.read_at),
			"dismissedAt": iso_timestamp(self.dismissed_at), "archivedAt": iso_timestamp(self.archived_at),
		})
	}
}

/// Preserves null state and emits millisecond precision for stored timestamps.
fn iso_timestamp(timestamp: Option<i64>) -> Option<String> {
	timestamp.and_then(chrono::DateTime::from_timestamp_millis)
		.map(|date| date.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

/// Scoped inbox pagination; position is not a realtime or replay cursor.
#[derive(Clone, Debug)]
pub struct InboxQuery {
	pub scope: Scope,
	pub limit: u32,
	pub before: Option<String>,
	pub banners: bool,
	/// Selects unread-only items in the active scope.
	pub unread: bool,
}
impl Default for InboxQuery {
	/// Lists twenty-five unarchived account-scoped items by default.
	fn default() -> Self {
		Self {
			scope: Scope::account(),
			limit: 25,
			before: None,
			banners: false,
			unread: false,
		}
	}
}

/// Paginated items plus unread count for the entire unarchived authorized scope.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxPage {
	pub items: Vec<Item>,
	pub unread_count: i64,
	pub next_before: Option<String>,
}

/// Independent state transitions; dismissing and archiving do not imply reading.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Transition {
	Read,
	Unread,
	Dismiss,
	Archive,
}

/// The operation authorized by a current application scope policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScopeOperation {
	Receive,
	Read,
	Update,
}

/// Sendable scope-policy result; callbacks must not acquire a transaction-held single pool.
pub type PolicyFuture<'a> = Pin<Box<dyn Future<Output = bool> + Send + 'a>>;
/// Application-owned membership/permission policy; absent policies allow only account scope.
pub trait ScopePolicy: Send + Sync {
	/// Verifies current permission for an explicit recipient, scope and operation.
	fn authorize(
		&self,
		user_id: String,
		scope: Scope,
		operation: ScopeOperation,
	) -> PolicyFuture<'_>;
}

/// Best-effort committed-change callback; a failure cannot reject durable acceptance.
pub type ChangedFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
pub trait InboxChanged: Send + Sync {
	/// Publishes an empty account invalidation signal after the transaction commits.
	fn changed(&self, user_id: String) -> ChangedFuture<'_>;
	/// Reports a failed invalidation without changing the accepted inbox state.
	fn delivery_error(&self, _error: &str) {}
}

/// Explicit application policies and after-commit invalidation hooks.
#[derive(Clone, Default)]
pub struct InAppOptions {
	pub policy: Option<Arc<dyn ScopePolicy>>,
	pub changed: Option<Arc<dyn InboxChanged>>,
}
