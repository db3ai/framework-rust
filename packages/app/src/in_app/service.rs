//! MariaDB inbox acceptance, scoped queries and commit-aware invalidation.
//!
//! Exact binary-collated identity columns are decoded as validated UTF-8 without
//! relying on MariaDB's BINARY type flag. Numeric metadata remains type-checked.

use futures_util::FutureExt;
use std::collections::{BTreeMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use sha2::{Digest, Sha256};
use sqlx::mysql::MySqlRow;
use sqlx::{Acquire, MySql, QueryBuilder, Row, Transaction};

use super::*;
use crate::auth::Auth;

/// A transaction-bound acceptance whose hook must be published only after outer commit.
#[derive(Default)]
pub struct PendingAcceptance {
	pub accepted: Vec<Acceptance>,
	changed: Vec<String>,
}

/// Validated dispatch metadata and serialized content prepared before beginning SQL work.
struct Dispatch {
	recipients: Vec<String>,
	options: SendOptions,
	content: String,
	presentation: Presentation,
}

impl Dispatch {
	/// Normalizes the caller's batch and content before any recipient or database lookup.
	fn prepare(
		recipients: &[String],
		message: InAppMessage,
		options: SendOptions,
	) -> Result<Self, InAppError> {
		let recipients = normalize_recipients(recipients)?;
		let message = normalize_message(message)?;
		normalize_scope(&options.scope)?;
		if options.kind.is_empty()
			|| options.kind.len() > 120
			|| !options
				.kind
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
			|| options
				.key
				.as_ref()
				.is_some_and(|key| key.is_empty() || key.encode_utf16().count() > 255)
			|| options
				.subject
				.as_ref()
				.is_some_and(|subject| !identifier(subject))
		{
			return Err(InAppError::Invalid);
		}
		let content = serde_json::to_string(&message).map_err(|_| InAppError::Invalid)?;
		Ok(Self {
			recipients,
			options,
			content,
			presentation: message.presentation,
		})
	}
}

/// Durable inbox bound to the same canonical auth/database services as the host app.
#[derive(Clone)]
pub struct InApp {
	auth: Arc<Auth>,
	options: InAppOptions,
}

impl InApp {
	/// Constructs an inbox without installing tables or enabling a live-delivery adapter.
	pub fn new(auth: Arc<Auth>, options: InAppOptions) -> Self {
		Self { auth, options }
	}

	/// Returns the explicit schema statement for a consuming application's migration assets.
	pub fn schema_statement() -> &'static str {
		"CREATE TABLE IF NOT EXISTS in_app_messages (id CHAR(26) COLLATE ascii_bin PRIMARY KEY, user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL, scope_type VARCHAR(80) COLLATE utf8mb4_bin NOT NULL, scope_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL, type VARCHAR(120) COLLATE utf8mb4_bin NOT NULL, subject VARCHAR(255) COLLATE utf8mb4_bin NULL, message JSON NOT NULL, presentation VARCHAR(16) NOT NULL, deduplication_hash CHAR(64) COLLATE ascii_bin NULL UNIQUE, content_hash CHAR(64) COLLATE ascii_bin NOT NULL, read_at TIMESTAMP(3) NULL, dismissed_at TIMESTAMP(3) NULL, archived_at TIMESTAMP(3) NULL, created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), KEY in_app_recipient_scope(user_id,scope_type,scope_id), KEY in_app_recipient_subject(user_id,subject)) ENGINE=InnoDB"
	}

	/// Expands older inbox storage without changing existing notices or requiring their deletion.
	pub fn subject_upgrade_statement() -> &'static str {
		"ALTER TABLE in_app_messages ADD COLUMN IF NOT EXISTS subject VARCHAR(255) COLLATE utf8mb4_bin NULL, ADD INDEX IF NOT EXISTS in_app_recipient_subject(user_id,subject)"
	}

	/// Installs the inbox table explicitly; ordinary startup should use reviewed app migrations.
	pub async fn install_schema(&self) -> Result<(), InAppError> {
		sqlx::query(Self::schema_statement())
			.execute(self.auth.database().pool())
			.await?;
		sqlx::query(Self::subject_upgrade_statement())
			.execute(self.auth.database().pool())
			.await?;
		Ok(())
	}

	/// Atomically accepts a bounded recipient batch and publishes only committed new recipients.
	pub async fn send(
		&self,
		recipients: &[String],
		message: InAppMessage,
		options: SendOptions,
	) -> Result<Vec<Acceptance>, InAppError> {
		let dispatch = Dispatch::prepare(recipients, message, options)?;
		if dispatch.recipients.is_empty() {
			return Ok(Vec::new());
		}
		// A retry conflict or rejected recipient must roll back every new item in the batch.
		let mut transaction = self.auth.database().pool().begin().await?;
		let pending = self.accept(&mut transaction, dispatch).await?;
		transaction.commit().await?;
		self.publish_committed(pending).await
	}

	/// Accepts into a caller-owned transaction without publishing before its outer commit.
	///
	/// Rollback requires dropping the returned acceptance. After a successful outer
	/// commit, pass it to publish_committed; no ambient transaction is assumed.
	pub async fn send_in_transaction(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		recipients: &[String],
		message: InAppMessage,
		options: SendOptions,
	) -> Result<PendingAcceptance, InAppError> {
		let dispatch = Dispatch::prepare(recipients, message, options)?;
		if dispatch.recipients.is_empty() {
			return Ok(PendingAcceptance::default());
		}
		// A failed batch must not leave partial inbox rows if the outer caller keeps its own writes.
		let mut savepoint = transaction.begin().await?;
		match self.accept(&mut savepoint, dispatch).await {
			Ok(pending) => {
				savepoint.commit().await?;
				Ok(pending)
			}
			Err(error) => {
				savepoint.rollback().await?;
				Err(error)
			}
		}
	}

	/// Verifies all recipients in stable order and stores their occurrences inside the current transaction.
	async fn accept(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		dispatch: Dispatch,
	) -> Result<PendingAcceptance, InAppError> {
		let Dispatch {
			recipients,
			options,
			content,
			presentation,
		} = dispatch;
		let content_hash = hash_bytes(content.as_bytes());
		let mut canonical = BTreeMap::new();
		let mut sorted = recipients.clone();
		sorted.sort();
		for recipient in sorted {
			let row = sqlx::query(&format!(
				"SELECT id FROM `{}` WHERE id=? FOR UPDATE",
				self.auth.identity_table()
			))
			.bind(&recipient)
			.fetch_optional(&mut **transaction)
			.await?
			.ok_or(InAppError::Forbidden)?;
			let id: String = row.try_get_unchecked("id")?;
			self.authorize(&id, &options.scope, ScopeOperation::Receive)
				.await?;
			canonical.insert(recipient, id);
		}
		let mut accepted = vec![];
		let mut changed = vec![];
		let mut seen = HashSet::new();
		for recipient in recipients {
			let user_id = canonical.remove(&recipient).ok_or(InAppError::Forbidden)?;
			if !seen.insert(user_id.clone()) {
				continue;
			}
			let dedupe = options.key.as_ref().map(|key| {
				hash_json(&serde_json::json!([
					user_id,
					options.scope.kind,
					options.scope.storage_id(),
					options.kind,
					key
				]))
			});
			let existing = if let Some(hash) = &dedupe {
				sqlx::query(
					"SELECT id,content_hash FROM in_app_messages WHERE deduplication_hash=? FOR UPDATE",
				)
				.bind(hash)
				.fetch_optional(&mut **transaction)
				.await?
			} else {
				None
			};
			if let Some(existing) = existing {
				if existing.try_get_unchecked::<String, _>("content_hash")? != content_hash {
					return Err(InAppError::Conflict);
				}
				accepted.push(Acceptance {
					user_id,
					id: existing.try_get_unchecked("id")?,
					status: AcceptanceStatus::Existing,
				});
				continue;
			}
			let id = ulid::Ulid::new().to_string();
			sqlx::query("INSERT INTO in_app_messages (id,user_id,scope_type,scope_id,type,subject,message,presentation,deduplication_hash,content_hash) VALUES (?,?,?,?,?,?,?,?,?,?)").bind(&id).bind(&user_id).bind(&options.scope.kind).bind(options.scope.storage_id()).bind(&options.kind).bind(&options.subject).bind(&content).bind(presentation.storage()).bind(dedupe).bind(&content_hash).execute(&mut **transaction).await?;
			changed.push(user_id.clone());
			accepted.push(Acceptance {
				user_id,
				id,
				status: AcceptanceStatus::Created,
			});
		}
		Ok(PendingAcceptance { accepted, changed })
	}

	/// Publishes accepted changes after a successful caller-owned outer commit.
	pub async fn publish_committed(
		&self,
		pending: PendingAcceptance,
	) -> Result<Vec<Acceptance>, InAppError> {
		self.changed(&pending.changed).await;
		Ok(pending.accepted)
	}

	/// Lists the current authenticated recipient's authorized unarchived inbox without changing state.
	pub async fn inbox(&self, query: InboxQuery) -> Result<InboxPage, InAppError> {
		normalize_scope(&query.scope)?;
		if query.limit == 0
			|| query.limit > 100
			|| query.banners && query.unread
			|| query
				.before
				.as_ref()
				.is_some_and(|id| id.parse::<ulid::Ulid>().is_err())
		{
			return Err(InAppError::Invalid);
		}
		let user_id = self.reader(&query.scope, ScopeOperation::Read).await?;
		let mut sql = QueryBuilder::<MySql>::new(
			"SELECT id,type,subject,CAST(message AS CHAR) message,CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) created_at,CAST(UNIX_TIMESTAMP(read_at)*1000 AS SIGNED) read_at,CAST(UNIX_TIMESTAMP(dismissed_at)*1000 AS SIGNED) dismissed_at,CAST(UNIX_TIMESTAMP(archived_at)*1000 AS SIGNED) archived_at FROM in_app_messages WHERE user_id=",
		);
		sql.push_bind(&user_id)
			.push(" AND scope_type=")
			.push_bind(&query.scope.kind)
			.push(" AND scope_id=")
			.push_bind(query.scope.storage_id())
			.push(" AND archived_at IS NULL");
		if query.banners {
			sql.push(" AND presentation='banner' AND dismissed_at IS NULL");
		}
		if query.unread {
			sql.push(" AND read_at IS NULL");
		}
		if let Some(before) = &query.before {
			sql.push(" AND id<").push_bind(before);
		}
		sql.push(" ORDER BY id DESC LIMIT ")
			.push_bind(query.limit + 1);
		let rows = sql.build().fetch_all(self.auth.database().pool()).await?;
		let has_more = rows.len() > query.limit as usize;
		let items: Vec<Item> = rows
			.into_iter()
			.take(query.limit as usize)
			.map(item_view)
			.collect::<Result<_, _>>()?;
		let (unread_count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM in_app_messages WHERE user_id=? AND scope_type=? AND scope_id=? AND archived_at IS NULL AND read_at IS NULL").bind(&user_id).bind(&query.scope.kind).bind(query.scope.storage_id()).fetch_one(self.auth.database().pool()).await?;
		let next_before =
			has_more.then(|| items.last().expect("nonempty pagination page").id.clone());
		Ok(InboxPage {
			items,
			unread_count,
			next_before,
		})
	}

	/// Applies one independent state transition only to a currently authorized owned item.
	pub async fn update(
		&self,
		id: &str,
		transition: Transition,
		scope: Scope,
	) -> Result<(), InAppError> {
		normalize_scope(&scope)?;
		if id.parse::<ulid::Ulid>().is_err() {
			return Err(InAppError::Invalid);
		}
		let user_id = self.reader(&scope, ScopeOperation::Update).await?;
		let mut transaction = self.auth.database().pool().begin().await?;
		let row = sqlx::query("SELECT id,CAST(read_at AS CHAR) read_at,CAST(dismissed_at AS CHAR) dismissed_at,CAST(archived_at AS CHAR) archived_at FROM in_app_messages WHERE id=? AND user_id=? AND scope_type=? AND scope_id=? FOR UPDATE").bind(id).bind(&user_id).bind(&scope.kind).bind(scope.storage_id()).fetch_optional(&mut *transaction).await?.ok_or(InAppError::NotFound)?;
		let (column, clear) = match transition {
			Transition::Read => ("read_at", false),
			Transition::Unread => ("read_at", true),
			Transition::Dismiss => ("dismissed_at", false),
			Transition::Archive => ("archived_at", false),
		};
		let current: Option<String> = row.try_get(column)?;
		let changed = current.is_some() == clear;
		if changed {
			sqlx::query(&format!(
				"UPDATE in_app_messages SET `{column}`={} WHERE id=? AND user_id=?",
				if clear {
					"NULL"
				} else {
					"CURRENT_TIMESTAMP(3)"
				}
			))
			.bind(id)
			.bind(&user_id)
			.execute(&mut *transaction)
			.await?;
		}
		transaction.commit().await?;
		if changed {
			self.changed(&[user_id]).await;
		}
		Ok(())
	}

	/// Marks the reader's unread items about one subject in the selected scope.
	pub async fn read_subject(&self, subject: &str, scope: Scope) -> Result<u64, InAppError> {
		if !identifier(subject) {
			return Err(InAppError::Invalid);
		}
		self.mark_read(scope, Some(subject)).await
	}

	/// Clears unread state for the reader's active items in one authorized scope.
	pub async fn read_all(&self, scope: Scope) -> Result<u64, InAppError> {
		self.mark_read(scope, None).await
	}

	/// Checks a receipt for trusted follow-up work without relying on an ambient user.
	pub async fn is_unread(&self, id: &str) -> Result<bool, InAppError> {
		let unread: i32 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM in_app_messages WHERE id=? AND read_at IS NULL AND archived_at IS NULL)")
			.bind(id).fetch_one(self.auth.database().pool()).await?;
		Ok(unread != 0)
	}

	/// Applies one committed write and invalidates only when the reader's state changed.
	async fn mark_read(&self, scope: Scope, subject: Option<&str>) -> Result<u64, InAppError> {
		normalize_scope(&scope)?;
		let user_id = self.reader(&scope, ScopeOperation::Update).await?;
		let mut query = QueryBuilder::<MySql>::new(
			"UPDATE in_app_messages SET read_at=CURRENT_TIMESTAMP(3) WHERE read_at IS NULL AND user_id=",
		);
		query
			.push_bind(&user_id)
			.push(" AND scope_type=")
			.push_bind(&scope.kind)
			.push(" AND scope_id=")
			.push_bind(scope.storage_id());
		if let Some(subject) = subject {
			query.push(" AND subject=").push_bind(subject);
		} else {
			query.push(" AND archived_at IS NULL");
		}
		let count = query
			.build()
			.execute(self.auth.database().pool())
			.await?
			.rows_affected();
		if count != 0 {
			self.changed(&[user_id]).await;
		}
		Ok(count)
	}

	/// Resolves an isolated authenticated reader and checks present scope authorization.
	async fn reader(&self, scope: &Scope, operation: ScopeOperation) -> Result<String, InAppError> {
		let user = self.auth.user().ok_or(InAppError::Unauthenticated)?;
		self.authorize(&user.id, scope, operation).await?;
		Ok(user.id)
	}

	/// Authorizes all scopes through policy when supplied, otherwise account scope only.
	async fn authorize(
		&self,
		user_id: &str,
		scope: &Scope,
		operation: ScopeOperation,
	) -> Result<(), InAppError> {
		if let Some(policy) = &self.options.policy {
			if policy
				.authorize(user_id.into(), scope.clone(), operation)
				.await
			{
				return Ok(());
			}
		} else if scope.kind == "account" {
			return Ok(());
		}
		Err(InAppError::Forbidden)
	}

	/// Contains best-effort signal failures so a provider error cannot duplicate durable acceptance.
	async fn changed(&self, recipients: &[String]) {
		if let Some(hook) = &self.options.changed {
			for recipient in recipients {
				let outcome = AssertUnwindSafe(async { hook.changed(recipient.clone()).await })
					.catch_unwind()
					.await;
				let error = match outcome {
					Ok(Ok(())) => None,
					Ok(Err(error)) => Some(error),
					Err(_) => Some("inbox invalidation panicked".into()),
				};
				if let Some(error) = error {
					let _ =
						std::panic::catch_unwind(AssertUnwindSafe(|| hook.delivery_error(&error)));
				}
			}
		}
	}
}

/// Validates a bounded explicit scope, rejecting ambiguous account identifiers.
fn normalize_scope(scope: &Scope) -> Result<(), InAppError> {
	let mut chars = scope.kind.bytes();
	if scope.kind.len() > 80
		|| !chars.next().is_some_and(|byte| byte.is_ascii_alphabetic())
		|| !chars.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
		|| (scope.kind == "account" && scope.id.is_some())
		|| (scope.kind != "account" && !scope.id.as_ref().is_some_and(|id| identifier(id)))
	{
		return Err(InAppError::Invalid);
	}
	Ok(())
}

/// Clones, trims and validates message content without interpreting trusted rich HTML.
fn normalize_message(mut message: InAppMessage) -> Result<InAppMessage, InAppError> {
	message.title = message.title.trim().into();
	message.body = message.body.trim().into();
	message.body_html = message.body_html.map(|body| body.trim().into());
	if !bounded(&message.title, 255)
		|| !bounded(&message.body, 10_000)
		|| message
			.body_html
			.as_ref()
			.is_some_and(|body| !bounded(body, 50_000))
	{
		return Err(InAppError::Invalid);
	}
	if let Some(action) = &mut message.action {
		action.label = action.label.trim().into();
		let href = &action.href;
		let valid_path = href.starts_with('/') && !href.starts_with("//");
		let valid_url = url::Url::parse(href).is_ok_and(|url| {
			matches!(url.scheme(), "http" | "https")
				&& url.username().is_empty()
				&& url.password().is_none()
		});
		if !bounded(&action.label, 120)
			|| href.len() > 2048
			|| href.chars().any(|character| {
				character.is_whitespace() || character.is_control() || character == '\\'
			}) || (!valid_path && !valid_url)
		{
			return Err(InAppError::Invalid);
		}
	}
	if message.context.as_ref().is_some_and(|labels| {
		labels.len() > 8
			|| labels.iter().any(|(key, value)| {
				let mut bytes = key.bytes();
				key.len() > 40
					|| !bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
					|| !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
					|| value.encode_utf16().count() > 255
			})
	}) {
		return Err(InAppError::Invalid);
	}
	Ok(message)
}

/// Normalizes at most one hundred recipients in first-input order.
fn normalize_recipients(recipients: &[String]) -> Result<Vec<String>, InAppError> {
	if recipients.len() > 100 || recipients.iter().any(|id| !identifier(id)) {
		return Err(InAppError::Invalid);
	}
	let mut seen = HashSet::new();
	Ok(recipients
		.iter()
		.filter(|id| seen.insert((*id).clone()))
		.cloned()
		.collect())
}

/// Accepts bounded opaque recipient/scope IDs without interpreting them as authorization.
fn identifier(input: &str) -> bool {
	!input.is_empty()
		&& input.encode_utf16().count() <= 255
		&& !input.chars().any(char::is_whitespace)
}

/// Uses UTF-16 length to preserve existing browser validation boundaries.
fn bounded(input: &str, maximum: usize) -> bool {
	!input.is_empty() && input.encode_utf16().count() <= maximum
}

/// Hashes a normalized JSON envelope without ambiguous delimiter concatenation.
fn hash_json(value: &serde_json::Value) -> String {
	hash_bytes(value.to_string().as_bytes())
}

/// Derives a SHA256 digest for internal identity/content comparison only.
fn hash_bytes(value: &[u8]) -> String {
	hex::encode(Sha256::digest(value))
}

/// Maps only safe item fields and never exposes recipient/scope/deduplication internals.
fn item_view(row: MySqlRow) -> Result<Item, InAppError> {
	Ok(Item {
		id: row.try_get_unchecked("id")?,
		kind: row.try_get_unchecked("type")?,
		subject: row.try_get_unchecked("subject")?,
		message: serde_json::from_str(&row.try_get_unchecked::<String, _>("message")?)
			.map_err(|_| InAppError::Invalid)?,
		created_at: row.try_get("created_at")?,
		read_at: row.try_get("read_at")?,
		dismissed_at: row.try_get("dismissed_at")?,
		archived_at: row.try_get("archived_at")?,
	})
}
