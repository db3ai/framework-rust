//! Explicit MariaDB tracking, conversation ownership, writer fencing and attention receipts.

use super::*;
use crate::apps::RuntimeSession;
use crate::db::Database;
use crate::queue::{ClaimedJob, Queue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{MySql, Row, Transaction};
use std::sync::{OnceLock, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

/// Durable conversation identity, lifecycle and latest attention occurrence.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Conversation {
	pub id: String,
	pub user: Option<String>,
	pub scope: Option<String>,
	pub agent: String,
	pub status: String,
	pub active_request: Option<String>,
	pub fence: u64,
	pub attention: Option<Value>,
	/// Latest provider context measurement or activity visible to this conversation's viewers.
	pub context: Option<ContextState>,
}
/// Saved model-visible item in canonical per-conversation sequence order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredMessage {
	pub id: String,
	pub sequence: u64,
	pub item: InputItem,
}
/// Safe tracked provider request outcome; private payload reads require ownership checks.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredRequest {
	pub id: String,
	pub conversation_id: Option<String>,
	pub parent_request_id: Option<String>,
	pub status: String,
	pub provider: Option<String>,
	pub model: Option<String>,
	pub response: Option<ProviderResponse>,
	pub error: Option<AiError>,
	/// Application-approved references saved with the root response.
	#[serde(default, rename = "outputMetadata", skip_serializing_if = "Option::is_none")]
	pub output_metadata: Option<serde_json::Map<String, Value>>,
}

#[derive(Serialize, Deserialize)]
struct StoredProviderResponse {
	#[serde(flatten)]
	response: ProviderResponse,
	#[serde(default, rename = "outputMetadata", skip_serializing_if = "Option::is_none")]
	output_metadata: Option<serde_json::Map<String, Value>>,
}
/// Writer identity retained by an admitted agent run and checked at every saved output boundary.
#[derive(Clone, Debug)]
pub(crate) struct RunLease {
	pub conversation_id: String,
	pub request_id: String,
	pub input_sequence: u64,
	pub fence: u64,
	pub delivery: Option<ClaimedJob>,
}

impl RunLease {
	/// Locks a running conversation before writing its state or checkpoint.
	pub(super) async fn lock_writer(&self, transaction: &mut Transaction<'_, MySql>) -> Result<u64, AiError> {
		sqlx::query_scalar("SELECT next_sequence FROM db3_ai_conversations
			WHERE id=? AND active_request=? AND fence=? AND status='running' FOR UPDATE")
			.bind(&self.conversation_id)
			.bind(&self.request_id)
			.bind(self.fence)
			.fetch_optional(&mut **transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Cancelled, "AI conversation writer was stopped or replaced"))
	}

	/// Requires the actual delivery lease at commit in addition to the conversation generation.
	pub(super) async fn guard_queue(&self, transaction: &mut Transaction<'_, MySql>) -> Result<(), AiError> {
		if let Some(delivery) = &self.delivery {
			guard_queue_delivery(transaction, delivery).await?;
		}
		Ok(())
	}
}

/// Rejects a queued write if a replacement already owns the job or the database clock says it expired.
pub(super) async fn guard_queue_delivery(
	transaction: &mut Transaction<'_, MySql>,
	delivery: &ClaimedJob,
) -> Result<(), AiError> {
	if !Queue::guard_transaction_lease(transaction, delivery).await.map_err(|_| {
		AiError::new(ErrorKind::Persistence, "AI queue ownership could not be checked")
	})? {
		return Err(AiError::new(ErrorKind::Cancelled, "AI queue delivery expired or was replaced"));
	}
	Ok(())
}
/// Receives only committed conversation invalidations; failures never reject durable acceptance.
pub trait AiStoreChanges: Send + Sync {
	/// Publishes an empty invalidation so authorized clients can reload the canonical saved snapshot.
	fn changed<'a>(&'a self,conversation_id:&'a str)->AiFuture<'a,()>;
}

/// Application-owned persistent AI state; installation is explicit and never implicit on first call.
#[derive(Clone)]
pub struct AiStore {
	pub(crate) database: Database,
	changes:Option<Arc<dyn AiStoreChanges>>,
	pub(super) observer: Option<ConversationObserver>,
	pub(super) attention_delivery: Arc<OnceLock<Arc<dyn AttentionDelivery>>>,
	pub(super) steering_runtime: Arc<Mutex<Weak<RuntimeSession>>>,
	/// Same-process wakeups for interrupted roots. Cross-process workers use their existing writer check.
	pub(super) interrupts: tokio::sync::broadcast::Sender<String>,
}
impl AiStore {
	/// Binds the application's existing pool without opening another connection pool.
	pub fn new(database: Database) -> Self {
		Self { database, interrupts: tokio::sync::broadcast::channel(64).0, changes:None, observer: None, steering_runtime: Arc::default(), attention_delivery: Arc::default() }
	}
	/// Attaches postcommit realtime publication without making it part of SQL acceptance.
	pub fn with_changes(mut self,changes:Arc<dyn AiStoreChanges>)->Self { self.changes=Some(changes);self }
	/// Supplies a browser observer while keeping transport and its authorization in the application.
	pub fn with_observer(mut self, observer: ConversationObserver) -> Self {
		self.observer = Some(observer);
		self
	}
	/// Bounds optional publication and isolates panics after the transaction connection has been released.
	pub(crate) async fn notify_committed(&self,id:&str) {
		self.observe_committed(id).await;
		if let Some(changes)=&self.changes {
			use futures_util::FutureExt;
			let _=tokio::time::timeout(Duration::from_secs(2),std::panic::AssertUnwindSafe(async { changes.changed(id).await }).catch_unwind()).await;
		}
	}
	/// Creates AI tracking tables during an explicit app maintenance/install step.
	pub async fn install(&self) -> Result<(), AiError> {
		for statement in [
			"CREATE TABLE IF NOT EXISTS db3_ai_capacity (bucket_key CHAR(64) PRIMARY KEY, minute_start_ms BIGINT UNSIGNED NOT NULL, day_start_ms BIGINT UNSIGNED NOT NULL, minute_requests BIGINT UNSIGNED NOT NULL, minute_tokens BIGINT UNSIGNED NOT NULL, day_requests BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_capacity_reservations (id CHAR(26) PRIMARY KEY, bucket_key CHAR(64) NOT NULL, minute_start_ms BIGINT UNSIGNED NOT NULL, day_start_ms BIGINT UNSIGNED NOT NULL, estimated_tokens BIGINT UNSIGNED NOT NULL, actual_tokens BIGINT UNSIGNED NULL, status VARCHAR(32) NOT NULL, KEY bucket_reservations (bucket_key,minute_start_ms)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_conversations (id CHAR(26) PRIMARY KEY, user_id VARCHAR(255) NULL, scope_id VARCHAR(255) NULL, agent VARCHAR(255) NOT NULL, status VARCHAR(32) NOT NULL, active_request CHAR(26) NULL, fence BIGINT UNSIGNED NOT NULL DEFAULT 0, attention LONGTEXT NULL, next_sequence BIGINT UNSIGNED NOT NULL DEFAULT 0, updated_at_ms BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_messages (id CHAR(26) PRIMARY KEY, conversation_id CHAR(26) NOT NULL, sequence_number BIGINT UNSIGNED NOT NULL, item LONGTEXT NOT NULL, UNIQUE KEY conversation_sequence (conversation_id,sequence_number)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_requests (id CHAR(26) PRIMARY KEY, conversation_id CHAR(26) NULL, parent_request_id CHAR(26) NULL, user_id VARCHAR(255) NULL, scope_id VARCHAR(255) NULL, operation VARCHAR(255) NOT NULL, status VARCHAR(32) NOT NULL, provider VARCHAR(255) NULL, model VARCHAR(255) NULL, input LONGTEXT NOT NULL, response LONGTEXT NULL, error LONGTEXT NULL, created_at_ms BIGINT UNSIGNED NOT NULL, finished_at_ms BIGINT UNSIGNED NULL) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_queued_runs (id CHAR(26) PRIMARY KEY, conversation_id CHAR(26) NOT NULL, user_id VARCHAR(255) NOT NULL, scope_id VARCHAR(255) NULL, agent VARCHAR(255) NOT NULL, input LONGTEXT NOT NULL, admission_key CHAR(64) NULL UNIQUE, input_digest CHAR(64) NOT NULL, sequence_number BIGINT UNSIGNED NOT NULL, message_id CHAR(26) NOT NULL, job_id VARCHAR(255) NULL, status VARCHAR(32) NOT NULL, writer_token CHAR(26) NULL, writer_generation BIGINT UNSIGNED NOT NULL DEFAULT 0, result LONGTEXT NULL, error LONGTEXT NULL, created_at_ms BIGINT UNSIGNED NOT NULL, KEY conversation_order (conversation_id,sequence_number)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			"CREATE TABLE IF NOT EXISTS db3_ai_run_items (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, run_id CHAR(26) NOT NULL, message_id CHAR(26) NOT NULL UNIQUE, sequence_number BIGINT UNSIGNED NOT NULL, item LONGTEXT NOT NULL, KEY run_order (run_id,id)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
			super::steering::CREATE_TABLE,
			super::compaction::CREATE_TABLE,
			super::provider_capacity::CREATE_WINDOWS,
			super::provider_capacity::CREATE_LEASES,
		] {
			sqlx::query(statement)
				.execute(self.database.executor())
				.await
				.map_err(persistence)?;
		}
		for statement in [
			"ALTER TABLE db3_ai_steering ADD COLUMN IF NOT EXISTS files MEDIUMBLOB NULL",
			"ALTER TABLE db3_ai_steering ADD COLUMN IF NOT EXISTS constructor_state LONGTEXT NULL",
			"ALTER TABLE db3_ai_queued_runs ADD COLUMN IF NOT EXISTS constructor_state LONGTEXT NULL",
			"ALTER TABLE db3_ai_conversations ADD COLUMN IF NOT EXISTS context_state LONGTEXT NULL",
			"ALTER TABLE db3_ai_conversations ADD COLUMN IF NOT EXISTS title VARCHAR(255) NULL, ADD COLUMN IF NOT EXISTS metadata LONGTEXT NULL",
			"ALTER TABLE db3_ai_conversations ADD COLUMN IF NOT EXISTS summary TEXT NULL, ADD COLUMN IF NOT EXISTS icon VARCHAR(16) NULL",
			"ALTER TABLE db3_ai_requests ADD COLUMN IF NOT EXISTS run_attempt INT UNSIGNED NOT NULL DEFAULT 0, ADD COLUMN IF NOT EXISTS started_at_ms BIGINT UNSIGNED NULL",
			"ALTER TABLE db3_ai_requests ADD COLUMN IF NOT EXISTS metadata LONGTEXT NULL",
			"ALTER TABLE db3_ai_requests ADD COLUMN IF NOT EXISTS attention_notice LONGTEXT NULL",
			"ALTER TABLE db3_ai_requests ADD COLUMN IF NOT EXISTS rate_limit_snapshot MEDIUMTEXT NULL",
			"ALTER TABLE db3_ai_messages ADD COLUMN IF NOT EXISTS request_id CHAR(26) NULL",
			"CREATE INDEX IF NOT EXISTS ai_usage_user ON db3_ai_requests(user_id,created_at_ms)",
			"CREATE INDEX IF NOT EXISTS ai_usage_scope ON db3_ai_requests(scope_id,created_at_ms)",
			"CREATE INDEX IF NOT EXISTS ai_request_parent ON db3_ai_requests(parent_request_id)",
			"CREATE INDEX IF NOT EXISTS ai_request_conversation ON db3_ai_requests(conversation_id,created_at_ms,id)",
			"CREATE INDEX IF NOT EXISTS ai_owned_conversation_list ON db3_ai_conversations(user_id,scope_id,updated_at_ms,id)",
		] {sqlx::query(statement).execute(self.database.executor()).await.map_err(persistence)?;}
		Ok(())
	}
	/// Checks an existing conversation against trusted actor/scope and optional agent identity.
	pub async fn conversation(
		&self,
		id: &str,
		context: &CallContext,
	) -> Result<Conversation, AiError> {
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=?")
			.bind(id)
			.fetch_optional(self.database.executor())
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		Ok(conversation)
	}
	/// Loads canonical history only after trusted actor/scope ownership is verified.
	pub async fn messages(
		&self,
		id: &str,
		context: &CallContext,
		before: Option<u64>,
		limit: u32,
	) -> Result<Vec<StoredMessage>, AiError> {
		self.conversation(id, context).await?;
		let rows=sqlx::query("SELECT id,sequence_number,item FROM db3_ai_messages WHERE conversation_id=? AND sequence_number<? ORDER BY sequence_number DESC LIMIT ?").bind(id).bind(before.unwrap_or(u64::MAX)).bind(limit.clamp(1,100)).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let mut messages = rows
			.into_iter()
			.map(|row| {
				Ok(StoredMessage {
					id: row.try_get("id").map_err(persistence)?,
					sequence: row.try_get("sequence_number").map_err(persistence)?,
					item: serde_json::from_str(
						&row.try_get::<String, _>("item").map_err(persistence)?,
					)
					.map_err(|_| {
						AiError::new(ErrorKind::Persistence, "saved AI message is invalid")
					})?,
				})
			})
			.collect::<Result<Vec<_>, AiError>>()?;
		messages.reverse();
		Ok(messages)
	}
	/// Supplies bounded recent history while preserving every current-run tool item separately.
	pub(super) async fn history(
		&self,
		lease: &RunLease,
		context: &CallContext,
	) -> Result<super::compaction::ModelHistory, AiError> {
		let messages = self.messages(&lease.conversation_id, context, None, 100).await?;
		let saved = self.saved_context(&lease.conversation_id, lease.input_sequence).await?;
		Ok(super::compaction::ModelHistory::from_ordered(
			saved, lease.input_sequence, messages.into_iter().filter(|message|
				!super::hosted_image::is_hosted_image(&message.item) && !super::computer::is_computer_item(&message.item))
				.map(|message| (message.sequence, message.item)),
		))
	}
	/// Admits one direct run under a row lock; another active writer cannot interleave history.
	pub(crate) async fn begin_run(
		&self,
		agent: &str,
		input: &str,
		files: &[String],
		context: &CallContext,
		credit_wallet: Option<(&super::AgentCredits, &crate::billing::Wallet)>,
	) -> Result<RunLease, AiError> {
		if !context.has_owner() {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"durable agent runs require a trusted user or workflow",
			));
		}
		self.authorize_lineage(context).await?;
		let id = context
			.conversation_id
			.clone()
			.unwrap_or_else(|| ulid::Ulid::new().to_string());
		let request_id = ulid::Ulid::new().to_string();
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		if context.conversation_id.is_none() {
			insert_agent_conversation(&mut transaction, &id, agent, context).await?;
		}
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(&id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		authorize_conversation_metadata(&row, context)?;
		if conversation.agent != agent {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"AI conversation belongs to another agent",
			));
		}
		if conversation.active_request.is_some() {
			return Err(AiError::new(
				ErrorKind::Conflict,
				"AI conversation already has an active run",
			));
		}
		if let Some((policy, wallet)) = credit_wallet {
			policy.admit_wallet(&mut transaction, wallet).await?;
		}
		let fence = conversation.fence.checked_add(1).ok_or_else(|| {
			AiError::new(ErrorKind::Persistence, "AI writer generation exhausted")
		})?;
		let sequence: u64 = row.try_get("next_sequence").map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_conversations SET active_request=?,fence=?,status='running',next_sequence=next_sequence+1,updated_at_ms=? WHERE id=?").bind(&request_id).bind(fence).bind(now_ms()).bind(&id).execute(&mut *transaction).await.map_err(persistence)?;
		let item = super::user_files::user_message(input.into(), files);
		sqlx::query(
			"INSERT INTO db3_ai_messages (id,conversation_id,sequence_number,item) VALUES (?,?,?,?)",
		)
		.bind(ulid::Ulid::new().to_string())
		.bind(&id)
		.bind(sequence)
		.bind(serde_json::to_string(&item).map_err(serialization)?)
		.execute(&mut *transaction)
		.await
		.map_err(persistence)?;
		let mut root_input = ProviderRequest::text(TextInput::new("", input));
		root_input.input = vec![item];
		let started = now_ms();
		sqlx::query("INSERT INTO db3_ai_requests (id,conversation_id,parent_request_id,user_id,scope_id,operation,status,input,created_at_ms,run_attempt,started_at_ms) VALUES (?,?,?,?,?,?,'running',?,?,1,?)")
			.bind(&request_id).bind(&id).bind(&context.parent_request_id).bind(&context.user).bind(&context.scope).bind("agents.run")
			.bind(serde_json::to_string(&root_input).map_err(serialization)?).bind(started).bind(started).execute(&mut *transaction).await.map_err(persistence)?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&id).await;
		Ok(RunLease {
			conversation_id: id,
			request_id,
			input_sequence: sequence,
			fence,
			delivery: None,
		})
	}
	/// Rejects a stopped or superseded writer without changing saved conversation state.
	pub(crate) async fn check_run(&self, lease: &RunLease) -> Result<(), AiError> {
		let row =
			sqlx::query("SELECT active_request,fence,status FROM db3_ai_conversations WHERE id=?")
				.bind(&lease.conversation_id)
				.fetch_optional(self.database.executor())
				.await
				.map_err(persistence)?
				.ok_or_else(|| AiError::new(ErrorKind::Cancelled, "AI conversation was removed"))?;
		if row
			.try_get::<Option<String>, _>("active_request")
			.map_err(persistence)?
			.as_deref()
			!= Some(&lease.request_id)
			|| row.try_get::<u64, _>("fence").map_err(persistence)? != lease.fence
			|| row.try_get::<String, _>("status").map_err(persistence)? != "running"
		{
			let saved: Option<String> = sqlx::query_scalar("SELECT error FROM db3_ai_requests WHERE id=? AND conversation_id=? AND status='cancelled'")
				.bind(&lease.request_id).bind(&lease.conversation_id)
				.fetch_optional(self.database.executor()).await.map_err(persistence)?.flatten();
			if let Some(error) = saved.and_then(|s| serde_json::from_str::<AiError>(&s).ok())
				.filter(|e| e.code.as_deref() == Some(super::AGENT_INTERRUPTED_CODE)) {
				return Err(error);
			}
			return Err(AiError::new(
				ErrorKind::Cancelled,
				"AI conversation writer was stopped or replaced",
			));
		}
		Ok(())
	}
	/// Persists one complete tool/message item under the current writer fence.
	pub(crate) async fn append_run_item(
		&self,
		lease: &RunLease,
		item: &InputItem,
	) -> Result<(), AiError> {
		self.append_identified_item(lease, serde_json::to_string(item).map_err(serialization)?, None).await
	}
	/// Retains a measured provider item once across checkpoint recovery, using only a trusted source identity.
	pub(crate) async fn append_run_item_once(&self,lease:&RunLease,item:&InputItem,identity:&str)->Result<(),AiError> {
		let id = retained_item_id(&lease.request_id, identity)?;
		self.append_identified_item(lease, serde_json::to_string(item).map_err(serialization)?, Some(id)).await
	}
	/// Retains hosted provider observations independently of final text approval.
	pub(super) async fn append_hosted_observations(
		&self, lease: &RunLease, request_id: &str, response: &ProviderResponse,
		continuation: Option<&super::compaction::HostedContinuation>,
	) -> Result<(), AiError> {
		for call in &response.hosted_calls {
			let item = InputItem::HostedToolCall { call: call.clone() };
			let identity = format!("provider:{request_id}:hosted:{}",call.id());
			if let Some(continuation) = continuation {
				let mut value = serde_json::to_value(&item).map_err(serialization)?;
				value["hosted_continuation"] = serde_json::to_value(continuation).map_err(serialization)?;
				let id = retained_item_id(&lease.request_id, &identity)?;
				self.append_identified_item(lease, value.to_string(), Some(id)).await?;
			} else {
				self.append_run_item_once(lease, &item, &identity).await?;
			}
		}
		Ok(())
	}

	/// Retains an approved assistant message in the same transaction as its root checkpoint.
	pub(super) async fn write_final_message(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		lease: &RunLease,
		sequence: u64,
		result: &AgentResult,
	) -> Result<(), AiError> {
		let item = if result.citations.is_empty() && result.file_citations.is_empty() {
			InputItem::Message { role: "assistant".into(), content: result.text.clone() }
		} else {
			InputItem::AttributedMessage { role: "assistant".into(), content: result.text.clone(),
				citations: result.citations.clone(), file_citations: result.file_citations.clone() }
		};
		let identity = format!("provider:{}:assistant", result.request_id);
		let message_id = retained_item_id(&lease.request_id, &identity)?;
		Self::write_identified_item(
			transaction, lease, sequence, serde_json::to_string(&item).map_err(serialization)?, Some(message_id),
		).await?;
		Ok(())
	}

	/// Validates the writer and publishes an invalidation when a new item commits.
	async fn append_identified_item(&self, lease: &RunLease, serialized: String, message_id: Option<String>) -> Result<(), AiError> {
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let sequence = lease.lock_writer(&mut transaction).await?;
		let written = Self::write_identified_item(&mut transaction, lease, sequence, serialized, message_id).await?;
		lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		if written {
			self.notify_committed(&lease.conversation_id).await;
		}
		Ok(())
	}

	/// Appends a canonical history item once under the caller's conversation lock.
	async fn write_identified_item(
		transaction: &mut Transaction<'_, MySql>,
		lease: &RunLease,
		sequence: u64,
		serialized: String,
		message_id: Option<String>,
	) -> Result<bool, AiError> {
		if let Some(id) = &message_id {
			if let Some(previous) = sqlx::query("SELECT conversation_id,item FROM db3_ai_messages WHERE id=? FOR UPDATE")
				.bind(id).fetch_optional(&mut **transaction).await.map_err(persistence)?
			{
				if previous.try_get::<String, _>("conversation_id").map_err(persistence)? != lease.conversation_id
					|| previous.try_get::<String, _>("item").map_err(persistence)? != serialized
				{
					return Err(AiError::new(ErrorKind::Conflict, "AI provider message identity conflicts with retained history"));
				}
				return Ok(false);
			}
		}
		let message_id = message_id.unwrap_or_else(|| ulid::Ulid::new().to_string());
		insert_run_item(transaction, lease, &message_id, sequence, &serialized).await?;
		sqlx::query(
			"UPDATE db3_ai_conversations SET next_sequence=next_sequence+1,updated_at_ms=? WHERE id=?",
		)
		.bind(now_ms())
		.bind(&lease.conversation_id)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
		Ok(true)
	}
	/// Commits terminal state and an attention occurrence without allowing stale writers to finish.
	pub(super) async fn finish_run(
		&self,
		lease: &RunLease,
		result: &Result<AgentResult, AiError>,
		checkpoint: Option<&super::compaction::ModelCheckpoint>,
	) -> Result<(), AiError> {
		let status = match result {
			Ok(_) => "completed",
			Err(error) if error.kind == ErrorKind::Cancelled => "cancelled",
			Err(_) => "failed",
		};
		// A stale writer must not replace the current attention, complete a request,
		// or release its successor. Keep all three in this terminal transaction.
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		if lease.delivery.is_none() {
			if let Ok(result) = result {
				let sequence = lease.lock_writer(&mut transaction).await?;
				self.write_final_message(&mut transaction, lease, sequence, result).await?;
			}
		}
		let changed=sqlx::query("UPDATE db3_ai_conversations SET status=?,active_request=NULL,updated_at_ms=? WHERE id=? AND active_request=? AND fence=?").bind(status).bind(now_ms()).bind(&lease.conversation_id).bind(&lease.request_id).bind(lease.fence).execute(&mut *transaction).await.map_err(persistence)?.rows_affected();
		if changed != 1 {
			return Err(AiError::new(
				ErrorKind::Cancelled,
				"AI conversation writer was stopped or replaced",
			));
		}
		if let (Ok(_), Some(checkpoint)) = (result, checkpoint) {
			self.publish_context(&mut transaction, lease, checkpoint).await?;
		}
		let attention = match status {
			"completed" => Some(AttentionKind::Completed),
			"failed" => Some(AttentionKind::Failed),
			_ => None,
		};
		let attention = if let Some(kind) = attention {
			self.record_run_attention(&mut transaction, &lease.conversation_id, &lease.request_id, kind).await?
		} else {
			None
		};
		let (provider, model, response, error) = match result {
			Ok(result) => (
				Some(result.provider.clone()),
				Some(result.model.clone()),
				Some(
					serde_json::to_string(&StoredProviderResponse {
						response: ProviderResponse {
							hosted_calls: vec![], citations: vec![], file_citations: vec![], text: result.text.clone(),
							tool_calls: vec![],
							model: result.model.clone(),
							usage: aggregate_usage(&result.usage),
							provider_response_id: None,
						},
						output_metadata: result.output_metadata.clone(),
					})
					.map_err(serialization)?,
				),
				None,
			),
			Err(error) => (
				None,
				None,
				None,
				Some(serde_json::to_string(error).map_err(serialization)?),
			),
		};
		sqlx::query("UPDATE db3_ai_requests SET status=?,provider=?,model=?,response=?,error=?,finished_at_ms=?,attention_notice=NULL WHERE id=?").bind(status).bind(provider).bind(model).bind(response).bind(error).bind(now_ms()).bind(&lease.request_id).execute(&mut *transaction).await.map_err(persistence)?;
		if lease.delivery.is_some() {
			let changed = sqlx::query("UPDATE db3_ai_queued_runs SET status=?,error=NULL WHERE id=? AND writer_generation=? AND status='provider_finalized'").bind(status).bind(&lease.request_id).bind(lease.fence).execute(&mut *transaction).await.map_err(persistence)?.rows_affected();
			if changed != 1 {
				return Err(AiError::new(
					ErrorKind::Cancelled,
					"queued AI completion writer was replaced",
				));
			}
		}
		let followup = if matches!(status, "completed" | "failed") {
			self.promote_steering(&mut transaction, &lease.conversation_id, &lease.request_id).await?
		} else { None };
		lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		self.publish_attention(attention).await;
		if let Some(queue) = followup {
			queue.notify_committed().await;
		}
		self.notify_committed(&lease.conversation_id).await;
		Ok(())
	}
	/// Stops only an authorized conversation and fences every previously active writer.
	pub async fn stop(&self, id: &str, context: &CallContext) -> Result<(), AiError> {
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		authorize(&conversation_row(&row)?, context)?;
		let cancelled =
			serde_json::to_string(&AiError::new(ErrorKind::Cancelled, "agent run cancelled"))
				.map_err(serialization)?;
		sqlx::query("UPDATE db3_ai_requests SET status='cancelled',error=?,finished_at_ms=?,attention_notice=NULL WHERE id IN (SELECT id FROM db3_ai_queued_runs WHERE conversation_id=? AND status IN ('queued','running','provider_finalized')) OR id=?")
			.bind(&cancelled).bind(now_ms()).bind(id).bind(row.try_get::<Option<String>,_>("active_request").map_err(persistence)?).execute(&mut *transaction).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_queued_runs SET status='cancelled',error=? WHERE conversation_id=? AND status IN ('queued','running','provider_finalized')").bind(&cancelled).bind(id).execute(&mut *transaction).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_conversations SET status='cancelled',active_request=NULL,fence=fence+1,updated_at_ms=? WHERE id=?").bind(now_ms()).bind(id).execute(&mut *transaction).await.map_err(persistence)?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(id).await;
		Ok(())
	}
	/// Acknowledges only the exact latest attention occurrence for this trusted reader.
	pub async fn mark_read(
		&self,
		id: &str,
		attention_id: &str,
		context: &CallContext,
	) -> Result<(), AiError> {
		let reader = context.user.as_deref().ok_or_else(|| {
			AiError::new(
				ErrorKind::Ownership,
				"AI read receipts require a trusted user",
			)
		})?;
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		if let Some(mut attention) = conversation.attention {
			if attention.get("id").and_then(Value::as_str) == Some(attention_id) {
				let readers = attention
					.get_mut("readers")
					.and_then(Value::as_array_mut)
					.ok_or_else(|| {
						AiError::new(ErrorKind::Persistence, "saved AI attention is invalid")
					})?;
				if !readers.iter().any(|value| value.as_str() == Some(reader)) {
					readers.push(reader.into());
				}
				sqlx::query("UPDATE db3_ai_conversations SET attention=? WHERE id=?")
					.bind(attention.to_string())
					.bind(id)
					.execute(&mut *transaction)
					.await
					.map_err(persistence)?;
			}
		}
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(id).await;
		Ok(())
	}
	/// Creates pending audit identity before any provider policy or HTTP call executes.
	pub(crate) async fn start_request(
		&self,
		id: &str,
		input: &ProviderRequest,
		context: &CallContext,
	) -> Result<(), AiError> {
		if let Some(conversation) = &context.conversation_id {
			self.conversation(conversation, context).await?;
		}
		self.authorize_lineage(context).await?;
		insert_pending_request(self.database.pool(), id, input, context, None).await
	}
	/// Prevents supplied audit links from attaching provider activity to another trusted actor or scope.
	pub(crate) async fn authorize_lineage(&self, context: &CallContext) -> Result<(), AiError> {
		let mut checked = None;
		for id in [&context.parent_request_id, &context.root_request_id]
			.into_iter()
			.flatten()
		{
			if checked == Some(id) {
				continue;
			}
			let row = sqlx::query("SELECT user_id,scope_id FROM db3_ai_requests WHERE id=?")
				.bind(id)
				.fetch_optional(self.database.executor())
				.await
				.map_err(persistence)?
				.ok_or_else(|| {
					AiError::new(ErrorKind::Ownership, "AI request lineage is unavailable")
				})?;
			let user: Option<String> = row.try_get("user_id").map_err(persistence)?;
			let scope: Option<String> = row.try_get("scope_id").map_err(persistence)?;
			if user != context.user || scope != context.scope {
				return Err(AiError::new(
					ErrorKind::Ownership,
					"AI request lineage is unavailable",
				));
			}
			checked = Some(id);
		}
		Ok(())
	}
	/// Finalizes success/error without retaining credentials or raw provider errors.
	pub(crate) async fn finish_request(
		&self,
		id: &str,
		result: &Result<Execution, AiError>,
	) -> Result<(), AiError> {
		finish_tracked_request(self.database.pool(), id, result, None, None, None).await
	}
	/// Settles provider identity, optional generation output and quota evidence with the actual outcome.
	pub(super) async fn finish_provider_request_with_output(
		&self,
		id: &str,
		result: &Result<Execution, AiError>,
		identity: (&str, &str),
		output: Option<&Value>,
		rate_limit_snapshot: Option<&str>,
	) -> Result<(), AiError> {
		finish_tracked_request(self.database.pool(), id, result, Some(identity), output, rate_limit_snapshot).await
	}
	/// Distinguishes policy/capacity refusals from HTTP attempts with unknown provider cost.
	pub(crate) async fn mark_denied(&self, id: &str) -> Result<(), AiError> {
		sqlx::query("UPDATE db3_ai_requests SET status='denied' WHERE id=? AND status='failed'")
			.bind(id)
			.execute(self.database.executor())
			.await
			.map_err(persistence)?;
		Ok(())
	}

	/// Provides the same pool to sibling transactional AI stores.
	pub(super) fn database(&self) -> &Database {
		&self.database
	}
}

/// Inserts shared pending request evidence through the pool or an admission transaction.
pub(super) async fn insert_pending_request<'a>(
	connection: impl sqlx::Executor<'a, Database = MySql>,
	id: &str,
	input: &ProviderRequest,
	context: &CallContext,
	metadata: Option<&serde_json::Map<String, Value>>,
) -> Result<(), AiError> {
	let audit = if input.has_tool_images() {
		let mut audit = input.clone();
		audit.input.retain(|item| !item.is_tool_image());
		serde_json::to_string(&audit)
	} else {
		serde_json::to_string(input)
	}.map_err(serialization)?;
	let inserted = sqlx::query("INSERT INTO db3_ai_requests (id,conversation_id,parent_request_id,user_id,scope_id,operation,status,input,created_at_ms,metadata) VALUES (?,?,?,?,?,?,'pending',?,?,?)")
		.bind(id).bind(&context.conversation_id).bind(&context.parent_request_id).bind(&context.user)
		.bind(&context.scope).bind(&context.operation).bind(audit)
		.bind(now_ms()).bind(metadata.map(serde_json::to_string).transpose().map_err(serialization)?)
		.execute(connection).await;
	if let Err(error) = inserted {
		if error.as_database_error().is_some_and(|error| error.is_unique_violation()) {
			let mut duplicate = AiError::new(ErrorKind::Conflict, "This provider request identity was already admitted; recover its saved outcome instead of replaying it.");
			duplicate.code = Some("request_already_admitted".into());
			return Err(duplicate);
		}
		return Err(persistence(error));
	}
	Ok(())
}

/// Writes a terminal request through the pool or together with its transcript.
pub(super) async fn finish_tracked_request<'a>(
	connection: impl sqlx::Executor<'a, Database = MySql>,
	id: &str,
	result: &Result<Execution, AiError>,
	identity: Option<(&str, &str)>,
	output: Option<&Value>,
	rate_limit_snapshot: Option<&str>,
) -> Result<(), AiError> {
		let (status, provider, model, response, error) = match result {
			Ok(result) => (
				"completed",
				Some(result.provider.clone()),
				Some(result.response.model.clone()),
				Some(tracked_response(&result.response, output)?),
				None,
			),
			Err(error) => (
				"failed",
				identity.map(|(provider,_)|provider.to_owned()),
				identity.map(|(_,model)|model.to_owned()),
				error.usage.as_deref().map(|usage|serde_json::to_string(&ProviderResponse{hosted_calls:vec![],citations:vec![],file_citations:vec![],text:String::new(),tool_calls:vec![],model:identity.map(|(_,model)|model).unwrap_or_default().into(),usage:usage.clone(),provider_response_id:None})).transpose().map_err(serialization)?,
				Some(serde_json::to_string(error).map_err(serialization)?),
			),
		};
	sqlx::query("UPDATE db3_ai_requests SET status=?,provider=?,model=?,response=?,error=?,finished_at_ms=?,rate_limit_snapshot=? WHERE id=?")
		.bind(status).bind(provider).bind(model).bind(response).bind(error).bind(now_ms()).bind(rate_limit_snapshot).bind(id)
		.execute(connection).await.map_err(persistence)?;
	Ok(())
}

/// Writes measured response evidence without native browser input or screenshots.
fn tracked_response(response: &ProviderResponse, output: Option<&Value>) -> Result<String, AiError> {
	let computer = response.tool_calls.iter().any(|call| call.name == super::computer::NATIVE_CALL);
	if !computer && output.is_none() {
		return serde_json::to_string(response).map_err(serialization);
	}
	let mut value = serde_json::to_value(response).map_err(serialization)?;
	if computer {
		if let Some(calls) = value["tool_calls"].as_array_mut() {
			for call in calls.iter_mut().filter(|call| call["name"] == super::computer::NATIVE_CALL) {
				call["arguments"] = Value::Null;
			}
		}
	}
	if let Some(output) = output {
		value["generation_output"] = output.clone();
	}
	serde_json::to_string(&value).map_err(serialization)
}

impl AiStore {
	/// Reads a request only after matching its trusted owner and scope, including unlinked requests.
	pub async fn request(&self, id: &str, context: &CallContext) -> Result<StoredRequest, AiError> {
		let row = sqlx::query("SELECT * FROM db3_ai_requests WHERE id=?")
			.bind(id)
			.fetch_optional(self.database.executor())
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI request is unavailable"))?;
		let user: Option<String> = row.try_get("user_id").map_err(persistence)?;
		let scope: Option<String> = row.try_get("scope_id").map_err(persistence)?;
		if !context.has_owner() || user != context.user || scope != context.scope {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"AI request is unavailable",
			));
		}
		let response = row.try_get::<Option<String>, _>("response").map_err(persistence)?
			.map(|value| serde_json::from_str::<StoredProviderResponse>(&value))
			.transpose().map_err(serialization)?;
		let (response, output_metadata) = response.map_or((None, None), |stored| {
			(Some(stored.response), stored.output_metadata)
		});
		Ok(StoredRequest {
			id: row.try_get("id").map_err(persistence)?,
			conversation_id: row.try_get("conversation_id").map_err(persistence)?,
			parent_request_id: row.try_get("parent_request_id").map_err(persistence)?,
			status: row.try_get("status").map_err(persistence)?,
			provider: row.try_get("provider").map_err(persistence)?,
			model: row.try_get("model").map_err(persistence)?,
			response,
			output_metadata,
			error: row
				.try_get::<Option<String>, _>("error")
				.map_err(persistence)?
				.map(|value| serde_json::from_str(&value))
				.transpose()
				.map_err(serialization)?,
		})
	}
}
/// Derives the same saved item ID for live output and retry-safe provider retention.
pub(super) fn retained_item_id(root: &str, identity: &str) -> Result<String, AiError> {
	use sha2::{Digest, Sha256};
	let digest = Sha256::digest(format!("{root}:{identity}"));
	let mut bytes = [0u8; 16];
	bytes.copy_from_slice(&digest[..16]);
	let chronology = identity.strip_prefix("provider:")
		.and_then(|identity| identity.split(':').next())
		.and_then(|id| ulid::Ulid::from_string(id).ok())
		.or_else(|| ulid::Ulid::from_string(root).ok())
		.ok_or_else(|| AiError::new(ErrorKind::Persistence, "AI message chronology is unavailable"))?;
	bytes[..6].copy_from_slice(&chronology.to_bytes()[..6]);
	Ok(ulid::Ulid::from_bytes(bytes).to_string())
}

/// Saves an item in canonical history and, for queued writers, in the same-run retry checkpoint.
pub(super) async fn insert_run_item(
	transaction: &mut Transaction<'_, MySql>,
	lease: &RunLease,
	message_id: &str,
	sequence: u64,
	serialized: &str,
) -> Result<(), AiError> {
	sqlx::query(
		"INSERT INTO db3_ai_messages (id,conversation_id,sequence_number,item) VALUES (?,?,?,?)",
	)
	.bind(message_id)
	.bind(&lease.conversation_id)
	.bind(sequence)
	.bind(serialized)
	.execute(&mut **transaction)
	.await
	.map_err(persistence)?;
	if lease.delivery.is_some() {
		sqlx::query(
			"INSERT INTO db3_ai_run_items (run_id,message_id,sequence_number,item) VALUES (?,?,?,?)",
		)
		.bind(&lease.request_id)
		.bind(message_id)
		.bind(sequence)
		.bind(serialized)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	}
	Ok(())
}

/// Converts one durable row while refusing malformed saved lifecycle data.
pub(crate) fn conversation_row(row: &sqlx::mysql::MySqlRow) -> Result<Conversation, AiError> {
	Ok(Conversation {
		id: row.try_get("id").map_err(persistence)?,
		user: row.try_get("user_id").map_err(persistence)?,
		scope: row.try_get("scope_id").map_err(persistence)?,
		agent: row.try_get("agent").map_err(persistence)?,
		status: row.try_get("status").map_err(persistence)?,
		active_request: row.try_get("active_request").map_err(persistence)?,
		fence: row.try_get("fence").map_err(persistence)?,
		context: super::context_state::decode(row.try_get("context_state").map_err(persistence)?)?,
		attention: row
			.try_get::<Option<String>, _>("attention")
			.map_err(persistence)?
			.map(|value| serde_json::from_str(&value))
			.transpose()
			.map_err(serialization)?,
	})
}
/// Requires exact actor and scope matching instead of trusting knowledge of a conversation ID.
pub(crate) fn authorize(conversation: &Conversation, context: &CallContext) -> Result<(), AiError> {
	if !context.has_owner()
		|| conversation.user != context.user
		|| conversation.scope != context.scope
	{
		return Err(AiError::new(
			ErrorKind::Ownership,
			"AI conversation is unavailable",
		));
	}
	Ok(())
}
/// Produces UTC-independent wall-clock milliseconds for durable diagnostics.
pub(crate) fn now_ms() -> u64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default()
		.as_millis()
		.min(u64::MAX as u128) as u64
}
/// Sanitizes SQL failures without exposing connection strings or private query values.
/// Initializes the same authorized conversation identity for direct and queued admission.
pub(super) async fn insert_agent_conversation(
	transaction: &mut Transaction<'_, MySql>, id: &str, agent: &str, context: &CallContext,
) -> Result<(), AiError> {
	let metadata = context.conversation_metadata.as_ref().map(serde_json::to_string)
		.transpose().map_err(serialization)?;
	sqlx::query("INSERT INTO db3_ai_conversations (id,user_id,scope_id,agent,metadata,status,updated_at_ms)
		VALUES (?,?,?,?,?,'idle',?)").bind(id).bind(&context.user).bind(&context.scope).bind(agent)
		.bind(metadata).bind(now_ms()).execute(&mut **transaction).await.map_err(persistence)?;
	Ok(())
}

/// Checks trusted family fields before any new actor prompt can be written.
pub(super) fn authorize_conversation_metadata(row: &sqlx::mysql::MySqlRow, context: &CallContext) -> Result<(), AiError> {
	if let Some(expected) = &context.conversation_metadata {
		let saved: Option<String> = row.try_get("metadata").map_err(persistence)?;
		let metadata = saved.as_deref().map(serde_json::from_str::<Option<serde_json::Map<String, Value>>>)
			.transpose().map_err(serialization)?.flatten().unwrap_or_default();
		if !super::past_conversations::metadata_matches(&metadata, expected) {
			return Err(AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"));
		}
	}
	Ok(())
}

/// Keeps underlying SQL and diagnostic values out of public AI failures.
pub(crate) fn persistence(_error: sqlx::Error) -> AiError {
	AiError::new(ErrorKind::Persistence, "AI persistence operation failed")
}
/// Sanitizes saved JSON/schema failures without echoing prompts or tool data.
pub(crate) fn serialization(_error: serde_json::Error) -> AiError {
	AiError::new(
		ErrorKind::Persistence,
		"AI saved data could not be encoded or decoded",
	)
}

/// Aggregates only fully reported metrics; partial known counts do not become an invented total.
pub(crate) fn aggregate_usage(items: &[TokenUsage]) -> TokenUsage {
	/// Adds one usage dimension only when every model turn reported it.
	fn total(items: &[TokenUsage], metric: impl Fn(&TokenUsage) -> Option<u64>) -> Option<u64> {
		items
			.iter()
			.try_fold(0u64, |sum, item| sum.checked_add(metric(item)?))
	}
	TokenUsage {
		input_tokens: total(items, |item| item.input_tokens),
		output_tokens: total(items, |item| item.output_tokens),
		total_tokens: total(items, |item| item.total_tokens),
		reasoning_tokens: total(items, |item| item.reasoning_tokens),
		cached_tokens: total(items, |item| item.cached_tokens),
		cache_write_tokens: total(items, |item| item.cache_write_tokens),
		cache_write_12h_tokens: total(items, |item| item.cache_write_12h_tokens),
		provider_reported_cost_usd: items.iter().try_fold(0.0, |sum, item| {
			Some(sum + item.provider_reported_cost_usd?)
		}),
		cost_usd: items
			.iter()
			.try_fold(0.0, |sum, item| Some(sum + item.cost_usd?)),
		known_cost_usd: items.iter()
			.filter_map(|item| item.known_cost_usd.or(item.cost_usd))
			.reduce(|a, b| a + b)
			.and_then(super::pricing::round_cost),
		..TokenUsage::default()
	}
}
