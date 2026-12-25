//! Durable guidance for an active agent and atomic handoff to its normal queue.

use super::queued::{enqueue_followup, queued_dispatch};
use super::store::{
	authorize, conversation_row, insert_run_item, now_ms, persistence, serialization, RunLease,
};
use super::{AiError, AiStore, CallContext, ErrorKind, InputItem};
use crate::apps::{AppPath, RuntimeSession};
use crate::queue::{DispatchRequest, Queue};
use serde::{Deserialize, Serialize};
use sqlx::{MySql, Row, Transaction};
use std::sync::Arc;

pub(super) const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS db3_ai_steering (
	id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
	run_id CHAR(26) NOT NULL,
	submission_key VARBINARY(128) NOT NULL,
	message LONGTEXT NOT NULL,
	owner VARCHAR(191) NOT NULL,
	job VARCHAR(191) NOT NULL,
	queue_name VARCHAR(191) NOT NULL,
	message_id CHAR(26) NULL,
	followup_id CHAR(26) NULL,
	UNIQUE KEY steering_submission (run_id,submission_key),
	KEY steering_order (run_id,id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4";

/// Acknowledges an active turn's durable steering admission.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteeringReceipt {
	/// Whether the target had an active writer and recorded the key.
	pub accepted: bool,
	/// Root request that accepted the message, if active.
	pub request_id: Option<String>,
}

/// Job routing captured at admission so the same app worker can take over after a restart.
pub(super) struct SteeringRoute {
	pub owner: AppPath,
	pub job: String,
	pub queue: String,
}

impl SteeringRoute {
	/// Uses the existing queued agent job payload and idempotency rule.
	pub(super) fn dispatch_request(&self, id: &str) -> DispatchRequest {
		queued_dispatch(&self.owner, &self.job, &self.queue, id)
	}
}

impl AiStore {
	/// Keeps a weak boot-time link because the runtime can own the registry that owns this store.
	pub(super) fn bind_steering_runtime(&self, runtime: &Arc<RuntimeSession>) {
		let mut binding = self
			.steering_runtime
			.lock()
			.unwrap_or_else(|poison| poison.into_inner());
		*binding = Arc::downgrade(runtime);
	}

	/// Records the first message for a key under the same lock used by delivery and completion.
	pub(super) async fn admit_steering(
		&self,
		agent: &str,
		input: &str,
		files: &[String],
		context: &CallContext,
		key: &str,
		route: &SteeringRoute,
		constructor_state: Option<&str>,
	) -> Result<SteeringReceipt, AiError> {
		let input = input.trim();
		if input.is_empty()
			|| input.encode_utf16().count() > 32_000
			|| key.trim().is_empty()
			|| key.len() > 128
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"AI steering text or submission key is invalid",
			));
		}
		let unavailable = || AiError::new(ErrorKind::Ownership, "AI conversation is unavailable");
		let id = context.conversation_id.as_deref().ok_or_else(unavailable)?;
		let files = if files.is_empty() { None } else { Some(serde_json::to_vec(files).map_err(serialization)?) };
		// The same row lock serializes admission with the writer's read and final handoff.
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_optional(&mut *transaction)
			.await
			.map_err(persistence)?
			.ok_or_else(unavailable)?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		if conversation.agent != agent || conversation.user.is_none() {
			return Err(unavailable());
		}
		let Some(request_id) = conversation
			.active_request
			.filter(|_| conversation.status == "running")
		else {
			return Ok(SteeringReceipt::default());
		};
		sqlx::query(
			"INSERT INTO db3_ai_steering (run_id,submission_key,message,files,owner,job,queue_name,constructor_state)
			VALUES (?,?,?,?,?,?,?,COALESCE(?,(SELECT constructor_state FROM db3_ai_queued_runs WHERE id=?)))
			ON DUPLICATE KEY UPDATE id=id",
		)
		.bind(&request_id)
		.bind(key.as_bytes())
		.bind(input)
		.bind(files)
		.bind(route.owner.as_str())
		.bind(&route.job)
		.bind(&route.queue)
		.bind(constructor_state)
		.bind(&request_id)
		.execute(&mut *transaction)
		.await
		.map_err(persistence)?;
		transaction.commit().await.map_err(persistence)?;
		Ok(SteeringReceipt {
			accepted: true,
			request_id: Some(request_id),
		})
	}

	/// Takes pending guidance before a model call, with the same fence and checkpoint as other input.
	pub(super) async fn take_steering(
		&self,
		lease: &RunLease,
		observe: bool,
	) -> Result<(Vec<InputItem>, Vec<super::TakenSteering>), AiError> {
		let mut transaction = self.database.pool().begin().await.map_err(persistence)?;
		let mut sequence = lease.lock_writer(&mut transaction).await?;
		let pending = pending_steering(&mut transaction, &lease.request_id).await?;
		if pending.is_empty() {
			lease.guard_queue(&mut transaction).await?;
			transaction.commit().await.map_err(persistence)?;
			return Ok((Vec::new(), Vec::new()));
		}
		let mut input = Vec::with_capacity(pending.len());
		let mut receipts = Vec::new();
		for row in pending {
			let id: u64 = row.try_get("id").map_err(persistence)?;
			let message: String = row.try_get("message").map_err(persistence)?;
			let files = steering_files(&row)?;
			if observe {
				let key: Vec<u8> = row.try_get("submission_key").map_err(persistence)?;
				receipts.push(super::TakenSteering {
					idempotency_key: String::from_utf8(key).map_err(|_| {
						AiError::new(ErrorKind::Persistence, "The saved AI steering key is invalid.")
					})?,
					message: message.clone(),
					files: files.clone(),
				});
			}
			let item = super::user_files::user_message(message, &files);
			let message_id = ulid::Ulid::new().to_string();
			let encoded = serde_json::to_string(&item).map_err(serialization)?;
			insert_run_item(&mut transaction, lease, &message_id, sequence, &encoded).await?;
			sqlx::query("UPDATE db3_ai_steering SET message_id=? WHERE id=?")
				.bind(&message_id)
				.bind(id)
				.execute(&mut *transaction)
				.await
				.map_err(persistence)?;
			input.push(item);
			sequence += 1;
		}
		sqlx::query("UPDATE db3_ai_conversations SET next_sequence=?,updated_at_ms=? WHERE id=?")
			.bind(sequence)
			.bind(now_ms())
			.bind(&lease.conversation_id)
			.execute(&mut *transaction)
			.await
			.map_err(persistence)?;
		lease.guard_queue(&mut transaction).await?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&lease.conversation_id).await;
		Ok((input, receipts))
	}

	/// Transfers unread guidance to FIFO turns and returns the queue to signal after commit.
	pub(super) async fn promote_steering(
		&self,
		transaction: &mut Transaction<'_, MySql>,
		conversation_id: &str,
		request_id: &str,
	) -> Result<Option<Queue>, AiError> {
		let pending = pending_steering(transaction, request_id).await?;
		if pending.is_empty() {
			return Ok(None);
		}
		let unavailable = || {
			AiError::new(
				ErrorKind::Persistence,
				"AI steering follow-up queue is unavailable",
			)
		};
		let runtime = self
			.steering_runtime
			.lock()
			.unwrap_or_else(|poison| poison.into_inner())
			.upgrade()
			.ok_or_else(unavailable)?;
		let queue = Queue::new(runtime).map_err(|_| unavailable())?;
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=?")
			.bind(conversation_id)
			.fetch_one(&mut **transaction)
			.await
			.map_err(persistence)?;
		let conversation = conversation_row(&row)?;
		let mut sequence: u64 = row.try_get("next_sequence").map_err(persistence)?;
		for row in pending {
			let id: u64 = row.try_get("id").map_err(persistence)?;
			let route = SteeringRoute {
				owner: AppPath::new(row.try_get::<String, _>("owner").map_err(persistence)?)
					.map_err(|_| unavailable())?,
				job: row.try_get("job").map_err(persistence)?,
				queue: row.try_get("queue_name").map_err(persistence)?,
			};
			let input: String = row.try_get("message").map_err(persistence)?;
			let constructor_state = row.try_get("constructor_state").map_err(persistence)?;
			let followup_id = enqueue_followup(
				transaction, &queue, &route, &conversation, sequence, &input, &steering_files(&row)?, constructor_state,
			).await?;
			sqlx::query("UPDATE db3_ai_steering SET followup_id=? WHERE id=?")
				.bind(&followup_id)
				.bind(id)
				.execute(&mut **transaction)
				.await
				.map_err(persistence)?;
			sequence += 1;
		}
		Ok(Some(queue))
	}
}

/// Reads the unread submissions in acceptance order while the caller owns the conversation lock.
async fn pending_steering(
	transaction: &mut Transaction<'_, MySql>,
	request_id: &str,
) -> Result<Vec<sqlx::mysql::MySqlRow>, AiError> {
	sqlx::query(
		"SELECT id,submission_key,message,files,owner,job,queue_name,constructor_state FROM db3_ai_steering
		WHERE run_id=? AND message_id IS NULL AND followup_id IS NULL ORDER BY id",
	)
	.bind(request_id)
	.fetch_all(&mut **transaction)
	.await
	.map_err(persistence)
}

/// Restores the nullable file list, including messages written before file support.
fn steering_files(row: &sqlx::mysql::MySqlRow) -> Result<Vec<String>, AiError> {
	let files: Option<Vec<u8>> = row.try_get("files").map_err(persistence)?;
	let files: Vec<String> = files.as_deref().map(serde_json::from_slice).transpose().map_err(serialization)?.unwrap_or_default();
	super::validate_user_files(&files)?;
	Ok(files)
}

/// Stable cancellation code for a writer replaced by its unread input.
pub const AGENT_INTERRUPTED_CODE: &str = "agent_interrupted";

/// Outcome of an authorized request to process pending steering immediately.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InterruptReceipt {
	/// True only for the caller that committed the handoff.
	pub interrupted: bool,
	/// The old root, never a successor's request ID.
	pub request_id: Option<String>,
}

impl AiStore {
	/// Rebuilds handoff evidence from the durable root, including interrupts issued by another host.
	pub(super) async fn report_followups(
		&self,
		root: &str,
		scope: &dyn super::QueuedAttemptScope,
	) -> Result<(), AiError> {
		let rows=sqlx::query("SELECT submission_key,message,files FROM db3_ai_steering WHERE run_id=? AND followup_id IS NOT NULL ORDER BY id")
			.bind(root).fetch_all(self.database.executor()).await.map_err(persistence)?;
		let mut messages = Vec::with_capacity(rows.len());
		for row in rows {
			let key: Vec<u8> = row.try_get("submission_key").map_err(persistence)?;
			messages.push(super::TakenSteering {
				idempotency_key: String::from_utf8(key).map_err(|_| {
					AiError::new(ErrorKind::Persistence, "invalid saved AI steering key")
				})?,
				message: row.try_get("message").map_err(persistence)?,
				files: steering_files(&row)?,
			});
		}
		if !messages.is_empty() {
			scope.followups(&messages).await?;
		}
		Ok(())
	}

	/// Fences the active writer and dispatches its unread steering exactly once.
	/// Already queued siblings, delivered messages and finalized results remain untouched.
	pub async fn interrupt(
		&self,
		id: &str,
		context: &CallContext,
	) -> Result<InterruptReceipt, AiError> {
		let mut tx = self.database.pool().begin().await.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_conversations WHERE id=? FOR UPDATE")
			.bind(id)
			.fetch_optional(&mut *tx)
			.await
			.map_err(persistence)?
			.ok_or_else(|| AiError::new(ErrorKind::Ownership, "AI conversation is unavailable"))?;
		let conversation = conversation_row(&row)?;
		authorize(&conversation, context)?;
		super::store::authorize_conversation_metadata(&row, context)?;
		let Some(root) = conversation
			.active_request
			.filter(|_| conversation.status == "running")
		else {
			return Ok(InterruptReceipt::default());
		};
		let queued: Option<String> =
			sqlx::query_scalar("SELECT status FROM db3_ai_queued_runs WHERE id=? FOR UPDATE")
				.bind(&root)
				.fetch_optional(&mut *tx)
				.await
				.map_err(persistence)?;
		if queued.as_deref().is_some_and(|state| state != "running") {
			return Ok(InterruptReceipt::default());
		}
		let Some(queue) = self.promote_steering(&mut tx, id, &root).await? else {
			return Ok(InterruptReceipt::default());
		};
		let mut error = AiError::new(
			ErrorKind::Cancelled,
			"Agent interrupted by a waiting message",
		);
		error.code = Some(AGENT_INTERRUPTED_CODE.into());
		error.request_id = Some(root.clone());
		let encoded = serde_json::to_string(&error).map_err(serialization)?;
		sqlx::query("UPDATE db3_ai_queued_runs SET status='cancelled',error=?,writer_token=NULL WHERE id=? AND status='running'")
			.bind(&encoded).bind(&root).execute(&mut *tx).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_requests SET status='cancelled',error=?,finished_at_ms=?,attention_notice=NULL WHERE id=? AND conversation_id=?")
			.bind(&encoded).bind(now_ms()).bind(&root).bind(id).execute(&mut *tx).await.map_err(persistence)?;
		sqlx::query("UPDATE db3_ai_conversations SET status='cancelled',active_request=NULL,fence=fence+1,updated_at_ms=? WHERE id=?")
			.bind(now_ms()).bind(id).execute(&mut *tx).await.map_err(persistence)?;
		tx.commit().await.map_err(persistence)?;
		let _ = self.interrupts.send(root.clone());
		queue.notify_committed().await;
		self.notify_committed(id).await;
		Ok(InterruptReceipt {
			interrupted: true,
			request_id: Some(root),
		})
	}
}
