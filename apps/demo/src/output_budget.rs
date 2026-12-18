//! Durable Notes output-token reservations shared by web and worker roles.

use std::sync::Arc;
use std::time::{Duration, Instant};

use db3_app::ai::{
	AiError, AiFuture, ErrorKind, HttpBudgetHold, HttpBudgetInput, HttpBudgetReservation,
	HttpBudgetResult, HttpProviderBudget,
};
use db3_app::db::Database;
use serde_json::Value;
use sqlx::{MySql, Transaction};

use super::DemoResult;

const MAX_ALLOWANCE: u64 = 1_000_000_000;
const DEFAULT_OUTPUT_TOKENS: u64 = 400;
const MAX_PROVIDER_SECONDS: u64 = 120;

/// Storage for one hold per model request, with normalized attribution and accounting evidence.
pub(super) const SCHEMA: &str = "CREATE TABLE notes_ai_output_holds (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	note_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	owner_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	provider VARCHAR(32) NOT NULL,
	model VARCHAR(255) NOT NULL,
	request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
	root_request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
	state VARCHAR(16) NOT NULL,
	held_tokens INTEGER UNSIGNED NOT NULL,
	reported_tokens INTEGER UNSIGNED NULL,
	provider_status INTEGER UNSIGNED NULL,
	created_at DATETIME(3) NOT NULL,
	settled_at DATETIME(3) NULL,
	INDEX (note_id)
) ENGINE=InnoDB";

/// Provider policy configured once by the Notes host and supplied to each enabled account.
struct NoteOutputBudget {
	database: Database,
	limit: u64,
	request_window: Duration,
}

/// The immutable identity needed to settle one committed provider reservation.
struct Hold {
	database: Database,
	note: String,
	id: String,
}

/// Reads the same optional per-note allowance as the Go and TypeScript Notes hosts.
pub(super) fn configured(database: &Database) -> DemoResult<Option<Arc<dyn HttpProviderBudget>>> {
	let raw = std::env::var("DB3_NOTES_AI_OUTPUT_BUDGET").unwrap_or_default();
	let value = raw.trim();
	if value.is_empty() {
		return Ok(None);
	}
	let limit = value
		.parse::<u64>()
		.ok()
		.filter(|limit| {
			(1..=MAX_ALLOWANCE).contains(limit) && value.bytes().all(|b| b.is_ascii_digit())
		})
		.ok_or_else(|| {
			std::io::Error::other(
				"DB3_NOTES_AI_OUTPUT_BUDGET must be an integer from 1 to 1000000000",
			)
		})?;
	let timeout = std::env::var("DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS").unwrap_or_default();
	let timeout = timeout.trim();
	let seconds = if timeout.is_empty() {
		MAX_PROVIDER_SECONDS
	} else {
		timeout
			.parse::<u64>()
			.ok()
			.filter(|seconds| {
				(1..=MAX_PROVIDER_SECONDS).contains(seconds)
					&& timeout.bytes().all(|b| b.is_ascii_digit())
			})
			.ok_or("DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS must be an integer from 1 to 120.")?
	};
	Ok(Some(Arc::new(NoteOutputBudget {
		database: database.clone(),
		limit,
		request_window: Duration::from_secs(seconds),
	})))
}

impl HttpProviderBudget for NoteOutputBudget {
	/// Takes one hold for the authorized note and bounds the outgoing text request.
	fn reserve<'a>(
		&'a self,
		input: HttpBudgetInput<'a>,
	) -> AiFuture<'a, Option<HttpBudgetReservation>> {
		Box::pin(async move {
			let Some(note) = identity(input.context.scope.as_deref()) else {
				return Ok(None);
			};
			let field = if input.endpoint.ends_with("/responses") {
				"max_output_tokens"
			} else if input.endpoint.ends_with("/chat/completions") {
				if input.request.get("max_tokens").is_some()
					&& input.request.get("max_completion_tokens").is_none()
				{
					"max_tokens"
				} else {
					"max_completion_tokens"
				}
			} else {
				return Ok(None);
			};
			let owner = identity(input.context.user.as_deref()).ok_or_else(denied)?;
			let requested = tokens(input.request.get(field))
				.filter(|cap| *cap > 0)
				.map_or(DEFAULT_OUTPUT_TOKENS, u64::from);
			let request_id = identity(input.context.request_id.as_deref());
			let root = identity(input.context.root_request_id.as_deref()).or(request_id);
			let deadline = Instant::now() + self.request_window;
			// The note lock fences concurrent allowance claims and a redelivered turn with unresolved provider work.
			let mut tx = self.database.pool().begin().await.map_err(persistence)?;
			let saved_owner: Option<String> =
				sqlx::query_scalar("SELECT owner FROM demo_notes WHERE id=? FOR UPDATE")
					.bind(note)
					.fetch_optional(&mut *tx)
					.await
					.map_err(persistence)?;
			if saved_owner.as_deref() != Some(owner) {
				return Err(denied());
			}
			let (used, blocked, database_now): (u64, u64, u64) = sqlx::query_as(
				"SELECT CAST(COALESCE(SUM(CASE WHEN state IN ('settled','released','recovered')
				THEN COALESCE(reported_tokens,0) ELSE GREATEST(held_tokens,COALESCE(reported_tokens,0)) END),0) AS UNSIGNED),
				CAST(COALESCE(MAX(CASE WHEN root_request_id=? AND state IN ('pending','recovered') THEN 1 ELSE 0 END),0) AS UNSIGNED),
				CAST(CEIL(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000) AS UNSIGNED)
				FROM notes_ai_output_holds WHERE note_id=?",
			)
			.bind(root)
			.bind(note)
			.fetch_one(&mut *tx)
			.await
			.map_err(persistence)?;
			let held = self.limit.saturating_sub(used).min(requested);
			if held == 0 || blocked != 0 {
				return Err(denied());
			}
			let id = ulid::Ulid::new().to_string();
			sqlx::query(
				"INSERT INTO notes_ai_output_holds
				(id,note_id,owner_id,provider,model,request_id,root_request_id,state,held_tokens,reconcile_after_ms,created_at)
				VALUES (?,?,?,?,?,?,?,'pending',?,?,UTC_TIMESTAMP(3))",
			)
			.bind(&id)
			.bind(note)
			.bind(owner)
			.bind(input.provider)
			.bind(input.model)
			.bind(request_id)
			.bind(root)
			.bind(held as u32)
			.bind(database_now + self.request_window.as_millis() as u64)
			.execute(&mut *tx)
			.await
			.map_err(persistence)?;
			tx.commit().await.map_err(persistence)?;
			let mut request = input.request.clone();
			request[field] = Value::from(held);
			Ok(Some(HttpBudgetReservation {
				request: Some(request),
				deadline: Some(deadline),
				hold: Arc::new(Hold {
					database: self.database.clone(),
					note: note.to_owned(),
					id,
				}),
			}))
		})
	}
}

impl HttpBudgetHold for Hold {
	/// Retains uncertain holds and applies a confirmed report at most once.
	fn settle<'a>(&'a self, result: HttpBudgetResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			let usage = result
				.payload
				.as_deref()
				.and_then(|payload| payload.get("usage"));
			let reported = usage.and_then(|usage| {
				tokens(
					usage
						.get("output_tokens")
						.filter(|value| !value.is_null())
						.or_else(|| usage.get("completion_tokens")),
				)
			});
			let (state, reported) = if result.before_dispatch {
				("released", Some(0))
			} else if result.uncertain || reported.is_none() {
				("uncertain", reported)
			} else {
				("settled", reported)
			};
			// Confirmed usage may exceed the held cap. Make it visible under the admission lock.
			let mut tx = self.database.pool().begin().await.map_err(persistence)?;
			lock_budget_note(&mut tx, &self.note).await?;
			sqlx::query("UPDATE notes_ai_output_holds SET state=?,reported_tokens=?,provider_status=?,settled_at=UTC_TIMESTAMP(3)
				WHERE id=? AND state='pending'")
				.bind(state).bind(reported).bind(result.status).bind(&self.id)
				.execute(&mut *tx).await.map_err(persistence)?;
			tx.commit().await.map_err(persistence)
		})
	}
}

/// Adopts verified provider usage for an uncertain or expired pending hold.
/// A recovered pending hold fences future model dispatch for the same logical request.
pub async fn reconcile_note_provider_hold(
	database: &Database,
	id: &str,
	output: u32,
) -> DemoResult {
	record_output_hold(database, id, output, false).await
}

/// Applies verified usage after an old caller with no recorded deadline has stopped processing the hold.
pub async fn recover_legacy_note_provider_hold(
	database: &Database,
	id: &str,
	output: u32,
) -> DemoResult {
	record_output_hold(database, id, output, true).await
}

/// Writes one terminal count and accepts an identical repeat under the admission lock.
async fn record_output_hold(database: &Database, id: &str, output: u32, legacy: bool) -> DemoResult {
	if identity(Some(id)).is_none() {
		return Err("Supply a hold ULID and a confirmed unsigned output token count.".into());
	}
	let note: String = sqlx::query_scalar(
		"SELECT CONVERT(note_id USING utf8mb4) FROM notes_ai_output_holds WHERE id=?",
	)
	.bind(id)
	.fetch_optional(database.executor())
	.await
	.map_err(persistence)?
	.ok_or("Provider hold is unavailable.")?;
	let (eligible, recorded, refusal) = if legacy {
		(
			"state='pending' AND reconcile_after_ms IS NULL",
			"state='recovered' AND reconcile_after_ms IS NULL",
			"Only pending provider holds without a recorded deadline can be recovered.",
		)
	} else {
		(
			"(state='uncertain' OR (state='pending' AND reconcile_after_ms <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000))",
			"state IN ('settled','recovered')",
			"Only uncertain or expired pending provider holds can be reconciled.",
		)
	};
	// Reconciliation changes the available allowance under the same lock used for new dispatches.
	let mut tx = database.pool().begin().await.map_err(persistence)?;
	lock_budget_note(&mut tx, &note).await?;
	let statement = format!("UPDATE notes_ai_output_holds SET state=IF(state='pending','recovered','settled'),
		reported_tokens=?,settled_at=UTC_TIMESTAMP(3) WHERE id=? AND {eligible}");
	let updated = sqlx::query(&statement)
		.bind(output)
		.bind(id)
		.execute(&mut *tx)
		.await
		.map_err(persistence)?
		.rows_affected();
	if updated == 0 {
		let statement = format!("SELECT 1 FROM notes_ai_output_holds WHERE id=? AND reported_tokens=? AND {recorded} FOR UPDATE");
		let existing: Option<i32> = sqlx::query_scalar(&statement)
			.bind(id)
			.bind(output)
			.fetch_optional(&mut *tx)
			.await
			.map_err(persistence)?;
		if existing.is_none() {
			return Err(refusal.into());
		}
	}
	tx.commit().await.map_err(persistence)?;
	Ok(())
}

/// Locks the admission owner. Existing holds remain reconcilable after a note is removed.
async fn lock_budget_note(tx: &mut Transaction<'_, MySql>, note: &str) -> Result<(), AiError> {
	sqlx::query_scalar::<_, String>("SELECT id FROM demo_notes WHERE id=? FOR UPDATE")
		.bind(note)
		.fetch_optional(&mut **tx)
		.await
		.map_err(persistence)?;
	Ok(())
}

/// Accepts a provider count only when it fits the shared storage column.
fn tokens(value: Option<&Value>) -> Option<u32> {
	value?
		.as_u64()
		.and_then(|number| u32::try_from(number).ok())
}

/// Accepts canonical durable identities and leaves system scopes outside the Notes allowance.
fn identity(value: Option<&str>) -> Option<&str> {
	value.filter(|value| super::note_routes::valid_id(value) && value.as_bytes()[0] <= b'7')
}

/// Reports a policy denial without disclosing tenant identity or remaining allowance.
fn denied() -> AiError {
	AiError::new(
		ErrorKind::Request,
		"The AI provider budget does not allow this request.",
	)
}

/// Returns an accounting error without provider or database content.
fn persistence(_: sqlx::Error) -> AiError {
	AiError::new(
		ErrorKind::Persistence,
		"Notes provider budget storage is unavailable.",
	)
}
