//! Coordinates provider-reported capacity across processes without holding SQL locks during HTTP.

use super::{
	provider_rate_limit_snapshot::Observation, store::persistence, AiError, ErrorKind, InputItem,
	ProviderRequest,
};
use crate::db::Database;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{MySql, Row, Transaction};
use std::time::Duration;

pub(super) const CREATE_WINDOWS: &str = "CREATE TABLE IF NOT EXISTS db3_ai_provider_windows (
	bucket_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
	capacity TEXT CHARACTER SET utf8mb4 NULL
) ENGINE=InnoDB";
pub(super) const CREATE_LEASES: &str = "CREATE TABLE IF NOT EXISTS db3_ai_provider_leases (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
	bucket_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	estimated_tokens BIGINT UNSIGNED NOT NULL,
	expires_at_ms BIGINT UNSIGNED NOT NULL,
	KEY provider_lease_expiry (bucket_key,expires_at_ms)
) ENGINE=InnoDB";

/// Local admission is distinguishable from a provider HTTP rejection.
pub(super) const CAPACITY_DEFERRED: &str = "provider_capacity_deferred";

/// SQL-backed learned capacity for one application-defined provider account scope.
#[derive(Clone)]
pub struct ProviderRateLimiter {
	database: Database,
	scope: String,
}

impl ProviderRateLimiter {
	/// Selects a stable, non-secret scope. Apply `AiStore::install` to this database before use.
	/// Use distinct scopes for different provider accounts sharing the same database.
	pub fn new(database: Database, scope: &str) -> Result<Self, AiError> {
		let scope = scope.trim();
		if scope.is_empty() || scope.len() > 255 || scope.contains('\0') {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI provider rate limits require a bounded account scope",
			));
		}
		Ok(Self {
			database,
			scope: scope.to_owned(),
		})
	}
	/// Admits capacity and creates its lease under the same exclusive bucket lock.
	pub(super) async fn acquire(
		&self,
		provider: &str,
		endpoint: &str,
		model: &str,
		estimated: u64,
	) -> Result<ProviderLease, AiError> {
		let key = format!(
			"{:x}",
			Sha256::digest(format!("{}\0{endpoint}\0{model}", self.scope))
		);
		let mut tx = self.database.pool().begin().await.map_err(persistence)?;
		sqlx::query("INSERT INTO db3_ai_provider_windows (bucket_key) VALUES (?) ON DUPLICATE KEY UPDATE bucket_key=bucket_key")
			.bind(&key).execute(&mut *tx).await.map_err(persistence)?;
		let (mut capacity, now) = lock_window(&mut tx, &key).await?;
		let default = default_capacity(provider, endpoint, model);
		if apply_defaults(&mut capacity, default, now) {
			save_window(&mut tx, &key, &capacity).await?;
		}
		let (requests, reserved): (u64, u64) = sqlx::query_as(
			"SELECT CAST(COUNT(*) AS UNSIGNED),CAST(COALESCE(SUM(estimated_tokens),0) AS UNSIGNED)
			 FROM db3_ai_provider_leases WHERE bucket_key=? AND expires_at_ms>?",
		)
		.bind(&key)
		.bind(now)
		.fetch_one(&mut *tx)
		.await
		.map_err(persistence)?;
		if let Some(delay) = capacity_delay(&capacity, now, requests, reserved, estimated) {
			let mut error = AiError::new(
				ErrorKind::RateLimited,
				"AI provider capacity is temporarily reserved",
			);
			error.code = Some(CAPACITY_DEFERRED.into());
			error.retry_after_ms = Some(delay);
			return Err(error);
		}
		let id = ulid::Ulid::new().to_string();
		sqlx::query("INSERT INTO db3_ai_provider_leases (id,bucket_key,estimated_tokens,expires_at_ms) VALUES (?,?,?,?)")
			.bind(&id).bind(&key).bind(estimated).bind(now + 600_000).execute(&mut *tx).await.map_err(persistence)?;
		let lease = ProviderLease {
			limiter: self.clone(),
			key,
			id,
			default,
			estimated,
			settled: false,
		};
		tx.commit().await.map_err(persistence)?;
		Ok(lease)
	}
}

/// Versioned local quota for an image endpoint with missing capacity headers.
#[derive(Clone, Copy)]
struct CapacityDefault {
	source: &'static str,
	limits: [Option<u64>; 2],
}

/// Matches the provider and image model families with TypeScript fallback quotas.
fn default_capacity(provider: &str, endpoint: &str, model: &str) -> Option<CapacityDefault> {
	if provider != "openai" || endpoint != "images" {
		return None;
	}
	if model == "gpt-image-2.5-flare" || model.starts_with("gpt-image-2.5-flare-") {
		Some(CapacityDefault {
			source: "local:gpt-image-2.5-flare:100-per-minute",
			limits: [Some(100), None],
		})
	} else if model == "gpt-image-2" || model.starts_with("gpt-image-2-") {
		Some(CapacityDefault {
			source: "openai:gpt-image-2:tier-1",
			limits: [Some(5), Some(100_000)],
		})
	} else {
		None
	}
}

/// Fills unknown capacity and resets fields when an older local policy is replaced.
fn apply_defaults(
	capacity: &mut [ProviderWindow; 3],
	default: Option<CapacityDefault>,
	now: u64,
) -> bool {
	let Some(default) = default else { return false };
	let previous = capacity[0].default_source.as_deref();
	let policy_changed = previous != Some(default.source);
	let replacing = previous.is_some() && policy_changed;
	let mut changed = policy_changed;
	for (window, limit) in capacity.iter_mut().zip(default.limits) {
		let Some(limit) = limit else { continue };
		if replacing {
			*window = ProviderWindow::default();
		}
		if window.limit.is_none() {
			window.limit = Some(limit);
			changed = true;
		}
		if window.remaining.is_none() {
			window.remaining = Some(limit);
			changed = true;
		}
		if window.reset_at.is_none() {
			window.reset_at = Some(now + 60_000);
			changed = true;
		}
	}
	if policy_changed {
		capacity[0].default_source = Some(default.source.into());
	}
	changed
}

/// A pending HTTP operation. Its expiry bounds the effect of an interrupted process.
pub(super) struct ProviderLease {
	limiter: ProviderRateLimiter,
	key: String,
	id: String,
	default: Option<CapacityDefault>,
	estimated: u64,
	settled: bool,
}

impl ProviderLease {
	/// Records headers before stream consumption and keeps SQL cleanup outside the provider retry path.
	pub(super) async fn observe(
		mut self,
		response_received: bool,
		observation: Option<&Observation>,
	) -> bool {
		self.settled = matches!(
			tokio::time::timeout(
				Duration::from_secs(2),
				self.settle(response_received, observation)
			)
			.await,
			Ok(Ok(()))
		);
		self.settled
	}

	/// Publishes the new capacity and releases its reservation atomically for waiting replicas.
	async fn settle(
		&self,
		response_received: bool,
		observation: Option<&Observation>,
	) -> Result<(), AiError> {
		let mut tx = self
			.limiter
			.database
			.pool()
			.begin()
			.await
			.map_err(persistence)?;
		let (mut capacity, now) = lock_window(&mut tx, &self.key).await?;
		let deleted = sqlx::query(
			"DELETE FROM db3_ai_provider_leases WHERE id=? AND bucket_key=? AND expires_at_ms>?",
		)
		.bind(&self.id)
		.bind(&self.key)
		.bind(now)
		.execute(&mut *tx)
		.await
		.map_err(persistence)?;
		if deleted.rows_affected() == 1
			&& response_received
			&& observe_windows(
				&mut capacity,
				observation,
				self.default,
				self.estimated,
				now,
			) {
			save_window(&mut tx, &self.key, &capacity).await?;
		}
		sqlx::query("DELETE FROM db3_ai_provider_leases WHERE bucket_key=? AND expires_at_ms<=?")
			.bind(&self.key)
			.bind(now)
			.execute(&mut *tx)
			.await
			.map_err(persistence)?;
		tx.commit().await.map_err(persistence)
	}
}

impl Drop for ProviderLease {
	/// Releases a cancelled HTTP future when the runtime still owns database connections.
	fn drop(&mut self) {
		if self.settled {
			return;
		}
		if let Ok(runtime) = tokio::runtime::Handle::try_current() {
			let database = self.limiter.database.clone();
			let id = self.id.clone();
			runtime.spawn(async move {
				let deletion = sqlx::query("DELETE FROM db3_ai_provider_leases WHERE id=?")
					.bind(id)
					.execute(database.executor());
				let _ = tokio::time::timeout(Duration::from_secs(2), deletion).await;
			});
		}
	}
}

/// One request, token or project-token window in the shared native schema.
#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ProviderWindow {
	limit: Option<u64>,
	remaining: Option<u64>,
	reset_at: Option<u64>,
	/// Stored on the request quota for a bucket with a local default.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	default_source: Option<String>,
}

impl ProviderWindow {
	/// Allows capacity to recover only after the latest provider reset time.
	fn available(&self, now: u64) -> Option<u64> {
		let remaining = self.remaining?;
		if self.reset_at.is_some_and(|reset| reset <= now) {
			return self.limit.or(Some(remaining));
		}
		Some(remaining)
	}

	/// Produces the next whole-second delay or the fallback for an omitted reset.
	fn wait(&self, now: u64) -> u64 {
		self.reset_at.map_or(60_000, |reset| {
			reset
				.saturating_sub(now)
				.div_ceil(1000)
				.max(1)
				.saturating_mul(1000)
		})
	}
}

/// Reads the bucket and its clock while holding the row lock used by admission and settlement.
async fn lock_window(
	tx: &mut Transaction<'_, MySql>,
	key: &str,
) -> Result<([ProviderWindow; 3], u64), AiError> {
	let row = sqlx::query("SELECT capacity,CAST(FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000) AS UNSIGNED) AS now_ms
		FROM db3_ai_provider_windows WHERE bucket_key=? FOR UPDATE")
		.bind(key).fetch_one(&mut **tx).await.map_err(persistence)?;
	let raw: Option<String> = row.try_get("capacity").map_err(persistence)?;
	let capacity = raw
		.as_deref()
		.map(serde_json::from_str)
		.transpose()
		.map_err(invalid_capacity)?
		.unwrap_or_default();
	Ok((capacity, row.try_get("now_ms").map_err(persistence)?))
}

/// Replaces shared bucket state while admission or settlement holds its row lock.
async fn save_window(
	tx: &mut Transaction<'_, MySql>,
	key: &str,
	capacity: &[ProviderWindow; 3],
) -> Result<(), AiError> {
	let raw = serde_json::to_string(capacity).map_err(invalid_capacity)?;
	sqlx::query("UPDATE db3_ai_provider_windows SET capacity=? WHERE bucket_key=?")
		.bind(raw)
		.bind(key)
		.execute(&mut **tx)
		.await
		.map_err(persistence)?;
	Ok(())
}

/// Keeps a storage-format failure free of persisted metadata.
fn invalid_capacity(_: serde_json::Error) -> AiError {
	AiError::new(
		ErrorKind::Persistence,
		"AI provider capacity could not be decoded",
	)
}

/// Uses the latest blocking dimension and limits unknown request buckets to one active observation.
fn capacity_delay(
	capacity: &[ProviderWindow; 3],
	now: u64,
	requests: u64,
	reserved: u64,
	estimated: u64,
) -> Option<u64> {
	let initial = (capacity[0].remaining.is_none() && requests > 0).then_some(1000);
	let tokens = reserved.saturating_add(estimated);
	capacity
		.iter()
		.zip([requests.saturating_add(1), tokens, tokens])
		.enumerate()
		.filter(|(index, (window, needed))| {
			(*index == 0 || estimated > 0)
				&& window
					.available(now)
					.is_some_and(|remaining| *needed > remaining)
		})
		.map(|(_, (window, _))| window.wait(now))
		.chain(initial)
		.max()
}

/// Merges reported fields and consumes locally inferred quota when remaining counts were omitted.
fn observe_windows(
	capacity: &mut [ProviderWindow; 3],
	observation: Option<&Observation>,
	default: Option<CapacityDefault>,
	estimated: u64,
	now: u64,
) -> bool {
	let mut changed = apply_defaults(capacity, default, now);
	let limits = default.map_or([None, None], |policy| policy.limits);
	for (index, window) in capacity.iter_mut().enumerate() {
		let quota =
			observation.map_or_else(Default::default, |response| response.dimensions[index]);
		if let Some(limit) = quota.limit {
			window.limit = Some(limit);
			changed = true;
		}
		if let Some(delay) = quota.reset_ms {
			window.reset_at = Some(now.saturating_add(delay));
			changed = true;
		}
		if let Some(remaining) = quota.remaining {
			window.remaining = Some(remaining);
			changed = true;
		} else if let Some(limit) = limits.get(index).copied().flatten() {
			let needed = if index == 0 { 1 } else { estimated };
			if needed == 0 {
				continue;
			}
			let available = window.available(now).unwrap_or(limit);
			window.remaining = Some(available.saturating_sub(needed));
			if window.reset_at.is_none_or(|reset| reset <= now) {
				window.reset_at = Some(now + 60_000);
			}
			changed = true;
		}
	}
	changed
}

/// Estimates input capacity from text and tool activity without treating encoded image bytes as tokens.
pub(super) fn text_tokens(request: &ProviderRequest) -> u64 {
	let instructions = request.instructions.len();
	let input: usize = request
		.input
		.iter()
		.map(|item| match item {
			InputItem::Message { content, .. }
			| InputItem::AttributedMessage { content, .. }
			| InputItem::UserFiles { content, .. } => content.len(),
			InputItem::UserContent { parts } => parts.iter().map(|part| match part {
				super::UserInputPart::Text(text) => text.len(),
				super::UserInputPart::Image(_) => 0,
			}).sum(),
			InputItem::ToolCall { arguments, .. } => arguments.to_string().len(),
			InputItem::ApplyPatchCall { operation, .. } => operation.to_string().len(),
			InputItem::ShellCall { action, .. } => action.to_string().len(),
			InputItem::ToolResult { output, .. } => output.to_string().len(),
			InputItem::ToolTextResult { text, .. } => text.len(),
			_ => 0,
		})
		.sum();
	(instructions + input).div_ceil(4).max(1) as u64
}

#[cfg(test)]
#[path = "tests/provider_capacity.rs"]
mod tests;
