//! Database-coordinated provider capacity with independent, conservatively settled reservations.

use super::store::persistence;
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;

/// Explicit provider capacity; absence means unknown, never an inferred limit from a model name.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ProviderLimits {
	pub requests_per_minute: Option<u64>,
	pub tokens_per_minute: Option<u64>,
	pub requests_per_day: Option<u64>,
	pub shared_model_key: Option<String>,
}
impl ProviderLimits {
	/// Rejects zero quotas and excessive keys before any reservation can be created.
	pub(crate) fn validate(&self) -> Result<(), AiError> {
		if [
			self.requests_per_minute,
			self.tokens_per_minute,
			self.requests_per_day,
		]
		.into_iter()
		.flatten()
		.any(|limit| limit == 0)
			|| self
				.shared_model_key
				.as_ref()
				.is_some_and(|key| key.is_empty() || key.len() > 255)
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI provider capacity requires positive quotas and bounded model keys",
			));
		}
		Ok(())
	}
	/// Reports whether any durable capacity dimension is configured.
	pub(crate) fn enabled(&self) -> bool {
		self.requests_per_minute.is_some()
			|| self.tokens_per_minute.is_some()
			|| self.requests_per_day.is_some()
	}
}
/// One admitted provider boundary; capacity remains conservative if the process disappears.
pub(crate) struct CapacityReservation {
	id: String,
	key: String,
	minute: u64,
	day: u64,
	estimated: u64,
}
impl AiStore {
	/// Atomically reserves request/token capacity using database time and a locked shared bucket.
	pub(crate) async fn reserve_capacity(
		&self,
		provider: &str,
		model: &str,
		operation: &str,
		estimated: u64,
		limits: &ProviderLimits,
	) -> Result<CapacityReservation, AiError> {
		limits.validate()?;
		if limits
			.tokens_per_minute
			.is_some_and(|limit| estimated > limit)
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"AI estimated token ceiling exceeds the configured provider capacity",
			));
		}
		let endpoint = if operation.starts_with("embedding") {
			"embeddings"
		} else if operation.starts_with("image") {
			"images"
		} else {
			"responses"
		};
		let key = format!(
			"{:x}",
			Sha256::digest(
				serde_json::json!([
					provider,
					limits.shared_model_key.as_deref().unwrap_or(model),
					endpoint
				])
				.to_string()
				.as_bytes()
			)
		);
		let mut tx = self.database.pool().begin().await.map_err(persistence)?;
		let now: u64 = sqlx::query_scalar(
			"SELECT CAST(FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000) AS UNSIGNED)",
		)
		.fetch_one(&mut *tx)
		.await
		.map_err(persistence)?;
		let minute = now / 60000 * 60000;
		let day = now / 86400000 * 86400000;
		sqlx::query("INSERT IGNORE INTO db3_ai_capacity (bucket_key,minute_start_ms,day_start_ms,minute_requests,minute_tokens,day_requests) VALUES (?,?,?,0,0,0)").bind(&key).bind(minute).bind(day).execute(&mut *tx).await.map_err(persistence)?;
		let row = sqlx::query("SELECT * FROM db3_ai_capacity WHERE bucket_key=? FOR UPDATE")
			.bind(&key)
			.fetch_one(&mut *tx)
			.await
			.map_err(persistence)?;
		let (requests, tokens) = if row
			.try_get::<u64, _>("minute_start_ms")
			.map_err(persistence)?
			== minute
		{
			(
				row.try_get::<u64, _>("minute_requests")
					.map_err(persistence)?,
				row.try_get::<u64, _>("minute_tokens")
					.map_err(persistence)?,
			)
		} else {
			(0, 0)
		};
		let daily = if row.try_get::<u64, _>("day_start_ms").map_err(persistence)? == day {
			row.try_get::<u64, _>("day_requests").map_err(persistence)?
		} else {
			0
		};
		let minute_full = limits
			.requests_per_minute
			.is_some_and(|limit| requests >= limit)
			|| limits
				.tokens_per_minute
				.is_some_and(|limit| estimated > limit.saturating_sub(tokens));
		let day_full = limits.requests_per_day.is_some_and(|limit| daily >= limit);
		if minute_full || day_full {
			let mut error = AiError::new(
				ErrorKind::RateLimited,
				"AI provider capacity is reserved by other work",
			);
			error.retry_after_ms = Some(if day_full {
				day + 86400000 - now
			} else {
				minute + 60000 - now
			});
			return Err(error);
		}
		let id = ulid::Ulid::new().to_string();
		let new_requests = requests
			.checked_add(1)
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "AI request counter overflow"))?;
		let new_tokens = tokens
			.checked_add(estimated)
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "AI token counter overflow"))?;
		let new_daily = daily
			.checked_add(1)
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "AI daily counter overflow"))?;
		sqlx::query("UPDATE db3_ai_capacity SET minute_start_ms=?,day_start_ms=?,minute_requests=?,minute_tokens=?,day_requests=? WHERE bucket_key=?").bind(minute).bind(day).bind(new_requests).bind(new_tokens).bind(new_daily).bind(&key).execute(&mut *tx).await.map_err(persistence)?;
		sqlx::query("INSERT INTO db3_ai_capacity_reservations (id,bucket_key,minute_start_ms,day_start_ms,estimated_tokens,status) VALUES (?,?,?,?,?,'pending')").bind(&id).bind(&key).bind(minute).bind(day).bind(estimated).execute(&mut *tx).await.map_err(persistence)?;
		tx.commit().await.map_err(persistence)?;
		Ok(CapacityReservation {
			id,
			key,
			minute,
			day,
			estimated,
		})
	}
	/// Settles exactly once; unknown or interrupted usage retains its conservative estimate until reset.
	pub(crate) async fn settle_capacity(
		&self,
		reservation: &CapacityReservation,
		usage: Option<&TokenUsage>,
		dispatched: bool,
		uncertain: bool,
	) -> Result<(), AiError> {
		let mut tx = self.database.pool().begin().await.map_err(persistence)?;
		let bucket = sqlx::query("SELECT * FROM db3_ai_capacity WHERE bucket_key=? FOR UPDATE")
			.bind(&reservation.key)
			.fetch_one(&mut *tx)
			.await
			.map_err(persistence)?;
		let row =
			sqlx::query("SELECT status FROM db3_ai_capacity_reservations WHERE id=? FOR UPDATE")
				.bind(&reservation.id)
				.fetch_one(&mut *tx)
				.await
				.map_err(persistence)?;
		if row.try_get::<String, _>("status").map_err(persistence)? != "pending" {
			return Ok(());
		}
		let actual = usage.and_then(|usage| {
			usage
				.total_tokens
				.or_else(|| usage.input_tokens?.checked_add(usage.output_tokens?))
		});
		let remaining = if !dispatched {
			0
		} else {
			actual.unwrap_or(reservation.estimated)
		};
		if bucket
			.try_get::<u64, _>("minute_start_ms")
			.map_err(persistence)?
			== reservation.minute
		{
			let requests = bucket
				.try_get::<u64, _>("minute_requests")
				.map_err(persistence)?
				.saturating_sub(u64::from(!dispatched));
			let tokens = bucket
				.try_get::<u64, _>("minute_tokens")
				.map_err(persistence)?
				.saturating_sub(reservation.estimated)
				.saturating_add(remaining);
			sqlx::query(
				"UPDATE db3_ai_capacity SET minute_requests=?,minute_tokens=? WHERE bucket_key=?",
			)
			.bind(requests)
			.bind(tokens)
			.bind(&reservation.key)
			.execute(&mut *tx)
			.await
			.map_err(persistence)?;
		}
		if !dispatched
			&& bucket
				.try_get::<u64, _>("day_start_ms")
				.map_err(persistence)?
				== reservation.day
		{
			sqlx::query(
				"UPDATE db3_ai_capacity SET day_requests=GREATEST(day_requests,1)-1 WHERE bucket_key=?",
			)
			.bind(&reservation.key)
			.execute(&mut *tx)
			.await
			.map_err(persistence)?;
		}
		sqlx::query("UPDATE db3_ai_capacity_reservations SET status=?,actual_tokens=? WHERE id=?")
			.bind(if !dispatched {
				"unused"
			} else if uncertain || actual.is_none() {
				"uncertain"
			} else {
				"settled"
			})
			.bind(actual)
			.bind(&reservation.id)
			.execute(&mut *tx)
			.await
			.map_err(persistence)?;
		tx.commit().await.map_err(persistence)?;
		Ok(())
	}
}
