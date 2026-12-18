//! Durable ordinary retry options used by the native queue transports.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use sqlx::{Executor, MySql};

use super::{ClaimedJob, DispatchRequest, QueueError};

const MAX_DELAY_SECONDS: f64 = (365 * 24 * 60 * 60) as f64;

/// Growth rule for ordinary failed attempts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BackoffStrategy {
	/// Multiplies the initial delay by the consumed attempt count.
	Linear,
	/// Doubles the initial delay after each consumed attempt.
	Exponential,
}

/// Durable policy captured when a delivery is accepted.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryBackoff {
	/// Growth rule applied to the initial delay.
	pub strategy: BackoffStrategy,
	/// First retry delay before jitter, in seconds.
	pub initial_seconds: f64,
	/// Upper bound before whole-second rounding and jitter.
	pub max_seconds: f64,
	/// Samples the upper half of the capped delay.
	#[serde(default)]
	pub jitter: bool,
}

impl Default for RetryBackoff {
	/// Provides the portable default of exponential growth from 15 seconds to one hour.
	fn default() -> Self {
		Self {
			strategy: BackoffStrategy::Exponential,
			initial_seconds: 15.0,
			max_seconds: 3600.0,
			jitter: false,
		}
	}
}

impl RetryBackoff {
	/// Resolves the portable defaults from the process settings used by the queue.
	pub fn from_env() -> Self {
		let mut policy = Self::default();
		if std::env::var("QUEUE_RETRY_BACKOFF").as_deref() == Ok("linear") {
			policy.strategy = BackoffStrategy::Linear;
		}
		policy.initial_seconds = retry_seconds("QUEUE_RETRY_DELAY_SECONDS", policy.initial_seconds);
		policy.max_seconds = retry_seconds("QUEUE_RETRY_MAX_DELAY_SECONDS", policy.max_seconds)
			.max(policy.initial_seconds);
		policy.jitter = std::env::var("QUEUE_RETRY_JITTER")
			.is_ok_and(|value| value.trim() == "1" || value.trim().eq_ignore_ascii_case("true"));
		policy
	}

	/// Validates the configured seconds before serializing or scheduling them.
	pub(super) fn valid(self) -> bool {
		(0.0..=MAX_DELAY_SECONDS).contains(&self.initial_seconds)
			&& (0.0..=MAX_DELAY_SECONDS).contains(&self.max_seconds)
	}

	/// Calculates a whole-second delay for the consumed attempt.
	pub(super) fn delay(self, attempt: u32) -> Duration {
		if self.initial_seconds == 0.0 {
			return Duration::ZERO;
		}
		let attempt = f64::from(attempt.max(1));
		let multiplier = match self.strategy {
			BackoffStrategy::Linear => attempt,
			BackoffStrategy::Exponential => (attempt - 1.0).exp2(),
		};
		let mut seconds = (self.initial_seconds * multiplier).min(self.max_seconds);
		if self.jitter {
			seconds = seconds / 2.0 * (1.0 + rand::random::<f64>());
		}
		Duration::from_secs(seconds.ceil() as u64)
	}
}

impl DispatchRequest {
	/// Resolves the acceptance policy once and returns the window in whole seconds.
	pub(super) fn resolve_retry_policy(&mut self) -> Result<Option<u64>, QueueError> {
		let window = if self.retry_for.is_zero() {
			None
		} else {
			Some(
				self.retry_for
					.as_secs()
					.checked_add(u64::from(self.retry_for.subsec_nanos() != 0))
					.filter(|seconds| *seconds <= i64::MAX as u64 / 1000)
					.ok_or_else(|| QueueError::Definition("invalid queue retry window".into()))?,
			)
		};
		if self.backoff.is_none() && (window.is_some() || environment_configured()) {
			self.backoff = Some(RetryBackoff::from_env());
		}
		if let Some(policy) = &mut self.backoff {
			if !policy.valid() {
				return Err(QueueError::Definition("invalid queue retry backoff".into()));
			}
			policy.max_seconds = policy.max_seconds.max(policy.initial_seconds);
		}
		Ok(window)
	}
}

/// A retry's delay and its database timestamp when constrained by a deadline.
#[derive(Clone, Copy, Debug)]
pub(super) struct PlannedRetry {
	pub(super) delay: Duration,
	pub(super) available_at_ms: Option<u64>,
}

impl ClaimedJob {
	/// Resolves the ordinary retry for this attempt against the queue database clock.
	/// Domain handlers can use their existing transaction so failure bookkeeping
	/// and the worker share the same deadline decision and jitter sample.
	pub async fn next_retry_delay<'e, E>(&self, executor: E) -> Result<Option<Duration>, QueueError>
	where
		E: Executor<'e, Database = MySql>,
	{
		Ok(self.plan_retry(executor).await?.map(|retry| retry.delay))
	}

	/// Captures the due time for deadline-constrained jobs so bookkeeping cannot move it past the window.
	pub(super) async fn plan_retry<'e, E>(
		&self,
		executor: E,
	) -> Result<Option<PlannedRetry>, QueueError>
	where
		E: Executor<'e, Database = MySql>,
	{
		let planned = self
			.retry_plan
			.get_or_try_init(|| async {
				if self.record.attempts >= self.record.max_attempts {
					return Ok::<_, QueueError>(None);
				}
				let delay = self.record.backoff.map_or(self.retry_delay, |policy| {
					policy.delay(self.record.attempts)
				});
				let available_at_ms = if let Some(deadline) = self.record.retry_until {
					let statement = format!("SELECT {}", super::store::DATABASE_NOW);
					let now: u64 = sqlx::query_scalar(&statement).fetch_one(executor).await?;
					let available = now + super::store::duration_ms(delay)?;
					if available / 1000 > deadline {
						return Ok(None);
					}
					Some(available)
				} else {
					None
				};
				Ok(Some(PlannedRetry {
					delay,
					available_at_ms,
				}))
			})
			.await?;
		Ok(*planned)
	}
}

/// Reads a configured delay and preserves the fallback for absent or invalid values.
fn retry_seconds(key: &str, fallback: f64) -> f64 {
	std::env::var(key)
		.ok()
		.and_then(|value| value.trim().parse::<f64>().ok())
		.filter(|value| value.is_finite() && *value <= MAX_DELAY_SECONDS)
		.map_or(fallback, |value| value.max(0.0))
}

/// Identifies an app or process opting into queue-level backoff settings.
fn environment_configured() -> bool {
	[
		"QUEUE_RETRY_BACKOFF",
		"QUEUE_RETRY_DELAY_SECONDS",
		"QUEUE_RETRY_MAX_DELAY_SECONDS",
		"QUEUE_RETRY_JITTER",
	]
	.into_iter()
	.any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
}
