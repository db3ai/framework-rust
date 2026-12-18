//! Retention for recorded job runs and their diagnostic history.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use sqlx::{MySql, QueryBuilder};
use ulid::Ulid;

use crate::db::Database;

use super::QueueError;

const BATCH: u64 = 500;

/// Retention windows measured from the creation time of the run.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobRunRetention {
	/// Default window for completed and cancelled runs.
	pub completed_days: f64,
	/// Window for all failed runs, including overrides for completed runs.
	pub failed_days: f64,
	/// Overrides of the completed and cancelled window for named job types.
	#[serde(default)]
	pub job_types: BTreeMap<String, f64>,
}

impl Default for JobRunRetention {
	/// Keeps completed and cancelled runs for 30 days and failed runs for 90 days.
	fn default() -> Self {
		Self { completed_days: 30.0, failed_days: 90.0, job_types: BTreeMap::new() }
	}
}

enum StatusScope<'a> {
	CompletedExcept(&'a BTreeMap<String, f64>),
	CompletedType(&'a str),
	Failed,
}

/// Installs the optional MariaDB tables for a host that retains runs.
/// Run this as part of explicit setup or migration before admitting runtime operations.
pub async fn initialize_job_run_history(database: &Database) -> Result<(), QueueError> {
	for statement in super::job_run_schema::TABLES {
		sqlx::query(statement).execute(database.executor()).await?;
	}
	Ok(())
}

/// Deletes expired completed, cancelled and failed runs together with their attempts and events.
/// Each batch commits independently. Retrying maintenance safely reevaluates the remaining records.
pub async fn prune_job_runs(
	database: &Database,
	retention: &JobRunRetention,
	now: SystemTime,
) -> Result<u64, QueueError> {
	let millis = now
		.duration_since(UNIX_EPOCH)
		.map_err(|_| QueueError::Definition("invalid job run retention clock".into()))?
		.as_millis() as f64;
	let mut scopes = vec![(StatusScope::CompletedExcept(&retention.job_types), cutoff(millis, retention.completed_days)?)];
	for (name, days) in &retention.job_types {
		scopes.push((StatusScope::CompletedType(name), cutoff(millis, *days)?));
	}
	scopes.push((StatusScope::Failed, cutoff(millis, retention.failed_days)?));
	let mut deleted = 0;
	for (scope, cutoff) in scopes {
		loop {
			let count = prune_batch(database, &scope, &cutoff).await?;
			deleted += count;
			if count < BATCH {
				break;
			}
		}
	}
	Ok(deleted)
}

/// Returns the first ULID in the retained interval using only the time portion.
fn cutoff(millis: f64, days: f64) -> Result<String, QueueError> {
	if !days.is_finite() || days < 1.0 {
		return Err(QueueError::Definition("job run retention must be at least one day".into()));
	}
	let at = (millis - days * 86_400_000.0).trunc();
	if !(0.0..=281_474_976_710_655.0).contains(&at) {
		return Err(QueueError::Definition("ULID timestamp must be between 0 and 281474976710655".into()));
	}
	Ok(Ulid::from_parts(at as u64, 0).to_string())
}

/// Deletes a locked page of matching runs and their two diagnostic projections.
async fn prune_batch(
	database: &Database,
	scope: &StatusScope<'_>,
	cutoff: &str,
) -> Result<u64, QueueError> {
	// Lock eligible rows so concurrent cleaners count them once, and roll back
	// the entire batch if either a diagnostic record or its run cannot be removed.
	let mut transaction = database.pool().begin().await?;
	// SQLx decodes the binary-collated ID as bytes unless the result is projected as UTF-8.
	let mut query = QueryBuilder::<MySql>::new("SELECT CONVERT(id USING utf8mb4) FROM job_runs WHERE id < ");
	query.push_bind(cutoff);
	match scope {
		StatusScope::CompletedExcept(overrides) => {
			query.push(" AND status IN ('completed','cancelled')");
			if !overrides.is_empty() {
				query.push(" AND job_type NOT IN (");
				let mut names = query.separated(", ");
				for name in overrides.keys() {
					names.push_bind(name);
				}
				names.push_unseparated(")");
			}
		}
		StatusScope::CompletedType(name) => {
			query.push(" AND status IN ('completed','cancelled') AND job_type = ").push_bind(*name);
		}
		StatusScope::Failed => {
			query.push(" AND status = 'failed'");
		}
	}
	let ids = query
		.push(" ORDER BY id LIMIT ").push_bind(BATCH).push(" FOR UPDATE")
		.build_query_scalar::<String>().persistent(false)
		.fetch_all(&mut *transaction).await?;
	if ids.is_empty() {
		transaction.commit().await?;
		return Ok(0);
	}
	for statement in [
		"DELETE FROM job_run_events WHERE run_id IN (",
		"DELETE FROM job_run_attempts WHERE run_id IN (",
	] {
		delete_ids(&mut transaction, statement, &ids).await?;
	}
	let deleted = delete_ids(&mut transaction, "DELETE FROM job_runs WHERE id IN (", &ids).await?;
	transaction.commit().await?;
	Ok(deleted)
}

/// Executes a trusted delete prefix with one bound parameter per run ID.
async fn delete_ids(
	transaction: &mut sqlx::Transaction<'_, MySql>,
	prefix: &str,
	ids: &[String],
) -> Result<u64, QueueError> {
	let mut delete = QueryBuilder::<MySql>::new(prefix);
	let mut parameters = delete.separated(", ");
	for id in ids {
		parameters.push_bind(id);
	}
	parameters.push_unseparated(")");
	Ok(delete.build().persistent(false).execute(&mut **transaction).await?.rows_affected())
}
