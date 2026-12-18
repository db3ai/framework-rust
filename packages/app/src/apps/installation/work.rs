//! Durable job compatibility and scheduler retirement under the app maintenance lock.

use std::collections::BTreeSet;

use futures_util::TryStreamExt;
use sqlx::{MySql, MySqlConnection, QueryBuilder};

use super::{table_exists, AppDefinition, AppManagementError, AppPath};
use crate::queue::{cancel_waiting_delivery, ChainStep};
use crate::scheduler::{DELAYED_RECEIPT, UNSTARTED_JOB};

/// Resolves the exact job name and payload generation supported by the compiled app.
pub(super) fn declared_jobs(
	owner: &AppPath,
	definition: &AppDefinition,
) -> BTreeSet<(String, u32)> {
	let prefix = owner.resource_prefix();
	definition
		.jobs
		.iter()
		.map(|job| (format!("{prefix}.{}", job.name), job.payload_version))
		.collect()
}

/// Verifies durable work before an offline change. During finalization, retire
/// unstarted delayed receipts in the caller's transaction with the installation state.
pub(super) async fn reconcile_offline(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	replacement: Option<&AppDefinition>,
	retire: bool,
) -> Result<(), AppManagementError> {
	let has_schedule = table_exists(connection, "db3_schedule_occurrences").await?;
	if has_schedule {
		let unresolved: i64 = sqlx::query_scalar(
			"SELECT EXISTS(SELECT 1 FROM db3_schedule_occurrences WHERE owner=? AND status='pending')",
		)
		.bind(owner.as_str())
		.fetch_one(&mut *connection)
		.await?;
		if unresolved != 0 {
			return Err(AppManagementError::Invalid(format!(
				"app {owner} has an outstanding schedule dispatch"
			)));
		}
	}
	let jobs = replacement
		.map(|definition| declared_jobs(owner, definition))
		.unwrap_or_default();
	let active = verify_pending_jobs(connection, owner, &jobs, has_schedule).await?;
	if retire && has_schedule && active {
		retire_waiting(connection, owner, &jobs).await?;
	}
	Ok(())
}

/// Checks a bounded set of active job contracts. Offline callers may ignore the
/// waiting delayed receipts that finalization can retire under the same guard.
/// Returns whether active jobs exist, including any eligible waiting receipts.
pub(super) async fn verify_pending_jobs(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	retained: &BTreeSet<(String, u32)>,
	ignore_waiting_schedules: bool,
) -> Result<bool, AppManagementError> {
	if !table_exists(connection, "db3_queue_jobs").await? {
		return Ok(false);
	}
	verify_chain_jobs(connection, owner.as_str(), retained).await?;
	let active: i64 = sqlx::query_scalar(
		"SELECT EXISTS(SELECT 1 FROM db3_queue_jobs WHERE owner=? AND status IN ('pending','running'))",
	)
	.bind(owner.as_str())
	.fetch_one(&mut *connection)
	.await?;
	if active == 0 {
		return Ok(false);
	}
	let mut query = QueryBuilder::<MySql>::new(
		"SELECT DISTINCT CAST(j.job AS CHAR CHARACTER SET utf8mb4), j.payload_version
		FROM db3_queue_jobs j WHERE j.owner=",
	);
	query
		.push_bind(owner.as_str())
		.push(" AND j.status IN ('pending','running')");
	if ignore_waiting_schedules {
		query.push(format!(
			" AND NOT (({UNSTARTED_JOB}) AND EXISTS (
			SELECT 1 FROM db3_schedule_occurrences o
			WHERE o.owner=j.owner AND o.job_id=j.id AND {DELAYED_RECEIPT}))"
		));
	}
	query.push(" LIMIT ").push_bind(retained.len() as u64 + 1);
	let pending: Vec<(String, u32)> = query.build_query_as().fetch_all(connection).await?;
	if pending.iter().any(|job| !retained.contains(job)) {
		return Err(AppManagementError::Invalid(format!(
			"app {owner} has outstanding work with an incompatible payload version"
		)));
	}
	Ok(true)
}

/// Checks exact versioned tail identities, including chains whose leading delivery belongs to another app.
pub(super) async fn verify_chain_jobs(
	connection: &mut MySqlConnection,
	owner: &str,
	retained: &BTreeSet<(String, u32)>,
) -> Result<(), AppManagementError> {
	if !queue_has_column(connection, "chained").await? {
		return Ok(());
	}
	let mut chains = sqlx::query_scalar::<_, String>(
		"SELECT chained FROM db3_queue_jobs WHERE status IN ('pending','running') AND chained IS NOT NULL",
	)
	.fetch(&mut *connection);
	while let Some(body) = chains.try_next().await? {
		let steps: Vec<ChainStep> = serde_json::from_str(&body)
			.map_err(|_| AppManagementError::Invalid("invalid active queue chain".into()))?;
		for step in steps {
			if step.owner == owner && !retained.contains(&(step.job, step.payload_version)) {
				return Err(AppManagementError::Invalid(format!(
					"app {owner} has a chained job with an incompatible payload version"
				)));
			}
		}
	}
	Ok(())
}

/// Removes only the linked queue jobs that have never started and whose exact
/// contract is being retired. The uninstalled or replacement state commits with
/// this removal, so a refused maintenance action leaves the original job IDs.
async fn retire_waiting(
	connection: &mut MySqlConnection,
	owner: &AppPath,
	retained: &BTreeSet<(String, u32)>,
) -> Result<(), AppManagementError> {
	if queue_has_column(connection, "recorded_run_id").await? {
		let mut selection = retirement_selection(
			"SELECT CAST(o.id AS CHAR CHARACTER SET utf8mb4), CAST(j.id AS CHAR CHARACTER SET utf8mb4)",
			owner,
			retained,
		);
		let recorded: Vec<(String, String)> = selection
			.push(" AND j.recorded_run_id IS NOT NULL FOR UPDATE")
			.build_query_as().fetch_all(&mut *connection).await?;
		for (occurrence, job) in recorded {
			if !cancel_waiting_delivery(&mut *connection, owner.as_str(), &job).await? {
				return Err(AppManagementError::Invalid(format!("app {owner} has a reserved scheduled job")));
			}
			sqlx::query("DELETE FROM db3_schedule_occurrences WHERE owner=? AND id=?")
				.bind(owner.as_str()).bind(occurrence).execute(&mut *connection).await?;
		}
	}
	retirement_selection("DELETE o,j", owner, retained).build().execute(connection).await?;
	Ok(())
}

/// Reuses the same exact retirement filters for saved-run cancellation and ordinary deletion.
fn retirement_selection<'a>(
	operation: &str,
	owner: &'a AppPath,
	retained: &'a BTreeSet<(String, u32)>,
) -> QueryBuilder<'a, MySql> {
	let mut query = QueryBuilder::<MySql>::new(operation.to_owned());
	query
		.push(" FROM db3_schedule_occurrences o JOIN db3_queue_jobs j ON j.owner=o.owner AND j.id=o.job_id WHERE j.owner=")
		.push_bind(owner.as_str())
		.push(format!(" AND ({UNSTARTED_JOB}) AND {DELAYED_RECEIPT}"));
	if !retained.is_empty() {
		query.push(" AND (j.job,j.payload_version) NOT IN (");
		let mut contracts = query.separated(",");
		for (name, version) in retained {
			contracts
				.push("(")
				.push_bind_unseparated(name)
				.push_unseparated(",")
				.push_bind_unseparated(*version)
				.push_unseparated(")");
		}
		contracts.push_unseparated(")");
	}
	query
}

/// Recognizes optional queue metadata in an older app release before reading it.
async fn queue_has_column(connection: &mut MySqlConnection, name: &str) -> Result<bool, AppManagementError> {
	let present: i64 = sqlx::query_scalar(
		"SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='db3_queue_jobs' AND COLUMN_NAME=?)",
	)
	.bind(name).fetch_one(connection).await?;
	Ok(present != 0)
}
