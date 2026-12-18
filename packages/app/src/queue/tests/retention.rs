//! Exercises the same retention contract as Go and TypeScript on disposable MariaDB.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, UNIX_EPOCH};

use db3_app::db::Database;
use db3_app::queue::{initialize_job_run_history, prune_job_runs, JobRunRetention};
use serde::Deserialize;
use ulid::Ulid;

use super::support::{with_database, TestResult};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetentionFixture {
	now: chrono::DateTime<chrono::Utc>,
	retention: JobRunRetention,
	cases: Vec<RunCase>,
	bulk_count: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunCase {
	name: String,
	job_type: String,
	status: String,
	age_days: f64,
	#[serde(default)]
	extra_millis: u64,
	parent: Option<String>,
	pruned: bool,
}

/// Compares each status and diagnostic record, then verifies failed and concurrent cleanup.
#[tokio::test]
async fn shared_job_run_retention() -> TestResult {
	let Some(root) = std::env::var_os("DB3_CONTRACTS_DIR") else {
		return Ok(());
	};
	let file = PathBuf::from(root).join("fixtures/job-run-retention-v1.json");
	let fixture: RetentionFixture = serde_json::from_slice(&std::fs::read(file)?)?;
	with_database("queue_history", |database| async move {
		initialize_job_run_history(&database).await?;
		let millis = fixture.now.timestamp_millis().try_into()?;
		let now = UNIX_EPOCH + Duration::from_millis(millis);
		let mut ids = BTreeMap::new();
		for (index, example) in fixture.cases.iter().enumerate() {
			let at = millis - (example.age_days * 86_400_000.0) as u64 - example.extra_millis;
			let id = Ulid::from_parts(at, index as u128).to_string();
			let parent = example.parent.as_ref().map(|name| ids.get(name).unwrap());
			sqlx::query("INSERT INTO job_runs (id,job_type,tenant_id,status,input,state,parent_run_id,created_at) VALUES (?,?,'fixture',?,'{}','{}',?,UTC_TIMESTAMP())")
				.bind(&id).bind(&example.job_type).bind(&example.status).bind(parent)
				.execute(database.pool()).await?;
			sqlx::query("INSERT INTO job_run_attempts (id,run_id,tenant_id,attempt,delivery_id,status,started_at) VALUES (?,?,'fixture',1,'delivery',?,UTC_TIMESTAMP())")
				.bind(&id).bind(&id).bind(&example.status).execute(database.pool()).await?;
			sqlx::query("INSERT INTO job_run_events (id,run_id,tenant_id,message) VALUES (?,?,'fixture','recorded')")
				.bind(&id).bind(&id).execute(database.pool()).await?;
			ids.insert(example.name.clone(), id);
		}
		let invalid = JobRunRetention { failed_days: 0.0, ..fixture.retention.clone() };
		assert!(prune_job_runs(&database, &invalid, now).await.is_err());
		sqlx::query("CREATE TRIGGER deny_run_delete BEFORE DELETE ON job_runs FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test retention rollback'")
			.execute(database.pool()).await?;
		let error = prune_job_runs(&database, &fixture.retention, now).await.unwrap_err();
		let diagnostic = std::error::Error::source(&error).unwrap();
		assert!(diagnostic.to_string().contains("test retention rollback"), "{diagnostic}");
		for id in ids.values() {
			assert_run_evidence(&database, id, 1).await?;
		}
		sqlx::query("DROP TRIGGER deny_run_delete").execute(database.pool()).await?;
		let count = prune_job_runs(&database, &fixture.retention, now).await?;
		assert_eq!(count, fixture.cases.iter().filter(|example| example.pruned).count() as u64);
		for example in &fixture.cases {
			assert_run_evidence(&database, &ids[&example.name], i64::from(!example.pruned)).await?;
		}

		for index in 0..fixture.bulk_count {
			let id = Ulid::from_parts(millis - 50 * 86_400_000, index.into()).to_string();
			sqlx::query("INSERT INTO job_runs (id,job_type,tenant_id,status,input,state) VALUES (?,'Batch','fixture','completed','{}','{}')")
				.bind(id).execute(database.pool()).await?;
		}
		let (first, second) = tokio::try_join!(
			prune_job_runs(&database, &fixture.retention, now),
			prune_job_runs(&database, &fixture.retention, now),
		)?;
		assert_eq!(first + second, fixture.bulk_count);
		assert_eq!(prune_job_runs(&database, &fixture.retention, now).await?, 0);
		Ok(())
	}).await
}

/// Requires a complete run and its attempt and event to be present or absent together.
async fn assert_run_evidence(database: &Database, id: &str, expected: i64) -> TestResult {
	for query in [
		"SELECT COUNT(*) FROM job_runs WHERE id=?",
		"SELECT COUNT(*) FROM job_run_attempts WHERE run_id=?",
		"SELECT COUNT(*) FROM job_run_events WHERE run_id=?",
	] {
		let count: i64 = sqlx::query_scalar(query).bind(id).fetch_one(database.pool()).await?;
		assert_eq!(count, expected, "run {id} and {query}");
	}
	Ok(())
}
