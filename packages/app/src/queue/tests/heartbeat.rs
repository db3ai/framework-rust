//! Actual single-connection row ownership must not prevent an async handler progressing while its heartbeat awaits the pool.
use super::*;

/// Holds the actual queue row for400ms while the250ms heartbeat waits for the sole pooled connection, then commits before its500ms renewal deadline.
#[tokio::test]
async fn heartbeat_waiting_for_own_queue_row_keeps_polling_the_handler() -> TestResult {
	let fixture = TestDatabase::new("heartbeat_yield").await?;
	let result = std::panic::AssertUnwindSafe(async {
		let pool = sqlx::mysql::MySqlPoolOptions::new()
			.max_connections(1)
			.connect_with(fixture.database().pool().connect_options().as_ref().clone())
			.await?;
		let database = Database::from_pool(pool);
		let (_manager, queue) = setup(database.clone()).await?;
		sqlx::query("CREATE TABLE heartbeat_commits(job_id CHAR(26) PRIMARY KEY)")
			.execute(database.pool())
			.await?;
		let id = queue
			.dispatch(request(json!({"case":"hold-own-delivery"})))
			.await?;
		let committed = Arc::new(AtomicUsize::new(0));
		let observed = committed.clone();
		let handler_database = database.clone();
		let runner = worker(
			queue.clone(),
			move |context| {
				let database = handler_database.clone();
				let committed = committed.clone();
				async move {
					let result: Result<(), sqlx::Error> = async {
						let mut transaction = database.pool().begin().await?;
						sqlx::query(
							"SELECT id FROM db3_queue_jobs WHERE id=? AND lease_token=? FOR UPDATE",
						)
						.bind(&context.delivery.record.id)
						.bind(&context.delivery.lease_token)
						.fetch_one(&mut *transaction)
						.await?;
						tokio::time::sleep(Duration::from_millis(400)).await;
						sqlx::query("INSERT INTO heartbeat_commits(job_id) VALUES(?)")
							.bind(&context.delivery.record.id)
							.execute(&mut *transaction)
							.await?;
						transaction.commit().await?;
						committed.fetch_add(1, Ordering::SeqCst);
						Ok(())
					}
					.await;
					match result {
						Ok(()) => JobOutcome::Success,
						Err(error) => {
							JobOutcome::Fail(format!("synthetic transaction failed: {error}"))
						}
					}
				}
			},
			WorkerOptions {
				concurrency: 1,
				heartbeat_interval: Duration::from_millis(250),
				lease_duration: Duration::from_secs(3),
				..Default::default()
			},
		);
		let completed = tokio::time::timeout(Duration::from_secs(5), runner.run_once())
			.await??
			.expect("one native delivery");
		assert_eq!(
			completed.status,
			ProcessStatus::Succeeded,
			"renewal waiting for the handler's sole pooled connection must not suspend its commit"
		);
		assert_eq!(observed.load(Ordering::SeqCst), 1);
		let durable: i64 =
			sqlx::query_scalar("SELECT COUNT(*) FROM heartbeat_commits WHERE job_id=?")
				.bind(&id)
				.fetch_one(database.pool())
				.await?;
		assert_eq!(durable, 1);
		let saved = queue.inspect(&id).await?.expect("actual queue receipt");
		assert_eq!(saved.status, JobStatus::Succeeded);
		assert_eq!(saved.attempts, 1);
		queue.runtime().close().await?;
		database.close().await;
		Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
	})
	.catch_unwind()
	.await;
	fixture.cleanup().await?;
	match result {
		Ok(result) => result,
		Err(panic) => std::panic::resume_unwind(panic),
	}
}
