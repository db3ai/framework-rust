//! Real Redis reservation and mixed-edition contract tests on disposable infrastructure.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use db3_app::queue::redis_backend::{
	Completion, Envelope, Outcome, RedisQueueDriver, RedisQueueOptions, RedisWorker, RetryOptions,
	Selection, Snapshot, WorkerOptions,
};
use db3_app::queue::{Cancellation, ProcessStatus};
use redis::{aio::MultiplexedConnection, Client};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;

type TestError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	version: u32,
	queue: String,
	payload: Value,
	result: Value,
	native_failure: String,
	replay: ReplayFixture,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayFixture {
	queue: String,
	max_tries: u32,
	delay_seconds: u64,
	retry_window_seconds: u64,
	first_attempt: u32,
}

/// Relays jobs across all three editions and reads Rust's failure and receipt from both peers.
#[tokio::test]
async fn one_job_crosses_all_three_editions() -> Result<(), TestError> {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").ok_or("set DB3_CONTRACTS_DIR")?);
	let go = PathBuf::from(std::env::var_os("DB3_GO_CHECKOUT").ok_or("set DB3_GO_CHECKOUT")?)
		.join("queue/redis");
	let fixture: Fixture =
		serde_json::from_slice(&std::fs::read(root.join("fixtures/redis-queue-v1.json"))?)?;
	assert_eq!(fixture.version, 1);
	let (driver, mut raw, prefix) = fixture_driver().await?;
	let result: Result<(), TestError> = async {
		let id = go_dispatch(&go, &prefix).await?;
		assert!(driver
			.retry_failed(&id, RetryOptions::default())
			.await
			.is_err());
		typescript_peer(&root, "relay", &prefix, &id).await?;
		let first = driver
			.claim(&fixture.queue, Duration::from_secs(10))
			.await?
			.ok_or("Rust could not claim the released job")?;
		if first.id() != id || first.attempts() != 2 || first.payload().value() != &fixture.payload
		{
			return Err("Rust received a changed job, attempt or payload".into());
		}
		if !driver.defer(&first, Duration::ZERO).await? {
			return Err("Rust could not defer the current attempt".into());
		}
		let next = driver
			.claim(&fixture.queue, Duration::from_secs(10))
			.await?
			.ok_or("Rust could not reclaim the deferred job")?;
		if next.id() != id
			|| next.attempts() != first.attempts()
			|| driver
				.complete_with_result(&first, &fixture.result, Duration::from_secs(60))
				.await?
		{
			return Err("Rust deferral reused a reservation or consumed an attempt".into());
		}
		if !driver.fail(&next, &fixture.native_failure).await? {
			return Err("Rust could not record terminal failure".into());
		}
		typescript_peer(&root, "inspect", &prefix, &id).await?;
		go_peer(&go, &prefix, &id, false, None).await?;
		let failure = driver
			.failed_job(&id)
			.await?
			.ok_or("Rust could not inspect its terminal record")?;
		if failure.payload.value() != &fixture.payload
			|| failure.exception != fixture.native_failure
		{
			return Err("Rust failure changed the portable envelope".into());
		}
		let typescript_id = typescript_peer(&root, "replay", &prefix, &id).await?;
		let typescript_retry = driver
			.claim(&fixture.replay.queue, Duration::from_secs(10))
			.await?
			.ok_or("Rust could not claim the TypeScript replay")?;
		assert_eq!(typescript_retry.id(), typescript_id.trim());
		assert_eq!(typescript_retry.attempts(), fixture.replay.first_attempt);
		let payload = typescript_retry.payload().value();
		let mut expected = fixture.payload.clone();
		expected
			.as_object_mut()
			.expect("shared envelope object")
			.remove("retryUntil");
		expected["retryOf"] = json!({ "failedJobId": id, "jobUuid": expected["uuid"] });
		assert_ne!(payload["uuid"], expected["uuid"]);
		expected["uuid"] = payload["uuid"].clone();
		expected["maxTries"] = json!(fixture.replay.max_tries);
		assert_eq!(payload, &expected);
		assert!(driver.complete(&typescript_retry).await?);

		let options = RetryOptions {
			queue: Some(fixture.replay.queue.clone()),
			max_tries: Some(fixture.replay.max_tries),
			..Default::default()
		};
		let earliest = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs()
			+ fixture.replay.retry_window_seconds;
		let delayed = driver
			.retry_failed(
				&id,
				RetryOptions {
					delay: Duration::from_secs(fixture.replay.delay_seconds),
					retry_for: Duration::from_secs(fixture.replay.retry_window_seconds),
					..options.clone()
				},
			)
			.await?;
		assert!(driver
			.claim(&fixture.replay.queue, Duration::from_secs(10))
			.await?
			.is_none());
		let Some(Snapshot::Queued(pending)) = driver.inspect(&delayed).await? else {
			return Err("missing delayed replay".into());
		};
		let deadline = pending.value()["retryUntil"]
			.as_f64()
			.ok_or("missing fresh retry deadline")?;
		let latest = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs()
			+ fixture.replay.retry_window_seconds;
		assert!((earliest as f64..=latest as f64).contains(&deadline));
		assert!(driver.cancel(&delayed).await?);
		let rust_retry = driver.retry_failed(&id, options).await?;
		assert_ne!(rust_retry, delayed);
		assert_ne!(rust_retry, id);
		go_peer(&go, &prefix, &rust_retry, false, Some(&id)).await?;
		let retained = driver
			.failed_job(&id)
			.await?
			.ok_or("missing original failure after replay")?;
		assert_eq!(
			serde_json::to_value(failure)?,
			serde_json::to_value(retained)?
		);
		let id = go_dispatch(&go, &prefix).await?;
		typescript_peer(&root, "relay", &prefix, &id).await?;
		let successful = driver
			.claim(&fixture.queue, Duration::from_secs(10))
			.await?
			.ok_or("Rust could not claim the second job")?;
		if successful.id() != id
			|| !driver
				.complete_with_result(&successful, &fixture.result, Duration::from_secs(60))
				.await?
		{
			return Err("Rust could not retain the successful receipt".into());
		}
		typescript_peer(&root, "inspect-result", &prefix, &id).await?;
		go_peer(&go, &prefix, &id, true, None).await?;
		Ok(())
	}
	.await;
	driver.close().await;
	let cleaned = clear_fixture(&mut raw, &prefix).await;
	result?;
	cleaned
}

/// Keeps unrepresentable data out of ordinary handlers and preserves it through settlement and replay.
#[tokio::test]
async fn unrepresentable_saved_data_settles_without_running_an_ordinary_handler() -> Result<(), TestError> {
	let (driver, mut raw, prefix) = fixture_driver().await?;
	let driver = Arc::new(driver);
	let result: Result<(), TestError> = async {
		let payload = Envelope::new("notes.preview", json!({"limit":"saved-number"}), 1)?;
		let id = driver.push("default", &payload, Duration::ZERO, None).await?;
		let key = format!("{prefix}:jobs");
		let saved: String = redis::cmd("HGET").arg(&key).arg(&id).query_async(&mut raw).await?;
		let wire = saved.replace("\"saved-number\"", "1e400");
		assert_ne!(saved, wire);
		let _: usize = redis::cmd("HSET").arg(&key).arg(&id).arg(wire).query_async(&mut raw).await?;
		assert!(driver.has_pending_jobs("notes.", &[]).await?);

		let calls = Arc::new(AtomicUsize::new(0));
		let counted = Arc::clone(&calls);
		let mut worker = RedisWorker::new(Arc::clone(&driver), WorkerOptions::default())?;
		worker.register("notes.preview", move |_| {
			counted.fetch_add(1, Ordering::Relaxed);
			async { Outcome::Success(None) }
		})?;
		let stop = Cancellation::new();
		let attempt = worker.run_once(&stop).await?.ok_or("missing ordinary delivery result")?;
		assert_eq!((attempt.id.as_str(), attempt.status), (id.as_str(), ProcessStatus::Failed));
		assert_eq!(calls.load(Ordering::Relaxed), 0);
		assert!(driver.inspect(&id).await?.is_none());
		let failure = driver.failed_job(&id).await?.ok_or("missing terminal receipt")?;
		assert_eq!(failure.exception, "Invalid queue job data.");
		let data = failure.payload.raw_data().ok_or("missing original data")?.get();
		assert_eq!(data, r#"{"limit":1e400}"#);
		let replay = driver.retry_failed(&id, RetryOptions::default()).await?;
		let Some(Snapshot::Queued(pending)) = driver.inspect(&replay).await? else {
			return Err("missing replay snapshot".into());
		};
		assert_eq!(pending.raw_data().map(|raw| raw.get()), Some(data));
		assert!(driver.cancel(&replay).await?);
		let healthy = driver.push("default", &payload, Duration::ZERO, None).await?;
		let next = worker.run_once(&stop).await?.ok_or("missing later healthy delivery")?;
		assert_eq!((next.id, next.status), (healthy, ProcessStatus::Succeeded));
		assert_eq!(calls.load(Ordering::Relaxed), 1);
		Ok(())
	}.await;
	driver.close().await;
	let cleaned = clear_fixture(&mut raw, &prefix).await;
	result?;
	cleaned
}

/// Verifies real blocking sockets, eligibility, and server-clock expiry without repeating idle reads.
#[tokio::test]
async fn wakeup_reaches_an_idle_rust_client_and_cancellation_releases_it() -> Result<(), TestError>
{
	let (driver, mut raw, prefix) = fixture_driver().await?;
	let result: Result<(), TestError> = async {
		let selector = Selection {
			all: true,
			exclude: vec!["maintenance".into()],
			..Default::default()
		};
		let payload = Envelope::new("notes.preview", json!({"tags": []}), 3)?;
		let ignored = driver
			.push("maintenance", &payload, Duration::ZERO, None)
			.await?;
		let stop = Cancellation::new();
		let waiting = driver.wait_for_work(&selector, Some(Duration::from_secs(5)), &stop);
		let dispatch = async {
			observe_blocking(&mut raw).await?;
			Ok::<_, TestError>(driver.push("notes", &payload, Duration::ZERO, None).await?)
		};
		let (wake, dispatched) = tokio::join!(waiting, dispatch);
		wake?;
		let id = dispatched?;
		let expired = driver
			.claim("notes", Duration::from_millis(80))
			.await?
			.ok_or("Rust could not claim its dispatched job")?;
		if expired.id() != id {
			return Err("incorrect job woke the worker".into());
		}
		driver
			.wait_for_work(&selector, Some(Duration::from_secs(5)), &stop)
			.await?;
		if driver.renew(&expired, Duration::from_secs(2)).await? {
			return Err("expired reservation renewed".into());
		}
		let current = driver
			.claim("notes", Duration::from_secs(10))
			.await?
			.ok_or("expired job did not reappear")?;
		if current.id() != id
			|| current.attempts() != 2
			|| !driver.complete(&current).await?
			|| !driver.cancel(&ignored).await?
		{
			return Err("Rust could not settle recovered or excluded work".into());
		}
		let waiting = driver.wait_for_work(&selector, None, &stop);
		let shutdown = async {
			let observed = observe_blocking(&mut raw).await;
			stop.cancel();
			observed
		};
		let (wake, stopped) = tokio::join!(waiting, shutdown);
		wake?;
		stopped?;
		wait_for_blocked_count(&mut raw, false).await
	}
	.await;
	driver.close().await;
	let cleaned = clear_fixture(&mut raw, &prefix).await;
	result?;
	cleaned
}

/// Rotates claims across queues and drains admitted work without claiming the third job.
#[tokio::test]
async fn worker_drains_admitted_work_at_capacity() -> Result<(), TestError> {
	let (driver, mut raw, prefix) = fixture_driver().await?;
	let driver = Arc::new(driver);
	let result: Result<(), TestError> = async {
		let mut worker = RedisWorker::new(
			Arc::clone(&driver),
			WorkerOptions {
				selection: Selection { names: vec!["notes".into(), "background".into()], ..Default::default() },
				concurrency: 2,
				attempt_timeout: Duration::from_secs(5),
				..Default::default()
			},
		)?.with_max_jobs_per_tick(1);
		let stop = Cancellation::new();
		let release = Cancellation::new();
		let (started, mut starts) = mpsc::channel(3);
		let handler_gate = release.clone();
		worker.register("notes.preview", move |job| {
			let started = started.clone();
			let gate = handler_gate.clone();
			async move {
				let _ = started.send(job.id().to_owned()).await;
				gate.cancelled().await;
				Outcome::Success(Some(Completion { value: json!({"ok": true}), ttl: Duration::from_secs(60) }))
			}
		})?;
		let payload = Envelope::new("notes.preview", json!({}), 2)?;
		let mut ids = Vec::new();
		for name in ["notes", "notes", "background"] {
			ids.push(driver.push(name, &payload, Duration::ZERO, None).await?);
		}
		let shutdown = async {
			let admitted = tokio::time::timeout(Duration::from_secs(3), async {
				[starts.recv().await, starts.recv().await]
			}).await;
			stop.cancel();
			release.cancel();
			admitted
		};
		let (worker_result, admitted) = tokio::join!(worker.run(&stop), shutdown);
		worker_result?;
		let admitted = admitted?;
		for id in [&ids[0], &ids[2]] {
			if !admitted.iter().any(|started| started.as_ref() == Some(id)) {
				return Err("worker did not admit one job from each queue".into());
			}
			if !matches!(driver.inspect(id).await?, Some(Snapshot::Succeeded(_, value)) if value == json!({"ok": true}))
			{
				return Err("shutdown discarded an admitted job".into());
			}
		}
		let third = driver.claim("notes", Duration::from_secs(1)).await?.ok_or("third job was already consumed")?;
		if third.id() != ids[1] || third.attempts() != 1 {
			return Err("shutdown admitted extra work".into());
		}
		Ok(())
	}.await;
	driver.close().await;
	let cleaned = clear_fixture(&mut raw, &prefix).await;
	result?;
	cleaned
}

/// Creates one owned key prefix and connects the application and fixture observer.
async fn fixture_driver() -> Result<(RedisQueueDriver, MultiplexedConnection, String), TestError> {
	let endpoint = std::env::var("DB3_TEST_REDIS_URL")?;
	let parsed = url::Url::parse(&endpoint)?;
	if parsed.scheme() != "redis"
		|| !matches!(parsed.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
	{
		return Err("use a disposable loopback Redis or Valkey instance".into());
	}
	let prefix = format!("db3_queue_test_{}", ulid::Ulid::new());
	let driver =
		RedisQueueDriver::connect(&endpoint, &prefix, RedisQueueOptions::default()).await?;
	let raw = Client::open(endpoint)?
		.get_multiplexed_async_connection()
		.await?;
	Ok((driver, raw, prefix))
}

/// Enqueues a fixture job from the Go producer and reads the ID it confirmed.
async fn go_dispatch(directory: &std::path::Path, prefix: &str) -> Result<String, TestError> {
	let output = go_peer(directory, prefix, "", false, None).await?;
	output
		.lines()
		.find_map(|line| line.strip_prefix("db3-redis-fixture-id="))
		.map(str::to_owned)
		.ok_or_else(|| "Go peer did not dispatch".into())
}

/// Runs the installed Go queue adapter in a separate process over the same test namespace.
async fn go_peer(
	directory: &std::path::Path,
	prefix: &str,
	id: &str,
	inspect_result: bool,
	replayed_from: Option<&str>,
) -> Result<String, TestError> {
	let mut command = Command::new("go");
	command
		.current_dir(directory)
		.args([
			"test",
			"-mod=readonly",
			"-count=1",
			"-run",
			"^TestQueuePeer$",
			"-v",
			".",
		])
		.env("DB3_QUEUE_PEER_PREFIX", prefix)
		.env("DB3_QUEUE_PEER_ID", id)
		.env("DB3_QUEUE_PEER_REPLAY_OF", replayed_from.unwrap_or(""))
		.env(
			"DB3_QUEUE_PEER_RESULT",
			if inspect_result { "1" } else { "0" },
		);
	peer_output(command, "Go").await
}

/// Runs the TypeScript adapter in its normal package workspace on the shared fixture server.
async fn typescript_peer(
	root: &std::path::Path,
	operation: &str,
	prefix: &str,
	id: &str,
) -> Result<String, TestError> {
	let mut command = Command::new("node");
	command
		.current_dir(root.parent().ok_or("missing TypeScript workspace")?)
		.args(["--import", "tsx"])
		.arg(root.join("redis-queue-peer.ts"))
		.args([operation, prefix, id]);
	peer_output(command, "TypeScript").await
}

/// Captures one peer's assertion output without blocking asynchronous queue work.
async fn peer_output(mut command: Command, edition: &str) -> Result<String, TestError> {
	let output = tokio::task::spawn_blocking(move || command.output()).await??;
	if !output.status.success() {
		return Err(format!(
			"{edition} queue peer: {}\n{}",
			String::from_utf8_lossy(&output.stdout),
			String::from_utf8_lossy(&output.stderr)
		)
		.into());
	}
	Ok(String::from_utf8(output.stdout)?)
}

/// Waits for the actual socket to be blocked before sending a test wakeup or cancellation.
async fn observe_blocking(raw: &mut MultiplexedConnection) -> Result<(), TestError> {
	wait_for_blocked_count(raw, true).await
}

/// Observes test server state rather than using a fixed delay to guess at connection ownership.
async fn wait_for_blocked_count(
	raw: &mut MultiplexedConnection,
	blocked: bool,
) -> Result<(), TestError> {
	tokio::time::timeout(Duration::from_secs(2), async {
		loop {
			let clients: String = redis::cmd("INFO").arg("clients").query_async(raw).await?;
			let count = clients
				.lines()
				.find_map(|line| line.strip_prefix("blocked_clients:"))
				.and_then(|value| value.parse::<usize>().ok())
				.unwrap_or_default();
			if (count > 0) == blocked {
				return Ok::<_, TestError>(());
			}
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await?
}

/// Deletes only keys written by this synthetic test prefix.
async fn clear_fixture(raw: &mut MultiplexedConnection, prefix: &str) -> Result<(), TestError> {
	let keys: Vec<String> = redis::cmd("KEYS")
		.arg(format!("{prefix}:*"))
		.query_async(raw)
		.await?;
	if !keys.is_empty() {
		let _: u64 = redis::cmd("UNLINK").arg(keys).query_async(raw).await?;
	}
	Ok(())
}
