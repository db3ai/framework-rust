//! Real HTTP fixture coverage for bounded, ordered best-effort telemetry.
use super::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
/// An agent-owned HTTP destination with deterministic response status and captured JSONbatches.
struct Sink {
	url: String,
	batches: Arc<Mutex<Vec<Value>>>,
	requests: Arc<tokio::sync::Semaphore>,
	gate: Option<Arc<tokio::sync::Semaphore>>,
	task: tokio::task::JoinHandle<()>,
}
impl Drop for Sink {
	/// Terminates only this test's dedicated local listener, including after panics.
	fn drop(&mut self) {
		self.task.abort();
	}
}
impl Sink {
	/// Starts a real socket fixture representing the external development service.
	async fn new(status: u16) -> Self {
		Self::with_gate(status, None).await
	}
	/// Holds each real HTTP response until the test explicitly releases a delivery permit.
	async fn held(status: u16) -> Self {
		Self::with_gate(status, Some(Arc::new(tokio::sync::Semaphore::new(0)))).await
	}
	/// Creates one owned listener and records complete requests before applying the response gate.
	async fn with_gate(status: u16, gate: Option<Arc<tokio::sync::Semaphore>>) -> Self {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url = format!("http://{}/api/events", listener.local_addr().unwrap());
		let batches = Arc::new(Mutex::new(vec![]));
		let capture = Arc::clone(&batches);
		let requests = Arc::new(tokio::sync::Semaphore::new(0));
		let arrivals = requests.clone();
		let response_gate = gate.clone();
		let task = tokio::spawn(async move {
			while let Ok((mut socket, _)) = listener.accept().await {
				let mut data = vec![];
				let mut buffer = [0; 4096];
				loop {
					let read = socket.read(&mut buffer).await.unwrap();
					if read == 0 {
						break;
					}
					data.extend_from_slice(&buffer[..read]);
					if let Some(position) = data.windows(4).position(|window| window == b"\r\n\r\n")
					{
						let header = String::from_utf8_lossy(&data[..position]);
						let length = header
							.lines()
							.find_map(|line| {
								line.to_ascii_lowercase()
									.strip_prefix("content-length:")
									.and_then(|length| length.trim().parse::<usize>().ok())
							})
							.unwrap_or(0);
						if data.len() >= position + 4 + length {
							capture.lock().unwrap().push(
								serde_json::from_slice(&data[position + 4..position + 4 + length])
									.unwrap(),
							);
							arrivals.add_permits(1);
							break;
						}
					}
				}
				if let Some(gate) = &response_gate {
					gate.acquire().await.unwrap().forget();
				}
				let _ = socket
					.write_all(
						format!(
							"HTTP/1.1 {status} Fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
						)
						.as_bytes(),
					)
					.await;
			}
		});
		Self {
			url,
			batches,
			requests,
			gate,
			task,
		}
	}
	/// Waits for one complete request with a bounded failure if dispatcher delivery stops.
	async fn received(&self) {
		tokio::time::timeout(Duration::from_secs(3), self.requests.acquire())
			.await
			.unwrap()
			.unwrap()
			.forget();
	}
	/// Releases a known number of held responses without changing request arrival order.
	fn release(&self, count: usize) {
		self.gate
			.as_ref()
			.expect("held HTTP fixture")
			.add_permits(count);
	}
}
/// Preserves arrival order, evicts oldest queued events and closes the owned worker.
#[tokio::test]
async fn batches_are_bounded_ordered_and_drained_on_close() {
	let sink = Sink::new(200).await;
	let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: sink.url.clone(),
		batch_size: 2,
		max_pending: 3,
		flush_interval: Duration::from_secs(60),
		..Default::default()
	})
	.unwrap();
	for id in 0..5 {
		dispatcher.dispatch(json!({"id":id}));
	}
	assert_eq!(dispatcher.dropped(), 2);
	dispatcher.close().await;
	let values = sink.batches.lock().unwrap();
	let ids: Vec<_> = values
		.iter()
		.flat_map(|batch| {
			batch["events"]
				.as_array()
				.unwrap()
				.iter()
				.map(|event| event["id"].as_i64().unwrap())
		})
		.collect();
	assert_eq!(ids, vec![2, 3, 4]);
	assert!(!dispatcher.dispatch(json!({"id":6})));
}
/// Failed batches are discarded and later automatic attempts respect a quiet backoff window.
#[tokio::test]
async fn unavailable_instrumentation_never_rejects_application_work() {
	let sink = Sink::new(503).await;
	let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: sink.url.clone(),
		batch_size: 10,
		max_pending: 10,
		retry_after: Duration::from_secs(60),
		flush_interval: Duration::from_secs(60),
		..Default::default()
	})
	.unwrap();
	assert!(dispatcher.dispatch(json!({"id":1})));
	assert!(!dispatcher.flush().await);
	assert_eq!(dispatcher.failures(), 1);
	dispatcher.dispatch(json!({"id":2}));
	assert!(!dispatcher.flush().await);
	assert_eq!(sink.batches.lock().unwrap().len(), 1);
	dispatcher.close().await;
	assert_eq!(sink.batches.lock().unwrap().len(), 2);
}

/// Dropping the first close future cannot strand accepted events or let concurrent waiters return early.
#[tokio::test]
async fn cancelled_close_waiter_keeps_one_owned_ordered_drain() {
	let sink = Sink::held(200).await;
	let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: sink.url.clone(),
		batch_size: 2,
		max_pending: 10,
		flush_interval: Duration::from_secs(60),
		request_timeout: Duration::from_secs(3),
		close_timeout: Duration::from_secs(3),
		..Default::default()
	})
	.unwrap();
	for id in 1..=3 {
		assert!(dispatcher.dispatch(json!({"id":id})));
	}
	{
		let mut first_close = Box::pin(dispatcher.close());
		assert!(futures_util::poll!(first_close.as_mut()).is_pending());
		sink.received().await;
	}
	assert!(!dispatcher.dispatch(json!({"id":4})));
	let second_owner = dispatcher.clone();
	let mut second = tokio::spawn(async move { second_owner.close().await });
	let third_owner = dispatcher.clone();
	let mut third = tokio::spawn(async move { third_owner.close().await });
	assert!(tokio::time::timeout(Duration::from_millis(5), &mut second)
		.await
		.is_err());
	assert!(tokio::time::timeout(Duration::from_millis(5), &mut third)
		.await
		.is_err());
	sink.release(2);
	tokio::time::timeout(Duration::from_secs(1), second)
		.await
		.unwrap()
		.unwrap();
	tokio::time::timeout(Duration::from_secs(1), third)
		.await
		.unwrap()
		.unwrap();
	assert!(dispatcher.flush().await);
	let batches = sink.batches.lock().unwrap();
	let ids: Vec<_> = batches
		.iter()
		.flat_map(|batch| batch["events"].as_array().unwrap())
		.map(|event| event["id"].as_i64().unwrap())
		.collect();
	assert_eq!(ids, vec![1, 2, 3]);
	assert_eq!(batches.len(), 2);
}

/// The total shutdown budget cancels caller-owned in-flight HTTP instead of leaving it until request timeout.
#[tokio::test]
async fn close_deadline_cancels_an_active_manual_flush() {
	let sink = Sink::held(200).await;
	let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: sink.url.clone(),
		batch_size: 10,
		max_pending: 10,
		flush_interval: Duration::from_secs(60),
		request_timeout: Duration::from_secs(10),
		close_timeout: Duration::from_millis(40),
		..Default::default()
	})
	.unwrap();
	assert!(dispatcher.dispatch(json!({"id":1})));
	let flushing = dispatcher.clone();
	let flush = tokio::spawn(async move { flushing.flush().await });
	sink.received().await;
	assert!(dispatcher.dispatch(json!({"id":2})));
	tokio::time::timeout(Duration::from_secs(1), dispatcher.close())
		.await
		.unwrap();
	assert!(!tokio::time::timeout(Duration::from_millis(250), flush)
		.await
		.unwrap()
		.unwrap());
	assert!(dispatcher.flush().await);
	assert!(!dispatcher.dispatch(json!({"id":3})));
	assert_eq!(sink.batches.lock().unwrap().len(), 1);
	assert_eq!(dispatcher.failures(), 1);
}
