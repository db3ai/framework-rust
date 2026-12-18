//! Real logger/mail integration and development-capture privacy contracts.

use super::*;
use crate::logging::*;
use crate::mail::{Mail, MailDelivery, MailFuture, MailTransport, ResolvedMailMessage};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// Synthetic external mailbox observes actual normalized Mail submissions and recursive log origin.
#[derive(Default)]
struct Mailbox {
	messages: Mutex<Vec<ResolvedMailMessage>>,
	log: Mutex<Option<Log>>,
}
impl MailTransport for Mailbox {
	/// Records one accepted external delivery and optionally emits an internal provider log.
	fn send(&self, message: ResolvedMailMessage) -> MailFuture<'_> {
		Box::pin(async move {
			self.messages.lock().unwrap().push(message);
			if let Some(log) = self.log.lock().unwrap().as_ref() {
				log.write(
					Level::Error,
					"mail provider internal diagnostic",
					BTreeMap::new(),
				)
				.unwrap();
			}
			Ok(MailDelivery {
				id: "synthetic".into(),
				transport: "fixture".into(),
				accepted: vec!["operator@example.com".into()],
				rejected: vec![],
				path: None,
			})
		})
	}
}
/// Error emails use independent credential redaction and never recurse from their own delivery logs.
#[tokio::test]
async fn error_email_is_lazy_redacted_and_recursion_safe() {
	let mailbox = Arc::new(Mailbox::default());
	let mail = Arc::new(Mail::new("sender@example.com".into(), mailbox.clone()));
	let resolutions = Arc::new(AtomicUsize::new(0));
	let calls = resolutions.clone();
	let email = Arc::new(
		EmailLogTransport::new(
			EmailLogOptions::new(vec!["operator@example.com".into()]),
			move || {
				calls.fetch_add(1, Ordering::SeqCst);
				mail.clone()
			},
		)
		.unwrap(),
	);
	let destination = Arc::new(Destination::default());
	let log = Log::new(vec![destination.clone(), email], Level::Info, 32).unwrap();
	*mailbox.log.lock().unwrap() = Some(log.clone());
	log.write(Level::Info, "ordinary record", BTreeMap::new())
		.unwrap();
	log.flush().await.unwrap();
	assert_eq!(resolutions.load(Ordering::SeqCst), 0);
	log.write(
		Level::Error,
		"Request failed with Bearer TOP-SECRET and https://user:pass@example.com/?token=secret",
		BTreeMap::from([("password".into(), json!("plaintext"))]),
	)
	.unwrap();
	log.flush().await.unwrap();
	log.flush().await.unwrap();
	log.close().await.unwrap();
	let messages = mailbox.messages.lock().unwrap();
	assert_eq!(messages.len(), 1);
	let text = messages[0].text.as_deref().unwrap();
	assert!(!text.contains("TOP-SECRET"));
	assert!(!text.contains("plaintext"));
	assert!(!text.contains("user:pass"));
	assert!(!text.contains("token=secret"));
	assert_eq!(destination.lines.lock().unwrap().len(), 3);
	assert_eq!(resolutions.load(Ordering::SeqCst), 1);
	mailbox.log.lock().unwrap().take();
}

/// Per-minute admissions bound operator mail while preserving suppressed errors in other destinations.
#[tokio::test]
async fn email_admission_limits_leave_other_destinations_complete() {
	let mailbox = Arc::new(Mailbox::default());
	let mail = Arc::new(Mail::new("sender@example.com".into(), mailbox.clone()));
	let mut options = EmailLogOptions::new(vec!["operator@example.com".into()]);
	options.max_per_minute = 1;
	let email = Arc::new(EmailLogTransport::new(options, move || mail.clone()).unwrap());
	let destination = Arc::new(Destination::default());
	let log = Log::new(vec![destination.clone(), email.clone()], Level::Info, 32).unwrap();
	for _ in 0..5 {
		log.write(Level::Error, "same repeated error", BTreeMap::new())
			.unwrap();
	}
	log.flush().await.unwrap();
	log.close().await.unwrap();
	assert_eq!(mailbox.messages.lock().unwrap().len(), 1);
	assert_eq!(email.suppressed(), 4);
	assert_eq!(destination.lines.lock().unwrap().len(), 5);
}

/// Root/child dynamic severity and dotted wildcard redaction preserve nested request context.
#[tokio::test]
async fn dynamic_levels_and_nested_context_reach_children() {
	let destination = Arc::new(Destination::default());
	let log = Log::new(vec![destination.clone()], Level::Info, 32)
		.unwrap()
		.redact(vec!["accounts[*].private".into()]);
	let child = log.child(BTreeMap::new());
	log.set_level(Level::Error);
	child
		.write(Level::Info, "filtered", BTreeMap::new())
		.unwrap();
	log.set_level(Level::Info);
	log.scope(
		serde_json::Map::from_iter([("request".into(), json!(1))]),
		async {
			child
				.scope(
					serde_json::Map::from_iter([("operation".into(), json!("read"))]),
					async {
						child
							.write(
								Level::Info,
								"kept",
								BTreeMap::from([
									(
										"accounts".into(),
										json!([{"private":"hidden","public":true}]),
									),
									("Set-Cookie".into(), json!("session=secret")),
								]),
							)
							.unwrap();
					},
				)
				.await;
		},
	)
	.await;
	log.close().await.unwrap();
	let records = destination.lines.lock().unwrap();
	assert_eq!(records.len(), 1);
	let value: serde_json::Value = serde_json::from_str(&records[0]).unwrap();
	assert_eq!(value["fields"]["request"], 1);
	assert_eq!(value["fields"]["operation"], "read");
	assert_eq!(value["fields"]["accounts"][0]["private"], "[Redacted]");
	assert!(!records[0].contains("session=secret"));
}

/// External destination fixture counts actual close calls independently of caller cancellation.
struct SlowClose(Arc<AtomicUsize>);
impl LogTransport for SlowClose {
	/// Accepts a fixture line without retaining private record data.
	fn write<'a>(&'a self, _line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async { Ok(()) })
	}
	/// Completes the destination flush barrier.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async { Ok(()) })
	}
	/// Delays once so a cancelled first close caller can race a second waiter.
	fn close(&self) -> LogFuture<'_, ()> {
		Box::pin(async move {
			self.0.fetch_add(1, Ordering::SeqCst);
			tokio::time::sleep(Duration::from_millis(20)).await;
			Ok(())
		})
	}
}
/// Closing is an owned shared operation and every destination receives exactly one close call.
#[tokio::test]
async fn closing_survives_first_waiter_cancellation() {
	let closes = Arc::new(AtomicUsize::new(0));
	let log = Log::new(vec![Arc::new(SlowClose(closes.clone()))], Level::Info, 4).unwrap();
	let first = log.clone();
	let task = tokio::spawn(async move { first.close().await });
	tokio::time::sleep(Duration::from_millis(5)).await;
	task.abort();
	let _ = task.await;
	log.close().await.unwrap();
	log.close().await.unwrap();
	assert_eq!(closes.load(Ordering::SeqCst), 1);
}

/// HTTP capture is opt-in development-only and independently redacts headers, forms, query and JSON.
#[test]
fn http_exchange_capture_respects_environment_and_secret_boundaries() {
	let request = crate::http::Request { remote_address: None,
		method: crate::http::Method::Post,
		path: "/notes".into(),
		query: Some("token=secret&safe=yes".into()),
		headers: BTreeMap::from([
			("content-type".into(), "application/json".into()),
			("Authorization".into(), "Bearer PRIVATE".into()),
		]),
		body: br#"{"password":"plaintext","safe":"value"}"#.to_vec(),
	};
	let response = crate::http::Response::json(200, br#"{"token":"private","ok":true}"#.to_vec());
	let production = HttpExchangeMonitor::new(HttpExchangeOptions::default());
	assert!(production.capture(&request, &response).is_none());
	let monitor = HttpExchangeMonitor::new(HttpExchangeOptions {
		environment: "development".into(),
		..HttpExchangeOptions::default()
	});
	let exchange = monitor.capture(&request, &response).unwrap();
	let encoded = exchange.to_string();
	assert!(!encoded.contains("plaintext"));
	assert!(!encoded.contains("PRIVATE"));
	assert!(!encoded.contains("token=secret"));
	assert_eq!(exchange["request"]["body"]["value"]["safe"], "value");
	assert_eq!(monitor.body(BodyInput::Stream, None).kind, "stream");
	assert_eq!(
		monitor
			.body(
				BodyInput::Bytes(b"binary"),
				Some("application/octet-stream")
			)
			.kind,
		"binary"
	);
	let form = monitor.body(
		BodyInput::Text("password=secret&tag=one&tag=two"),
		Some("application/x-www-form-urlencoded"),
	);
	assert_eq!(form.value.unwrap()["tag"], json!(["one", "two"]));
}

/// Shared devtools events normalize both Rust records and compatible numeric Pino records.
#[test]
fn devtools_event_normalization_preserves_typed_context() {
	let event = record_to_devtools(
		&json!({"level":50,"msg":"failed","source":"worker","time":0,"job":"123"}),
	);
	assert_eq!(event["type"], "log");
	assert_eq!(event["level"], "error");
	assert_eq!(event["numericLevel"], 50);
	assert_eq!(event["source"], "worker");
	assert_eq!(event["job"], "123");
	assert!(event["timestamp"]
		.as_str()
		.unwrap()
		.starts_with("1970-01-01"));
}
