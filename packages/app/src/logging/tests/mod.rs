use super::{Level, Log, LogFuture, LogTransport};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// An external recording destination used only to observe real logger behavior.
#[derive(Default)]
struct Destination {
	lines: Mutex<Vec<String>>,
}
impl LogTransport for Destination {
	/// Records a complete line after framework redaction and context enrichment.
	fn write<'a>(&'a self, line: &'a str) -> LogFuture<'a, ()> {
		Box::pin(async move {
			self.lines.lock().unwrap().push(line.into());
			Ok(())
		})
	}
	/// Completes the destination's explicit flush barrier.
	fn flush(&self) -> LogFuture<'_, ()> {
		Box::pin(async { Ok(()) })
	}
}
/// Keeps concurrent context isolated and redacts nested secrets before every destination.
#[tokio::test]
async fn context_redaction_children_and_flush_are_ordered() {
	let destination = Arc::new(Destination::default());
	let log = Log::new(vec![destination.clone()], Level::Info, 32).unwrap();
	let child = log.child(BTreeMap::from([("app".into(), json!("demo"))]));
	futures_util::future::join_all((0..10).map(|id| {
		let log = child.clone();
		async move {
			log.scope(
				serde_json::Map::from_iter([("request".into(), json!(id))]),
				async {
					log.write(
						Level::Info,
						"created",
						BTreeMap::from([(
							"nested".into(),
							json!({"password":"plaintext","safe":true}),
						)]),
					)
					.unwrap();
				},
			)
			.await;
		}
	}))
	.await;
	log.write(Level::Debug, "filtered", BTreeMap::new())
		.unwrap();
	log.flush().await.unwrap();
	log.close().await.unwrap();
	log.close().await.unwrap();
	let lines = destination.lines.lock().unwrap();
	assert_eq!(lines.len(), 10);
	for line in &*lines {
		assert!(!line.contains("plaintext"));
		let record: serde_json::Value = serde_json::from_str(line).unwrap();
		assert_eq!(record["fields"]["app"], "demo");
		assert!(record["fields"]["request"].is_u64());
	}
}

#[path = "extended.rs"]
mod extended;
