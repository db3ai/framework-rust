//! Observable query retention and async scope tests.

use serde_json::json;
use std::sync::{Arc, Mutex};

use super::{with_query_monitor_category, QueryMonitor, QueryMonitorOptions};

/// Attributes independent operations and keeps only the newest completed results.
#[tokio::test]
async fn query_monitor_retains_bounded_results_without_debug_values() {
	let observations = Arc::new(Mutex::new(Vec::new()));
	let monitor = QueryMonitor::new(QueryMonitorOptions {
		max_entries: 2,
		..QueryMonitorOptions::default()
	});
	let seen = Arc::clone(&observations);
	let subscription = monitor.subscribe(Arc::new(move |event| seen.lock().unwrap().push(event)));

	let left = with_query_monitor_category("left", async {
		tokio::task::yield_now().await;
		monitor
			.begin("SELECT 1", None, Some(vec![json!("hidden")]))
			.finish(None);
	});
	let right = with_query_monitor_category("right", async {
		monitor
			.begin("SELECT 2", Some("tx"), None)
			.finish(Some(&sqlx::Error::RowNotFound));
	});
	tokio::join!(left, right);
	drop(subscription);
	monitor.begin("SELECT 3", None, None).finish(None);

	let observations = observations.lock().unwrap();
	assert_eq!(observations.len(), 2);
	assert_eq!(observations[0].category.as_deref(), Some("right"));
	assert_eq!(observations[0].transaction_id.as_deref(), Some("tx"));
	assert_eq!(observations[0].status, "error");
	let retained = monitor.recent();
	assert_eq!(retained[0].category.as_deref(), Some("left"));
	assert!(retained[0].bindings.is_none());
	assert!(retained[1].category.is_none());
	monitor.clear();
	assert!(monitor.recent().is_empty());
}
