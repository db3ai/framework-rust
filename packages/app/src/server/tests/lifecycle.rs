use std::sync::{Arc, Mutex};

use super::{Lifecycle, ShutdownError};

/// Releases resources in reverse order and reports every failure once.
#[tokio::test]
async fn closes_all_resources_once() {
	let lifecycle = Lifecycle::new();
	let seen = Arc::new(Mutex::new(Vec::new()));
	for (name, fail) in [("database", false), ("socket", true), ("cache", false)] {
		let seen = Arc::clone(&seen);
		lifecycle
			.on_close(move || async move {
				seen.lock().unwrap().push(name);
				if fail {
					Err(format!("{name} failed"))
				} else {
					Ok(())
				}
			})
			.unwrap();
	}
	assert_eq!(
		lifecycle.close().await,
		Err(ShutdownError::Failures(vec!["socket failed".into()]))
	);
	assert_eq!(*seen.lock().unwrap(), vec!["cache", "socket", "database"]);
	assert_eq!(lifecycle.close().await, Ok(()));
	assert_eq!(
		lifecycle.on_close(|| async { Ok(()) }),
		Err(ShutdownError::Closed)
	);
}

/// Cancelling the first close caller does not cancel its current or remaining owned cleanups.
#[tokio::test]
async fn cancelling_a_close_observer_does_not_drop_remaining_resources() {
	use std::sync::atomic::{AtomicUsize, Ordering};
	let lifecycle = Arc::new(Lifecycle::new());
	let entered = Arc::new(tokio::sync::Notify::new());
	let release = Arc::new(tokio::sync::Notify::new());
	let cleaned = Arc::new(AtomicUsize::new(0));
	let last = cleaned.clone();
	lifecycle
		.on_close(move || async move {
			last.fetch_add(1, Ordering::SeqCst);
			Ok(())
		})
		.unwrap();
	let callback_entered = entered.clone();
	let callback_release = release.clone();
	let first = cleaned.clone();
	lifecycle
		.on_close(move || async move {
			callback_entered.notify_one();
			callback_release.notified().await;
			first.fetch_add(1, Ordering::SeqCst);
			Ok(())
		})
		.unwrap();
	let owner = lifecycle.clone();
	let caller = tokio::spawn(async move { owner.close().await });
	entered.notified().await;
	caller.abort();
	assert!(caller.await.unwrap_err().is_cancelled());
	assert_eq!(
		lifecycle.on_close(|| async { Ok(()) }),
		Err(ShutdownError::Closed)
	);
	release.notify_one();
	assert_eq!(lifecycle.close().await, Ok(()));
	assert_eq!(cleaned.load(Ordering::SeqCst), 2);
}

/// Overlapping observers stay pending until the shared shutdown task has actually finished.
#[tokio::test]
async fn overlapping_close_calls_wait_for_the_same_drain() {
	let lifecycle = Arc::new(Lifecycle::new());
	let entered = Arc::new(tokio::sync::Notify::new());
	let release = Arc::new(tokio::sync::Notify::new());
	let callback_entered = entered.clone();
	let callback_release = release.clone();
	lifecycle
		.on_close(move || async move {
			callback_entered.notify_one();
			callback_release.notified().await;
			Ok(())
		})
		.unwrap();
	let owner = lifecycle.clone();
	let first = tokio::spawn(async move { owner.close().await });
	entered.notified().await;
	let second = lifecycle.close();
	tokio::pin!(second);
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	assert!(!first.is_finished());
	release.notify_one();
	assert_eq!(second.await, Ok(()));
	assert_eq!(first.await.unwrap(), Ok(()));
}

/// Factory and future panics are both contained while later resources still close in order.
#[tokio::test]
async fn shutdown_contains_callback_factory_and_future_panics() {
	let lifecycle = Lifecycle::new();
	let seen = Arc::new(Mutex::new(Vec::new()));
	let database = seen.clone();
	lifecycle
		.on_close(move || async move {
			database.lock().unwrap().push("database");
			Ok(())
		})
		.unwrap();
	lifecycle
		.on_close(|| async { panic!("fixture cleanup future panic") })
		.unwrap();
	lifecycle
		.on_close(|| -> std::future::Ready<Result<(), String>> {
			panic!("fixture cleanup factory panic")
		})
		.unwrap();
	let cache = seen.clone();
	lifecycle
		.on_close(move || async move {
			cache.lock().unwrap().push("cache");
			Ok(())
		})
		.unwrap();
	assert_eq!(
		lifecycle.close().await,
		Err(ShutdownError::Failures(vec![
			"resource cleanup panicked".into(),
			"resource cleanup panicked".into()
		]))
	);
	assert_eq!(*seen.lock().unwrap(), vec!["cache", "database"]);
	assert_eq!(lifecycle.close().await, Ok(()));
}
