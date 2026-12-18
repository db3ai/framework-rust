use std::sync::{Arc, Mutex};

use super::Events;

/// Keeps registration order and allows a removed listener to stay removed.
#[tokio::test]
async fn dispatches_exact_type_in_order() {
	let events = Events::new();
	let seen = Arc::new(Mutex::new(Vec::new()));
	let first_seen = Arc::clone(&seen);
	let first = events.listen::<u32, _>(move |value| first_seen.lock().unwrap().push(*value));
	let second_seen = Arc::clone(&seen);
	events.listen::<u32, _>(move |value| second_seen.lock().unwrap().push(*value + 10));
	events.dispatch(2_u32).await.unwrap();
	events.forget::<u32>(first);
	events.dispatch(3_u32).await.unwrap();
	assert_eq!(*seen.lock().unwrap(), vec![2, 12, 13]);
}

/// Awaits asynchronous callbacks in order and stops immediately after a failed listener.
#[tokio::test]
async fn awaits_in_order_and_propagates_failure() {
	let events = Events::new();
	let seen = Arc::new(Mutex::new(vec![]));
	let first = Arc::clone(&seen);
	events.listen_async::<String, _, _>(move |_| {
		let seen = Arc::clone(&first);
		async move {
			tokio::task::yield_now().await;
			seen.lock().unwrap().push(1);
			Ok(())
		}
	});
	let second = Arc::clone(&seen);
	events.listen_async::<String, _, _>(move |_| {
		let seen = Arc::clone(&second);
		async move {
			seen.lock().unwrap().push(2);
			Err(super::EventError("failure".into()))
		}
	});
	let third = Arc::clone(&seen);
	events.listen::<String, _>(move |_| third.lock().unwrap().push(3));
	assert!(events.dispatch("event".to_owned()).await.is_err());
	assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
	events.clear();
	assert!(!events.has_listeners::<String>());
}

/// Admits one-shot callbacks once even when many dispatches overlap.
#[tokio::test]
async fn once_is_atomic_across_overlapping_dispatches() {
	let events = Events::new();
	let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
	let counted = Arc::clone(&count);
	events.once::<u32, _, _>(move |_| {
		let count = Arc::clone(&counted);
		async move {
			tokio::task::yield_now().await;
			count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			Ok(())
		}
	});
	futures_util::future::join_all((0_u32..20).map(|value| events.dispatch(value)))
		.await
		.into_iter()
		.for_each(|result| result.unwrap());
	assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
	assert!(!events.has_listeners::<u32>());
}
