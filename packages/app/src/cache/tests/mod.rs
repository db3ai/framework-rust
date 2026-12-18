use super::{Cache, CacheError, CacheOptions};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Preserves null hits, bounded LRU storage, expiry, and explicit shutdown.
#[tokio::test]
async fn memory_cache_values_expiry_and_lru_are_observable() {
	let cache = Cache::memory(2).unwrap();
	cache.set("null", json!(null), None).await.unwrap();
	assert_eq!(cache.get("null").await.unwrap(), Some(json!(null)));
	cache.set("second", json!(2), None).await.unwrap();
	cache.get("null").await.unwrap();
	cache.set("third", json!(3), None).await.unwrap();
	assert_eq!(cache.get("second").await.unwrap(), None);
	cache
		.set("ttl", json!(0), Some(Duration::from_millis(10)))
		.await
		.unwrap();
	tokio::time::sleep(Duration::from_millis(20)).await;
	assert_eq!(cache.get("ttl").await.unwrap(), None);
	cache.close().await.unwrap();
	assert!(cache.get("null").await.is_err());
	cache.close().await.unwrap();
}

/// Shares successful and failed factories while leaving failures explicitly retryable.
#[tokio::test]
async fn concurrent_misses_and_failures_share_one_factory() {
	let cache = Cache::memory(10).unwrap();
	let count = Arc::new(AtomicUsize::new(0));
	let results = futures_util::future::join_all((0..20).map(|_| {
		let cache = cache.clone();
		let count = Arc::clone(&count);
		async move {
			cache
				.get_or_set(
					"shared",
					move || async move {
						count.fetch_add(1, Ordering::SeqCst);
						tokio::time::sleep(Duration::from_millis(20)).await;
						Err(CacheError("factory failed".into()))
					},
					CacheOptions::default(),
				)
				.await
		}
	}))
	.await;
	assert!(results.iter().all(Result::is_err));
	assert_eq!(count.load(Ordering::SeqCst), 1);
	assert_eq!(
		cache
			.get_or_set(
				"shared",
				|| async { Ok(json!(false)) },
				CacheOptions::default()
			)
			.await
			.unwrap(),
		json!(false)
	);
	cache.close().await.unwrap();
}

/// Fences computation accepted before invalidation from republishing stale data.
#[tokio::test]
async fn invalidation_during_computation_does_not_restore_old_value() {
	let cache = Cache::memory(10).unwrap();
	let (started, start) = tokio::sync::oneshot::channel();
	let (release, released) = tokio::sync::oneshot::channel();
	let other = cache.clone();
	let task = tokio::spawn(async move {
		other
			.get_or_set(
				"old",
				move || async move {
					let _ = started.send(());
					let _ = released.await;
					Ok(json!("old"))
				},
				CacheOptions::default(),
			)
			.await
	});
	start.await.unwrap();
	cache.forget("old").await.unwrap();
	release.send(()).unwrap();
	assert_eq!(task.await.unwrap().unwrap(), json!("old"));
	assert_eq!(cache.get("old").await.unwrap(), None);
	cache.close().await.unwrap();
}

/// Later lookups after invalidation never rejoin an older in-flight computation.
#[tokio::test]
async fn invalidated_flight_cannot_absorb_replacement_or_remove_its_registration() {
	let cache = Cache::memory(10).unwrap();
	let (started, start) = tokio::sync::oneshot::channel();
	let (release, released) = tokio::sync::oneshot::channel();
	let old = cache.clone();
	let task = tokio::spawn(async move {
		old.get_or_set(
			" key ",
			move || async move {
				started.send(()).unwrap();
				released.await.unwrap();
				Ok(json!("old"))
			},
			CacheOptions::default(),
		)
		.await
	});
	start.await.unwrap();
	cache.forget("key").await.unwrap();
	assert_eq!(
		cache
			.get_or_set(
				"key",
				|| async { Ok(json!("new")) },
				CacheOptions::default()
			)
			.await
			.unwrap(),
		json!("new")
	);
	release.send(()).unwrap();
	assert_eq!(task.await.unwrap().unwrap(), json!("old"));
	assert_eq!(cache.get(" key ").await.unwrap(), Some(json!("new")));
	cache.close().await.unwrap();
}

/// Writes to another key do not discard an unrelated factory's completed value.
#[tokio::test]
async fn unrelated_writes_do_not_invalidate_other_factories() {
	let cache = Cache::memory(10).unwrap();
	let (started, start) = tokio::sync::oneshot::channel();
	let (release, released) = tokio::sync::oneshot::channel();
	let owned = cache.clone();
	let task = tokio::spawn(async move {
		owned
			.get_or_set(
				"first",
				move || async move {
					started.send(()).unwrap();
					released.await.unwrap();
					Ok(json!(1))
				},
				CacheOptions::default(),
			)
			.await
	});
	start.await.unwrap();
	cache.set("other", json!(2), None).await.unwrap();
	release.send(()).unwrap();
	task.await.unwrap().unwrap();
	assert_eq!(cache.get("first").await.unwrap(), Some(json!(1)));
	cache.close().await.unwrap();
}

/// Refresh returns the stale value promptly and shares one background refresh among concurrent readers.
#[tokio::test]
async fn background_refresh_is_nonblocking_and_value_ttl_is_applied() {
	let cache = Cache::memory(10).unwrap();
	cache
		.set("refresh", json!("stale"), Some(Duration::from_secs(3)))
		.await
		.unwrap();
	let refreshes = Arc::new(AtomicUsize::new(0));
	let release = Arc::new(tokio::sync::Semaphore::new(0));
	let gate = release.clone();
	let count = refreshes.clone();
	let options = super::ValueCacheOptions {
		options: CacheOptions {
			refresh_threshold: Some(Duration::from_secs(5)),
			..Default::default()
		},
		ttl: Some(Arc::new(|_| Duration::from_secs(10))),
		refresh_threshold: None,
	};
	let result = tokio::time::timeout(
		Duration::from_millis(100),
		cache.get_or_set_with_policy(
			"refresh",
			move || async move {
				count.fetch_add(1, Ordering::SeqCst);
				gate.acquire().await.unwrap().forget();
				Ok(json!("fresh"))
			},
			options,
		),
	)
	.await
	.unwrap()
	.unwrap();
	assert_eq!(result, json!("stale"));
	assert_eq!(
		cache
			.get_or_set(
				"refresh",
				|| async { panic!("a second refresh must coalesce") },
				CacheOptions {
					refresh_threshold: Some(Duration::from_secs(5)),
					..Default::default()
				}
			)
			.await
			.unwrap(),
		json!("stale")
	);
	release.add_permits(1);
	tokio::time::timeout(Duration::from_secs(1), async {
		loop {
			if cache.get("refresh").await.unwrap() == Some(json!("fresh")) {
				break;
			}
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	assert_eq!(refreshes.load(Ordering::SeqCst), 1);
	cache.close().await.unwrap();
}

/// Cancelling one waiting caller does not cancel a factory still shared by another caller.
#[tokio::test]
async fn caller_cancellation_preserves_shared_factory_result() {
	let cache = Cache::memory(10).unwrap();
	let (started, start) = tokio::sync::oneshot::channel();
	let (release, released) = tokio::sync::oneshot::channel();
	let first = cache.clone();
	let task = tokio::spawn(async move {
		first
			.get_or_set(
				"shared_cancel",
				move || async move {
					started.send(()).unwrap();
					released.await.unwrap();
					Ok(json!(7))
				},
				CacheOptions::default(),
			)
			.await
	});
	start.await.unwrap();
	let other = cache.clone();
	let waiter = tokio::spawn(async move {
		other
			.get_or_set(
				"shared_cancel",
				|| async { panic!("joined factory must remain shared") },
				CacheOptions::default(),
			)
			.await
	});
	tokio::task::yield_now().await;
	task.abort();
	let _ = task.await;
	release.send(()).unwrap();
	assert_eq!(waiter.await.unwrap().unwrap(), json!(7));
	cache.close().await.unwrap();
}

/// A dropped close caller cannot abandon the owned bounded shutdown or unblock a second close early.
#[tokio::test]
async fn close_is_shared_and_cancels_stuck_factories_within_its_bound() {
	let cache = Cache::memory(10).unwrap();
	let (started, start) = tokio::sync::oneshot::channel();
	let owned = cache.clone();
	let work = tokio::spawn(async move {
		owned
			.get_or_set(
				"stuck",
				move || async move {
					started.send(()).unwrap();
					std::future::pending::<()>().await;
					Ok(json!(0))
				},
				CacheOptions::default(),
			)
			.await
	});
	start.await.unwrap();
	let first = cache.clone();
	let closing =
		tokio::spawn(async move { first.close_with_timeout(Duration::from_millis(30)).await });
	tokio::time::sleep(Duration::from_millis(5)).await;
	closing.abort();
	let _ = closing.await;
	let result = tokio::time::timeout(Duration::from_secs(1), cache.close())
		.await
		.unwrap();
	assert!(result.is_err());
	assert!(work.await.unwrap().is_err());
	assert!(cache.close().await.is_err());
}

/// A real memory store behind an external-driver latency gate exposes asynchronous publication races.
struct DelayedStore {
	inner: super::MemoryDriver,
	entered: tokio::sync::Notify,
	release: tokio::sync::Semaphore,
}
impl super::CacheDriver for DelayedStore {
	/// Delegates reads to the real bounded memory store.
	fn get<'a>(&'a self, key: &'a str) -> super::CacheFuture<'a, Option<super::Entry>> {
		self.inner.get(key)
	}
	/// Simulates provider write latency before performing actual storage.
	fn set<'a>(
		&'a self,
		key: &'a str,
		value: serde_json::Value,
		ttl: Option<Duration>,
	) -> super::CacheFuture<'a, ()> {
		Box::pin(async move {
			if value == json!("old") {
				self.entered.notify_one();
				self.release.acquire().await.unwrap().forget();
			}
			self.inner.set(key, value, ttl).await
		})
	}
	/// Delegates exact-key deletion to the real store.
	fn forget<'a>(&'a self, key: &'a str) -> super::CacheFuture<'a, bool> {
		self.inner.forget(key)
	}
	/// Delegates namespace clear to the real store.
	fn clear(&self) -> super::CacheFuture<'_, ()> {
		self.inner.clear()
	}
	/// Delegates owned resource shutdown to the real store.
	fn close(&self) -> super::CacheFuture<'_, ()> {
		self.inner.close()
	}
}
/// Invalidation ordered after an accepted remote write cannot be undone when that write finally completes.
#[tokio::test]
async fn asynchronous_publication_and_invalidation_have_one_same_key_order() {
	let driver = Arc::new(DelayedStore {
		inner: super::MemoryDriver::new(10).unwrap(),
		entered: tokio::sync::Notify::new(),
		release: tokio::sync::Semaphore::new(0),
	});
	let cache = Cache::new(driver.clone(), None);
	let factory = cache.clone();
	let task = tokio::spawn(async move {
		factory
			.get_or_set(
				"race",
				|| async { Ok(json!("old")) },
				CacheOptions::default(),
			)
			.await
	});
	driver.entered.notified().await;
	let other = cache.clone();
	let invalidated = tokio::spawn(async move { other.forget("race").await });
	tokio::task::yield_now().await;
	driver.release.add_permits(1);
	task.await.unwrap().unwrap();
	invalidated.await.unwrap().unwrap();
	assert_eq!(cache.get("race").await.unwrap(), None);
	cache.close().await.unwrap();
}
mod contract;
