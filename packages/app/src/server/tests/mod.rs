use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use super::{App, AppOptions};

/// Resolves each service once for an application instance.
#[test]
fn shares_lazy_services() {
	let app = App::new(AppOptions::default()).unwrap();
	assert!(std::ptr::eq(app.events(), app.events()));
	assert!(std::ptr::eq(app.health(), app.health()));
	assert!(std::ptr::eq(app.config(), app.config()));
}

/// Captures the absolute app root and keeps explicit configuration private to it.
#[test]
fn resolves_relative_root_and_configuration() {
	let app = App::new(AppOptions {
		directory: Some(PathBuf::from("apps/starter")),
		config: HashMap::from([("APP_NAME".into(), "starter".into())]),
		..Default::default()
	})
	.unwrap();
	assert!(app.directory().is_absolute());
	assert!(app.directory().ends_with("apps/starter"));
	assert_eq!(app.config().get("APP_NAME"), Some("starter"));
}

/// Shares an application-owned extension without constructing it twice.
#[test]
fn resolves_custom_service_once() {
	struct ProductService(u32);
	let app = App::new(AppOptions::default()).unwrap();
	let first = app.service(|| ProductService(7));
	let second = app.service(|| ProductService(9));
	assert!(Arc::ptr_eq(&first, &second));
	assert_eq!(second.0, 7);
}

/// A failed factory leaves the uninitialized slot available for explicit bootstrap provision.
#[test]
fn a_panicking_service_factory_does_not_poison_provision() {
	struct ProductService(u32);
	let app = App::new(AppOptions::default()).unwrap();
	assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
		app.service::<ProductService, _>(|| panic!("fixture factory failure"));
	}))
	.is_err());
	let provided = Arc::new(ProductService(42));
	app.provide(Arc::clone(&provided)).unwrap();
	let resolved = app.service(|| ProductService(99));
	assert!(Arc::ptr_eq(&provided, &resolved));
	assert_eq!(resolved.0, 42);
}

/// Repeated module service types keep their own state while reusing one host.
#[test]
fn scopes_custom_services_by_app_owner_and_type() {
	use crate::apps::AppPath;
	use std::sync::atomic::{AtomicUsize, Ordering};

	let app = App::new(AppOptions::default()).unwrap();
	let crm = AppPath::new("crm").unwrap();
	let reports = crm.child("reports").unwrap();
	let root = app.service(|| AtomicUsize::new(1));
	let parent = app.app_service(&crm, || AtomicUsize::new(2));
	let child = app.app_service(&reports, || AtomicUsize::new(3));
	let same_child = app.app_service(&reports, || AtomicUsize::new(99));
	assert!(Arc::ptr_eq(&child, &same_child));
	child.fetch_add(1, Ordering::SeqCst);
	assert_eq!(root.load(Ordering::SeqCst), 1);
	assert_eq!(parent.load(Ordering::SeqCst), 2);
	assert_eq!(same_child.load(Ordering::SeqCst), 4);
}

/// Application-provided cache instances close automatically with the shared host.
#[tokio::test]
async fn closes_provided_service_resources() {
	let app = App::new(AppOptions::default()).unwrap();
	let cache = Arc::new(crate::cache::Cache::memory(10).unwrap());
	app.provide(Arc::clone(&cache)).unwrap();
	cache.set("item", serde_json::json!(1), None).await.unwrap();
	app.close().await.unwrap();
	assert!(cache.get("item").await.is_err());
}

/// Default and explicitly provided cache handles share one concrete service identity.
#[tokio::test]
async fn cache_default_and_provision_use_one_slot() {
	let app = App::new(AppOptions::default()).unwrap();
	let default = app.cache().unwrap();
	assert!(Arc::ptr_eq(
		&default,
		&app.provided::<crate::cache::Cache>().unwrap()
	));
	let rejected = Arc::new(crate::cache::Cache::memory(5).unwrap());
	assert!(app.provide(Arc::clone(&rejected)).is_err());
	assert!(Arc::ptr_eq(&default, &app.cache().unwrap()));
	app.close().await.unwrap();
	assert!(default.get("closed").await.is_err());
	rejected
		.set("owned", serde_json::json!(true), None)
		.await
		.unwrap();
	rejected.close().await.unwrap();

	let app = App::new(AppOptions::default()).unwrap();
	let supplied = Arc::new(crate::cache::Cache::memory(5).unwrap());
	app.provide(Arc::clone(&supplied)).unwrap();
	assert!(Arc::ptr_eq(&supplied, &app.cache().unwrap()));
	assert!(Arc::ptr_eq(
		&supplied,
		&app.service(|| crate::cache::Cache::memory(1).unwrap())
	));
	app.close().await.unwrap();
}

/// Racing cache resolution and provision select one winner without publishing a second instance.
#[tokio::test]
async fn cache_first_resolution_and_provision_are_atomic() {
	for _ in 0..8 {
		let app = Arc::new(App::new(AppOptions::default()).unwrap());
		let supplied = Arc::new(crate::cache::Cache::memory(5).unwrap());
		let barrier = Arc::new(std::sync::Barrier::new(3));
		let (first, second, provided) = std::thread::scope(|scope| {
			let first = scope.spawn(|| {
				barrier.wait();
				app.cache().unwrap()
			});
			let second = scope.spawn(|| {
				barrier.wait();
				app.cache().unwrap()
			});
			let provided = scope.spawn(|| {
				barrier.wait();
				app.provide(Arc::clone(&supplied))
			});
			(
				first.join().unwrap(),
				second.join().unwrap(),
				provided.join().unwrap(),
			)
		});
		assert!(Arc::ptr_eq(&first, &second));
		assert!(Arc::ptr_eq(&first, &app.cache().unwrap()));
		assert!(Arc::ptr_eq(
			&first,
			&app.provided::<crate::cache::Cache>().unwrap()
		));
		assert_eq!(Arc::ptr_eq(&first, &supplied), provided.is_ok());
		app.close().await.unwrap();
		assert!(first.get("closed").await.is_err());
		if provided.is_err() {
			supplied
				.set("retained", serde_json::json!(true), None)
				.await
				.unwrap();
			supplied.close().await.unwrap();
		}
	}
}

/// Closing rejects both typed resource provision and generic bootstrap additions without publishing them.
#[tokio::test]
async fn provision_and_default_cache_reject_a_closed_host() {
	let app = App::new(AppOptions::default()).unwrap();
	app.close().await.unwrap();
	assert!(app.cache().is_err());
	assert!(app.provided::<crate::cache::Cache>().is_none());
	let cache = Arc::new(crate::cache::Cache::memory(5).unwrap());
	assert!(app.provide(Arc::clone(&cache)).is_err());
	assert!(app.provide(Arc::new(String::from("late"))).is_err());
	assert!(app.provided::<String>().is_none());
	cache
		.set("retained", serde_json::json!(true), None)
		.await
		.unwrap();
	cache.close().await.unwrap();
}

/// Cancelled App.close observers cannot skip any provided resource or close the database before sockets.
#[tokio::test]
async fn cancelled_host_close_still_drains_all_provided_resources_in_order() {
	use crate::devtools::{DispatcherOptions, HttpEventDispatcher};
	use crate::logging::{Level, Log};
	use std::collections::BTreeMap;
	use std::sync::atomic::{AtomicBool, Ordering};
	use std::time::Duration;

	let app = Arc::new(App::new(AppOptions::default()).unwrap());
	let cache = Arc::new(crate::cache::Cache::memory(5).unwrap());
	let log = Arc::new(Log::new(vec![], Level::Info, 8).unwrap());
	let dispatcher = HttpEventDispatcher::new(DispatcherOptions {
		url: "http://127.0.0.1:9/unused".into(),
		flush_interval: Duration::from_secs(3600),
		..Default::default()
	})
	.unwrap();
	let database = crate::db::Database::from_pool(
		sqlx::mysql::MySqlPoolOptions::new()
			.connect_lazy("mysql://localhost/unused")
			.unwrap(),
	);
	let auth = Arc::new(
		crate::auth::Auth::new(
			database,
			crate::auth::AuthOptions::default(),
			Arc::new(crate::security::ScryptPasswordHash::default()),
		)
		.unwrap(),
	);
	let sockets =
		crate::websocket::WebSockets::new(auth, crate::websocket::SocketOptions::default())
			.unwrap();
	let listener = Arc::new(sockets.on_presence("/owned", || async {}));
	let database_closed = Arc::new(AtomicBool::new(false));
	let inspected_cache = Arc::clone(&cache);
	let inspected_log = Arc::clone(&log);
	let inspected_dispatcher = Arc::clone(&dispatcher);
	let inspected_listener = Arc::clone(&listener);
	let closed = Arc::clone(&database_closed);
	app.on_close(move || async move {
		assert!(inspected_cache.get("closed").await.is_err());
		assert!(inspected_log
			.write(Level::Info, "closed", BTreeMap::new())
			.is_err());
		assert!(!inspected_dispatcher.dispatch(serde_json::json!({"late":true})));
		tokio::time::timeout(Duration::from_secs(1), async {
			while !inspected_listener.is_closed() {
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		closed.store(true, Ordering::SeqCst);
		Ok(())
	})
	.unwrap();
	app.provide(Arc::clone(&cache)).unwrap();
	app.provide(Arc::clone(&log)).unwrap();
	app.provide(Arc::clone(&dispatcher)).unwrap();
	app.provide(Arc::clone(&sockets)).unwrap();
	let entered = Arc::new(tokio::sync::Notify::new());
	let release = Arc::new(tokio::sync::Notify::new());
	let cleanup_entered = Arc::clone(&entered);
	let cleanup_release = Arc::clone(&release);
	app.on_close(move || async move {
		cleanup_entered.notify_one();
		cleanup_release.notified().await;
		Ok(())
	})
	.unwrap();
	let owner = Arc::clone(&app);
	let first = tokio::spawn(async move { owner.close().await });
	entered.notified().await;
	first.abort();
	assert!(first.await.unwrap_err().is_cancelled());
	assert!(!database_closed.load(Ordering::SeqCst));
	assert!(app.provide(Arc::new(99_u64)).is_err());
	let second = app.close();
	tokio::pin!(second);
	assert!(futures_util::poll!(second.as_mut()).is_pending());
	release.notify_one();
	second.await.unwrap();
	assert!(database_closed.load(Ordering::SeqCst));
	assert!(listener.is_closed());
}
