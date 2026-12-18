//! Whole-segment channel ownership and bounded-runtime configuration contracts.

use super::*;

/// Rejects ambiguous parameter syntax and preserves exact colon-delimited resource boundaries.
#[test]
fn channel_patterns_match_complete_segments() {
	assert!(ChannelDefinition::new("website:{websiteId}:jobs", |_| async { true }).is_ok());
	assert!(ChannelDefinition::new("website:{id}:{id}", |_| async { true }).is_err());
	assert!(ChannelDefinition::new("website:bad space", |_| async { true }).is_err());
	let params = contracts::match_channel("website:{websiteId}:jobs", "website:one:jobs").unwrap();
	assert_eq!(params["websiteId"], "one");
	assert!(
		contracts::match_channel("website:{websiteId}:jobs", "website:one:extra:jobs").is_none()
	);
	assert!(!contracts::valid_channel("website::jobs"));
}

/// Service shutdown cancels retained observers even while an application callback is pending.
#[tokio::test]
async fn shutdown_cancels_presence_listener_work_without_owner_drop() {
	let database = crate::db::Database::from_pool(
		sqlx::mysql::MySqlPoolOptions::new()
			.connect_lazy("mysql://localhost/unused")
			.unwrap(),
	);
	let auth = std::sync::Arc::new(
		crate::auth::Auth::new(
			database,
			crate::auth::AuthOptions::default(),
			std::sync::Arc::new(crate::security::ScryptPasswordHash::default()),
		)
		.unwrap(),
	);
	let service = WebSockets::new(auth, SocketOptions::default()).unwrap();
	let entered = std::sync::Arc::new(tokio::sync::Notify::new());
	let callback_entered = entered.clone();
	let listener = service.on_presence("/fixture", move || {
		let entered = callback_entered.clone();
		async move {
			entered.notify_one();
			std::future::pending::<()>().await;
		}
	});
	service.presence_changed("/fixture");
	entered.notified().await;
	service.close().await;
	tokio::time::timeout(std::time::Duration::from_secs(1), async {
		while !listener.is_closed() {
			tokio::task::yield_now().await;
		}
	})
	.await
	.unwrap();
	assert!(listener.is_closed());
}
