use super::{Health, Status};

/// Exposes failed checks in the aggregate report.
#[tokio::test]
async fn reports_component_failure() {
	let health = Health::new();
	health
		.register("database", || Err("unavailable".into()))
		.unwrap();
	let report = health.report().await;
	assert!(!report.healthy());
	assert_eq!(
		report.components.get("database"),
		Some(&Status::Unhealthy("Health check failed.".into()))
	);
}

/// Runs dependency checks concurrently and contains panic, timeout and degraded outcomes.
#[tokio::test]
async fn bounds_checks_and_preserves_public_status() {
	use std::sync::Arc;
	use std::time::Duration;
	let health = Health::with_options(" demo ", Duration::from_millis(40)).unwrap();
	let barrier = Arc::new(tokio::sync::Barrier::new(2));
	for name in ["first", "second"] {
		let barrier = Arc::clone(&barrier);
		health
			.register_async(name, move || {
				let barrier = Arc::clone(&barrier);
				async move {
					barrier.wait().await;
					Ok(Status::Healthy)
				}
			})
			.unwrap();
	}
	health
		.register_async("optional", || async {
			Ok(Status::Degraded("optional feature offline".into()))
		})
		.unwrap();
	let report = health.report().await;
	assert!(report.healthy());
	assert_eq!(report.status(), "degraded");
	let public = report.to_json();
	assert_eq!(public["service"], "demo");
	assert!(public["checks"]["application"].get("message").is_none());
	assert_eq!(public["checks"]["optional"]["message"], "optional feature offline");
	assert!(!health.remove(" application "));
	health
		.register_async("stuck", || async {
			std::future::pending::<()>().await;
			Ok(Status::Healthy)
		})
		.unwrap();
	health
		.register_async("panic", || async {
			panic!("private password");
			#[allow(unreachable_code)]
			Ok(Status::Healthy)
		})
		.unwrap();
	let report = health.report().await;
	assert_eq!(report.status(), "unhealthy");
	assert!(!format!("{report:?}").contains("password"));
}
