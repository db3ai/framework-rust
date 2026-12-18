use super::RequestContext;

/// Keeps request values isolated even when handlers run at the same time.
#[tokio::test]
async fn isolates_concurrent_requests() {
	let context = RequestContext::new();
	let (first, second) = tokio::join!(
		context.run(async {
			context.set("user", String::from("first")).unwrap();
			tokio::task::yield_now().await;
			context.get::<String>("user").unwrap()
		}),
		context.run(async {
			context.set("user", String::from("second")).unwrap();
			tokio::task::yield_now().await;
			context.get::<String>("user").unwrap()
		})
	);
	assert_eq!(first.as_str(), "first");
	assert_eq!(second.as_str(), "second");
	assert!(!context.active());
}
