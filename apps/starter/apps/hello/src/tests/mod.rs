use db3_app::apps::Apps;
use db3_app::http::{Request, Router};
use db3_app::AppOptions;

use super::*;

/// The packaged feature shares HTTP/command state but isolates the same service in its child.
#[tokio::test]
async fn reusable_app_runs_through_public_framework_contracts() {
	let catalogue = Apps::new(vec![definition().unwrap()]).unwrap();
	let active = catalogue.activate(&["hello", "hello/reports"]).unwrap();
	let host = Arc::new(App::new(AppOptions::default()).unwrap());
	let mut router = Router::new();
	active
		.mount_routes(&mut router, |_, request, _| async { Ok(request) })
		.unwrap();
	let response = router
		.dispatch(
			Request { remote_address: None,
				method: Method::Get,
				path: "/hello/greeting/show".into(),
				query: None,
				headers: Default::default(),
				body: Vec::new(),
			},
			Arc::clone(&host),
		)
		.await;
	assert_eq!(response.status, 200);
	assert_eq!(
		serde_json::from_slice::<Value>(&response.body).unwrap()["calls"],
		1
	);
	let commands = active.commands().unwrap();
	let same_app = commands
		.execute("hello:greet", &["Steve".into()], Arc::clone(&host))
		.await
		.unwrap();
	assert_eq!(
		same_app.value,
		json!({"greeting": "Hello, Steve", "calls": 2})
	);
	let child = commands
		.execute("hello:reports:greet", &[], Arc::clone(&host))
		.await
		.unwrap();
	assert_eq!(child.value["calls"], 1);
	assert_eq!(active.models()[0].name, "hello.Message");
	assert_eq!(active.migrations()[0].migrations.scope().owner(), "hello");
	assert_eq!(active.schedules()[0].job, "hello.refresh");
	host.close().await.unwrap();
}
