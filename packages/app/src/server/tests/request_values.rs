//! Request memoization cases shared by the source crate and an installed application.

use std::future;
use std::io;
use std::path::Path;
use std::sync::Arc;

use db3_app::server::{RequestContext, RequestValues};
use futures_util::poll;
use serde_json::Value;
use tokio::sync::oneshot;

/// Loads the edition-neutral cases from the configured contract directory.
fn fixture() -> Value {
	let directory = std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR");
	let data =
		std::fs::read(Path::new(&directory).join("fixtures/request-context-v1.json")).unwrap();
	serde_json::from_slice(&data).unwrap()
}

/// Reads a string from the shared contract fixture.
fn text<'a>(fixture: &'a Value, key: &str) -> &'a str {
	fixture[key].as_str().unwrap()
}

/// Fails if a caller that should use an existing value starts its own factory.
async fn duplicate() -> io::Result<String> {
	panic!("A second factory started for the same request value");
}

/// Checks nullable values, copied seeds, and isolation across hosts and nested scopes.
#[tokio::test]
#[ignore = "requires shared contract fixture"]
async fn shared_request_values() {
	let values = fixture();
	let key = text(&values, "key");
	let nullable = text(&values, "nullable");
	let missing = text(&values, "missing");
	let seed = text(&values, "seed");
	let nested = text(&values, "nested");
	let context = RequestContext::new();
	let other = RequestContext::new();
	assert!(!context.active());
	assert!(!context.has::<String>(missing));
	assert!(!context.delete::<String>(missing));
	assert!(context.get::<String>(missing).is_none());
	assert!(context.set(key, seed.to_owned()).is_err());
	for value in [seed, nested] {
		let got = context
			.remember(key, || async { Ok::<_, io::Error>(value.to_owned()) })
			.await
			.unwrap();
		assert_eq!(got.as_str(), value);
	}
	let mut initial = RequestValues::default();
	initial.set(key, seed.to_owned());
	initial.set(nullable, Option::<String>::None);
	context
		.run_with(&initial, async {
			assert!(context.active());
			assert!(!other.active());
			assert_eq!(
				context.remember(key, duplicate).await.unwrap().as_str(),
				seed
			);
			assert!(context.has::<Option<String>>(nullable));
			assert!(context
				.remember(nullable, || async {
					Ok::<_, io::Error>(Some("duplicate".to_owned()))
				})
				.await
				.unwrap()
				.is_none());
			tokio::join!(
				context.run(async {
					assert!(!context.has::<String>(key));
					context.set(key, nested.to_owned()).unwrap();
					tokio::task::yield_now().await;
					assert_eq!(context.get::<String>(key).unwrap().as_str(), nested);
				}),
				other.run(async {
					assert!(!other.has::<String>(key));
					tokio::task::yield_now().await;
					assert_eq!(context.get::<String>(key).unwrap().as_str(), seed);
				}),
			);
			assert_eq!(context.get::<String>(key).unwrap().as_str(), seed);
			assert!(context.delete::<String>(key));
		})
		.await;
	assert!(!context.active());
	context
		.run_with(&initial, async {
			assert_eq!(context.get::<String>(key).unwrap().as_str(), seed);
		})
		.await;
}

/// Replays a shared success and a shared rejection with retry, replacement and deletion.
#[tokio::test]
#[ignore = "requires shared contract fixture"]
async fn shared_request_lookup() {
	let values = fixture();
	let key = text(&values, "key");
	let loaded = text(&values, "loaded");
	let replacement = text(&values, "replacement");
	let failure = text(&values, "failure");
	let context = RequestContext::new();
	for scenario in ["success", "retry", "replace", "delete"] {
		context
			.run(async {
				let (send, receive) = oneshot::channel::<io::Result<String>>();
				let mut first =
					Box::pin(context.remember(key, || async { receive.await.unwrap() }));
				assert!(poll!(&mut first).is_pending());
				assert!(context.has::<String>(key));
				let mut shared = Box::pin(context.remember(key, duplicate));
				assert!(poll!(&mut shared).is_pending());
				if scenario == "replace" {
					context.set(key, replacement.to_owned()).unwrap();
				}
				if scenario == "delete" {
					assert!(context.delete::<String>(key));
					assert!(!context.has::<String>(key));
				}
				let result = if matches!(scenario, "success" | "delete") {
					Ok(loaded.to_owned())
				} else {
					Err(io::Error::other(failure.to_owned()))
				};
				send.send(result).unwrap();
				let (first, shared) = tokio::join!(first, shared);
				if matches!(scenario, "success" | "delete") {
					let first = first.unwrap();
					assert_eq!(first.as_str(), loaded);
					assert!(Arc::ptr_eq(&first, &shared.unwrap()));
				} else {
					let first = first.unwrap_err();
					assert_eq!(first.to_string(), failure);
					assert!(Arc::ptr_eq(&first, &shared.unwrap_err()));
				}
				match scenario {
					"success" => assert_eq!(
						context.remember(key, duplicate).await.unwrap().as_str(),
						loaded
					),
					"replace" => assert_eq!(
						context.remember(key, duplicate).await.unwrap().as_str(),
						replacement
					),
					_ => {
						assert!(!context.has::<String>(key));
						let next = context
							.remember(key, || async { Ok::<_, io::Error>(loaded.to_owned()) })
							.await
							.unwrap();
						assert_eq!(next.as_str(), loaded);
					}
				}
			})
			.await;
	}
}

/// Dropping an unfinished load lets a joined caller take over the key.
#[tokio::test]
#[ignore = "requires shared contract fixture"]
async fn shared_request_abandoned_lookup() {
	let values = fixture();
	let key = text(&values, "key");
	let loaded = text(&values, "loaded");
	let context = RequestContext::new();
	context
		.run(async {
			let mut first = Box::pin(context.remember(key, future::pending::<io::Result<String>>));
			assert!(poll!(&mut first).is_pending());
			let mut shared =
				Box::pin(context.remember(key, || async { Ok::<_, io::Error>(loaded.to_owned()) }));
			assert!(poll!(&mut shared).is_pending());
			drop(first);
			assert_eq!(shared.await.unwrap().as_str(), loaded);
		})
		.await;
}
