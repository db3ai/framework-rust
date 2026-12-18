//! Runs the native Web Push service with disposable MariaDB and a synthetic HTTPS provider.

mod fixture;
#[path = "../../testing/mod.rs"]
mod testing;

use db3_app::push::{BrowserKeys, Options, Push, PushError, SendOptions, Subscription};
use db3_app::security::Security;

use fixture::{load, string};
use testing::with_database;

/// Preserves ownership, credentials and delivery state through native service restart.
#[tokio::test]
#[ignore = "requires the shared loopback provider and disposable MariaDB"]
async fn shared_web_push_devices() {
	with_database("push", |database| async move {
		let fixture = load();
		let host = string(&fixture, "providerHost");
		let address: std::net::SocketAddr = std::env::var("DB3_PUSH_TEST_ADDRESS")
			.unwrap()
			.parse()
			.unwrap();
		assert!(address.ip().is_loopback());
		let pem = std::fs::read(std::env::var_os("DB3_PUSH_TEST_CA_FILE").unwrap()).unwrap();
		let ca = reqwest::Certificate::from_pem(&pem).unwrap();
		let encryption = Security::from_key(string(&fixture, "applicationKey")).unwrap();
		Push::install_schema(&database).await.unwrap();
		let options = || Options {
			app_origin: string(&fixture, "subject").into(),
			hosts: Some(vec![host.into()]),
			subject: None,
		};
		let transport = || {
			reqwest::Client::builder()
				.no_proxy()
				.resolve(host, address)
				.add_root_certificate(ca.clone())
		};
		let readiness = transport()
			.build()
			.unwrap()
			.get(format!("https://{host}/fixture/ready"))
			.send()
			.await
			.expect("fixture HTTPS connection");
		assert_eq!(readiness.status(), reqwest::StatusCode::NO_CONTENT);
		let service =
			Push::with_transport(database.clone(), &encryption, options(), transport()).unwrap();
		let subscription = |endpoint| Subscription {
			endpoint,
			keys: BrowserKeys {
				p256dh: string(&fixture, "receiverPublic").into(),
				auth: string(&fixture, "auth").into(),
			},
		};
		for rejected in [
			format!("http://{host}"),
			format!("https://user@{host}"),
			format!("https://{host}:9222"),
			format!("https://{host}.example.org"),
		] {
			assert!(matches!(
				service
					.subscribe("owner", subscription(rejected), None)
					.await,
				Err(PushError::Invalid)
			));
		}
		let base = format!("https://{host}/rust");
		let endpoint = format!("{base}/accepted");
		let saved = service
			.subscribe("owner", subscription(endpoint.clone()), Some(" Browser "))
			.await
			.unwrap();
		assert_eq!(saved.label.as_deref(), Some("Browser"));
		assert!(saved.last_used_at.is_none());
		assert!(!service.unsubscribe("OWNER", &endpoint).await.unwrap());
		let moved = service
			.subscribe("other", subscription(endpoint), None)
			.await
			.unwrap();
		assert_eq!(moved.id, saved.id);
		assert!(!service.has_devices("owner").await.unwrap());
		for step in ["gone", "redirect"] {
			service
				.subscribe("other", subscription(format!("{base}/{step}")), Some(step))
				.await
				.unwrap();
		}
		let replacement =
			Push::with_transport(database, &encryption, options(), transport()).unwrap();
		assert_eq!(replacement.public_key(), string(&fixture, "publicKey"));
		let message = serde_json::from_value(fixture["message"].clone()).unwrap();
		let options = SendOptions {
			ttl_seconds: fixture["ttl"].as_i64(),
			urgency: Some(string(&fixture, "urgency").into()),
		};
		assert_eq!(
			replacement.send("other", message, options).await.unwrap(),
			1
		);
		let devices = replacement.devices("other").await.unwrap();
		assert_eq!(devices.len(), 2);
		for device in &devices {
			assert_eq!(device.id == saved.id, device.last_used_at.is_some());
		}
		let projection = serde_json::to_string(&devices).unwrap();
		assert!(!projection.contains(string(&fixture, "auth")) && !projection.contains(host));
	})
	.await
}
