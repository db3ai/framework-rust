use db3_app::config::Env;
use db3_app::mail::{Mail, MailAddress, MailError, MailMessage};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[path = "../../testing/http_provider.rs"]
mod http_provider;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
	recipient: String,
	accepted: String,
	subject: String,
	text: String,
	retry_key: String,
	cases: Vec<MailCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MailCase {
	name: String,
	settings: HashMap<String, String>,
	fallback_sender: Option<MailAddress>,
	#[serde(default)]
	default_directory: bool,
	transport: Option<String>,
	sender: Option<String>,
	request_path: Option<String>,
	#[serde(default)]
	reject: bool,
}

/// Owns the only working directory used by this standalone test target.
struct FixtureDirectory {
	root: PathBuf,
	previous: PathBuf,
}

impl FixtureDirectory {
	/// Gives a case an isolated working directory for implicit file previews.
	fn enter() -> Self {
		let root = std::env::temp_dir().join(format!("db3-mail-environment-{}", ulid::Ulid::new()));
		std::fs::create_dir(&root).unwrap();
		let directory = Self {
			root: root.canonicalize().unwrap(),
			previous: std::env::current_dir().unwrap(),
		};
		std::env::set_current_dir(&directory.root).unwrap();
		directory
	}
}

impl Drop for FixtureDirectory {
	/// Restores the process working directory and releases the case's preview files.
	fn drop(&mut self) {
		let _ = std::env::set_current_dir(&self.previous);
		let _ = std::fs::remove_dir_all(&self.root);
	}
}

/// Verifies settings selection, sender precedence, and the resulting delivery.
#[tokio::test]
#[ignore = "requires the cross-edition mail fixture"]
async fn shared_mail_environment_contract() {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").expect("set DB3_CONTRACTS_DIR"));
	let fixture: Fixture = serde_json::from_slice(
		&std::fs::read(root.join("fixtures/mail-environment-v1.json")).expect("read mail fixture"),
	)
	.expect("parse mail fixture");
	for mut scenario in fixture.cases {
		let requests = Arc::new(Mutex::new(Vec::new()));
		let received = Arc::clone(&requests);
		let simulator = http_provider::Server::start(move |request| {
			received.lock().unwrap().push(request.to_owned());
			(
				200,
				"application/json".into(),
				r#"{"id":"mail-fixture"}"#.into(),
			)
		})
		.await;
		let working = FixtureDirectory::enter();
		let directory = if scenario.default_directory {
			working.root.join("storage/mail")
		} else {
			let path = working.root.join("previews");
			scenario.settings.insert(
				"MAIL_FILE_DIRECTORY".into(),
				path.to_string_lossy().into_owned(),
			);
			path
		};
		scenario.settings.extend([
			(
				"RESEND_BASE_URL".into(),
				format!("{}/resend", simulator.url),
			),
			(
				"MAILGUN_BASE_URL".into(),
				format!("{}/mailgun/v3", simulator.url),
			),
		]);
		let env = Env::new(scenario.settings);
		let mail = Mail::from_env(&env, scenario.fallback_sender);
		assert!(!directory.exists(), "{}", scenario.name);
		assert!(requests.lock().unwrap().is_empty(), "{}", scenario.name);
		if scenario.reject {
			assert!(matches!(mail, Err(MailError::Invalid)), "{}", scenario.name);
			continue;
		}
		let delivery = mail
			.unwrap()
			.send(MailMessage {
				to: vec![fixture.recipient.as_str().into()],
				subject: fixture.subject.clone(),
				text: Some(fixture.text.clone()),
				idempotency_key: Some(fixture.retry_key.clone()),
				..MailMessage::default()
			})
			.await
			.unwrap_or_else(|error| panic!("{}: {error}", scenario.name));
		assert_eq!(
			Some(delivery.transport.as_str()),
			scenario.transport.as_deref()
		);
		assert_eq!(delivery.accepted, vec![fixture.accepted.clone()]);
		let sender = scenario.sender.unwrap();
		let requests = requests.lock().unwrap();
		if delivery.transport == "file" {
			assert!(requests.is_empty());
			let path = delivery.path.unwrap();
			assert_eq!(path.parent(), Some(directory.as_path()));
			let preview: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
			assert_eq!(preview["from"], sender);
			assert_eq!(preview["to"], serde_json::json!([fixture.recipient]));
			assert_eq!(preview["subject"], fixture.subject);
			assert_eq!(preview["text"], fixture.text);
			#[cfg(unix)]
			{
				use std::os::unix::fs::PermissionsExt;
				assert_eq!(
					std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
					0
				);
			}
			continue;
		}
		assert_eq!(requests.len(), 1);
		assert_eq!(delivery.id, "mail-fixture");
		let (headers, body) = requests[0].split_once("\r\n\r\n").unwrap();
		assert!(headers.starts_with(&format!("POST /v1{} ", scenario.request_path.unwrap())));
		let headers = headers.to_ascii_lowercase();
		if delivery.transport == "resend" {
			let key = env.string("RESEND_API_KEY").unwrap();
			assert!(headers.contains(&format!("authorization: bearer {key}")));
			assert!(headers.contains(&format!("idempotency-key: {}", fixture.retry_key)));
			let payload: Value = serde_json::from_str(body).unwrap();
			assert_eq!(payload["from"], sender);
			assert_eq!(payload["to"], serde_json::json!([fixture.recipient]));
		} else {
			let form: HashMap<_, _> = url::form_urlencoded::parse(body.as_bytes())
				.into_owned()
				.collect();
			assert_eq!(form["from"], sender);
			assert_eq!(form["to"], fixture.recipient);
			assert!(!headers.contains("idempotency-key:"));
		}
	}
}
