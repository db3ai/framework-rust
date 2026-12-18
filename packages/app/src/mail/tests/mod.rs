//! Immediate mail normalization, real local previews and simulated provider HTTP acceptance.

use super::*;
use serde_json::Value;

/// Creates a complete provider-neutral message without real recipient addresses.
fn message() -> MailMessage {
	MailMessage {
		to: vec!["Ada <ada@example.invalid>".into()],
		subject: "A report".into(),
		text: Some("Ready".into()),
		..MailMessage::default()
	}
}

/// Validates envelope policy and rejects header injection before any provider can be contacted.
#[tokio::test]
async fn local_preview_preserves_content_and_validates_envelope() {
	let directory = std::env::temp_dir().join(format!("db3-mail-{}", ulid::Ulid::new()));
	let mail = Mail::file(&directory);
	let result: Result<(), Box<dyn std::error::Error>> = async {
		let delivery = mail.send(message()).await?;
		let preview: serde_json::Value =
			serde_json::from_slice(&tokio::fs::read(delivery.path.unwrap()).await?)?;
		assert_eq!(delivery.accepted, vec!["ada@example.invalid"]);
		assert_eq!(preview["text"], "Ready");
		let mut invalid = message();
		invalid.idempotency_key = Some("spaces not allowed".into());
		assert!(matches!(mail.send(invalid).await, Err(MailError::Invalid)));
		let mut invalid = message();
		invalid.to.clear();
		assert!(matches!(mail.send(invalid).await, Err(MailError::Invalid)));
		let mut invalid = message();
		invalid.subject = "injected\r\nBcc: hidden@example.invalid".into();
		assert!(matches!(mail.send(invalid).await, Err(MailError::Invalid)));
		Ok(())
	}
	.await;
	let _ = tokio::fs::remove_dir_all(&directory).await;
	result.unwrap();
}

/// Concurrent retries share one complete receipt, and a reused key cannot silently change delivered content.
#[tokio::test]
async fn file_preview_retries_are_atomic_and_content_checked() {
	let directory = std::env::temp_dir().join(format!("db3-mail-idempotency-{}", ulid::Ulid::new()));
	let result: Result<(), Box<dyn std::error::Error + Send + Sync>> = async {
		let mail = Arc::new(Mail::file(&directory));
		let mut input = message();
		input.idempotency_key = Some("source-occurrence:user:channel".into());
		let mut tasks = tokio::task::JoinSet::new();
		for _ in 0..8 {
			let mail = Arc::clone(&mail); let input = input.clone();
			tasks.spawn(async move { mail.send(input).await });
		}
		let first = tasks.join_next().await.unwrap()??;
		while let Some(delivery) = tasks.join_next().await { assert_eq!(delivery??, first); }
		let restarted = Mail::file(&directory).send(input.clone()).await?;
		assert_eq!(restarted, first);
		let preview: Value = serde_json::from_slice(&tokio::fs::read(first.path.as_ref().unwrap()).await?)?;
		assert_eq!(preview["text"], "Ready");
		input.subject = "Changed content must conflict".into();
		assert_eq!(mail.send(input).await, Err(MailError::Invalid));
		let mut entries = tokio::fs::read_dir(&directory).await?;
		let mut count = 0;
		while let Some(entry) = entries.next_entry().await? { assert_eq!(entry.path(), *first.path.as_ref().unwrap()); count += 1; }
		assert_eq!(count, 1, "Only one complete receipt survives concurrent retries.");
		Ok(())
	}.await;
	let cleanup = tokio::fs::remove_dir_all(directory).await;
	cleanup.unwrap(); result.unwrap();
}

/// Observes the real provider request and keeps retry identity outside email content.
#[tokio::test]
async fn resend_forwards_explicit_retry_identity_and_structured_refusal() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = listener.local_addr().unwrap();
	let server = tokio::spawn(async move {
		let (mut stream, _) = listener.accept().await.unwrap();
		let mut bytes = vec![];
		let mut buffer = [0_u8; 4096];
		loop {
			let count = stream.read(&mut buffer).await.unwrap();
			bytes.extend_from_slice(&buffer[..count]);
			if count == 0
				|| bytes
					.windows(4)
					.position(|window| window == b"\r\n\r\n")
					.is_some_and(|position| {
						let headers = String::from_utf8_lossy(&bytes[..position]);
						let length = headers
							.lines()
							.find_map(|line| {
								line.to_lowercase()
									.strip_prefix("content-length:")
									.and_then(|value| value.trim().parse::<usize>().ok())
							})
							.unwrap_or(0);
						bytes.len() >= position + 4 + length
					}) {
				break;
			}
		}
		let request = String::from_utf8(bytes).unwrap();
		assert!(request
			.to_lowercase()
			.contains("idempotency-key: notification/fixture"));
		let (_, body) = request.split_once("\r\n\r\n").unwrap();
		let body: serde_json::Value = serde_json::from_str(body).unwrap();
		assert!(body.get("idempotencyKey").is_none());
		assert_eq!(body["text"], "Ready");
		let response = r#"{"name":"rate_limit_exceeded","message":"private provider diagnostic"}"#;
		stream.write_all(format!("HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nRetry-After: 3\r\nConnection: close\r\n\r\n{response}",response.len()).as_bytes()).await.unwrap();
	});
	let mail = Mail::new(
		"sender@example.invalid".into(),
		Arc::new(
			ResendTransport::new("fixture-not-a-live-key", &format!("http://{address}/")).unwrap(),
		),
	);
	let mut input = message();
	input.idempotency_key = Some("notification/fixture".into());
	let error = mail.send(input).await.unwrap_err();
	assert!(matches!(
		error,
		MailError::Provider {
			status: 429,
			retry_at: Some(_),
			..
		}
	));
	assert!(!error.to_string().contains("private provider"));
	server.await.unwrap();
}
