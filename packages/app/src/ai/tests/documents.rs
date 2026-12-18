//! Provider-account isolation for managed document calls.

use super::*;

struct FixtureDocument;

impl DocumentSource for FixtureDocument {
	/// Supplies synthetic file bytes only to the already selected provider account.
	fn provider_file<'a>(
		&'a self,
		document: &'a ModelDocument,
		_account: &'a str,
		uploader: &'a dyn DocumentUploader,
	) -> AiFuture<'a, String> {
		uploader.upload(
			document,
			Box::pin(std::io::Cursor::new(b"ready\n".to_vec())),
		)
	}
}

/// A document can skip an incompatible connection, but transport failure cannot fail over to a different account.
#[tokio::test]
async fn document_failure_stays_on_the_selected_responses_account() {
	let other_calls = Arc::new(AtomicUsize::new(0));
	let incompatible = Server::start({
		let other_calls = Arc::clone(&other_calls);
		move |_| {
			other_calls.fetch_add(1, Ordering::SeqCst);
			(
				200,
				"application/json".into(),
				completion("unexpected").to_string(),
			)
		}
	})
	.await;
	let selected_calls = Arc::new(AtomicUsize::new(0));
	let selected = Server::start({
		let selected_calls = Arc::clone(&selected_calls);
		move |request| {
			selected_calls.fetch_add(1, Ordering::SeqCst);
			if request.starts_with("POST /v1/files ") {
				assert!(request.contains("ready\n"));
				(
					200,
					"application/json".into(),
					r#"{"id":"file-selected-account"}"#.into(),
				)
			} else {
				let body: Value =
					serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
				assert_eq!(body["model"], "selected-model");
				assert_eq!(
					body["input"][0]["content"][2]["file_id"],
					"file-selected-account"
				);
				(
					503,
					"application/json".into(),
					r#"{"error":{"message":"fixture unavailable"}}"#.into(),
				)
			}
		}
	})
	.await;
	let fallback = Server::start({
		let other_calls = Arc::clone(&other_calls);
		move |_| {
			other_calls.fetch_add(1, Ordering::SeqCst);
			(
				200,
				"application/json".into(),
				completion("unexpected").to_string(),
			)
		}
	})
	.await;
	let service = ai(vec![
		provider(&incompatible, "chat", ApiStyle::ChatCompletions),
		provider(&selected, "selected", ApiStyle::Responses),
		provider(&fallback, "fallback", ApiStyle::Responses),
	]);
	let id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
	let document = ModelDocument::new(
		id.into(),
		"check.csv".into(),
		"text/csv".into(),
		6,
		Arc::new(FixtureDocument),
	)
	.unwrap();
	let mut request = ProviderRequest::text(TextInput::new("help with the file", "check status"));
	request.model = Some("selected-model".into());
	request.input = vec![InputItem::UserFiles {
		content: "check status".into(),
		files: vec![id.into()],
		images: vec![],
		documents: vec![document],
	}];
	let failure = match service.execute(request, CallContext::default()).await {
		Ok(_) => panic!("the unavailable document provider completed through another account"),
		Err(failure) => failure,
	};
	assert_eq!(failure.kind, ErrorKind::Unavailable);
	assert_eq!(selected_calls.load(Ordering::SeqCst), 2);
	assert_eq!(other_calls.load(Ordering::SeqCst), 0);
}
