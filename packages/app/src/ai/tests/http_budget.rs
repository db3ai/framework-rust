//! Runs the portable provider budget cases against actual Rust JSON and SSE HTTP adapters.

use super::*;
use serde::Deserialize;
use std::path::Path;

#[derive(Deserialize)]
struct BudgetFixture {
	version: u32,
	model: String,
	user: String,
	scope: String,
	cases: Vec<BudgetCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BudgetCase {
	name: String,
	kind: String,
	endpoint: String,
	operation: String,
	request: serde_json::Map<String, Value>,
	replace: Option<serde_json::Map<String, Value>>,
	status: Option<u16>,
	json: Option<Value>,
	raw: Option<String>,
	stream: Option<Vec<Value>>,
	#[serde(default)]
	deny: bool,
	#[serde(default)]
	cancel_before_dispatch: bool,
	#[serde(default)]
	expired_deadline: bool,
	#[serde(default)]
	cancel_active_stream: bool,
	#[serde(default)]
	transport_failure: bool,
	#[serde(default)]
	settlement_fails: bool,
	#[serde(default)]
	accepted: bool,
	expected_text: Option<String>,
	outcome: Option<ExpectedOutcome>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedOutcome {
	status: Option<u16>,
	uncertain: bool,
	#[serde(default)]
	before_dispatch: bool,
}

impl BudgetCase {
	/// Produces a simulated HTTP response with the original fixture's body and content type.
	fn reply(&self) -> (u16, String, String) {
		if self.transport_failure {
			return (0, String::new(), String::new());
		}
		let status = self.status.unwrap_or(400);
		if let Some(stream) = &self.stream {
			let body = stream
				.iter()
				.map(|event| format!("data: {event}\n\n"))
				.collect();
			return (status, "text/event-stream".into(), body);
		}
		let body = self
			.raw
			.clone()
			.or_else(|| self.json.as_ref().map(Value::to_string))
			.unwrap_or_default();
		(status, "application/json".into(), body)
	}

	/// Identifies the complete JSON object the measured budget hold is expected to retain.
	fn payload(&self) -> Option<Value> {
		if self.cancel_before_dispatch || self.expired_deadline {
			return Some(json!({"error":"Cancelled before provider dispatch."}));
		}
		self.json.clone().or_else(|| {
			self.stream
				.as_ref()
				.and_then(|stream| stream.last())
				.map(|event| event.get("response").unwrap_or(event).clone())
		})
	}
}

struct PolicyFixture {
	entry: Arc<BudgetCase>,
	model: String,
	user: String,
	scope: String,
	requests: Arc<Mutex<Vec<String>>>,
	reserves: AtomicUsize,
	outcomes: Arc<Mutex<Vec<HttpBudgetResult>>>,
}

struct ObservedHold {
	outcomes: Arc<Mutex<Vec<HttpBudgetResult>>>,
	cancel_on_settlement: Option<crate::queue::Cancellation>,
}

impl HttpProviderBudget for PolicyFixture {
	/// Reads the actual serialized inputs and optionally denies, cancels or lowers the model ceiling.
	fn reserve<'a>(
		&'a self,
		input: HttpBudgetInput<'a>,
	) -> AiFuture<'a, Option<HttpBudgetReservation>> {
		Box::pin(async move {
			assert!(self.requests.lock().unwrap().is_empty());
			self.reserves.fetch_add(1, Ordering::SeqCst);
			assert_eq!(input.endpoint, self.entry.endpoint);
			assert_eq!(input.provider, "openai");
			assert_eq!(input.model, self.model);
			assert_eq!(input.operation, self.entry.operation);
			assert_eq!(input.context.user.as_deref(), Some(self.user.as_str()));
			assert_eq!(input.context.scope.as_deref(), Some(self.scope.as_str()));
			assert!(input
				.context
				.request_id
				.as_deref()
				.is_some_and(|id| id.parse::<ulid::Ulid>().is_ok()));
			assert_eq!(
				input.context.root_request_id.as_deref(),
				Some("note-request")
			);
			for (key, expected) in &self.entry.request {
				assert_eq!(
					input.request.get(key),
					Some(expected),
					"{}: {key}",
					self.entry.name
				);
			}
			if self.entry.deny {
				return Err(AiError::new(ErrorKind::Unavailable, "policy refused"));
			}
			if self.entry.cancel_before_dispatch {
				input.context.cancellation.cancel();
			}
			let request = self.entry.replace.as_ref().map(|replace| {
				let mut body = input.request.as_object().unwrap().clone();
				body.extend(replace.clone());
				Value::Object(body)
			});
			Ok(Some(HttpBudgetReservation {
				request,
				deadline: self.entry.expired_deadline.then(std::time::Instant::now),
				hold: Arc::new(ObservedHold {
					outcomes: self.outcomes.clone(),
					cancel_on_settlement: self
						.entry
						.settlement_fails
						.then(|| input.context.cancellation.clone()),
				}),
			}))
		})
	}
}

impl HttpBudgetHold for ObservedHold {
	/// Simulates accounting failure and cancellation after paid output is already available.
	fn settle<'a>(&'a self, result: HttpBudgetResult) -> AiFuture<'a, ()> {
		Box::pin(async move {
			self.outcomes.lock().unwrap().push(result);
			if let Some(cancellation) = &self.cancel_on_settlement {
				cancellation.cancel();
				tokio::task::yield_now().await;
				return Err(AiError::new(ErrorKind::Persistence, "bookkeeping offline"));
			}
			Ok(())
		})
	}
}

/// Compares HTTP, model result and settlement evidence with the same cases used by Go and TypeScript.
#[tokio::test]
async fn shared_provider_budget() {
	let Ok(directory) = std::env::var("DB3_CONTRACTS_DIR") else {
		return;
	};
	let raw =
		std::fs::read(Path::new(&directory).join("fixtures/ai-provider-budget-v1.json")).unwrap();
	let fixture: BudgetFixture = serde_json::from_slice(&raw).unwrap();
	assert_eq!(fixture.version, 1);
	assert!(!fixture.cases.is_empty());
	for entry in fixture.cases {
		check_case(
			Arc::new(entry),
			&fixture.model,
			&fixture.user,
			&fixture.scope,
		)
		.await;
	}
}

/// Verifies each request through normal AI service construction with only an owned loopback connection.
async fn check_case(entry: Arc<BudgetCase>, model: &str, user: &str, scope: &str) {
	let requests = Arc::new(Mutex::new(vec![]));
	let server = Server::start_staged({
		let entry = entry.clone();
		let requests = requests.clone();
		move |request| {
			requests.lock().unwrap().push(request);
			let mut reply = loopback::StagedReply::from(entry.reply());
			if entry.cancel_active_stream {
				reply.remaining = Some((
					Arc::new(tokio::sync::Notify::new()),
					"data: [DONE]\n\n".into(),
				));
			}
			async move { reply }
		}
	})
	.await;
	let budget = Arc::new(PolicyFixture {
		entry: entry.clone(),
		model: model.into(),
		user: user.into(),
		scope: scope.into(),
		requests: requests.clone(),
		reserves: AtomicUsize::new(0),
		outcomes: Arc::new(Mutex::new(vec![])),
	});
	let style = if entry.kind == "chat-stream" {
		ApiStyle::ChatCompletions
	} else {
		ApiStyle::Responses
	};
	let provider = HttpProvider::new(
		"openai",
		"configured-model",
		&server.url,
		"synthetic-rust-key",
		style,
	)
	.unwrap()
	.with_provider_budget(budget.clone());
	let ai = ai(vec![Arc::new(provider)]);
	let deferred = Arc::new(AtomicUsize::new(0));
	let cancellation = crate::queue::Cancellation::default();
	let context = CallContext {
		user: Some(user.into()),
		scope: Some(scope.into()),
		root_request_id: Some("note-request".into()),
		cancellation: cancellation.clone(),
		deadline: Some(std::time::Instant::now() + Duration::from_secs(5)),
		events: Some(Arc::new({
			let deferred = deferred.clone();
			let cancel_active_stream = entry.cancel_active_stream;
			move |event| {
				if matches!(event, AiEvent::SettlementDeferred { .. }) {
					deferred.fetch_add(1, Ordering::SeqCst);
				}
				if cancel_active_stream && matches!(event, AiEvent::TextDelta { .. }) {
					cancellation.cancel();
				}
			}
		})),
		..CallContext::default()
	};
	let result = run_case(&ai, &entry, model, context).await;
	assert_eq!(result.is_ok(), entry.accepted, "{}: {result:?}", entry.name);
	if let Some(text) = &entry.expected_text {
		assert_eq!(result.as_ref().unwrap(), text);
	}
	if entry.deny {
		let error = result.as_ref().unwrap_err();
		assert!(error.is_provider_admission_refusal());
		assert!(!error.retryable());
		assert!(!error.failoverable());
	}
	if entry.transport_failure {
		assert_eq!(result.as_ref().unwrap_err().kind, ErrorKind::Unavailable);
	}
	if entry.cancel_active_stream {
		assert_eq!(result.as_ref().unwrap_err().kind, ErrorKind::Cancelled);
	}
	assert_eq!(budget.reserves.load(Ordering::SeqCst), 1, "{}", entry.name);
	assert_eq!(
		deferred.load(Ordering::SeqCst),
		usize::from(entry.settlement_fails)
	);
	let requests = requests.lock().unwrap();
	assert_eq!(
		requests.len(),
		usize::from(!entry.deny && !entry.cancel_before_dispatch && !entry.expired_deadline),
		"{}",
		entry.name
	);
	if let Some(request) = requests.first() {
		let (headers, payload) = request.split_once("\r\n\r\n").unwrap();
		assert!(headers.starts_with(&format!("POST {} HTTP/", entry.endpoint)));
		assert!(headers
			.to_ascii_lowercase()
			.contains("authorization: bearer synthetic-rust-key"));
		let input: Value = serde_json::from_str(payload).unwrap();
		assert_eq!(input["model"], model);
		let mut expected = entry.request.clone();
		if let Some(replacement) = &entry.replace {
			expected.extend(replacement.clone());
		}
		for (key, value) in expected {
			assert_eq!(input[&key], value, "{}: {key}", entry.name);
		}
	}
	let outcomes = budget.outcomes.lock().unwrap();
	assert_eq!(
		outcomes.len(),
		usize::from(entry.outcome.is_some()),
		"{}",
		entry.name
	);
	if let Some(expected) = &entry.outcome {
		let actual = &outcomes[0];
		assert_eq!(actual.status, expected.status, "{}", entry.name);
		assert_eq!(actual.uncertain, expected.uncertain, "{}", entry.name);
		assert_eq!(
			actual.before_dispatch, expected.before_dispatch,
			"{}",
			entry.name
		);
		assert_eq!(
			actual.payload.as_deref(),
			entry.payload().as_ref(),
			"{}",
			entry.name
		);
	}
}

/// Uses the real generation service or the streamed model turn selected by the fixture.
async fn run_case(
	ai: &Ai,
	entry: &BudgetCase,
	model: &str,
	mut context: CallContext,
) -> Result<String, AiError> {
	let text = TextInput {
		model: Some(model.into()),
		max_output_tokens: 64,
		..TextInput::new("", "fixture note")
	};
	match entry.kind.as_str() {
		"text" => ai
			.generate_text(text, context)
			.await
			.map(|result| result.text),
		"structured" => ai
			.generate_structured(
				text,
				StructuredSchema {
					name: "note".into(),
					schema: json!({"type":"object","properties":{},"additionalProperties":false}),
				},
				context,
			)
			.await
			.map(|(_, result)| result.text),
		"embedding" => ai
			.generate_embedding("fixture note", model, context)
			.await
			.map(|_| String::new()),
		"image" => ai
			.generate_image(
				&ImageInput {
					model: model.into(),
					prompt: "fixture note".into(),
					size: None,
					quality: None,
					output_format: "png".into(),
				},
				context,
			)
			.await
			.map(|_| String::new()),
		"responses-stream" | "chat-stream" => {
			let mut request = ProviderRequest::text(text);
			request.stream = true;
			context.operation = "agents.run.stream".into();
			ai.execute(request, context)
				.await
				.map(|result| result.response.text)
		}
		_ => panic!("unknown budget fixture operation"),
	}
}
