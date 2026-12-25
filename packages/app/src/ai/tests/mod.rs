//! Real localhost provider transport and synthetic-provider contract tests without paid API calls.

use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
#[path = "../../testing/http_provider.rs"]
mod loopback;
use loopback::Server;
#[path = "http_budget.rs"]
mod http_budget_tests;
/// Formats a successful JSON provider response with known usage.
fn completion(text: &str) -> Value {
	json!({"id":"response-synthetic","status":"completed","model":"test-model","output_text":text,"usage":{"input_tokens":4,"output_tokens":2,"total_tokens":6}})
}
/// Creates an HTTP provider without using environment credentials.
fn provider(server: &Server, id: &str, style: ApiStyle) -> Arc<dyn Provider> {
	Arc::new(
		HttpProvider::new(
			id,
			"configured-model",
			&server.url,
			"synthetic-not-a-real-key",
			style,
		)
		.unwrap(),
	)
}
/// Creates the real AI service with only explicitly supplied synthetic endpoints.
fn ai(providers: Vec<Arc<dyn Provider>>) -> Arc<Ai> {
	Arc::new(
		Ai::new(AiOptions {
			providers,
			..AiOptions::default()
		})
		.unwrap(),
	)
}

/// Verifies real Responses wire construction, bounded output, normalized usage and metadata.
#[tokio::test]
async fn responses_generation_sends_explicit_model_and_normalizes_usage() {
	let server = Server::start(|request| {
		assert!(request.starts_with("POST /v1/responses "));
		let body: Value = serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
		assert_eq!(body["model"], "configured-model");
		assert_eq!(body["max_output_tokens"], 1024);
		assert_eq!(body["input"], "note");
		assert_eq!(body["instructions"], "summarize");
		assert_eq!(body["store"], false);
		assert_eq!(body["service_tier"], "default");
		assert!(body.get("reasoning").is_none());
		(
			200,
			"application/json".into(),
			completion("summary").to_string(),
		)
	})
	.await;
	let result = ai(vec![provider(&server, "openai", ApiStyle::Responses)])
		.generate_text(TextInput::new("summarize", "note"), CallContext::default())
		.await
		.unwrap();
	assert_eq!(result.text, "summary");
	assert_eq!(result.usage.total_tokens, Some(6));
	assert_eq!(result.provider, "openai");
	assert_eq!(result.request_id.len(), 26);
}

/// Keeps the direct schema API available to applications with an explicitly named custom chat transport.
#[tokio::test]
async fn custom_chat_provider_keeps_direct_structured_output() {
	let server = Server::start(|request| {
		assert!(request.starts_with("POST /v1/chat/completions "));
		let body: Value = serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
		assert_eq!(body["response_format"]["json_schema"]["name"], "note");
		assert_eq!(body["messages"][1]["content"], "source note");
		(200, "application/json".into(), json!({
			"model":"configured-model",
			"choices":[{"message":{"role":"assistant","content":"{\"summary\":\"saved\"}"}}],
			"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}
		}).to_string())
	}).await;
	let (data, result) = ai(vec![provider(&server, "compatible-fixture", ApiStyle::ChatCompletions)])
		.generate_structured(
			TextInput::new("summarize", "source note"),
			StructuredSchema { name: "note".into(), schema: json!({
				"type":"object","properties":{"summary":{"type":"string"}},"required":["summary"],"additionalProperties":false
			}) },
			CallContext::default(),
		).await.unwrap();
	assert_eq!(data["summary"], "saved");
	assert_eq!(result.provider, "compatible-fixture");
	assert_eq!(result.usage.total_tokens, Some(6));
}

/// Sends portable reasoning effort in the field expected by each OpenAI wire API.
#[tokio::test]
async fn reasoning_effort_reaches_both_provider_wire_formats() {
	for style in [ApiStyle::Responses, ApiStyle::ChatCompletions] {
		let server = Server::start(move |request| {
			let (_, payload) = request.split_once("\r\n\r\n").unwrap();
			let body: Value = serde_json::from_str(payload).unwrap();
			let response = match style {
				ApiStyle::Responses => {
					assert!(request.starts_with("POST /v1/responses "));
					assert_eq!(body["reasoning"], json!({"effort": "low"}));
					assert!(body.get("reasoning_effort").is_none());
					completion("reviewed")
				}
				ApiStyle::ChatCompletions => {
					assert!(request.starts_with("POST /v1/chat/completions "));
					assert_eq!(body["reasoning_effort"], "low");
					assert!(body.get("reasoning").is_none());
					json!({"choices": [{"message": {"content": "reviewed"}}]})
				}
			};
			(200, "application/json".into(), response.to_string())
		})
		.await;
		let ai = ai(vec![provider(&server, "openai", style)]);
		let mut request = ProviderRequest::text(TextInput::new("review", "note"));
		request.reasoning_effort = Some(ReasoningEffort::Low);
		let execution = ai.execute(request, CallContext::default()).await.unwrap();
		assert_eq!(execution.response.text, "reviewed");
	}
}

/// Validates structured output locally and keeps malformed output failures isolated to that request.
#[tokio::test]
async fn structured_output_rejects_wrong_shape_without_blocking_siblings() {
	let count = Arc::new(AtomicUsize::new(0));
	let calls = count.clone();
	let server = Server::start(move |_| {
		let call = calls.fetch_add(1, Ordering::SeqCst);
		(
			200,
			"application/json".into(),
			completion(if call == 0 {
				"{\"wrong\":true}"
			} else {
				"available"
			})
			.to_string(),
		)
	})
	.await;
	let ai = ai(vec![provider(&server, "openai", ApiStyle::Responses)]);
	let schema = StructuredSchema {
		name: "answer".into(),
		schema: json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false}),
	};
	assert_eq!(
		ai.generate_structured(
			TextInput::new("extract", "note"),
			schema,
			CallContext::default()
		)
		.await
		.unwrap_err()
		.kind,
		ErrorKind::InvalidOutput
	);
	assert_eq!(
		ai.generate_text(TextInput::new("", "other"), CallContext::default())
			.await
			.unwrap()
			.text,
		"available"
	);
	assert_eq!(count.load(Ordering::SeqCst), 2);
}
/// Fallback preserves provider-specific model defaults and excludes request/authentication errors.
#[tokio::test]
async fn quota_falls_back_but_authentication_does_not() {
	let first = Server::start(|_| {
		(
			429,
			"application/json".into(),
			json!({"error":{"code":"insufficient_quota"}}).to_string(),
		)
	})
	.await;
	let count = Arc::new(AtomicUsize::new(0));
	let calls = count.clone();
	let second = Server::start(move |_| {
		calls.fetch_add(1, Ordering::SeqCst);
		(
			200,
			"application/json".into(),
			completion("fallback").to_string(),
		)
	})
	.await;
	let result = ai(vec![
		provider(&first, "openai", ApiStyle::Responses),
		provider(&second, "openrouter", ApiStyle::Responses),
	])
	.generate_text(TextInput::new("", "note"), CallContext::default())
	.await
	.unwrap();
	assert_eq!(result.provider, "openrouter");
	assert_eq!(result.text, "fallback");
	let denied = Server::start(|_| {
		(
			401,
			"application/json".into(),
			json!({"error":{"message":"secret credential diagnostic"}}).to_string(),
		)
	})
	.await;
	let error = ai(vec![
		provider(&denied, "denied", ApiStyle::Responses),
		provider(&second, "backup", ApiStyle::Responses),
	])
	.generate_text(TextInput::new("", "note"), CallContext::default())
	.await
	.unwrap_err();
	assert_eq!(error.kind, ErrorKind::Request);
	assert!(!error.to_string().contains("secret"));
	assert_eq!(count.load(Ordering::SeqCst), 1);
}
/// Chat-completion tools execute once and their original call IDs/results enter the next turn.
#[tokio::test]
async fn agent_executes_tool_and_continues_with_exact_result() {
	let calls = Arc::new(AtomicUsize::new(0));
	let observed = calls.clone();
	let server=Server::start(move|request|{let call=observed.fetch_add(1,Ordering::SeqCst);let body:Value=serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();if call==0{assert_eq!(body["tools"][0]["function"]["name"],"uppercase");(200,"application/json".into(),json!({"model":"test-model","choices":[{"finish_reason":"tool_calls","message":{"content":null,"tool_calls":[{"id":"call-1","type":"function","function":{"name":"uppercase","arguments":"{\"text\":\"hello\"}"}}]}}]}).to_string())}else{assert!(body["messages"].as_array().unwrap().iter().any(|item|item["role"]=="tool"&&item["tool_call_id"]=="call-1"&&item["content"]=="\"HELLO\""));(200,"application/json".into(),json!({"model":"test-model","choices":[{"finish_reason":"stop","message":{"content":"HELLO"}}]}).to_string())}}).await;
	let executions = Arc::new(AtomicUsize::new(0));
	let tool = Uppercase(executions.clone());
	let agent = Agent::new(
		ai(vec![provider(&server, "groq", ApiStyle::ChatCompletions)]),
		"help",
		"Use tools",
		vec![Arc::new(tool)],
		AgentOptions::default(),
	)
	.unwrap();
	let result = agent.run("hello", CallContext::default()).await.unwrap();
	assert_eq!(result.text, "HELLO");
	assert_eq!(result.turns, 2);
	assert_eq!(executions.load(Ordering::SeqCst), 1);
}
/// Application-owned synthetic external tool used to exercise the actual agent executor.
struct Uppercase(Arc<AtomicUsize>);
impl Tool for Uppercase {
	/// Declares a strict input schema matching the operation's actual contract.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "uppercase".into(),
			description: "Uppercase text".into(),
			parameters: json!({"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}),
		}
	}
	/// Executes one counted operation and returns a bounded serializable result.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			self.0.fetch_add(1, Ordering::SeqCst);
			Ok(arguments["text"].as_str().unwrap().to_uppercase().into())
		})
	}
}
/// Embeddings and images use real HTTP and reject untrusted response shapes.
#[tokio::test]
async fn embeddings_and_images_return_validated_provider_bytes() {
	const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGOQiVj1HwAD0AIeHL5oNgAAAABJRU5ErkJggg==";
	let server=Server::start(|request|if request.starts_with("POST /v1/embeddings "){(200,"application/json".into(),json!({"model":"embedding-test","data":[{"embedding":[0.25,-1.5,2]}],"usage":{"input_tokens":3}}).to_string())}else{(200,"application/json".into(),json!({"data":[{"b64_json":PNG}]}).to_string())}).await;
	let settles = Arc::new(AtomicUsize::new(0));
	let ai = Ai::new(AiOptions {
		providers: vec![provider(&server, "openai", ApiStyle::Responses)],
		budget: Some(Arc::new(Budget {
			settles: settles.clone(),
		})),
		..AiOptions::default()
	})
	.unwrap();
	let embedding = ai
		.generate_embedding("note", "embedding-test", CallContext::default())
		.await
		.unwrap();
	assert_eq!(embedding.vector, vec![0.25, -1.5, 2.0]);
	let image = ai
		.generate_image(
			&ImageInput {
				model: "image-test".into(),
				prompt: "note".into(),
				size: None,
				quality: None,
				output_format: "png".into(),
			},
			CallContext::default(),
		)
		.await
		.unwrap();
	assert!(ModelImage::matches_signature("image/png", &image.bytes));
	assert_eq!(settles.load(Ordering::SeqCst), 2);
}
/// Fragmented SSE supports UTF-8 and all newline conventions while requiring complete EOF.
#[test]
fn sse_framing_handles_fragments_and_rejects_incomplete_or_invalid_input() {
	let data = "data: {\r\ndata: \"value\":\"☃\"}\r\n\r\n";
	let mut decoder = http::SseDecoder::default();
	let mut events = vec![];
	for byte in data.as_bytes() {
		events.extend(decoder.push(&[*byte]).unwrap());
	}
	decoder.finish().unwrap();
	assert_eq!(events, vec!["{\n\"value\":\"☃\"}"]);
	let mut partial = http::SseDecoder::default();
	partial.push(b"data: incomplete").unwrap();
	assert!(partial.finish().is_err());
	let mut invalid = http::SseDecoder::default();
	assert!(invalid.push(b"data: \xff\n\n").is_err());
	let mut oversized = http::SseDecoder::default();
	assert!(oversized.push(&vec![b'x'; 1_048_577]).is_err());
}
/// Stream output prevents paid fallback/retry after a broken current response.
#[tokio::test]
async fn partial_stream_output_vetoes_retry_and_failover() {
	let calls = Arc::new(AtomicUsize::new(0));
	let observed = calls.clone();
	let server = Server::start(move |_| {
		observed.fetch_add(1, Ordering::SeqCst);
		(
			200,
			"text/event-stream".into(),
			"data: {\"type\":\"response.output_text.delta\",\"delta\":\"paid partial\"}\n\n".into(),
		)
	})
	.await;
	let backup = Server::start(|_| panic!("must not replay a partial stream")).await;
	let ai = Ai::new(AiOptions {
		providers: vec![
			provider(&server, "first", ApiStyle::Responses),
			provider(&backup, "backup", ApiStyle::Responses),
		],
		max_retries: 2,
		retry_base_delay: Duration::from_millis(1),
		..AiOptions::default()
	})
	.unwrap();
	let mut request = ProviderRequest::text(TextInput::new("", "note"));
	request.stream = true;
	let error = ai
		.execute(request, CallContext::default())
		.await
		.err()
		.unwrap();
	assert_eq!(error.kind, ErrorKind::InvalidOutput);
	assert_eq!(calls.load(Ordering::SeqCst), 1);
}
/// A synthetic external provider exposes active-call concurrency and cancellation to service tests.
struct WaitingProvider {
	active: Arc<AtomicUsize>,
	maximum: Arc<AtomicUsize>,
	calls: Arc<AtomicUsize>,
}
impl Provider for WaitingProvider {
	/// Uses a stable synthetic identity distinct from live provider configuration.
	fn id(&self) -> &str {
		"waiting"
	}
	/// Uses a synthetic model whose behavior is entirely owned by the test.
	fn model(&self) -> &str {
		"synthetic"
	}
	/// Simulates external latency while retaining a drop guard for cancellation assertions.
	fn complete<'a>(
		&'a self,
		_request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			self.calls.fetch_add(1, Ordering::SeqCst);
			let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
			self.maximum.fetch_max(active, Ordering::SeqCst);
			let _guard = ActiveGuard(self.active.clone());
			tokio::time::sleep(Duration::from_millis(30)).await;
			Ok(ProviderResponse {
				hosted_calls:vec![],citations:vec![],file_citations:vec![],text: "done".into(),
				tool_calls: vec![],
				model: "synthetic".into(),
				usage: TokenUsage::default(),
				provider_response_id: None,
			})
		})
	}
	/// Simulates the auxiliary provider boundary long enough to exercise its timeout accounting.
	fn embedding<'a>(
		&'a self,
		_text: &'a str,
		model: &'a str,
		_context: &'a CallContext,
	) -> AiFuture<'a, EmbeddingResult> {
		Box::pin(async move {
			tokio::time::sleep(Duration::from_millis(30)).await;
			Ok(EmbeddingResult {
				vector: vec![1.0],
				model: model.into(),
				usage: TokenUsage::default(),
			})
		})
	}
}
/// Releases external-provider resource accounting when its async request future is dropped.
struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
	/// Counts cancellation and normal completion identically for actual live work bounds.
	fn drop(&mut self) {
		self.0.fetch_sub(1, Ordering::SeqCst);
	}
}
/// Async concurrency is bounded and cancellation is sticky without poisoning unrelated calls.
#[tokio::test]
async fn concurrency_and_cancellation_preserve_sibling_work() {
	let active = Arc::new(AtomicUsize::new(0));
	let maximum = Arc::new(AtomicUsize::new(0));
	let calls = Arc::new(AtomicUsize::new(0));
	let ai = Arc::new(
		Ai::new(AiOptions {
			providers: vec![Arc::new(WaitingProvider {
				active: active.clone(),
				maximum: maximum.clone(),
				calls: calls.clone(),
			})],
			max_concurrent: 2,
			..AiOptions::default()
		})
		.unwrap(),
	);
	let mut tasks = vec![];
	for _ in 0..8 {
		let ai = ai.clone();
		tasks.push(tokio::spawn(async move {
			ai.generate_text(TextInput::new("", "note"), CallContext::default())
				.await
				.unwrap()
		}));
	}
	for task in tasks {
		task.await.unwrap();
	}
	assert_eq!(maximum.load(Ordering::SeqCst), 2);
	assert_eq!(active.load(Ordering::SeqCst), 0);
	let context = CallContext::default();
	context.cancellation.cancel();
	let error = ai
		.generate_text(TextInput::new("", "cancelled"), context)
		.await
		.unwrap_err();
	assert_eq!(error.kind, ErrorKind::Cancelled);
	assert_eq!(calls.load(Ordering::SeqCst), 8);
	assert!(ai
		.generate_text(TextInput::new("", "independent"), CallContext::default())
		.await
		.is_ok());
}
/// An app budget fixture limits output and deliberately fails bookkeeping after paid success.
struct Budget {
	settles: Arc<AtomicUsize>,
}
impl ProviderBudget for Budget {
	/// Reserves independently for every real attempt.
	fn reserve<'a>(
		&'a self,
		_provider: &'a str,
		_request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn BudgetHold>>> {
		Box::pin(async move {
			Ok(Some(
				Arc::new(Hold(self.settles.clone())) as Arc<dyn BudgetHold>
			))
		})
	}
}
/// Durable external-budget adapter fixture; its failed settlement cannot erase provider output.
struct Hold(Arc<AtomicUsize>);
impl BudgetHold for Hold {
	/// Applies a smaller wire output cap before the provider dispatches.
	fn max_output_tokens(&self) -> Option<u32> {
		Some(12)
	}
	/// Retains a pending hold when its simulated ledger is temporarily unavailable.
	fn settle<'a>(&'a self, outcome: &'a BudgetOutcome) -> AiFuture<'a, ()> {
		Box::pin(async move {
			assert!(!outcome.uncertain);
			assert!(outcome.response.is_some());
			self.0.fetch_add(1, Ordering::SeqCst);
			Err(AiError::new(ErrorKind::Persistence, "ledger unavailable"))
		})
	}
}
/// Settlement failures preserve successful output and never create another paid request.
#[tokio::test]
async fn budget_failure_does_not_replay_paid_result() {
	let calls = Arc::new(AtomicUsize::new(0));
	let observed = calls.clone();
	let server = Server::start(move |request| {
		observed.fetch_add(1, Ordering::SeqCst);
		let body: Value = serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
		assert_eq!(body["max_output_tokens"], 12);
		(
			200,
			"application/json".into(),
			completion("paid output").to_string(),
		)
	})
	.await;
	let settles = Arc::new(AtomicUsize::new(0));
	let ai = Ai::new(AiOptions {
		providers: vec![provider(&server, "openai", ApiStyle::Responses)],
		budget: Some(Arc::new(Budget {
			settles: settles.clone(),
		})),
		max_retries: 2,
		..AiOptions::default()
	})
	.unwrap();
	assert_eq!(
		ai.generate_text(TextInput::new("", "note"), CallContext::default())
			.await
			.unwrap()
			.text,
		"paid output"
	);
	assert_eq!(calls.load(Ordering::SeqCst), 1);
	assert_eq!(settles.load(Ordering::SeqCst), 1);
}

/// Full Responses SSE accepts explicit null errors and requires a terminal response plus clean EOF.
#[tokio::test]
async fn responses_stream_completes_with_fragmented_unicode_and_null_error() {
	let terminal = json!({"type":"response.completed","response":{"status":"completed","error":null,"model":"stream-model","output_text":"snow ☃","usage":{"input_tokens":2,"output_tokens":3}}});
	let body = format!(
		"data: {{\"type\":\"response.output_text.delta\",\"delta\":\"snow ☃\"}}\r\n\r\ndata: {terminal}\r\n\r\n"
	);
	let server = Server::start(move |_| (200, "text/event-stream".into(), body.clone())).await;
	let ai = ai(vec![provider(&server, "openai", ApiStyle::Responses)]);
	let mut request = ProviderRequest::text(TextInput::new("", "snow"));
	request.stream = true;
	let response = ai.execute(request, CallContext::default()).await.unwrap();
	assert_eq!(response.response.text, "snow ☃");
	assert_eq!(response.response.model, "stream-model");
}

/// Retains encrypted reasoning and compaction from the complete Responses event outside public output.
#[tokio::test]
async fn responses_stream_retains_private_compaction_items() {
	use super::compaction::CompactionCall;

	let checkpoint = json!({"type":"compaction","id":"cmp_stream","encrypted_content":"synthetic-prefix"});
	let reasoning = json!({"type":"reasoning","id":"rs_stream","summary":[],"encrypted_content":"synthetic-reasoning"});
	let terminal = json!({"type":"response.completed","response":{"status":"completed","model":"configured-model","output":[
		checkpoint.clone(),reasoning.clone(),{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Ready."}]}
	]}});
	let wire = format!("data: {{\"type\":\"response.output_text.delta\",\"delta\":\"Ready.\"}}\n\ndata: {terminal}\n\n");
	let server = Server::start(move |_| (200, "text/event-stream".into(), wire.clone())).await;
	let service = ai(vec![provider(&server, "openai", ApiStyle::Responses)]);
	let (target, _) = service.compaction_target(None, None).unwrap().unwrap();
	let native = Arc::new(CompactionCall::new(target, Some(12_000), None, &[]));
	let mut request = ProviderRequest::text(TextInput::new("", "Continue."));
	request.stream = true;
	let execution = service.execute(request, CallContext {model_compaction: Some(Arc::clone(&native)), ..Default::default()}).await.unwrap();
	assert_eq!(execution.response.text, "Ready.");
	let observed = native.take().unwrap();
	assert_eq!(observed.checkpoint.unwrap().item, checkpoint);
	assert_eq!(observed.output[0], reasoning);
	assert!(!serde_json::to_string(&execution.response).unwrap().contains("synthetic-"));
}

/// Records budget outcomes independently from provider success for cancellation/timeout assertions.
struct RecordingBudget(Arc<Mutex<Vec<BudgetOutcome>>>, bool);
impl ProviderBudget for RecordingBudget {
	/// Optionally cancels immediately after creating a hold, proving no HTTP dispatch occurs.
	fn reserve<'a>(
		&'a self,
		_provider: &'a str,
		_request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn BudgetHold>>> {
		Box::pin(async move {
			if self.1 {
				context.cancellation.cancel();
			}
			Ok(Some(
				Arc::new(RecordingHold(self.0.clone())) as Arc<dyn BudgetHold>
			))
		})
	}
}
/// Retains outcome observations without inventing usage when no provider response was received.
struct RecordingHold(Arc<Mutex<Vec<BudgetOutcome>>>);
impl BudgetHold for RecordingHold {
	/// Records exactly one settlement for each returned hold.
	fn settle<'a>(&'a self, outcome: &'a BudgetOutcome) -> AiFuture<'a, ()> {
		Box::pin(async move {
			self.0.lock().unwrap().push(outcome.clone());
			Ok(())
		})
	}
}
/// Cancellation before dispatch releases confirmed-unused holds rather than retaining uncertain spend.
#[tokio::test]
async fn cancellation_after_reservation_settles_without_provider_dispatch() {
	let outcomes = Arc::new(Mutex::new(vec![]));
	let calls = Arc::new(AtomicUsize::new(0));
	let ai = Ai::new(AiOptions {
		providers: vec![Arc::new(WaitingProvider {
			active: Arc::new(AtomicUsize::new(0)),
			maximum: Arc::new(AtomicUsize::new(0)),
			calls: calls.clone(),
		})],
		budget: Some(Arc::new(RecordingBudget(outcomes.clone(), true))),
		..AiOptions::default()
	})
	.unwrap();
	let error = ai
		.generate_text(TextInput::new("", "cancel"), CallContext::default())
		.await
		.unwrap_err();
	assert_eq!(error.kind, ErrorKind::Cancelled);
	assert_eq!(calls.load(Ordering::SeqCst), 0);
	let saved = outcomes.lock().unwrap();
	assert_eq!(saved.len(), 1);
	assert!(!saved[0].uncertain);
}

/// Auxiliary API timeouts still settle their observed uncertainty exactly once.
#[tokio::test]
async fn embedding_timeout_preserves_uncertain_budget_settlement() {
	let outcomes = Arc::new(Mutex::new(vec![]));
	let ai = Ai::new(AiOptions {
		providers: vec![Arc::new(WaitingProvider {
			active: Arc::new(AtomicUsize::new(0)),
			maximum: Arc::new(AtomicUsize::new(0)),
			calls: Arc::new(AtomicUsize::new(0)),
		})],
		timeout: Duration::from_millis(1),
		budget: Some(Arc::new(RecordingBudget(outcomes.clone(), false))),
		..AiOptions::default()
	})
	.unwrap();
	let error = ai
		.generate_embedding("text", "embedding", CallContext::default())
		.await
		.unwrap_err();
	assert_eq!(error.kind, ErrorKind::Timeout);
	let saved = outcomes.lock().unwrap();
	assert_eq!(saved.len(), 1);
	assert!(saved[0].uncertain);
}

#[path = "pricing.rs"]
mod pricing_tests;

#[path="vision.rs"]
mod vision_tests;

#[path = "documents.rs"]
mod document_tests;
/// Verifies pin precedence, eligible accounts and independent default selection.
#[test]
fn provider_selection_uses_pins_without_mutating_defaults() {
	let openai = HttpProvider::named(
		"openai", Some("openai-default".into()), "https://primary.example.test/v1".into(), "fixture-key".into(),
	).unwrap();
	let openrouter = HttpProvider::named(
		"openrouter", None, "https://backup.example.test/v1".into(), "fixture-key".into(),
	).unwrap();
	let ai = Ai::new(AiOptions {
		providers: vec![Arc::new(openai), Arc::new(openrouter)],
		provider_selection: Some(vec![ProviderChoice::named("openai"), ProviderChoice::named("openrouter")]),
		..Default::default()
	}).unwrap();
	let pins = vec![
		ProviderChoice { provider: "deepseek".into(), model: Some("unconfigured-model".into()) },
		ProviderChoice { provider: "openrouter".into(), model: Some("pinned-backup".into()) },
		ProviderChoice { provider: "openai".into(), model: Some("pinned-openai".into()) },
	];
	assert_eq!(ai.provider_targets_for(Some(&pins), Some("call-model")).unwrap(), vec![
		("openrouter".into(), "pinned-backup".into()),
		("openai".into(), "pinned-openai".into()),
	]);
	let target = ai.compaction_target(Some(&pins), Some("call-model")).unwrap().unwrap().0;
	assert_eq!(target.model, "pinned-openai");
	assert_eq!(ai.provider_targets_for(Some(&vec![]), Some("call-model")).unwrap(),
		vec![("openai".into(), "call-model".into())]);
	assert_eq!(ai.provider_targets(None), vec![("openai".into(), "openai-default".into())]);
}

mod agent_skills;
#[cfg(unix)]
mod workspace_skills;

mod commands;
