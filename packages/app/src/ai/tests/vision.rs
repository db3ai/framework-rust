//! Real provider image transport, bounded input and recovered tool attachment contracts.
use super::*;
use crate::ai::compaction::ModelHistory;
use base64::Engine;

/// Counts dependency admissions only after an async yield, exposing sibling work lost by an early Waiting return.
struct SiblingWaitingTool {
	admitted: Arc<AtomicUsize>,
	recovered: Arc<AtomicUsize>,
}
impl Tool for SiblingWaitingTool {
	/// Declares one bounded independent child admission rather than a provider-controlled executable action.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "dependency".into(),
			description: "Admit an independent native child".into(),
			parameters: json!({"type":"object","additionalProperties":false,"required":["child"],"properties":{"child":{"type":"integer","minimum":1,"maximum":2}}}),
		}
	}
	/// Yields one child so a quicker sibling reports Waiting first; both must still complete their admission.
	fn execute<'a>(&'a self, input: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			if input["child"] == 1 {
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
			self.admitted.fetch_add(1, Ordering::SeqCst);
			Err(AiError::new(
				ErrorKind::Waiting,
				"The admitted child is pending.",
			))
		})
	}
	/// Inspects every unresolved sibling without replaying execution or asking the model for another paid turn.
	fn recover<'a>(&'a self, _input: Value, _context: ToolContext) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move {
			self.recovered.fetch_add(1, Ordering::SeqCst);
			Err(AiError::new(
				ErrorKind::Waiting,
				"The original child is pending.",
			))
		})
	}
}

/// Supplies only initial model choices; dependent child work must not require another provider turn.
struct SiblingWaitingProvider(Arc<AtomicUsize>);
impl Provider for SiblingWaitingProvider {
	/// Identifies the synthetic test-owned provider.
	fn id(&self) -> &str {
		"waiting-siblings"
	}
	/// Pins an explicit local model without credentials or live defaults.
	fn model(&self) -> &str {
		"test-model"
	}
	/// Requests two independent child admissions in the same actual agent turn.
	fn complete<'a>(
		&'a self,
		_request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			self.0.fetch_add(1, Ordering::SeqCst);
			Ok(ProviderResponse {
				hosted_calls: vec![],
				citations: vec![],
				file_citations: vec![],
				text: String::new(),
				tool_calls: (1..=2)
					.map(|child| ToolCall {
						id: format!("child-{child}"),
						name: "dependency".into(),
						arguments: json!({"child":child}),
					})
					.collect(),
				model: self.model().into(),
				provider_response_id: None,
				usage: TokenUsage::default(),
			})
		})
	}
}

/// A dependency wait leaves calls unresolved but admits and recovers every sibling, allowing multiple machines to process their jobs together.
#[tokio::test]
async fn dependency_wait_admits_and_recovers_all_siblings_without_another_model_turn() {
	let admitted = Arc::new(AtomicUsize::new(0));
	let recovered = Arc::new(AtomicUsize::new(0));
	let calls = Arc::new(AtomicUsize::new(0));
	let tool = Arc::new(SiblingWaitingTool {
		admitted: admitted.clone(),
		recovered: recovered.clone(),
	});
	let agent = Agent::new(
		ai(vec![Arc::new(SiblingWaitingProvider(calls.clone()))]),
		"siblings",
		"Admit both independent children",
		vec![tool],
		AgentOptions {
			max_parallel_tools: 2,
			..Default::default()
		},
	)
	.unwrap();
	assert_eq!(
		agent
			.run("Run both children", CallContext::default())
			.await
			.unwrap_err()
			.kind,
		ErrorKind::Waiting
	);
	assert_eq!(
		admitted.load(Ordering::SeqCst),
		2,
		"a fast dependency must not drop a slower sibling's admission"
	);
	let history = (1..=2)
		.map(|child| InputItem::ToolCall {
			id: format!("child-{child}"),
			name: "dependency".into(),
			arguments: json!({"child":child}),
		})
		.collect();
	assert_eq!(
		agent
			.execute_run(ModelHistory {plain: history, ..ModelHistory::default()}, CallContext::default(), None)
			.await
			.err()
			.expect("the recovered tool still needs its child")
			.kind,
		ErrorKind::Waiting
	);
	assert_eq!(recovered.load(Ordering::SeqCst), 2);
	assert_eq!(admitted.load(Ordering::SeqCst), 2);
	assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// One source-shaped optional tool proves strict provider sentinels become ordinary omissions before actual execution or recovery.
struct OptionalTool {
	executions: Arc<AtomicUsize>,
	recoveries: Arc<AtomicUsize>,
}
impl Tool for OptionalTool {
	/// Preserves optional defaults and explicit nullable values across nested records and arrays.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "optional".into(),
			description: "Read bounded optional evidence".into(),
			parameters: json!({"type":"object","additionalProperties":false,"properties":{"query":{"type":"string"},"limit":{"type":"integer","minimum":1},"nullable":{"type":["string","null"]},"nested":{"type":"object","additionalProperties":false,"required":["name"],"properties":{"name":{"type":"string"},"extra":{"type":"string"}}},"rows":{"type":"array","items":{"type":"object","additionalProperties":false,"required":["name"],"properties":{"name":{"type":"string"},"extra":{"type":"string"}}}}},"required":["query","nullable","nested","rows"]}),
		}
	}
	/// Checks actual invocation arguments rather than assuming a valid provider schema implies local default semantics.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			self.executions.fetch_add(1, Ordering::SeqCst);
			assert_eq!(
				arguments,
				json!({"query":"native","nullable":null,"nested":{"name":"root"},"rows":[{"name":"child"}]})
			);
			Ok(json!({"saved":true}))
		})
	}
	/// Proves interrupted recovery receives the same normalized immutable effect parameters without repeating execution.
	fn recover<'a>(
		&'a self,
		arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move {
			self.recoveries.fetch_add(1, Ordering::SeqCst);
			assert_eq!(
				arguments,
				json!({"query":"native","nullable":null,"nested":{"name":"root"},"rows":[{"name":"child"}]})
			);
			Ok(Some(json!({"saved":true})))
		})
	}
}

/// Both actual HTTP APIs receive valid strict nullable schemas, and the agent executes original optional defaults without losing explicit nulls.
#[tokio::test]
async fn strict_optional_schemas_work_over_http_and_recover_original_arguments() {
	for style in [ApiStyle::Responses, ApiStyle::ChatCompletions] {
		let calls = Arc::new(AtomicUsize::new(0));
		let observed = calls.clone();
		let server=Server::start(move|request|{
			let body:Value=serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
			let function=match style{ApiStyle::Responses=>&body["tools"][0],ApiStyle::ChatCompletions=>&body["tools"][0]["function"]};assert_eq!(function["strict"],true);
			let schema=&function["parameters"];assert_eq!(schema["required"].as_array().unwrap().len(),5);let arguments=json!({"query":"native","limit":null,"nullable":null,"nested":{"name":"root","extra":null},"rows":[{"name":"child","extra":null}]});assert!(jsonschema::validator_for(schema).unwrap().is_valid(&arguments),"{schema}");
			let response=if observed.fetch_add(1,Ordering::SeqCst)==0{match style{ApiStyle::Responses=>json!({"model":"test-model","output":[{"type":"function_call","call_id":"optional-call","name":"optional","arguments":arguments.to_string()}]}),ApiStyle::ChatCompletions=>json!({"model":"test-model","choices":[{"finish_reason":"tool_calls","message":{"tool_calls":[{"id":"optional-call","type":"function","function":{"name":"optional","arguments":arguments.to_string()}}]}}]})}}else{match style{ApiStyle::Responses=>completion("saved optional evidence"),ApiStyle::ChatCompletions=>json!({"model":"test-model","choices":[{"finish_reason":"stop","message":{"content":"saved optional evidence"}}]})}};
			(200,"application/json".into(),response.to_string())
		}).await;
		let executions = Arc::new(AtomicUsize::new(0));
		let recoveries = Arc::new(AtomicUsize::new(0));
		let tool = Arc::new(OptionalTool {
			executions: executions.clone(),
			recoveries: recoveries.clone(),
		});
		let service = ai(vec![provider(&server, "fixture", style)]);
		let agent = Agent::new(
			service,
			"optional-agent",
			"Read optional evidence",
			vec![tool],
			AgentOptions::default(),
		)
		.unwrap();
		assert_eq!(
			agent
				.run("native", CallContext::default())
				.await
				.unwrap()
				.text,
			"saved optional evidence"
		);
		assert_eq!(executions.load(Ordering::SeqCst), 1);
		let history = vec![InputItem::ToolCall {
			id: "interrupted-optional".into(),
			name: "optional".into(),
			arguments: json!({"query":"native","limit":null,"nullable":null,"nested":{"name":"root","extra":null},"rows":[{"name":"child","extra":null}]}),
		}];
		agent
			.execute_run(ModelHistory {plain: history, ..ModelHistory::default()}, CallContext::default(), None)
			.await
			.unwrap();
		assert_eq!(recoveries.load(Ordering::SeqCst), 1);
		assert_eq!(executions.load(Ordering::SeqCst), 1);
		assert_eq!(calls.load(Ordering::SeqCst), 3);
	}
}

/// Returns a minimal raster signature without depending on image decoding at the provider boundary.
fn png() -> Vec<u8> {
	b"\x89PNG\r\n\x1a\nsynthetic-private-image-bytes".to_vec()
}

/// Creates one validated private attachment with an explicit visual detail request.
fn image() -> ModelImage {
	ModelImage::new("image/png", png(), ImageDetail::High).unwrap()
}

/// Audit serialization retains identity metadata while excluding private bytes, and cannot be used as a model attachment replay.
#[test]
fn image_audit_is_private_and_resource_limits_are_aggregate() {
	let item = InputItem::Image {
		source: ModelImageSource::ToolCall {
			id: "capture-one".into(),
		},
		image: image(),
	};
	let serialized = serde_json::to_string(&item).unwrap();
	assert!(serialized.contains("sha256"));
	assert!(!serialized.contains("synthetic-private"));
	assert!(!serialized.contains(&base64::engine::general_purpose::STANDARD.encode(png())));
	let restored: InputItem = serde_json::from_str(&serialized).unwrap();
	let mut request = ProviderRequest::text(TextInput::new("inspect", "capture"));
	request.input.push(restored);
	assert_eq!(request.validate_images().unwrap_err().kind, ErrorKind::Tool);
	request.input = vec![item; 17];
	assert_eq!(
		request.validate_images().unwrap_err().kind,
		ErrorKind::Request
	);
	let mut bytes = png();
	bytes.resize(6 * 1024 * 1024, 0);
	let large = ModelImage::new("image/png", bytes, ImageDetail::Low).unwrap();
	request.input = vec![
		InputItem::Image {
			source: ModelImageSource::ToolCall {
				id: "capture-large".into()
			},
			image: large
		};
		7
	];
	assert_eq!(
		request.validate_images().unwrap_err().kind,
		ErrorKind::Request
	);
	let mut invalid = image();
	invalid.media_type = "image/jpeg".into();
	assert!(invalid.validate().is_err());
	assert!(ModelImage::new("image/svg+xml", b"<svg/>".to_vec(), ImageDetail::High).is_err());
}

/// Sends actual image bytes to both supported HTTP APIs while preserving model-visible image detail.
#[tokio::test]
async fn responses_and_chat_send_real_model_image_payloads() {
	for style in [ApiStyle::Responses, ApiStyle::ChatCompletions] {
		let server=Server::start(move|request|{
			let body:Value=serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
			let (tool, user, text_type) = match style {
				ApiStyle::Responses => (&body["input"][1], &body["input"][2], "input_text"),
				ApiStyle::ChatCompletions => (&body["messages"][2], &body["messages"][3], "text"),
			};
			assert_eq!(user["role"], "user");
			assert_eq!(user["content"][0], json!({"type":text_type,"text":"Compare this screenshot."}));
			for part in [&tool["content"][0], &user["content"][1]] {
				let url = match style {
					ApiStyle::Responses => {
						assert_eq!(part["type"], "input_image");
						assert_eq!(part["detail"], "high");
						part["image_url"].as_str().unwrap()
					}
					ApiStyle::ChatCompletions => {
						assert_eq!(part["type"], "image_url");
						assert_eq!(part["image_url"]["detail"], "high");
						part["image_url"]["url"].as_str().unwrap()
					}
				};
				let encoded = url.strip_prefix("data:image/png;base64,").unwrap();
				assert_eq!(base64::engine::general_purpose::STANDARD.decode(encoded).unwrap(), png());
			}
			let response=match style{ApiStyle::Responses=>completion("visible screenshot"),ApiStyle::ChatCompletions=>json!({"model":"test-model","choices":[{"finish_reason":"stop","message":{"content":"visible screenshot"}}]})};
			(200,"application/json".into(),response.to_string())
		}).await;
		let mut request = ProviderRequest::text(TextInput::new("inspect", "capture"));
		request.input.push(InputItem::Image {
			source: ModelImageSource::ToolCall {
				id: "capture-one".into(),
			},
			image: image(),
		});
		let id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
		let user = InputItem::UserFiles {
			content: "Compare this screenshot.".into(),
			files: vec![id.into()],
			images: vec![image()],
			documents: Vec::new(),
		};
		let audit = serde_json::to_value(&user).unwrap();
		assert_eq!(audit["files"], json!([id]));
		assert!(audit.get("images").is_none());
		request.input.push(user);
		let result = ai(vec![provider(&server, "fixture", style)])
			.execute(request, CallContext::default())
			.await
			.unwrap();
		assert_eq!(result.response.text, "visible screenshot");
	}
}

/// A managed application tool fixture separates its saved public result from its private raster loader.
struct VisionTool {
	executions: Arc<AtomicUsize>,
	hydrations: Arc<AtomicUsize>,
}
impl Tool for VisionTool {
	/// Declares one strict immutable application capability.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "capture".into(),
			description: "Capture a managed screenshot".into(),
			parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
		}
	}
	/// Counts capture effects so recovered results can prove they never repeat capture.
	fn execute<'a>(&'a self, _arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			self.executions.fetch_add(1, Ordering::SeqCst);
			Ok(json!({"mediaId":"managed-screenshot"}))
		})
	}
	/// Loads only the application-owned saved media identity and returns private model-only bytes.
	fn model_attachments<'a>(
		&'a self,
		_arguments: Value,
		result: Value,
		context: ToolContext,
	) -> AiFuture<'a, Vec<ModelAttachment>> {
		Box::pin(async move {
			assert_eq!(context.call_id, "capture-one");
			assert_eq!(result["mediaId"], "managed-screenshot");
			self.hydrations.fetch_add(1, Ordering::SeqCst);
			Ok(vec![ModelAttachment::Image(image())])
		})
	}
}

/// A resumed agent rebuilds real model attachments from completed tool history without repeating its capture effect.
#[tokio::test]
async fn resumed_agent_rehydrates_images_without_replaying_tool_effects() {
	let server = Server::start(|request| {
		let body: Value = serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
		assert_eq!(body["model"], "pinned-visual-model");
		assert_eq!(body["input"][2]["type"], "function_call_output");
		assert_eq!(body["input"][3]["content"][0]["type"], "input_image");
		(
			200,
			"application/json".into(),
			completion("image received after recovery").to_string(),
		)
	})
	.await;
	let executions = Arc::new(AtomicUsize::new(0));
	let hydrations = Arc::new(AtomicUsize::new(0));
	let service = ai(vec![provider(&server, "fixture", ApiStyle::Responses)]);
	let agent = Agent::new(
		service,
		"visual",
		"Inspect real attachments",
		vec![Arc::new(VisionTool {
			executions: executions.clone(),
			hydrations: hydrations.clone(),
		})],
		AgentOptions::default(),
	)
	.unwrap()
	.with_model(Some("pinned-visual-model".into()));
	let history = vec![
		InputItem::Message {
			role: "user".into(),
			content: "inspect".into(),
		},
		InputItem::ToolCall {
			id: "capture-one".into(),
			name: "capture".into(),
			arguments: json!({}),
		},
		InputItem::ToolResult {
			id: "capture-one".into(),
			output: json!({"mediaId":"managed-screenshot"}),
		},
	];
	let result = agent
		.execute_run(ModelHistory {plain: history, ..ModelHistory::default()}, CallContext::default(), None)
		.await
		.unwrap();
	assert_eq!(result.result.text, "image received after recovery");
	assert_eq!(executions.load(Ordering::SeqCst), 0);
	assert_eq!(hydrations.load(Ordering::SeqCst), 1);
}

/// Structured agent requests transmit the actual schema and never regenerate a paid malformed final response.
#[tokio::test]
async fn structured_agent_sends_schema_and_rejects_malformed_final_output() {
	for valid in [true, false] {
		let calls = Arc::new(AtomicUsize::new(0));
		let observed = calls.clone();
		let server = Server::start(move |request| {
			observed.fetch_add(1, Ordering::SeqCst);
			let body: Value =
				serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
			assert_eq!(body["text"]["format"]["name"], "native-final-output");
			assert_eq!(body["text"]["format"]["strict"], true);
			(
				200,
				"application/json".into(),
				completion(if valid {
					"{\"title\":\"Saved final output\"}"
				} else {
					"{\"unexpected\":true}"
				})
				.to_string(),
			)
		})
		.await;
		let schema = StructuredSchema {
			name: "native-final-output".into(),
			schema: json!({"type":"object","required":["title"],"additionalProperties":false,"properties":{"title":{"type":"string","minLength":1}}}),
		};
		let agent = Agent::new(
			ai(vec![provider(&server, "fixture", ApiStyle::Responses)]),
			"structured",
			"Return a final object",
			vec![],
			AgentOptions::default(),
		)
		.unwrap()
		.with_output_schema(schema)
		.unwrap();
		let result = agent.run("Create the object", CallContext::default()).await;
		if valid {
			assert_eq!(
				serde_json::from_str::<Value>(&result.unwrap().text).unwrap()["title"],
				"Saved final output"
			);
		} else {
			assert_eq!(result.unwrap_err().kind, ErrorKind::InvalidOutput);
		}
		assert_eq!(
			calls.load(Ordering::SeqCst),
			1,
			"a malformed paid final response must not be regenerated"
		);
	}
}

/// Hosted search uses its real Responses capability and retains provider actions, measured calls and browser citation offsets.
#[tokio::test]
async fn hosted_search_transport_and_recovered_history_are_not_function_calls() {
	let calls = Arc::new(AtomicUsize::new(0));
	let observed = calls.clone();
	let server=Server::start(move|request|{
		let body:Value=serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();assert_eq!(body["tools"][0]["type"],"web_search");assert_eq!(body["tools"][0]["search_context_size"],"medium");assert_eq!(body["max_tool_calls"],8);assert_eq!(body["include"][0],"web_search_call.action.sources");
		let index=observed.fetch_add(1,Ordering::SeqCst);
		if index==0{(200,"application/json".into(),json!({"status":"completed","model":"test-model","output":[{"type":"web_search_call","id":"ws_actual","status":"completed","action":{"type":"search","query":"native framework interfaces","sources":[{"type":"url","url":"https://example.test/source","title":"Actual source"}]}},{"type":"message","content":[{"type":"output_text","text":"😀 Evidence [1]","annotations":[{"type":"url_citation","url":"https://example.test/source","title":"Actual source","start_index":12,"end_index":15}]}]}]}).to_string())}
		else{assert_eq!(body["input"][1]["type"],"web_search_call");assert_eq!(body["input"][1]["id"],"ws_actual");assert!(body["input"].as_array().unwrap().iter().all(|item|item["type"]!="function_call_output"));(200,"application/json".into(),completion("Reused the actual search evidence.").to_string())}
	}).await;
	let service = ai(vec![provider(&server, "fixture", ApiStyle::Responses)]);
	let tools = vec![HostedTool::WebSearch {
		search_context_size: SearchContextSize::Medium,
		max_calls: 8,
	}];
	let mut request = ProviderRequest::text(TextInput::new(
		"Research with sources",
		"Find framework evidence",
	));
	request.hosted_tools = tools.clone();
	let response = service
		.execute(request, CallContext::default())
		.await
		.unwrap()
		.response;
	assert_eq!(response.hosted_calls.len(), 1);
	assert!(response.tool_calls.is_empty());
	assert_eq!(response.usage.hosted_tools["web_search_call"], 1);
	assert_eq!(response.citations.len(), 1);
	assert_eq!(response.citations[0].start_index, 12);
	assert_eq!(
		response.hosted_calls[0].result()["action"]["sources"][0]["url"],
		"https://example.test/source"
	);
	let agent = Agent::new(
		service,
		"hosted",
		"Use the retained evidence",
		vec![],
		AgentOptions::default(),
	)
	.unwrap()
	.with_hosted_tools(tools)
	.unwrap();
	let history = vec![
		InputItem::Message {
			role: "user".into(),
			content: "Use the retained evidence".into(),
		},
		InputItem::HostedToolCall {
			call: response.hosted_calls[0].clone(),
		},
		InputItem::AttributedMessage {
			role: "assistant".into(),
			content: response.text,
			citations: response.citations,
			file_citations: response.file_citations,
		},
	];
	let result = agent
		.execute_run(ModelHistory {plain: history, ..ModelHistory::default()}, CallContext::default(), None)
		.await
		.unwrap();
	assert_eq!(result.result.text, "Reused the actual search evidence.");
	assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// Unsupported adapters and unbounded hosted allowances fail before any external request rather than silently losing capability.
#[tokio::test]
async fn hosted_search_rejects_unsupported_adapter_and_unbounded_calls() {
	let calls = Arc::new(AtomicUsize::new(0));
	let observed = calls.clone();
	let server = Server::start(move |_| {
		observed.fetch_add(1, Ordering::SeqCst);
		(
			200,
			"application/json".into(),
			completion("unexpected").to_string(),
		)
	})
	.await;
	let service = ai(vec![provider(
		&server,
		"fixture",
		ApiStyle::ChatCompletions,
	)]);
	let mut request = ProviderRequest::text(TextInput::new("Research", "Evidence"));
	request.hosted_tools = vec![HostedTool::WebSearch {
		search_context_size: SearchContextSize::Medium,
		max_calls: 8,
	}];
	assert_eq!(
		service
			.execute(request.clone(), CallContext::default())
			.await
			.err()
			.unwrap()
			.kind,
		ErrorKind::Configuration
	);
	request.hosted_tools = vec![HostedTool::WebSearch {
		search_context_size: SearchContextSize::Medium,
		max_calls: 9,
	}];
	assert_eq!(
		request.validate_images().unwrap_err().kind,
		ErrorKind::Request
	);
	assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// A failed hosted invocation remains measured and missing token/cost evidence stays unknown rather than becoming free usage.
#[tokio::test]
async fn failed_hosted_search_preserves_billable_invocation_without_invented_zero_cost() {
	let server=Server::start(|_|(200,"application/json".into(),json!({"status":"completed","model":"test-model","output":[{"type":"web_search_call","id":"ws_failed","status":"failed","action":{"type":"search","query":"unavailable external source"}},{"type":"message","content":[{"type":"output_text","text":"The search did not complete."}]}]}).to_string())).await;
	let mut request =
		ProviderRequest::text(TextInput::new("Research", "Find an accessible source"));
	request.hosted_tools = vec![HostedTool::WebSearch {
		search_context_size: SearchContextSize::Medium,
		max_calls: 8,
	}];
	let response = ai(vec![provider(&server, "fixture", ApiStyle::Responses)])
		.execute(request, CallContext::default())
		.await
		.unwrap()
		.response;
	assert_eq!(response.usage.hosted_tools["web_search_call"], 1);
	assert!(response.usage.input_tokens.is_none());
	assert!(response.usage.output_tokens.is_none());
	assert!(response.usage.cost_usd.is_none());
	assert_eq!(response.hosted_calls[0].result()["status"], "error");
}

/// Failed provider responses retain normalized private measured usage for financial settlement, without exposing it in browser errors.
#[tokio::test]
async fn rejected_http_response_preserves_private_measured_usage() {
	let server=Server::start(|_|(400,"application/json".into(),json!({"error":{"code":"bad_output","message":"private provider detail"},"usage":{"input_tokens":9,"output_tokens":3,"total_tokens":12}}).to_string())).await;
	let error = ai(vec![provider(&server, "fixture", ApiStyle::Responses)])
		.generate_text(TextInput::new("inspect", "capture"), CallContext::default())
		.await
		.unwrap_err();
	assert_eq!(error.status, Some(400));
	assert_eq!(error.usage.as_ref().unwrap().total_tokens, Some(12));
	let serialized = serde_json::to_string(&error).unwrap();
	assert!(!serialized.contains("input_tokens"));
	assert!(!serialized.contains("private provider detail"));
}
