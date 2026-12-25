//! Real OpenAI-compatible HTTP adapters with bounded JSON and strict SSE completion.

use super::contracts::*;
use super::http_budget::{budget_denied, BudgetFlight, HttpBudgetInput, HttpProviderBudget};
use super::agent_credit_budget::AGENT_CREDIT_BUDGET;
use super::{provider_capacity, provider_rate_limit_snapshot, ContextStatus, ProviderRateLimiter};
use base64::Engine;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[path = "http_documents.rs"]
mod documents;
#[path = "http_inactivity.rs"]
mod inactivity;

/// Encodes only previously validated private raster bytes at the final provider boundary.
fn image_data_url(image: &ModelImage) -> String {
	format!(
		"data:{};base64,{}",
		image.media_type,
		base64::engine::general_purpose::STANDARD.encode(image.bytes())
	)
}

/// Encodes one validated image inside a Responses user message.
fn responses_image_part(image: &ModelImage) -> Value {
	json!({"type":"input_image","image_url":image_data_url(image),"detail":image.detail})
}

/// Preserves the application's text and image order on both provider APIs.
fn ordered_user_content(parts: &[UserInputPart], style: ApiStyle) -> Value {
	let content: Vec<_> = parts.iter().map(|part| match (style, part) {
		(ApiStyle::Responses, UserInputPart::Text(text)) => json!({"type":"input_text","text":text}),
		(ApiStyle::Responses, UserInputPart::Image(image)) => responses_image_part(image),
		(ApiStyle::ChatCompletions, UserInputPart::Text(text)) => json!({"type":"text","text":text}),
		(ApiStyle::ChatCompletions, UserInputPart::Image(image)) => {
			json!({"type":"image_url","image_url":{"url":image_data_url(image),"detail":image.detail}})
		}
	}).collect();
	json!({"role":"user","content":content})
}

/// Pairs a function's durable text with its current-turn picture, if one was produced.
fn responses_tool_output(id: &str, text: String, image: Option<&ModelImage>) -> Value {
	let output = match image {
		Some(image) => json!([{"type":"input_text","text":text}, responses_image_part(image)]),
		None => Value::String(text),
	};
	json!({"type":"function_call_output","call_id":id,"output":output})
}

/// Places each picture label immediately before the image it describes.
fn append_pictures(parts: &mut Vec<Value>, name: &str, pictures: &super::DocumentPictures) {
	for (index, picture) in pictures.images.iter().enumerate() {
		let mut label = format!("Picture {} of {} in {name} (id {})", index + 1, pictures.images.len(), picture.file_id);
		if !picture.alt.is_empty() {
			label.push_str(&format!(", described as \"{}\"", picture.alt));
		}
		let mut place = Vec::new();
		if !picture.before.is_empty() {
			place.push(format!("after \"…{}\"", picture.before));
		}
		if !picture.after.is_empty() {
			place.push(format!("before \"{}…\"", picture.after));
		}
		if !place.is_empty() {
			label.push_str(&format!(", {}", place.join(" and ")));
		}
		parts.push(json!({"type":"input_text","text":format!("{label}:")}));
		parts.push(responses_image_part(&picture.image));
	}
	if !pictures.skipped.is_empty() {
		parts.push(json!({"type":"input_text","text":format!("{name} also has pictures not shown to you: {}.", pictures.skipped.join(", "))}));
	}
}

/// Sends one user message with text and the files authorized for this provider account.
fn user_file_content(
	content: &str,
	images: &[ModelImage],
	documents: &[super::ModelDocument],
	receipts: &BTreeMap<String, Option<documents::Receipt>>,
	style: ApiStyle,
	read_rows: bool,
) -> Value {
	if images.is_empty() && documents.is_empty() {
		return json!({"role":"user","content":content});
	}
	let mut parts = Vec::with_capacity(images.len() + 1 + documents.len() * 2);
	match style {
		ApiStyle::Responses => {
			parts.push(json!({"type":"input_text","text":content}));
			let mut image_index = 0;
			for document in documents {
				let before = document.preceding_images.unwrap_or(images.len()).clamp(image_index, images.len());
				parts.extend(images[image_index..before].iter().map(responses_image_part));
				image_index = before;
				if let Some(Some(receipt)) = receipts.get(&document.file_id) {
					let mut label = format!("Attached file {} (id {}).",document.name,document.file_id);
					if read_rows && crate::media::is_spreadsheet(&document.media_type) {
						label.push_str(" Call read_attached_rows with this id to read any of its rows.");
					}
					parts.push(json!({"type":"input_text","text":label}));
					parts.push(json!({"type":"input_file","file_id":receipt.id}));
					append_pictures(&mut parts, &document.name, &receipt.pictures);
				} else {
					parts.push(json!({"type":"input_text","text":format!("(An attached file, {}, can no longer be shown.)",document.name)}));
				}
			}
			parts.extend(images[image_index..].iter().map(responses_image_part));
		}
		ApiStyle::ChatCompletions => {
			parts.push(json!({"type":"text","text":content}));
			parts.extend(images.iter().map(|image| json!({"type":"image_url","image_url":{"url":image_data_url(image),"detail":image.detail}})));
		}
	}
	json!({"role":"user","content":parts})
}

/// Projects a tool schema without rewriting inputs validated by the callback.
fn provider_function(tool: &ToolDefinition, callback_validated: Option<&BTreeSet<String>>) -> Result<Value, AiError> {
	let strict = !callback_validated.is_some_and(|tools| tools.contains(&tool.name));
	let parameters = if strict { tool.provider_parameters()? } else { tool.parameters.clone() };
	Ok(json!({"name":tool.name,"description":tool.description,"parameters":parameters,"strict":strict}))
}

/// Wire API selected explicitly for a provider connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApiStyle {
	Responses,
	ChatCompletions,
}

/// The default endpoint and transport of a registered compatible provider.
pub struct ProviderEndpoint {
	pub base_url: &'static str,
	pub style: ApiStyle,
}

/// Resolves the same stable provider identities as the TypeScript edition.
pub fn default_provider_endpoint(name: &str) -> Option<ProviderEndpoint> {
	let (base_url, style) = match name {
		"openai" => ("https://api.openai.com/v1", ApiStyle::Responses),
		"openrouter" => ("https://openrouter.ai/api/v1", ApiStyle::Responses),
		"groq" => ("https://api.groq.com/openai/v1", ApiStyle::ChatCompletions),
		"xai" => ("https://api.x.ai/v1", ApiStyle::ChatCompletions),
		"deepseek" => ("https://api.deepseek.com/v1", ApiStyle::ChatCompletions),
		_ => return None,
	};
	Some(ProviderEndpoint { base_url, style })
}
/// TLS-verifying provider connection; credentials deliberately do not implement Debug.
pub struct HttpProvider {
	id: String,
	model: String,
	base_url: String,
	key: String,
	style: ApiStyle,
	client: reqwest::Client,
	inactivity_timeout: Duration,
	max_bytes: usize,
	compact_after: Option<std::num::NonZeroU32>,
	context_windows: BTreeMap<String, NonZeroU32>,
	rate_limiter: Option<ProviderRateLimiter>,
	budget: Option<Arc<dyn HttpProviderBudget>>,
}

/// Couples an HTTP response to its optional app-owned budget until parsing finishes.
struct BudgetedResponse {
	response: reqwest::Response,
	budget: Option<BudgetFlight>,
}

impl HttpProvider {
	/// Configures one trusted endpoint without implicit environment lookups or paid model defaults.
	pub fn new(
		id: impl Into<String>,
		model: impl Into<String>,
		base_url: impl Into<String>,
		api_key: impl Into<String>,
		style: ApiStyle,
	) -> Result<Self, AiError> {
		let model = model.into();
		if model.trim().is_empty() {
			return Err(AiError::new(ErrorKind::Configuration, "AI connection requires a default model"));
		}
		Self::connect(id.into(), model, base_url.into(), api_key.into(), style)
	}

	/// Configures a named provider that can be selected with a pinned model even without an account default.
	pub fn named(
		name: &str, model: Option<String>, base_url: String, api_key: String,
	) -> Result<Self, AiError> {
		let endpoint = default_provider_endpoint(name)
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "AI connection name is unknown"))?;
		Self::connect(name.into(), model.unwrap_or_default(), base_url, api_key, endpoint.style)
	}

	/// Validates the endpoint and constructs a connection without dispatching provider work.
	fn connect(id: String, model: String, base_url: String, key: String, style: ApiStyle) -> Result<Self, AiError> {
		let url = reqwest::Url::parse(&base_url)
			.map_err(|_| AiError::new(ErrorKind::Configuration, "invalid AI provider base URL"))?;
		if id.trim().is_empty()
			|| !model.is_empty() && (model.trim().is_empty() || model.len() > 255)
			|| key.trim().is_empty()
			|| !matches!(url.scheme(), "http" | "https")
			|| !url.username().is_empty()
			|| url.password().is_some()
			|| url.query().is_some()
			|| url.fragment().is_some()
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI connection requires a provider, model, key and trusted HTTP base URL",
			));
		}
		let client = Self::client_with_roots(Vec::new())?;
		Ok(Self {
			id,
			model,
			base_url: base_url.trim_end_matches('/').into(),
			key,
			style,
			client,
			inactivity_timeout: inactivity::DEFAULT_PROVIDER_INACTIVITY_TIMEOUT,
			max_bytes: 32 * 1024 * 1024,
			compact_after: None,
			context_windows: BTreeMap::new(),
			rate_limiter: None,
			budget: None,
		})
	}

	/// Adds the app's trusted PEM roots while retaining normal certificate and hostname validation.
	pub fn with_additional_ca_bundle(mut self, pem: &[u8]) -> Result<Self, AiError> {
		let roots = reqwest::Certificate::from_pem_bundle(pem)
			.ok()
			.filter(|roots| !roots.is_empty())
			.ok_or_else(|| AiError::new(ErrorKind::Configuration, "AI CA bundle must contain PEM certificates"))?;
		self.client = Self::client_with_roots(roots)?;
		Ok(self)
	}

	/// Builds the trusted provider transport and prevents requests from following redirects.
	fn client_with_roots(roots: Vec<reqwest::Certificate>) -> Result<reqwest::Client, AiError> {
		let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
		for root in roots {
			builder = builder.add_root_certificate(root);
		}
		builder.build().map_err(|_| {
			AiError::new(ErrorKind::Configuration, "AI HTTP client could not initialize")
		})
	}

	/// Attaches an app-owned policy for each actual JSON request on this account.
	pub fn with_provider_budget(mut self, budget: Arc<dyn HttpProviderBudget>) -> Self {
		self.budget = Some(budget);
		self
	}
	/// Attaches a durable limiter for this provider account's observed response capacity.
	pub fn with_rate_limiter(mut self, limiter: ProviderRateLimiter) -> Self {
		self.rate_limiter = Some(limiter);
		self
	}
	/// Supplies a Responses compaction threshold that individual agents may override.
	pub fn with_compaction_threshold(mut self, threshold: std::num::NonZeroU32) -> Self {
		self.compact_after = Some(threshold);
		self
	}
	/// Configures context capacity for one exact model on this trusted connection.
	pub fn with_context_window(mut self, model: impl Into<String>, tokens: NonZeroU32) -> Self {
		self.context_windows.insert(model.into(), tokens);
		self
	}
	/// Builds the exact Responses or chat-completions JSON shape for one normalized model turn.
	fn body(
		style: ApiStyle,
		default_model: &str,
		request: &ProviderRequest,
		receipts: &BTreeMap<String, Option<documents::Receipt>>,
		context: &CallContext,
		stream: bool,
	) -> Result<Value, AiError> {
		let model = request.model.as_deref().unwrap_or(default_model);
		let read_rows = request.tools.iter().any(|tool| tool.name == super::attached_rows::NAME);
		let computer = context.computer;
		let callback_validated = context.callback_validated_tools.as_deref();
		match style {
			ApiStyle::Responses => {
				let mut coding_calls = BTreeMap::new();
				let mut tool_images = BTreeMap::new();
				for item in &request.input {
					if let InputItem::Image { source: ModelImageSource::ToolOutput { id }, image } = item {
						if tool_images.insert(id.as_str(), image).is_some() {
							return Err(AiError::new(ErrorKind::Request, "a tool result can carry one live image"));
						}
					}
				}
				let input = request
					.input
					.iter()
					.filter(|item| !item.is_tool_image())
					.map(|item| Ok(match item {
						InputItem::Message { role, content } => {
							json!({"role":role,"content":content})
						}
						InputItem::ToolCall {
							id,
							name,
							arguments,
						} => {
							json!({"type":"function_call","call_id":id,"name":name,"arguments":arguments.to_string()})
						}
						InputItem::ApplyPatchCall { id, operation } => {
							coding_calls.insert(id.as_str(), item);
							json!({"type":"apply_patch_call","call_id":id,"status":"completed","operation":operation})
						}
						InputItem::ShellCall { id, action } => {
							coding_calls.insert(id.as_str(), item);
							super::coding_shell::shell_call_wire(id, action)
						}
						InputItem::ToolResult { id, output } => {
							match coding_calls.get(id.as_str()) {
								Some(InputItem::ApplyPatchCall { .. }) => super::coding_file_editor::patch_output_wire(id, output),
								Some(InputItem::ShellCall { .. }) => super::coding_shell::shell_output_wire(id, output),
								_ => responses_tool_output(id, output.to_string(), tool_images.remove(id.as_str())),
							}
						}
						InputItem::ToolTextResult { id, text } => {
							responses_tool_output(id, text.clone(), tool_images.remove(id.as_str()))
						}
						InputItem::Image{image,..}=>json!({"role":"user","content":[{"type":"input_image","image_url":image_data_url(image),"detail":image.detail}]}),
						InputItem::UserFiles { content, images, documents, .. } => user_file_content(content, images, documents, receipts, style, read_rows),
						InputItem::UserContent { parts } => ordered_user_content(parts, style),
						InputItem::HostedToolCall{call}=>call.response_item(),
						InputItem::Computer { id, wire } => wire.wire(id)?,
						InputItem::AttributedMessage{role,content,..}=>json!({"role":role,"content":content}),
					}))
					.collect::<Result<Vec<_>, AiError>>()?;
				if !tool_images.is_empty() {
					return Err(AiError::new(ErrorKind::Request, "a live tool image requires its function result"));
				}
				let mut body = json!({"model":model,"instructions":request.instructions,"input":input,"max_output_tokens":request.max_output_tokens,"stream":stream});
				if let Some(effort) = request.reasoning_effort {
					body["reasoning"] = json!({"effort": effort});
				}
				if !request.tools.is_empty() || !request.hosted_tools.is_empty() || computer.is_some() {
					let mut tools = request.tools.iter().map(|tool| {
						if context.native_file_editor && tool.name == super::coding_file_editor::NAME {
							return Ok(json!({"type":"apply_patch"}));
						}
						if context.native_shell && tool.name == super::coding_shell::NAME {
							return Ok(json!({"type":"shell","environment":{"type":"local"}}));
						}
						let mut function = provider_function(tool, callback_validated)?;
						function["type"] = json!("function");
						Ok(function)
					}).collect::<Result<Vec<_>, AiError>>()?;
					let mut include = vec![];
					for tool in &request.hosted_tools {
						match tool {
							HostedTool::WebSearch { search_context_size, .. } => {
								tools.push(
									json!({"type":"web_search","search_context_size":search_context_size}),
								);
								include.push("web_search_call.action.sources");
							}
							HostedTool::FileSearch { vector_store_ids, max_num_results, include_search_results, filters, ranking_options, .. } => {
								let mut definition = json!({"type":"file_search","vector_store_ids":vector_store_ids});
								if let Some(limit) = max_num_results {
									definition["max_num_results"] = json!(limit);
								}
								if let Some(filter) = filters {
									definition["filters"] = filter.clone();
								}
								if let Some(ranking) = ranking_options {
									definition["ranking_options"] = ranking.clone();
								}
								if *include_search_results {
									include.push("file_search_call.results");
								}
								tools.push(definition);
							}
							HostedTool::ImageGeneration { options, .. } => {
								let mut definition = serde_json::to_value(options).map_err(|_| {
									AiError::new(ErrorKind::Request, "invalid hosted image options")
								})?;
								definition["type"] = json!("image_generation");
								tools.push(definition);
							}
						}
					}
					if let Some(limit) = request.hosted_tools.iter().map(HostedTool::max_calls).min() {
						body["max_tool_calls"] = json!(limit);
					}
					if !include.is_empty() {
						body["include"] = json!(include);
					}
					if let Some(computer) = computer {
						tools.push(computer.wire());
						body["store"] = json!(false);
					}
					body["tools"] = json!(tools);
				}
				if let Some(schema) = &request.schema {
					body["text"] = json!({"format":{"type":"json_schema","name":schema.name,"schema":schema.schema,"strict":true}});
				}
				if context.native_file_editor || context.native_shell || request.has_patch_history() || request.has_shell_history() {
					body["store"] = json!(false);
				}
				Ok(body)
			}
			ApiStyle::ChatCompletions => {
				if computer.is_some() || context.native_file_editor || context.native_shell || request.has_patch_history()
					|| request.has_shell_history() || !request.hosted_tools.is_empty()
					|| request
						.input
						.iter()
						.any(|item| matches!(item, InputItem::HostedToolCall { .. } | InputItem::Computer { .. }))
				{
					return Err(AiError::new(
						ErrorKind::Configuration,
						"provider-hosted web search requires the Responses adapter",
					));
				}
				let mut messages = vec![json!({"role":"system","content":request.instructions})];
				let mut pending_calls = vec![];
				for item in &request.input {
					if let InputItem::ToolCall {
						id,
						name,
						arguments,
					} = item
					{
						pending_calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments":arguments.to_string()}}));
						continue;
					}
					if !pending_calls.is_empty() {
						messages.push(json!({"role":"assistant","content":Value::Null,"tool_calls":std::mem::take(&mut pending_calls)}));
					}
					messages.push(match item {
						InputItem::Message { role, content } | InputItem::AttributedMessage { role, content, .. } => json!({"role":role,"content":content}),
						InputItem::ToolCall { .. } => unreachable!("tool calls are grouped before their results"),
						InputItem::HostedToolCall { .. } | InputItem::Computer { .. } | InputItem::ApplyPatchCall { .. } | InputItem::ShellCall { .. } => unreachable!("native calls require Responses"),
						InputItem::ToolResult { id, output } => json!({"role":"tool","tool_call_id":id,"content":output.to_string()}),
						InputItem::ToolTextResult { id, text } => json!({"role":"tool","tool_call_id":id,"content":text}),
						InputItem::Image { image, .. } => json!({"role":"user","content":[{"type":"image_url","image_url":{"url":image_data_url(image),"detail":image.detail}}]}),
						InputItem::UserFiles { content, images, .. } => user_file_content(content, images, &[], receipts, style, false),
						InputItem::UserContent { parts } => ordered_user_content(parts, style),
					});
				}
				if !pending_calls.is_empty() {
					messages.push(
						json!({"role":"assistant","content":Value::Null,"tool_calls":pending_calls}),
					);
				}
				let mut body = json!({"model":model,"messages":messages,"max_tokens":request.max_output_tokens,"stream":stream});
				if let Some(effort) = request.reasoning_effort {
					body["reasoning_effort"] = json!(effort);
				}
				if stream {
					body["stream_options"] = json!({"include_usage":true});
				}
				if !request.tools.is_empty() {
					body["tools"] = json!(request.tools.iter().map(|tool| {
						Ok(json!({"type":"function","function":provider_function(tool, callback_validated)?}))
					}).collect::<Result<Vec<_>, AiError>>()?);
				}
				if let Some(schema) = &request.schema {
					body["response_format"] = json!({"type":"json_schema","json_schema":{"name":schema.name,"schema":schema.schema,"strict":true}});
				}
				Ok(body)
			}
		}
	}
	/// Prepares a new streaming Responses call without a connection, API key, uploads or transport.
	pub(super) fn preview_responses(request: &ProviderRequest, context: &CallContext, model: &str) -> Result<Value, AiError> {
		request.validate_images()?;
		request.validate_documents()?;
		let mut body = Self::body(ApiStyle::Responses, model, request, &BTreeMap::new(), context, true)?;
		if let Some(call) = context.model_compaction.as_deref() {
			call.apply(&mut body)?;
		}
		Ok(body)
	}
	/// Sends a single authenticated HTTP request, leaving retries to the service coordinator.
	async fn send(
		&self,
		endpoint: &str,
		body: &Value,
		estimated: u64,
		context: &CallContext,
	) -> Result<BudgetedResponse, AiError> {
		let mut request = self
			.client
			.post(format!("{}/{endpoint}", self.base_url))
			.bearer_auth(&self.key)
			.json(body)
			.build()
			.map_err(|_| AiError::new(ErrorKind::Request, "AI HTTP request could not be prepared"))?;
		let lease = if let Some(limiter) = &self.rate_limiter {
			let family = match endpoint {
				"embeddings" => "embeddings",
				"images/generations" => "images",
				_ => "responses",
			};
			let model = body.get("model").and_then(Value::as_str).unwrap_or(&self.model);
			Some(limiter.acquire(&self.id, family, model, context.estimated_tokens.unwrap_or(estimated)).await?)
		} else {
			None
		};
		let mut budget = self.prepare_budget(&mut request, endpoint, body, context).await?;
		let response = guarded_provider_io(context, async {
			if let Some(flight) = budget.as_mut() {
				flight.dispatched();
			}
			self.wait_for_provider(self.client.execute(request), "AI provider transport failed").await
		}).await;
		if let (Some(flight), Ok(response)) = (budget.as_mut(), &response) {
			flight.headers(response.status().as_u16());
		}
		let observation = response.as_ref().ok().and_then(|response| {
			provider_rate_limit_snapshot::capture_response(response.headers(), super::store::now_ms())
		});
		if let Some(lease) = lease {
			let settled = lease.observe(response.is_ok(), observation.as_deref()).await;
			if let Some(request_id) = context.request_id.as_ref().filter(|_| !settled) {
				context.emit(AiEvent::SettlementDeferred { request_id: request_id.clone() });
			}
		}
		match response {
			Ok(response) => Ok(BudgetedResponse { response, budget }),
			Err(error) => {
				if let Some(flight) = budget {
					flight.finish().await;
				}
				Err(error)
			}
		}
	}

	/// Reserves the exact serialized request after account capacity admission, before dispatch.
	async fn prepare_budget(
		&self,
		request: &mut reqwest::Request,
		endpoint: &str,
		body: &Value,
		context: &CallContext,
	) -> Result<Option<BudgetFlight>, AiError> {
		let built_in = if self.budget.is_none() {
			AGENT_CREDIT_BUDGET.try_with(Arc::clone).ok()
		} else {
			None
		};
		let budget: &dyn HttpProviderBudget = match (&self.budget, &built_in) {
			(Some(budget), _) => budget.as_ref(),
			(None, Some(budget)) => budget.as_ref(),
			(None, None) => return Ok(None),
		};
		let operation = if context.operation.is_empty() {
			match endpoint {
				"embeddings" => "embeddings.create",
				"images/generations" => "images.generate",
				_ => "agents.run.stream",
			}
		} else {
			&context.operation
		};
		let input = HttpBudgetInput {
			endpoint: request.url().path(),
			model: body.get("model").and_then(Value::as_str).unwrap_or(&self.model),
			provider: &self.id, operation, context, request: body,
		};
		let reserve = tokio::time::timeout(
			context.timeout(Duration::from_secs(120)),
			budget.reserve(input),
		);
		let reservation = tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => {
				return Err(AiError::new(ErrorKind::Cancelled, "AI request cancelled"));
			}
			result = reserve => result.map_err(|_| budget_denied())?,
		};
		let reservation = match reservation {
			Ok(value) => value,
			Err(error) if built_in.is_some() => return Err(error),
			Err(_) => return Err(budget_denied()),
		};
		let Some(reservation) = reservation else { return Ok(None) };
		let flight = BudgetFlight::new(reservation.hold, context);
		if let Some(replacement) = reservation.request {
			if !replacement.is_object() {
				flight.finish().await;
				return Err(budget_denied());
			}
			let bytes = serde_json::to_vec(&replacement).map_err(|_| budget_denied())?;
			*request.body_mut() = Some(bytes.into());
		}
		let timeout = reservation.deadline.into_iter().chain(context.deadline)
			.min().map(|deadline| deadline.saturating_duration_since(Instant::now()));
		if timeout.is_some_and(|limit| limit.is_zero()) || context.cancellation.is_cancelled() {
			flight.finish().await;
			return Err(budget_denied());
		}
		*request.timeout_mut() = timeout;
		Ok(Some(flight))
	}

	/// Consumes JSON under a fixed byte budget and returns typed, request-local failures.
	async fn json(&self, response: BudgetedResponse, context: &CallContext) -> Result<Arc<Value>, AiError> {
		let BudgetedResponse { response, budget } = response;
		let status = response.status().as_u16();
		let id = request_id(response.headers());
		let retry = retry_delay(response.headers());
		let result = guarded_provider_io(context, async {
			let bytes = self.read_provider_bytes(response, self.max_bytes).await?;
			let value = serde_json::from_slice(&bytes)
				.map_err(|_| AiError::new(ErrorKind::InvalidOutput, "AI provider returned invalid JSON"))?;
			Ok::<_, AiError>(Arc::new(value))
		}).await;
		if let Some(mut flight) = budget {
			if let Ok(value) = &result {
				flight.json(value);
			}
			flight.finish().await;
		}
		let value = result?;
		if !(200..300).contains(&status) || value.get("error").is_some_and(|error| !error.is_null())
		{
			return Err(provider_error(status, &value, id, retry, &self.id));
		}
		Ok(value)
	}
	/// Streams bounded complete events; clean EOF and explicit completion are both mandatory.
	async fn stream(
		&self,
		response: BudgetedResponse,
		context: &CallContext,
		model: &str,
	) -> Result<ProviderResponse, AiError> {
		if !response.response.status().is_success() {
			return self.json(response, context).await.and_then(|_| {
				Err(AiError::new(
					ErrorKind::Request,
					"AI provider rejected stream",
				))
			});
		}
		let BudgetedResponse { mut response, mut budget } = response;
		let result = guarded_provider_io(
			context, self.read_stream(&mut response, context, model, budget.as_mut()),
		).await;
		if let Some(flight) = budget {
			flight.finish().await;
		}
		result
	}

	/// Uses the same bounded frames for application output and settlement evidence.
	async fn read_stream(
		&self,
		response: &mut reqwest::Response,
		context: &CallContext,
		model: &str,
		mut budget: Option<&mut BudgetFlight>,
	) -> Result<ProviderResponse, AiError> {
		let id = request_id(response.headers());
		let mut decoder = SseDecoder {
			event_bytes: context.stream_event_bytes.min(self.max_bytes),
			..SseDecoder::default()
		};
		let mut total = 0usize;
		let mut state = StreamState::new(self.style, model, &self.id);
		let window = self.context_window_tokens(model);
		let mut observed = false;
		while let Some(chunk) = self.wait_for_provider(response.chunk(), "AI provider stream connection failed")
			.await.map_err(|error| inactivity::stop_after_output(error, observed))? {
			total = total.saturating_add(chunk.len());
			if total > self.max_bytes {
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider stream exceeded its byte budget",
				));
			}
			for data in decoder.push(&chunk)? {
				state.event(&data, context, window, id.clone(), budget.as_deref_mut()).await?;
				observed = true;
			}
		}
		decoder.finish()?;
		state.finish()
	}
}

/// Honors standalone HTTP callers' deadline and cancellation while retaining settlement evidence.
async fn guarded_provider_io<T>(
	context: &CallContext,
	operation: impl Future<Output = Result<T, AiError>>,
) -> Result<T, AiError> {
	let work = async {
		if let Some(deadline) = context.deadline {
			tokio::time::timeout_at(deadline.into(), operation).await
				.map_err(|_| AiError::new(ErrorKind::Timeout, "AI request deadline exceeded"))?
		} else {
			operation.await
		}
	};
	tokio::select! {
		biased;
		_ = context.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "AI request cancelled")),
		result = work => result,
	}
}

impl Provider for HttpProvider {
	/// Bounds header and body progress without imposing a provider-wide elapsed limit.
	fn enforces_inactivity_timeout(&self) -> bool {
		true
	}

	/// Returns the configured stable provider identity.
	fn id(&self) -> &str {
		&self.id
	}
	/// Returns the application-configured provider model.
	fn model(&self) -> &str {
		&self.model
	}
	/// Enables the framework's outer settlement scope for this configured account.
	fn uses_http_provider_budget(&self) -> bool {
		self.budget.is_some() || AGENT_CREDIT_BUDGET.try_with(|_| ()).is_ok()
	}
	/// Uses only the exact explicitly configured capacity, even when another model is requested.
	fn context_window_tokens(&self, model: &str) -> Option<NonZeroU32> {
		self.context_windows.get(model).copied()
	}
	/// Applies the Responses-only rule to registered providers and retains explicit custom adapters.
	fn supports_direct_text(&self) -> bool {
		self.style == ApiStyle::Responses || default_provider_endpoint(&self.id).is_none()
	}
	/// Keeps document input on the native OpenAI account for named provider chains.
	fn supports_document_inputs(&self) -> bool {
		self.style == ApiStyle::Responses && (self.id == "openai" || default_provider_endpoint(&self.id).is_none())
	}
	/// Uses the Responses wire types for hosted provider tools and their receipts.
	fn supports_hosted_tools(&self) -> bool {
		self.style == ApiStyle::Responses
	}
	/// Only the configured Responses account accepts its opaque compaction items.
	fn compaction_account(&self) -> Option<String> {
		self.supports_document_inputs().then(|| self.capacity_key())
	}
	/// Returns the configured default for agents on this Responses connection.
	fn compaction_threshold(&self) -> Option<std::num::NonZeroU32> {
		self.compact_after
	}
	/// Separates credential/endpoint capacity without storing the provider secret.
	fn capacity_key(&self) -> String {
		format!(
			"{}:{:x}",
			self.id,
			Sha256::digest(format!("{}\n{}\n{}", self.id, self.base_url, self.key).as_bytes())
		)
	}
	/// Executes the explicitly selected API style and normalizes its result.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			if request.model.as_deref().unwrap_or(&self.model).trim().is_empty() {
				return Err(AiError::new(ErrorKind::Configuration, "AI connection requires a selected model"));
			}
			request.validate_images()?;
			request.validate_documents()?;
			if (context.native_file_editor || context.native_shell || context.tool_images || request.has_patch_history()
				|| request.has_shell_history() || request.has_tool_images())
				&& (self.id != "openai" || self.style != ApiStyle::Responses) {
				return Err(AiError::new(ErrorKind::Configuration, "native coding tools require an OpenAI Responses connection"));
			}
			if let Some(computer) = context.computer {
				computer.validate()?;
				if self.style != ApiStyle::Responses {
					return Err(AiError::new(ErrorKind::Configuration, "native computer use requires the Responses adapter"));
				}
			}
			let image_generation = request.image_generation();
			if (request.requires_file_search() || request.requires_image_generation()) && self.id != "openai" {
				return Err(AiError::new(ErrorKind::Configuration, "hosted file search and image generation require the configured OpenAI account"));
			}
			let mut image_context;
			let context = if image_generation.is_some() {
				image_context = context.clone();
				image_context.stream_event_bytes = image_context.stream_event_bytes.max(super::hosted_image::MAX_IMAGE_FRAME_BYTES);
				&image_context
			} else {
				context
			};
			if image_generation.is_some() && self.style != ApiStyle::Responses {
				return Err(AiError::new(ErrorKind::Configuration, "hosted image generation requires the Responses API"));
			}
			if context.model_compaction.as_ref().is_some_and(|call|
				!call.allows(self, request.model.as_deref().unwrap_or(&self.model))) {
				return Err(AiError::new(ErrorKind::Configuration, "AI compaction requires its original Responses account and model"));
			}
			let receipts = self.document_receipts(request, context).await?;
			let endpoint = match self.style {
				ApiStyle::Responses => "responses",
				ApiStyle::ChatCompletions => "chat/completions",
			};
			// Observers can use SSE when a provider offers it, while buffered adapters still return JSON.
			let observe_stream = context.model_context.as_deref().is_some_and(|reporter| {
				context.model_compaction.is_some() || reporter.observes_updates()
			});
			let mut body = Self::body(self.style, &self.model, request, &receipts, context, request.stream || observe_stream)?;
			if let (ApiStyle::Responses, Some(tier)) = (self.style, &context.direct_response) {
				body["input"] = json!(super::text_generation::direct_prompt(request)?);
				body["store"] = json!(false);
				if self.id == "openai" {
					body["service_tier"] = json!(if tier.is_empty() { "default" } else { tier });
				}
			}
			if let Some(call) = context.model_compaction.as_deref() {
				call.apply(&mut body)?;
			}
			let estimated = self.rate_limiter.as_ref().map_or(0, |_| provider_capacity::text_tokens(request));
			let response = self.send(endpoint, &body, estimated, context).await?;
			let streamed = response.response.headers().get(reqwest::header::CONTENT_TYPE)
				.and_then(|value| value.to_str().ok())
				.and_then(|value| value.split(';').next())
				.is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
			let result = if request.stream || (observe_stream && streamed) {
				self.stream(response, context, request.model.as_deref().unwrap_or(&self.model)).await
			} else {
				let value = self.json(response, context).await?;
				let output = parse_response(
					&value,
					self.style,
					request.model.as_deref().unwrap_or(&self.model),
					&self.id,
				)?;
				if let Some(call) = context.model_compaction.as_deref() {
					call.observe(&value)?;
				}
				Ok(output)
			}?;
			if let Some(expected) = image_generation.and_then(|image| image.output_format.as_deref()) {
				if result.hosted_calls.iter().any(|call|
					matches!(call, HostedToolCall::ImageGeneration { image } if image.status == HostedToolStatus::Completed && image.output_format.as_deref() != Some(expected)))
				{
					let mut error = AiError::new(ErrorKind::InvalidOutput, "provider returned a different hosted image format");
					error.usage = Some(Box::new(result.usage));
					return Err(error);
				}
			}
			Ok(result)
		})
	}
	/// Validates a nonempty finite embedding vector before returning it to application indexing.
	fn embedding<'a>(
		&'a self,
		text: &'a str,
		model: &'a str,
		context: &'a CallContext,
	) -> AiFuture<'a, EmbeddingResult> {
		Box::pin(async move {
			let value = self
				.json(
					self.send("embeddings", &json!({"model":model,"input":text,"encoding_format":"float"}), text.len().div_ceil(4).max(1) as u64, context)
						.await?,
					context,
				)
				.await?;
			let values = value
				.pointer("/data/0/embedding")
				.and_then(Value::as_array)
				.filter(|value| !value.is_empty() && value.len() <= 65536)
				.ok_or_else(|| invalid_measured_output(&value, &self.id, "AI provider returned no valid embedding"))?;
			let vector = values
				.iter()
				.map(|component| {
					component
						.as_f64()
						.filter(|value| value.is_finite() && (*value as f32).is_finite())
						.map(|value| value as f32)
						.ok_or_else(|| invalid_measured_output(
							&value, &self.id, "AI embedding contains a nonfinite or nonnumeric value",
						))
				})
				.collect::<Result<Vec<_>, _>>()?;
			Ok(EmbeddingResult {
				vector,
				model: value
					.get("model")
					.and_then(Value::as_str)
					.unwrap_or(model)
					.into(),
				usage: response_usage(&value, &self.id),
			})
		})
	}
	/// Decodes a provider-generated base64 image without following arbitrary response URLs.
	fn image<'a>(
		&'a self,
		input: &'a ImageInput,
		context: &'a CallContext,
	) -> AiFuture<'a, ImageResult> {
		Box::pin(async move {
			if !matches!(input.output_format.as_str(), "png" | "jpeg" | "webp") {
				return Err(AiError::new(
					ErrorKind::Request,
					"unsupported image output format",
				));
			}
			let mut body = json!({"model":input.model,"prompt":input.prompt,"output_format":input.output_format});
			if let Some(size) = &input.size {
				body["size"] = size.clone().into();
			}
			if let Some(quality) = &input.quality {
				body["quality"] = quality.clone().into();
			}
			let value = self
				.json(self.send("images/generations", &body, input.prompt.len().div_ceil(4).max(1) as u64, context).await?, context)
				.await?;
			let encoded = value
				.pointer("/data/0/b64_json")
				.and_then(Value::as_str)
				.ok_or_else(|| invalid_measured_output(&value, &self.id, "AI provider returned no image bytes"))?;
			let bytes = base64::engine::general_purpose::STANDARD
				.decode(encoded)
				.map_err(|_| invalid_measured_output(&value, &self.id, "AI image encoding is invalid"))?;
			if !ModelImage::matches_signature(&format!("image/{}", input.output_format), &bytes) {
				return Err(invalid_measured_output(
					&value, &self.id,
					"AI provider returned bytes outside the requested image format",
				));
			}
			Ok(ImageResult {
				bytes,
				model: input.model.clone(),
				output_format: input.output_format.clone(),
				usage: response_usage(&value, &self.id),
			})
		})
	}
}

/// Preserves measured provider usage when the returned artifact cannot be used.
fn invalid_measured_output(value: &Value, provider: &str, message: &str) -> AiError {
	let mut error = AiError::new(ErrorKind::InvalidOutput, message);
	error.usage = Some(Box::new(response_usage(value, provider)));
	error
}

/// Extracts reported usage without replacing absent provider metrics with estimates.
pub(crate) fn parse_usage(value: Option<&Value>) -> TokenUsage {
	let empty = Value::Null;
	let value = value.unwrap_or(&empty);
	TokenUsage {
		input_tokens: value
			.get("input_tokens")
			.or_else(|| value.get("prompt_tokens"))
			.and_then(Value::as_u64),
		output_tokens: value
			.get("output_tokens")
			.or_else(|| value.get("completion_tokens"))
			.and_then(Value::as_u64),
		total_tokens: value.get("total_tokens").and_then(Value::as_u64),
		reasoning_tokens: value
			.pointer("/output_tokens_details/reasoning_tokens")
			.or_else(|| value.pointer("/completion_tokens_details/reasoning_tokens"))
			.and_then(Value::as_u64),
		cached_tokens: value
			.pointer("/input_tokens_details/cached_tokens")
			.or_else(|| value.pointer("/prompt_tokens_details/cached_tokens"))
			.and_then(Value::as_u64),
		cache_write_tokens: value
			.pointer("/input_tokens_details/cache_write_tokens")
			.or_else(|| value.pointer("/prompt_tokens_details/cache_write_tokens"))
			.and_then(Value::as_u64),
		cache_write_12h_tokens: value
			.pointer("/input_tokens_details/cache_write_12h_tokens")
			.or_else(|| value.pointer("/prompt_tokens_details/cache_write_12h_tokens"))
			.and_then(Value::as_u64),
		input_text_tokens: value
			.pointer("/input_tokens_details/text_tokens")
			.and_then(Value::as_u64),
		input_image_tokens: value
			.pointer("/input_tokens_details/image_tokens")
			.and_then(Value::as_u64),
		output_image_tokens: value
			.pointer("/output_tokens_details/image_tokens")
			.and_then(Value::as_u64)
			.or_else(|| value.get("output_tokens").and_then(Value::as_u64)),
		cached_text_tokens: value
			.pointer("/input_tokens_details/cached_text_tokens")
			.or_else(|| value.pointer("/input_tokens_details/cached_tokens_details/text_tokens"))
			.and_then(Value::as_u64),
		cached_image_tokens: value
			.pointer("/input_tokens_details/cached_image_tokens")
			.or_else(|| value.pointer("/input_tokens_details/cached_tokens_details/image_tokens"))
			.and_then(Value::as_u64),
		..TokenUsage::default()
	}
}

/// Adds actual tier, hosted-tool counts and authoritative billed cost to normalized token usage.
fn response_usage(value: &Value, provider: &str) -> TokenUsage {
	let mut usage = parse_usage(value.get("usage"));
	usage.service_tier = value
		.get("service_tier")
		.and_then(Value::as_str)
		.filter(|tier| !tier.is_empty())
		.map(str::to_owned);
	usage.service_tier_reported = usage.service_tier.is_some();
	usage.provider_reported_cost_usd = super::pricing::reported_cost(provider, value);
	usage.cost_usd = usage.provider_reported_cost_usd;
	if usage.cost_usd.is_some() {
		usage.cost_source = Some(format!("provider_reported:{provider}"));
	}
	if let Some(output) = value.get("output").and_then(Value::as_array) {
		let mut observed = std::collections::HashSet::new();
		for item in output {
			if let Some((id, kind)) = billable_hosted_item(item) {
				if observed.insert(id) {
					*usage.hosted_tools.entry(kind.into()).or_default() += 1;
				}
			}
		}
	}
	usage
}

/// Selects terminal billed tool actions, excluding page opens and searches within an opened page.
fn billable_hosted_item(item: &Value) -> Option<(&str, &str)> {
	let id = item["id"].as_str().filter(|id| !id.is_empty() && id.len() <= 200)?;
	if !matches!(item["status"].as_str(), Some("completed" | "failed" | "incomplete")) {
		return None;
	}
	let kind = match item["type"].as_str()? {
		"web_search_call" if item.pointer("/action/type").and_then(Value::as_str) == Some("search") => "web_search_call",
		"file_search_call" => "file_search_call",
		"image_generation_call" => "image_generation_call",
		"hosted_tool_call" => item["name"].as_str().filter(|name| !name.is_empty() && name.len() <= 100)?,
		_ => return None,
	};
	Some((id, kind))
}

/// Accepts one bounded provider-owned search receipt without granting an executable application capability.
fn parse_hosted_search(item: &Value) -> Result<HostedToolCall, AiError> {
	let invalid = || {
		AiError::new(
			ErrorKind::InvalidOutput,
			"provider returned invalid hosted search metadata",
		)
	};
	let id = item["id"]
		.as_str()
		.filter(|id| !id.is_empty() && id.len() <= 200)
		.ok_or_else(invalid)?;
	let status = match item["status"].as_str() {
		Some("completed") => HostedToolStatus::Completed,
		Some("failed") => HostedToolStatus::Failed,
		Some("incomplete") => HostedToolStatus::Incomplete,
		_ => return Err(invalid()),
	};
	let action = item["action"].clone();
	if !matches!(
		action["type"].as_str(),
		Some("search" | "open_page" | "find_in_page")
	) || serde_json::to_vec(&action).map_err(|_| invalid())?.len() > 64 * 1024
		|| action["sources"]
			.as_array()
			.is_some_and(|sources| sources.len() > 100)
	{
		return Err(invalid());
	}
	Ok(HostedToolCall::WebSearch {
		id: id.into(),
		status,
		action,
	})
}

/// Reads a bounded terminal file search receipt from the provider rather than executing a local tool.
fn parse_hosted_file_search(item: &Value) -> Result<HostedToolCall, AiError> {
	let invalid = || AiError::new(ErrorKind::InvalidOutput, "provider returned invalid hosted file search metadata");
	let id = item["id"].as_str().filter(|id| !id.is_empty() && id.len() <= 200).ok_or_else(invalid)?;
	let status = match item["status"].as_str() {
		Some("completed") => HostedToolStatus::Completed,
		Some("failed") => HostedToolStatus::Failed,
		Some("incomplete") => HostedToolStatus::Incomplete,
		_ => return Err(invalid()),
	};
	if serde_json::to_vec(item).map_err(|_| invalid())?.len() > 64 * 1024 {
		return Err(invalid());
	}
	let queries: Vec<String> = serde_json::from_value(item["queries"].clone()).map_err(|_| invalid())?;
	let results = match item.get("results") {
		None | Some(Value::Null) => None,
		Some(Value::Array(values)) if values.len() <= 50 => Some(values.clone()),
		_ => return Err(invalid()),
	};
	Ok(HostedToolCall::FileSearch { id: id.into(), status, queries, results })
}

/// Extracts provider file references without presenting their opaque IDs as URLs.
fn append_file_citations(citations: &mut Vec<FileCitation>, part: &Value) -> Result<(), AiError> {
	for annotation in part["annotations"].as_array().into_iter().flatten() {
		if annotation["type"] != "file_citation" {
			continue;
		}
		let Some(file) = annotation["file_id"].as_str().filter(|id| !id.is_empty() && id.len() <= 200) else { continue; };
		let Some(title) = annotation["filename"].as_str().map(str::trim).filter(|name| !name.is_empty()) else { continue; };
		let Some(index) = annotation["index"].as_u64().and_then(|index| usize::try_from(index).ok()) else { continue; };
		if citations.len() >= 100 {
			return Err(AiError::new(ErrorKind::InvalidOutput, "provider exceeded the file citation limit"));
		}
		citations.push(FileCitation { file_id: file.into(), title: title.chars().take(800).collect(), index });
	}
	Ok(())
}

/// Preserves actual URL annotations and rejects unsafe links, invalid ranges or an unbounded citation list.
fn parse_citations(
	part: &Value,
	offset: usize,
	length: usize,
) -> Result<Vec<UrlCitation>, AiError> {
	let mut output = vec![];
	for annotation in part["annotations"].as_array().into_iter().flatten() {
		if annotation["type"] != "url_citation" {
			continue;
		}
		if output.len() >= 100 {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"provider returned too many URL citations",
			));
		}
		let Some(raw) = annotation["url"].as_str().filter(|url| url.len() <= 4096) else {
			continue;
		};
		let Ok(url) = url::Url::parse(raw) else {
			continue;
		};
		if !matches!(url.scheme(), "http" | "https")
			|| !url.username().is_empty()
			|| url.password().is_some()
		{
			continue;
		}
		let (Some(start), Some(end)) = (
			annotation["start_index"].as_u64(),
			annotation["end_index"].as_u64(),
		) else {
			continue;
		};
		if start > end || end > length as u64 {
			continue;
		}
		output.push(UrlCitation {
			url: url.into(),
			title: annotation["title"]
				.as_str()
				.unwrap_or(raw)
				.chars()
				.take(500)
				.collect(),
			start_index: offset + start as usize,
			end_index: offset + end as usize,
		});
	}
	Ok(output)
}

/// Normalizes a complete Responses or chat-completions object, including tool identities.
fn parse_response(
	value: &Value,
	style: ApiStyle,
	model: &str,
	provider: &str,
) -> Result<ProviderResponse, AiError> {
	parse_response_data(value, style, model, provider).map_err(|mut error| {
		error.usage = Some(Box::new(response_usage(value, provider)));
		error
	})
}

/// Rejects malformed normalized output while the enclosing parser preserves its actual private measured usage.
fn parse_response_data(
	value: &Value,
	style: ApiStyle,
	model: &str,
	provider: &str,
) -> Result<ProviderResponse, AiError> {
	let mut text = String::new();
	let mut tools = vec![];
	let mut hosted_calls = vec![];
	let mut citations = vec![];
	let mut file_citations = vec![];
	match style {
		ApiStyle::Responses => {
			if value
				.get("status")
				.and_then(Value::as_str)
				.is_some_and(|status| status != "completed")
			{
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider response did not complete",
				));
			}
			if let Some(output) = value.get("output").and_then(Value::as_array) {
				let mut hosted_ids = std::collections::HashSet::new();
				for item in output {
					let hosted = match item["type"].as_str() {
						Some("web_search_call") => Some(parse_hosted_search(item)?),
						Some("file_search_call") => Some(parse_hosted_file_search(item)?),
						Some("image_generation_call") if matches!(item["status"].as_str(), Some("completed" | "failed" | "incomplete")) => {
							Some(HostedToolCall::ImageGeneration { image: super::HostedImageCall::parse(item).map_err(|mut error| {
								error.usage = Some(Box::new(response_usage(value, provider)));
								error
							})? })
						}
						_ => None,
					};
					if let Some(call) = hosted {
						if !hosted_ids.insert(call.id().to_owned()) {
							continue;
						}
						if hosted_calls.len() >= 8 {
							return Err(AiError::new(
								ErrorKind::InvalidOutput,
								"provider exceeded the hosted search call ceiling",
							));
						}
						hosted_calls.push(call);
					}
					if item.get("type").and_then(Value::as_str) == Some("function_call") {
						tools.push(tool_call(
							item.get("call_id"),
							item.get("name"),
							item.get("arguments"),
						)?);
					} else if item["type"] == "computer_call" {
						let id = item["call_id"].as_str().filter(|id| !id.is_empty() && id.len() <= 200)
							.ok_or_else(super::computer::interrupted)?;
						if item["status"] != "completed" {
							return Err(super::computer::interrupted());
						}
						tools.push(ToolCall { id: id.into(), name: super::computer::NATIVE_CALL.into(), arguments: item.clone() });
					} else if item["type"] == "apply_patch_call" {
						tools.push(super::coding_file_editor::read_patch_call(item)?);
					} else if item["type"] == "shell_call" {
						tools.push(super::coding_shell::read_shell_call(item)?);
					}
					if let Some(content) = item.get("content").and_then(Value::as_array) {
						for part in content {
							if let Some(content) = part.get("text").and_then(Value::as_str) {
								let offset = text.encode_utf16().count();
								citations.extend(parse_citations(
									part,
									offset,
									content.encode_utf16().count(),
								)?);
								if citations.len() > 100 {
									return Err(AiError::new(
										ErrorKind::InvalidOutput,
										"provider exceeded the aggregate URL citation limit",
									));
								}
								append_file_citations(&mut file_citations, part)?;
								text.push_str(content);
							}
						}
					}
				}
			}
			if text.is_empty() {
				if let Some(output) = value.get("output_text").and_then(Value::as_str) {
					text.push_str(output);
				}
			}
		}
		ApiStyle::ChatCompletions => {
			let message = value.pointer("/choices/0/message").ok_or_else(|| {
				AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider returned no completion",
				)
			})?;
			if let Some(content) = message.get("content").and_then(Value::as_str) {
				text.push_str(content);
			}
			if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
				for call in calls {
					tools.push(tool_call(
						call.get("id"),
						call.pointer("/function/name"),
						call.pointer("/function/arguments"),
					)?);
				}
			}
			if value
				.pointer("/choices/0/finish_reason")
				.and_then(Value::as_str)
				.is_some_and(|reason| !matches!(reason, "stop" | "tool_calls"))
			{
				return Err(AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider completion was truncated or refused",
				));
			}
		}
	}
	if text.is_empty() && tools.is_empty() && !hosted_calls.iter().any(|call| matches!(call, HostedToolCall::ImageGeneration { .. })) {
		return Err(AiError::new(
			ErrorKind::InvalidOutput,
			"AI provider returned neither text nor tool calls",
		));
	}
	Ok(ProviderResponse {
		hosted_calls,
		citations,
		file_citations,
		text,
		tool_calls: tools,
		model: value
			.get("model")
			.and_then(Value::as_str)
			.unwrap_or(model)
			.into(),
		usage: response_usage(value, provider),
		provider_response_id: value.get("id").and_then(Value::as_str).map(str::to_owned),
	})
}
/// Validates model tool arguments as JSON and rejects missing call identities.
fn tool_call(
	id: Option<&Value>,
	name: Option<&Value>,
	arguments: Option<&Value>,
) -> Result<ToolCall, AiError> {
	let id = id
		.and_then(Value::as_str)
		.filter(|value| !value.is_empty())
		.ok_or_else(|| {
			AiError::new(
				ErrorKind::InvalidOutput,
				"AI tool call is missing its identity",
			)
		})?;
	let name = name
		.and_then(Value::as_str)
		.filter(|value| !value.is_empty() && *value != super::computer::NATIVE_CALL
			&& *value != super::coding_file_editor::NATIVE_CALL && *value != super::coding_shell::NATIVE_CALL)
		.ok_or_else(|| {
			AiError::new(ErrorKind::InvalidOutput, "AI tool call is missing its name")
		})?;
	let arguments = arguments.and_then(Value::as_str).ok_or_else(|| {
		AiError::new(
			ErrorKind::InvalidOutput,
			"AI tool arguments are not JSON text",
		)
	})?;
	Ok(ToolCall {
		id: id.into(),
		name: name.into(),
		arguments: serde_json::from_str(arguments).map_err(|_| {
			AiError::new(
				ErrorKind::InvalidOutput,
				"AI tool arguments contain invalid JSON",
			)
		})?,
	})
}
/// Maps known provider codes and HTTP status into safe request-local retry/failover decisions.
fn provider_error(
	status: u16,
	value: &Value,
	id: Option<String>,
	retry_after_ms: Option<u64>,
	provider: &str,
) -> AiError {
	let error = value
		.get("error")
		.or_else(|| value.pointer("/response/error"))
		.unwrap_or(value);
	let explicit_code = error.get("code").and_then(Value::as_str);
	let message = error.get("message").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
	let context_limit = explicit_code == Some(CONTEXT_LIMIT_EXCEEDED_CODE) || explicit_code.is_none()
		&& (message.contains("exceeds the context window") || message.contains(CONTEXT_LIMIT_EXCEEDED_CODE));
	let code = error
		.get("code")
		.or_else(|| error.get("type"))
		.and_then(Value::as_str)
		.filter(|value| {
			value.len() <= 128
				&& value
					.bytes()
					.all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
		})
		.map(str::to_owned);
	let kind = if context_limit {
		ErrorKind::Request
	} else if matches!(
		code.as_deref(),
		Some("insufficient_quota" | "billing_hard_limit_reached")
	) || message.contains("no credits remaining")
	{
		ErrorKind::Quota
	} else if status == 429 || code.as_deref() == Some("rate_limit_exceeded") {
		ErrorKind::RateLimited
	} else if status == 408 || status == 409
		|| status >= 500
		|| matches!(
			code.as_deref(),
			Some("server_error" | "service_unavailable" | "overloaded" | "overloaded_error")
		) {
		ErrorKind::Unavailable
	} else {
		ErrorKind::Request
	};
	let mut result = AiError::new(
		kind,
		match kind {
			ErrorKind::Quota => "AI provider quota is exhausted",
			ErrorKind::RateLimited => "AI provider is throttling this request",
			ErrorKind::Unavailable => "AI provider is temporarily unavailable",
			_ => "AI provider rejected this request",
		},
	);
	result.status = Some(status);
	result.code = if context_limit { Some(CONTEXT_LIMIT_EXCEEDED_CODE.into()) } else { code };
	result.request_id = id;
	result.retry_after_ms = retry_after_ms;
	let measured = if value.get("usage").is_some() {
		Some(value)
	} else {
		value
			.get("response")
			.filter(|value| value.get("usage").is_some())
	};
	result.usage = measured.map(|value| Box::new(response_usage(value, provider)));
	result
}
/// Retains only bounded printable provider trace identifiers.
fn request_id(headers: &reqwest::header::HeaderMap) -> Option<String> {
	headers
		.get("x-request-id")
		.and_then(|value| value.to_str().ok())
		.filter(|value| value.len() <= 128 && value.bytes().all(|byte| byte.is_ascii_graphic()))
		.map(str::to_owned)
}
/// Honors bounded millisecond/second provider retry hints without unbounded delays.
fn retry_delay(headers: &reqwest::header::HeaderMap) -> Option<u64> {
	headers
		.get("retry-after-ms")
		.and_then(|value| value.to_str().ok()?.parse::<u64>().ok())
		.or_else(|| {
			headers
				.get("retry-after")
				.and_then(|value| value.to_str().ok()?.parse::<u64>().ok()?.checked_mul(1000))
		})
		.map(|value| value.clamp(1, 30_000))
}

/// Incremental bounded SSE framing over original UTF-8 bytes and CR/LF/CRLF boundaries.
#[derive(Default)]
pub(crate) struct SseDecoder {
	line: Vec<u8>,
	data: Vec<String>,
	data_bytes: usize,
	skip_lf: bool,
	event_open: bool,
	event_bytes: usize,
}
impl SseDecoder {
	/// Consumes arbitrary fragments and returns only complete blank-boundary events.
	pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<Vec<String>, AiError> {
		let mut events = vec![];
		for byte in bytes {
			if self.skip_lf {
				self.skip_lf = false;
				if *byte == b'\n' {
					continue;
				}
			}
			if matches!(*byte, b'\r' | b'\n') {
				self.finish_line(&mut events)?;
				self.skip_lf = *byte == b'\r';
			} else {
				if self.line.len() + self.data_bytes >= self.event_bytes.max(1_048_576) {
					return Err(AiError::new(
						ErrorKind::InvalidOutput,
						"AI stream event exceeded its byte limit",
					));
				}
				self.line.push(*byte);
			}
		}
		Ok(events)
	}
	/// Joins data fields while ignoring comments and other declared SSE fields.
	fn finish_line(&mut self, events: &mut Vec<String>) -> Result<(), AiError> {
		if self.line.is_empty() {
			if !self.data.is_empty() {
				events.push(self.data.join("\n"));
			}
			self.data.clear();
			self.data_bytes = 0;
			self.event_open = false;
			return Ok(());
		}
		let line = std::str::from_utf8(&self.line).map_err(|_| {
			AiError::new(ErrorKind::InvalidOutput, "AI stream contains invalid UTF-8")
		})?;
		if !line.starts_with(':') {
			self.event_open = true;
			let data = if line == "data" {
				Some("")
			} else {
				line.strip_prefix("data:")
					.map(|value| value.strip_prefix(' ').unwrap_or(value))
			};
			if let Some(data) = data {
				self.data_bytes += data.len() + 1;
				self.data.push(data.into());
			}
		}
		self.line.clear();
		Ok(())
	}
	/// Rejects truncated lines or events even when an earlier completion event was observed.
	pub(crate) fn finish(&self) -> Result<(), AiError> {
		if self.line.is_empty() && !self.event_open && self.data.is_empty() {
			Ok(())
		} else {
			Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI stream ended inside an incomplete event",
			))
		}
	}
}
/// Per-stream aggregation whose state cannot leak between attempts or sibling requests.
struct StreamState {
	style: ApiStyle,
	provider: String,
	model: String,
	text: String,
	tools: BTreeMap<usize, (String, String, String)>,
	terminal: Option<ProviderResponse>,
	done: bool,
	compacting: bool,
	usage: TokenUsage,
}
impl StreamState {
	/// Starts one empty stream without considering previous requests' retry state.
	fn new(style: ApiStyle, model: &str, provider: &str) -> Self {
		Self {
			style,
			provider: provider.into(),
			model: model.into(),
			text: String::new(),
			tools: BTreeMap::new(),
			terminal: None,
			done: false,
			compacting: false,
			usage: TokenUsage::default(),
		}
	}
	/// Parses one complete event and publishes text or committed, display-safe context activity.
	async fn event(
		&mut self,
		data: &str,
		context: &CallContext,
		window: Option<NonZeroU32>,
		id: Option<String>,
		budget: Option<&mut BudgetFlight>,
	) -> Result<(), AiError> {
		if data == "[DONE]" {
			if let Some(budget) = budget {
				budget.done();
			}
			self.done = true;
			return Ok(());
		}
		let event: Value = serde_json::from_str(data).map_err(|_| {
			AiError::new(
				ErrorKind::InvalidOutput,
				"AI stream contains invalid event JSON",
			)
		})?;
		if let Some(budget) = budget {
			budget.event(&event);
		}
		if event.get("error").is_some_and(|error| !error.is_null())
			|| event
				.pointer("/response/error")
				.is_some_and(|error| !error.is_null())
			|| event.get("type").and_then(Value::as_str) == Some("error")
		{
			return Err(provider_error(200, &event, id, None, &self.provider));
		}
		match self.style {
			ApiStyle::Responses => match event.get("type").and_then(Value::as_str) {
				Some("response.output_item.added")
					if !self.compacting && event["item"]["type"] == "compaction" => {
						if let Some(reporter) = &context.model_context {
							reporter.record(context, &self.model, window, ContextStatus::Compacting, None).await?;
						}
						self.compacting = true;
					}
				Some("response.output_text.delta") => {
					let delta = event.get("delta").and_then(Value::as_str).ok_or_else(|| {
						AiError::new(ErrorKind::InvalidOutput, "AI text delta must be text")
					})?;
					self.text.push_str(delta);
					context.emit(AiEvent::TextDelta {
						delta: delta.into(),
					});
				}
				Some("response.completed") => {
					let response = event.get("response").ok_or_else(|| {
							AiError::new(
								ErrorKind::InvalidOutput,
								"AI terminal event has no response",
							)
						})?;
					self.terminal = Some(parse_response(
						response,
						self.style,
						&self.model,
						&self.provider,
					)?);
					if let Some(call) = context.model_compaction.as_deref() {
						call.observe(response)?;
					}
					self.done = true;
				}
				Some("response.failed" | "response.incomplete") => {
					return Err(AiError::new(
						ErrorKind::InvalidOutput,
						"AI provider stream did not complete",
					));
				}
				_ => {}
			},
			ApiStyle::ChatCompletions => {
				if let Some(model) = event.get("model").and_then(Value::as_str) {
					self.model = model.into();
				}
				if event.get("usage").is_some_and(|usage| !usage.is_null()) {
					self.usage = response_usage(&event, &self.provider);
				}
				if let Some(delta) = event
					.pointer("/choices/0/delta/content")
					.and_then(Value::as_str)
				{
					self.text.push_str(delta);
					context.emit(AiEvent::TextDelta {
						delta: delta.into(),
					});
				}
				if let Some(calls) = event
					.pointer("/choices/0/delta/tool_calls")
					.and_then(Value::as_array)
				{
					for call in calls {
						let index = call.get("index").and_then(Value::as_u64).ok_or_else(|| {
							AiError::new(
								ErrorKind::InvalidOutput,
								"AI streamed tool call has no index",
							)
						})? as usize;
						if index >= 128 {
							return Err(AiError::new(
								ErrorKind::InvalidOutput,
								"AI provider requested too many tools",
							));
						}
						let entry = self.tools.entry(index).or_default();
						if let Some(value) = call.get("id").and_then(Value::as_str) {
							entry.0.push_str(value);
						}
						if let Some(value) = call.pointer("/function/name").and_then(Value::as_str)
						{
							entry.1.push_str(value);
						}
						if let Some(value) =
							call.pointer("/function/arguments").and_then(Value::as_str)
						{
							entry.2.push_str(value);
						}
					}
				}
				if event
					.pointer("/choices/0/finish_reason")
					.and_then(Value::as_str)
					.is_some_and(|reason| !matches!(reason, "stop" | "tool_calls"))
				{
					return Err(AiError::new(
						ErrorKind::InvalidOutput,
						"AI stream was truncated or refused",
					));
				}
			}
		}
		Ok(())
	}
	/// Requires an explicit terminal event and returns the authoritative complete response.
	fn finish(self) -> Result<ProviderResponse, AiError> {
		if !self.done {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI stream ended without explicit completion",
			));
		}
		if let Some(response) = self.terminal {
			return Ok(response);
		}
		if matches!(self.style, ApiStyle::Responses) {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI Responses stream has no confirmed terminal response",
			));
		}
		let calls = self
			.tools
			.into_values()
			.map(|(id, name, args)| {
				tool_call(
					Some(&Value::String(id)),
					Some(&Value::String(name)),
					Some(&Value::String(args)),
				)
			})
			.collect::<Result<Vec<_>, _>>()?;
		if self.text.is_empty() && calls.is_empty() {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI provider returned no stream output",
			));
		}
		Ok(ProviderResponse {
			hosted_calls: vec![],
			citations: vec![],
			file_citations: vec![],
			text: self.text,
			tool_calls: calls,
			model: self.model,
			usage: self.usage,
			provider_response_id: None,
		})
	}
}
