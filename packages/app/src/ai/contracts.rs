//! Provider-independent AI requests, outcomes, policy hooks and typed events.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::queue::Cancellation;

/// Sendable provider and policy operation owned by the calling request.
pub type AiFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, AiError>> + Send + 'a>>;
/// Application event observer; observers must perform bounded, nonblocking work.
pub type EventSink = Arc<dyn Fn(AiEvent) + Send + Sync>;

/// Public recovery code for a provider refusal at its input context limit.
pub const CONTEXT_LIMIT_EXCEEDED_CODE: &str = "context_length_exceeded";

/// Public error code for an app-owned budget refusal before dispatch.
pub const PROVIDER_BUDGET_DENIED_CODE: &str = "provider_budget_denied";

/// Public code for an application-owned spending refusal before provider dispatch.
pub const ALLOWANCE_EXCEEDED_CODE: &str = "ai_allowance_exceeded";

/// Stable failure categories without credentials, prompts or raw provider bodies.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
	Configuration,
	Cancelled,
	Timeout,
	Quota,
	RateLimited,
	Unavailable,
	Request,
	InvalidOutput,
	Tool,
	TurnLimit,
	Ownership,
	Conflict,
	/// A durable child operation is outstanding; the queue may yield its worker slot.
	Waiting,
	Persistence,
}
/// A request-local failure with safe diagnostics and a bounded retry hint.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AiError {
	pub kind: ErrorKind,
	pub message: String,
	pub status: Option<u16>,
	pub code: Option<String>,
	pub request_id: Option<String>,
	pub retry_after_ms: Option<u64>,
	/// Private normalized usage survives a failed provider response for exact settlement.
	#[serde(skip)]
	pub usage: Option<Box<TokenUsage>>,
}
impl AiError {
	/// Checks the known recovery code without inspecting arbitrary diagnostic text.
	pub fn is_context_limit_exceeded(&self) -> bool {
		self.code.as_deref() == Some(CONTEXT_LIMIT_EXCEEDED_CODE)
	}

	/// Indicates that the HTTP adapter declined to dispatch against observed capacity.
	pub(super) fn is_learned_capacity_deferral(&self) -> bool {
		self.kind == ErrorKind::RateLimited && self.status.is_none() && self.code.as_deref() == Some(super::provider_capacity::CAPACITY_DEFERRED)
	}

	/// Identifies a provider adapter decision made before any JSON request was dispatched.
	pub(super) fn is_provider_admission_refusal(&self) -> bool {
		self.is_learned_capacity_deferral() || self.is_provider_budget_denied() || self.is_run_credit_refused()
	}

	/// Checks for a local refusal by the wallet or the individual run's credit limit.
	pub fn is_run_credit_refused(&self) -> bool {
		self.kind == ErrorKind::Request && self.status.is_none() && matches!(
			self.code.as_deref(),
			Some(super::RUN_CREDITS_EXHAUSTED_CODE | super::RUN_CREDIT_LIMIT_CODE)
		)
	}

	/// Checks whether the adapter refused to dispatch under the app-owned budget policy.
	pub fn is_provider_budget_denied(&self) -> bool {
		self.kind == ErrorKind::Request && self.status.is_none()
			&& self.code.as_deref() == Some(PROVIDER_BUDGET_DENIED_CODE)
	}
	/// Creates a safe error without retaining protected provider input or response data.
	pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
		Self {
			kind,
			message: message.into(),
			status: None,
			code: None,
			request_id: None,
			retry_after_ms: None,
			usage: None,
		}
	}
	/// Allows failover only for availability, throttling and exhausted provider capacity.
	pub fn failoverable(&self) -> bool {
		matches!(
			self.kind,
			ErrorKind::Timeout | ErrorKind::Quota | ErrorKind::RateLimited | ErrorKind::Unavailable
		)
	}
	/// Allows bounded same-provider retries only for transport/server availability failures.
	pub fn retryable(&self) -> bool {
		matches!(self.kind, ErrorKind::Unavailable | ErrorKind::Timeout)
	}
}
impl std::fmt::Display for AiError {
	/// Exposes only the sanitized public error message.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.message)
	}
}
impl std::error::Error for AiError {}

/// Stable diagnostic for a provider that stopped sending response bytes.
pub const PROVIDER_INACTIVITY_TIMEOUT_CODE: &str = "ai_provider_inactivity_timeout";

/// Trusted application identity and cancellation propagated through provider and tool calls.
#[derive(Clone, Default)]
pub struct CallContext {
	pub user: Option<String>,
	pub scope: Option<String>,
	/// Scope authority minted by the workflow runtime for a system-owned conversation.
	#[doc(hidden)]
	pub workflow_owner: Option<WorkflowOwner>,
	/// Optional trusted agent-family fields saved and verified at conversation admission.
	pub conversation_metadata: Option<std::collections::BTreeMap<String, Option<String>>>,
	pub conversation_id: Option<String>,
	pub parent_request_id: Option<String>,
	pub request_id: Option<String>,
	pub root_request_id: Option<String>,
	/// Trusted durable writer generation, replaced by the runtime on every leased attempt.
	pub writer_fence: Option<u64>,
	/// Actual auxiliary queue lease, supplied by its native worker rather than model arguments or persisted public input.
	pub queue_delivery: Option<QueueDeliveryFence>,
	/// Trusted auxiliary settings overwritten from the actual typed image or embedding call.
	pub auxiliary: Option<AuxiliaryOperation>,
	/// Internal model context owned by the active agent call.
	#[doc(hidden)]
	pub model_compaction: Option<Arc<super::CompactionCall>>,
	/// Fenced publisher used only for a durably admitted agent's model calls.
	#[doc(hidden)]
	pub model_context: Option<Arc<super::ContextReporter>>,
	/// App-selected private storage for provider-hosted images in this model turn.
	#[doc(hidden)]
	pub hosted_image_store: Option<super::HostedImageStore>,
	/// Trusted run configuration for the physical browser tool.
	#[doc(hidden)]
	pub computer: Option<super::ComputerToolConfig>,
	/// Enables the registered native file editor for this model request.
	#[doc(hidden)]
	pub native_file_editor: bool,
	/// Enables the registered workspace shell for this model request.
	#[doc(hidden)]
	pub native_shell: bool,
	/// Selects the Responses connection for model-only tool images.
	#[doc(hidden)]
	pub tool_images: bool,
	/// Private image references can be reopened during the next provider call.
	#[doc(hidden)]
	pub compact_hosted_images: bool,
	/// Provider framing allowance derived from the registered tools for this call.
	#[doc(hidden)]
	pub stream_event_bytes: usize,
	/// Tools whose application callbacks own validation of the original input.
	#[doc(hidden)]
	pub callback_validated_tools: Option<Arc<std::collections::BTreeSet<String>>>,
	/// Internal marker and optional processing tier for a direct Responses prompt.
	#[doc(hidden)]
	pub direct_response: Option<String>,
	/// Trusted override of the app's configured provider order and per-attempt models.
	pub provider_selection: Option<super::ProviderSelection>,
	/// Agent-owned selection that keeps subsequent tool turns on the accepted provider and model.
	#[doc(hidden)]
	pub provider_run: Option<Arc<std::sync::OnceLock<(String, String)>>>,
	/// Approved provider routes for this agent execution, including later tool turns.
	#[doc(hidden)]
	pub allowance_approvals: Option<Arc<AllowanceApprovals>>,
	pub operation: String,
	pub cancellation: Cancellation,
	pub deadline: Option<Instant>,
	pub estimated_tokens: Option<u64>,
	pub events: Option<EventSink>,
	/// Per-attempt callbacks supplied by the active queued agent's host.
	#[doc(hidden)]
	pub queued_attempt_scope: Option<Arc<dyn super::QueuedAttemptScope>>,
	/// Trusted application credit classification; model arguments cannot create a charge.
	pub usage: Option<UsageCharge>,
}

/// Opaque workflow scope authority created by the graph runtime.
#[doc(hidden)]
#[derive(Clone)]
pub struct WorkflowOwner(Arc<str>);

/// Keeps allowance checks at the provider-route boundary of an agent execution.
#[doc(hidden)]
#[derive(Default)]
pub struct AllowanceApprovals(pub(super) tokio::sync::Mutex<std::collections::BTreeSet<(String, String)>>);

/// Trusted current delivery identity for independently leased image or other auxiliary jobs.
///
/// Application policy compares both fields with durable database time immediately before
/// provider dispatch. A job ID alone does not distinguish a stale worker from its replacement.
#[derive(Clone)]
pub struct QueueDeliveryFence {
	pub job_id: String,
	pub lease_token: String,
}

/// Application-owned fixed credit charge, distinct from measured provider cost and capacity reservations.
#[derive(Clone, Debug)]
pub struct UsageCharge {
	pub bucket: String,
	pub credits: u32,
	pub idempotency_key: Option<String>,
}
impl CallContext {
	/// Binds an app-owned workflow execution to a scope without an interactive user.
	pub(crate) fn for_workflow(run_id: String, cancellation: Cancellation) -> Self {
		Self {
			workflow_owner: Some(WorkflowOwner(Arc::from(run_id.as_str()))),
			scope: Some(run_id),
			cancellation,
			..Self::default()
		}
	}

	/// Checks trusted conversation authority without admitting anonymous scope lookups.
	pub(crate) fn has_owner(&self) -> bool {
		self.user.is_some() || self.workflow_owner.as_ref().is_some_and(|owner| {
			self.scope.as_deref() == Some(owner.0.as_ref())
		})
	}

	/// Resolves the remaining operation allowance without extending a caller's deadline.
	pub fn timeout(&self, default: Duration) -> Duration {
		self.deadline.map_or(default, |deadline| {
			deadline
				.saturating_duration_since(Instant::now())
				.min(default)
		})
	}
	/// Emits one event to the request-owned observer.
	pub fn emit(&self, event: AiEvent) {
		if let Some(sink) = &self.events {
			sink(event);
		}
	}
}

/// A model input item that preserves tool-call identities across subsequent turns.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InputItem {
	Message {
		role: String,
		content: String,
	},
	/// Durable file IDs paired with user text. Resolved image bytes and document sources stay transient.
	UserFiles {
		content: String,
		files: Vec<String>,
		#[serde(skip)]
		images: Vec<ModelImage>,
		#[serde(skip)]
		documents: Vec<super::ModelDocument>,
	},
	/// Interleaves application-provided user text and private images within one message.
	UserContent { parts: Vec<UserInputPart> },
	ToolCall {
		id: String,
		name: String,
		arguments: Value,
	},
	/// A native Responses file edit whose arguments are saved for history and recovery.
	ApplyPatchCall {
		id: String,
		operation: Value,
	},
	/// Native command action whose results replay by the original provider identity.
	ShellCall { id: String, action: Value },
	ToolResult {
		id: String,
		output: Value,
	},
	/// An already formatted tool answer carried as plain text through saved turns.
	ToolTextResult {
		id: String,
		text: String,
	},
	Image {
		source: ModelImageSource,
		image: ModelImage,
	},
	/// A completed provider-owned action, never executable through the application's function registry.
	HostedToolCall {
		call: HostedToolCall,
	},
	/// Current-run native computer call or screenshot. Only the opaque identity survives a checkpoint.
	Computer {
		id: String,
		#[serde(skip)]
		wire: super::ComputerInput,
	},
	/// Final provider text with its original source annotations.
	AttributedMessage {
		role: String,
		content: String,
		citations: Vec<UrlCitation>,
		#[serde(default, skip_serializing_if = "Vec::is_empty")]
		file_citations: Vec<FileCitation>,
	},
}

/// One entry in ordered user content supplied by trusted application code.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum UserInputPart {
	/// Model-visible text from the application.
	Text(String),
	/// A private raster whose bytes stay in the live provider input.
	Image(ModelImage),
}

/// Bounded hosted search context selected by trusted application configuration.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchContextSize {
	Low,
	#[default]
	Medium,
	High,
}

/// Provider-executed capabilities remain distinct from application function definitions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostedTool {
	WebSearch {
		search_context_size: SearchContextSize,
		max_calls: u8,
	},
	/// Retrieves files from vector stores authorized by the application.
	FileSearch {
		vector_store_ids: Vec<String>,
		max_num_results: Option<u8>,
		include_search_results: bool,
		filters: Option<Value>,
		ranking_options: Option<Value>,
		max_calls: u8,
	},
	/// Lets the Responses model generate a bounded image during the agent turn.
	ImageGeneration {
		#[serde(flatten)]
		options: super::HostedImageOptions,
		max_calls: u8,
	},
}

impl HostedTool {
	/// Returns the ceiling this capability places on the response's combined hosted actions.
	pub(super) fn max_calls(&self) -> u8 {
		match self {
			Self::WebSearch { max_calls, .. } | Self::FileSearch { max_calls, .. } | Self::ImageGeneration { max_calls, .. } => *max_calls,
		}
	}

	/// Validates application-owned file retrieval settings before dispatch.
	pub fn validate(&self) -> Result<(), AiError> {
		let invalid = || AiError::new(ErrorKind::Request, "invalid hosted search configuration");
		if !(1..=8).contains(&self.max_calls()) {
			return Err(invalid());
		}
		if let Self::ImageGeneration { options, .. } = self {
			return options.validate();
		}
		if let Self::FileSearch { vector_store_ids, max_num_results, filters, ranking_options, .. } = self {
			if vector_store_ids.is_empty() || vector_store_ids.iter().map(String::len).sum::<usize>() > 8 * 1024
				|| vector_store_ids.iter().any(|id| {
					id.len() > 200 || id.strip_prefix("vs_").is_none_or(|key|
						key.is_empty() || !key.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')))
				})
				|| max_num_results.is_some_and(|limit| !(1..=50).contains(&limit))
				|| [filters, ranking_options].into_iter().flatten().any(|value| {
					!value.is_object() || serde_json::to_vec(value).map_or(true, |bytes| bytes.len() > 16 * 1024)
				})
			{
				return Err(invalid());
			}
		}
		Ok(())
	}
}

/// Terminal state of an actual hosted tool item returned by the provider.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostedToolStatus {
	Completed,
	Failed,
	Incomplete,
}

/// One bounded hosted search receipt, including actual provider query/action/source metadata.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostedToolCall {
	WebSearch {
		id: String,
		status: HostedToolStatus,
		action: Value,
	},
	FileSearch {
		id: String,
		status: HostedToolStatus,
		queries: Vec<String>,
		#[serde(default, skip_serializing_if = "Option::is_none")]
		results: Option<Vec<Value>>,
	},
	ImageGeneration {
		#[serde(flatten)]
		image: super::HostedImageCall,
	},
}
impl HostedToolCall {
	/// Returns the actual stable provider item identity for durable deduplication.
	pub fn id(&self) -> &str {
		match self {
			Self::WebSearch { id, .. } | Self::FileSearch { id, .. } => id,
			Self::ImageGeneration { image } => &image.id,
		}
	}
	/// Returns the provider's wire name for stream events and saved history.
	pub fn name(&self) -> &'static str {
		match self {
			Self::WebSearch { .. } => "web_search_call",
			Self::FileSearch { .. } => "file_search_call",
			Self::ImageGeneration { .. } => "image_generation_call",
		}
	}
	/// Exposes observed query inputs for the ordinary tool activity protocol.
	pub fn arguments(&self) -> Value {
		match self {
			Self::WebSearch { action, .. } => action.clone(),
			Self::FileSearch { queries, .. } => serde_json::json!({"queries":queries}),
			Self::ImageGeneration { .. } => serde_json::json!({}),
		}
	}
	/// Returns a completed provider item in its Responses input spelling without turning it into a function call.
	pub fn response_item(&self) -> Value {
		match self {
			Self::WebSearch { id, status, action } => {
				serde_json::json!({"type":"web_search_call","id":id,"status":status,"action":action})
			}
			Self::FileSearch { id, status, queries, results } => {
				serde_json::json!({"type":"file_search_call","id":id,"status":status,"queries":queries,"results":results})
			}
			Self::ImageGeneration { image } => image.response_item(),
		}
	}
	/// Supplies display-safe actual action metadata without provider credentials or internal billing records.
	pub fn result(&self) -> Value {
		match self {
			Self::WebSearch { status, action, .. } => {
				serde_json::json!({"status":if *status==HostedToolStatus::Completed{"success"}else{"error"},"action":action})
			}
			Self::FileSearch { status, queries, results, .. } => {
				serde_json::json!({"status":if *status==HostedToolStatus::Completed{"success"}else{"error"},"queries":queries,"results":results})
			}
			Self::ImageGeneration { image } => image.result(),
		}
	}
}

/// Actual provider URL annotation; offsets address the original provider message rather than synthesized source claims.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UrlCitation {
	pub url: String,
	pub title: String,
	pub start_index: usize,
	pub end_index: usize,
}

/// Provider file reference for the original response, without a public download URL.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileCitation {
	pub file_id: String,
	pub title: String,
	pub index: usize,
}

/// Explicit image provenance supports both recovered tools and trusted direct multimodal application requests.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ModelImageSource {
	ToolCall { id: String },
	/// Associates private image bytes with a live function result.
	ToolOutput { id: String },
	Application { label: String },
}

/// Provider-visible image detail chosen by trusted application tools rather than remote webpage metadata.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImageDetail {
	Low,
	#[default]
	High,
	Auto,
}

/// A bounded in-memory model attachment; private bytes are never serialized into audit/history rows.
#[derive(Clone, Serialize, Deserialize)]
pub struct ModelImage {
	pub media_type: String,
	pub detail: ImageDetail,
	pub sha256: String,
	pub byte_length: usize,
	#[serde(skip)]
	bytes: Arc<[u8]>,
}
impl std::fmt::Debug for ModelImage {
	/// Formats safe image identity and resource metadata without displaying encoded image contents.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter
			.debug_struct("ModelImage")
			.field("media_type", &self.media_type)
			.field("detail", &self.detail)
			.field("sha256", &self.sha256)
			.field("byte_length", &self.byte_length)
			.finish()
	}
}
impl ModelImage {
	/// Admits only bounded supported raster bytes; callers own decoding, pixel bounds and tenant authorization.
	pub fn new(
		media_type: impl Into<String>,
		bytes: Vec<u8>,
		detail: ImageDetail,
	) -> Result<Self, AiError> {
		use sha2::{Digest, Sha256};
		let media_type = media_type.into();
		let signature = Self::matches_signature(&media_type, &bytes);
		if bytes.is_empty() || bytes.len() > 8 * 1024 * 1024 || !signature {
			return Err(AiError::new(
				ErrorKind::Tool,
				"model images require bounded PNG, JPEG, WebP or GIF bytes",
			));
		}
		Ok(Self {
			sha256: format!("{:x}", Sha256::digest(&bytes)),
			byte_length: bytes.len(),
			media_type,
			detail,
			bytes: bytes.into(),
		})
	}
	/// Returns the exact validated bytes only at a trusted provider/tool boundary.
	pub fn bytes(&self) -> &[u8] {
		&self.bytes
	}
	/// Refuses deserialized audit metadata or mutated descriptors instead of sending a fabricated empty image.
	pub fn validate(&self) -> Result<(), AiError> {
		use sha2::{Digest, Sha256};
		if self.bytes.is_empty()
			|| self.bytes.len() != self.byte_length
			|| self.byte_length > 8 * 1024 * 1024
			|| !Self::matches_signature(&self.media_type, &self.bytes)
			|| self.sha256 != format!("{:x}", Sha256::digest(&self.bytes))
		{
			return Err(AiError::new(
				ErrorKind::Tool,
				"model image bytes are unavailable or invalid",
			));
		}
		Ok(())
	}
	/// Checks the declared wire type against the allowed raster format signature.
	pub fn matches_signature(media_type: &str, bytes: &[u8]) -> bool {
		match media_type {
			"image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
			"image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
			"image/webp" => bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
			"image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
			_ => false,
		}
	}
}

/// One explicitly typed tool attachment; no URL fetch or executable payload is inferred from ordinary tool JSON.
#[derive(Clone, Debug)]
pub enum ModelAttachment {
	Image(ModelImage),
}
/// Executable-tool metadata sent to the model; code remains in the application tool registry.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolDefinition {
	pub name: String,
	pub description: String,
	pub parameters: Value,
}
impl ToolDefinition {
	/// Converts source optional properties into required nullable provider fields while preserving the original runtime schema.
	pub(crate) fn provider_parameters(&self) -> Result<Value, AiError> {
		let mut schema = self.parameters.clone();
		strict_parameters(&mut schema, 0)?;
		Ok(schema)
	}
	/// Removes only provider-added null sentinels for optional nonnullable arguments, including nested objects and arrays.
	pub(crate) fn normalize_arguments(&self, arguments: &Value) -> Result<Value, AiError> {
		let mut value = arguments.clone();
		normalize_arguments(&self.parameters, &self.parameters, &mut value, 0)?;
		Ok(value)
	}
}

/// Recognizes explicit nullable source constraints, following only local references under a finite schema-depth bound.
fn nullable(schema: &Value, root: &Value, depth: usize) -> bool {
	if depth > 64 {
		return false;
	}
	if let Some(reference) = schema["$ref"]
		.as_str()
		.and_then(|reference| reference.strip_prefix('#'))
		.and_then(|reference| root.pointer(reference))
	{
		return nullable(reference, root, depth + 1);
	}
	if schema == &Value::Bool(true)
		|| schema["type"] == "null"
		|| schema["type"]
			.as_array()
			.is_some_and(|types| types.iter().any(|value| value == "null"))
		|| schema["enum"]
			.as_array()
			.is_some_and(|values| values.iter().any(Value::is_null))
		|| schema.get("const").is_some_and(Value::is_null)
	{
		return true;
	}
	for kind in ["anyOf", "oneOf"] {
		if schema[kind]
			.as_array()
			.is_some_and(|entries| entries.iter().any(|entry| nullable(entry, root, depth + 1)))
		{
			return true;
		}
	}
	schema["allOf"].as_array().is_some_and(|entries| {
		!entries.is_empty() && entries.iter().all(|entry| nullable(entry, root, depth + 1))
	})
}

/// Applies the SDK's strict object normalization without modifying the application-owned tool definition or inventing required values.
fn strict_parameters(schema: &mut Value, depth: usize) -> Result<(), AiError> {
	if depth > 64 {
		return Err(AiError::new(
			ErrorKind::Configuration,
			"tool schema exceeds its nesting limit",
		));
	}
	if !schema.is_object() {
		return Ok(());
	}
	if schema["type"] == "object"
		|| schema["properties"].is_object()
		|| schema["type"]
			.as_array()
			.is_some_and(|types| types.iter().any(|value| value == "object"))
	{
		let required = schema["required"].as_array().cloned().unwrap_or_default();
		let properties = schema
			.as_object_mut()
			.expect("checked schema object")
			.entry("properties")
			.or_insert_with(|| serde_json::json!({}));
		let properties = properties.as_object_mut().ok_or_else(|| {
			AiError::new(
				ErrorKind::Configuration,
				"tool object properties are invalid",
			)
		})?;
		for (name, property) in properties.iter_mut() {
			strict_parameters(property, depth + 1)?;
			if !required.iter().any(|value| value == name) && !nullable(property, property, 0) {
				let original = std::mem::replace(property, Value::Null);
				let mut wrapped = serde_json::json!({"anyOf":[original,{"type":"null"}]});
				if let Some(description) = wrapped["anyOf"][0].get("description").cloned() {
					wrapped["description"] = description;
				}
				*property = wrapped;
			}
		}
		let required = properties
			.keys()
			.cloned()
			.map(Value::String)
			.collect::<Vec<_>>();
		schema["required"] = Value::Array(required);
		schema["additionalProperties"] = Value::Bool(false);
	}
	for kind in ["$defs", "definitions"] {
		if let Some(entries) = schema.get_mut(kind).and_then(Value::as_object_mut) {
			for entry in entries.values_mut() {
				strict_parameters(entry, depth + 1)?;
			}
		}
	}
	for kind in ["anyOf", "allOf", "oneOf"] {
		if let Some(entries) = schema.get_mut(kind).and_then(Value::as_array_mut) {
			for entry in entries {
				strict_parameters(entry, depth + 1)?;
			}
		}
	}
	if let Some(items) = schema.get_mut("items") {
		if let Some(items) = items.as_array_mut() {
			for item in items {
				strict_parameters(item, depth + 1)?;
			}
		} else {
			strict_parameters(items, depth + 1)?;
		}
	}
	if schema.get("default").is_some_and(Value::is_null) {
		schema
			.as_object_mut()
			.expect("checked schema object")
			.remove("default");
	}
	Ok(())
}

/// Restores optional omission semantics before validation, execution and durable effect fingerprints; declared nullable fields remain null.
fn normalize_arguments(
	schema: &Value,
	root: &Value,
	value: &mut Value,
	depth: usize,
) -> Result<(), AiError> {
	if depth > 64 {
		return Err(AiError::new(
			ErrorKind::Tool,
			"tool arguments exceed their nesting limit",
		));
	}
	if let Some(reference) = schema["$ref"]
		.as_str()
		.and_then(|reference| reference.strip_prefix('#'))
		.and_then(|reference| root.pointer(reference))
	{
		return normalize_arguments(reference, root, value, depth + 1);
	}
	if let Some(array) = value.as_array_mut() {
		if let Some(items) = schema.get("items") {
			for (index, value) in array.iter_mut().enumerate() {
				let item = items
					.as_array()
					.and_then(|items| items.get(index))
					.unwrap_or(items);
				normalize_arguments(item, root, value, depth + 1)?;
			}
		}
		return Ok(());
	}
	if let (Some(object), Some(properties)) =
		(value.as_object_mut(), schema["properties"].as_object())
	{
		let required = schema["required"].as_array();
		for (name, property) in properties {
			if object.get(name).is_some_and(Value::is_null)
				&& !required.is_some_and(|required| required.iter().any(|value| value == name))
				&& !nullable(property, root, 0)
			{
				object.remove(name);
			} else if let Some(value) = object.get_mut(name) {
				normalize_arguments(property, root, value, depth + 1)?;
			}
		}
	}
	for kind in ["anyOf", "oneOf"] {
		if let Some(entries) = schema[kind].as_array() {
			for entry in entries {
				let mut candidate = value.clone();
				normalize_arguments(entry, root, &mut candidate, depth + 1)?;
				if jsonschema::validator_for(entry)
					.is_ok_and(|validator| validator.is_valid(&candidate))
				{
					*value = candidate;
					break;
				}
			}
		}
	}
	if let Some(entries) = schema["allOf"].as_array() {
		for entry in entries {
			normalize_arguments(entry, root, value, depth + 1)?;
		}
	}
	Ok(())
}
/// Local and provider schema constraints for structured generation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StructuredSchema {
	pub name: String,
	pub schema: Value,
}
/// One model turn, independent from Responses or chat-completions wire spelling.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderRequest {
	pub instructions: String,
	pub input: Vec<InputItem>,
	pub model: Option<String>,
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reasoning_effort: Option<ReasoningEffort>,
	pub max_output_tokens: u32,
	pub tools: Vec<ToolDefinition>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub hosted_tools: Vec<HostedTool>,
	pub schema: Option<StructuredSchema>,
	pub stream: bool,
}

/// Application-selected reasoning effort shared by the file definition and provider adapters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
	None,
	Minimal,
	Low,
	Medium,
	High,
	Xhigh,
}

impl ReasoningEffort {
	/// Returns the portable spelling used in the release catalogue.
	pub fn as_str(self) -> &'static str {
		match self {
			Self::None => "none",
			Self::Minimal => "minimal",
			Self::Low => "low",
			Self::Medium => "medium",
			Self::High => "high",
			Self::Xhigh => "xhigh",
		}
	}
}
impl ProviderRequest {
	/// Reports whether this request needs a provider that owns document uploads.
	pub(super) fn has_documents(&self) -> bool {
		self.input.iter().any(|item| matches!(item, InputItem::UserFiles {documents, ..} if !documents.is_empty()))
	}

	/// Requires native hosted tools for new actions or retained provider-owned receipts.
	pub(super) fn requires_hosted_tools(&self) -> bool {
		!self.hosted_tools.is_empty()
			|| self.input.iter().any(|item| matches!(item, InputItem::HostedToolCall { .. }))
	}

	/// Keeps file search and its opaque vector store identifiers on the configured OpenAI account.
	pub(super) fn requires_file_search(&self) -> bool {
		self.hosted_tools.iter().any(|tool| matches!(tool, HostedTool::FileSearch { .. }))
			|| self.input.iter().any(|item| matches!(item, InputItem::HostedToolCall { call: HostedToolCall::FileSearch { .. } }))
	}

	/// Returns the image tool configuration if trusted application code included it in this request.
	pub(super) fn image_generation(&self) -> Option<&super::HostedImageOptions> {
		self.hosted_tools.iter().find_map(|tool| match tool {
			HostedTool::ImageGeneration { options, .. } => Some(options),
			_ => None,
		})
	}

	/// Keeps new image calls and retained image receipts on a supported OpenAI account.
	pub(super) fn requires_image_generation(&self) -> bool {
		self.image_generation().is_some() || self.input.iter().any(super::hosted_image::is_hosted_image)
	}

	/// Validates returned capabilities before any accepted image can reach application storage.
	pub(super) fn validate_hosted_output(&self, response: &ProviderResponse) -> Result<(), AiError> {
		let limit = self.hosted_tools.iter().map(|tool| tool.max_calls() as usize).min().unwrap_or(0);
		if response.hosted_calls.len() > limit || response.hosted_calls.iter().any(|call|
			!self.hosted_tools.iter().any(|tool| matches!((call, tool),
				(HostedToolCall::WebSearch { .. }, HostedTool::WebSearch { .. }) |
				(HostedToolCall::FileSearch { .. }, HostedTool::FileSearch { .. }) |
				(HostedToolCall::ImageGeneration { .. }, HostedTool::ImageGeneration { .. }))))
		{
			let mut error = AiError::new(ErrorKind::InvalidOutput, "provider exceeded its admitted hosted-tool allowance");
			error.usage = Some(Box::new(response.usage.clone()));
			return Err(error);
		}
		Ok(())
	}

	/// Applies the aggregate document budget before an adapter starts an upload.
	pub(super) fn validate_documents(&self) -> Result<(), AiError> {
		let mut count = 0;
		let mut bytes = 0;
		for item in &self.input {
			let InputItem::UserFiles { images, documents, .. } = item else { continue; };
			count += images.len() + documents.len();
			for document in documents {
				document.validate()?;
				bytes += document.size;
				if bytes > super::documents::MAX_DOCUMENT_INPUT_BYTES {
					return Err(AiError::new(ErrorKind::Request, "model document input exceeds its byte budget"));
				}
			}
		}
		if self.has_documents() && count > super::MAX_USER_FILES {
			return Err(AiError::new(ErrorKind::Request, "model file input exceeds its item budget"));
		}
		Ok(())
	}

	/// Bounds aggregate decoded image memory and rejects audit-only descriptors before provider admission.
	pub fn validate_images(&self) -> Result<(), AiError> {
		let mut capabilities = std::collections::HashSet::new();
		for tool in &self.hosted_tools {
			if !capabilities.insert(std::mem::discriminant(tool)) {
				return Err(AiError::new(ErrorKind::Request, "hosted capabilities must be unique"));
			}
			tool.validate()?;
		}
		let mut count = 0usize;
		let mut bytes = 0usize;
		for item in &self.input {
			let images = match item {
				InputItem::Image { image, .. } => std::slice::from_ref(image),
				InputItem::UserFiles { images, .. } => images.as_slice(),
				_ => &[],
			};
			let parts = match item {
				InputItem::UserContent { parts } if parts.is_empty() => {
					return Err(AiError::new(ErrorKind::Request, "ordered user content requires a text or image part"));
				}
				InputItem::UserContent { parts } => parts.as_slice(),
				_ => &[],
			};
			for image in images.iter().chain(parts.iter().filter_map(|part| match part {
				UserInputPart::Image(image) => Some(image),
				UserInputPart::Text(_) => None,
			})) {
				image.validate()?;
				count += 1;
				bytes = bytes.saturating_add(image.byte_length);
				if count > 16 || bytes > 40_000_000 {
					return Err(AiError::new(
						ErrorKind::Request,
						"model image input exceeds its aggregate count or byte budget",
					));
				}
			}
		}
		Ok(())
	}
	/// Detects a typed image that must travel with a Responses function result.
	pub(super) fn has_tool_images(&self) -> bool {
		self.input.iter().any(InputItem::is_tool_image)
	}

	/// Builds a direct text request with an explicit bounded output cap.
	pub fn text(input: TextInput) -> Self {
		Self {
			instructions: input.instructions,
			input: vec![InputItem::Message {
				role: "user".into(),
				content: input.input,
			}],
			model: input.model,
			reasoning_effort: None,
			max_output_tokens: input.max_output_tokens,
			tools: vec![],
			hosted_tools: vec![],
			schema: None,
			stream: false,
		}
	}
}

impl InputItem {
	/// Identifies a transient picture carried with a function result.
	pub(super) fn is_tool_image(&self) -> bool {
		matches!(self, Self::Image { source: ModelImageSource::ToolOutput { .. }, .. })
	}
}
/// User-facing direct generation input with model selected by application configuration.
#[derive(Clone, Debug)]
pub struct TextInput {
	pub instructions: String,
	pub input: String,
	pub model: Option<String>,
	pub max_output_tokens: u32,
}
impl TextInput {
	/// Uses the configured provider model and a1,024-token output ceiling.
	pub fn new(instructions: impl Into<String>, input: impl Into<String>) -> Self {
		Self {
			instructions: instructions.into(),
			input: input.into(),
			model: None,
			max_output_tokens: 1024,
		}
	}
}
/// Reported provider token counts; absent metrics remain unknown rather than inferred as zero.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TokenUsage {
	pub input_tokens: Option<u64>,
	pub output_tokens: Option<u64>,
	pub total_tokens: Option<u64>,
	pub reasoning_tokens: Option<u64>,
	pub cached_tokens: Option<u64>,
	pub cache_write_tokens: Option<u64>,
	pub cache_write_12h_tokens: Option<u64>,
	pub service_tier: Option<String>,
	pub service_tier_reported: bool,
	pub provider_reported_cost_usd: Option<f64>,
	pub cost_usd: Option<f64>,
	/// Priced portions of this request even when its complete cost is unknown.
	pub known_cost_usd: Option<f64>,
	pub cost_source: Option<String>,
	pub input_text_tokens: Option<u64>,
	pub input_image_tokens: Option<u64>,
	pub output_image_tokens: Option<u64>,
	pub cached_text_tokens: Option<u64>,
	pub cached_image_tokens: Option<u64>,
	pub hosted_tools: std::collections::BTreeMap<String, u64>,
}
/// A validated provider tool request preserving the original call ID.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolCall {
	pub id: String,
	pub name: String,
	pub arguments: Value,
}
/// Normalized successful provider result.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProviderResponse {
	pub text: String,
	pub tool_calls: Vec<ToolCall>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub hosted_calls: Vec<HostedToolCall>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub citations: Vec<UrlCitation>,
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	pub file_citations: Vec<FileCitation>,
	pub model: String,
	pub usage: TokenUsage,
	pub provider_response_id: Option<String>,
}
/// A provider connection; custom providers implement the same real execution boundary.
pub trait Provider: Send + Sync {
	/// Returns a stable provider identity used by attempts and rate-limit keys.
	fn id(&self) -> &str;
	/// Returns the configured model used when a request does not override it.
	fn model(&self) -> &str;
	/// Returns a trusted capacity for the requested model, including any provider fallback.
	fn context_window_tokens(&self, _model: &str) -> Option<std::num::NonZeroU32> {
		None
	}
	/// Returns a stable credential/endpoint capacity identity without exposing the credential.
	fn capacity_key(&self) -> String {
		self.id().to_owned()
	}
	/// Indicates whether the adapter bounds progress itself when no overall deadline is specified.
	fn enforces_inactivity_timeout(&self) -> bool {
		false
	}
	/// Declares whether the provider supports direct text and schema requests.
	fn supports_direct_text(&self) -> bool {
		true
	}
	/// Declares whether this configured connection can read documents through its own uploaded file IDs.
	fn supports_document_inputs(&self) -> bool {
		false
	}
	/// Declares whether the adapter can issue hosted tools and carry their returned action receipts.
	/// Custom providers receive the typed request by default and can declare a narrower capability.
	fn supports_hosted_tools(&self) -> bool {
		true
	}
	/// Identifies an adapter that can round-trip opaque compaction items on its configured account.
	fn compaction_account(&self) -> Option<String> {
		None
	}
	/// Provides an optional default for agents using this Responses connection.
	fn compaction_threshold(&self) -> Option<std::num::NonZeroU32> {
		None
	}
	/// Enables post-timeout settlement for an adapter that takes holds inside its transport.
	#[doc(hidden)]
	fn uses_http_provider_budget(&self) -> bool {
		false
	}
	/// Performs one provider attempt without hidden retries or global outage state.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse>;
	/// Executes an embedding operation or returns an explicit unsupported-request error.
	fn embedding<'a>(
		&'a self,
		_text: &'a str,
		_model: &'a str,
		_context: &'a CallContext,
	) -> AiFuture<'a, EmbeddingResult> {
		Box::pin(async {
			Err(AiError::new(
				ErrorKind::Request,
				"provider does not support embeddings",
			))
		})
	}
	/// Executes image generation or returns an explicit unsupported-request error.
	fn image<'a>(
		&'a self,
		_input: &'a ImageInput,
		_context: &'a CallContext,
	) -> AiFuture<'a, ImageResult> {
		Box::pin(async {
			Err(AiError::new(
				ErrorKind::Request,
				"provider does not support image generation",
			))
		})
	}
}
/// Direct generation output plus attempt tracking identity.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TextResult {
	pub text: String,
	pub model: String,
	pub provider: String,
	pub usage: TokenUsage,
	pub request_id: String,
	pub conversation_id: Option<String>,
}
/// A finite provider embedding with explicit model identity.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddingResult {
	pub vector: Vec<f32>,
	pub model: String,
	pub usage: TokenUsage,
}
/// Image generation settings; the application chooses any eventual storage destination.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImageInput {
	pub model: String,
	pub prompt: String,
	pub size: Option<String>,
	pub quality: Option<String>,
	pub output_format: String,
}
/// Concrete provider operation settings supplied to admission policy without inferring a wire body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuxiliaryOperation {
	/// Embedding dispatch has no completion-token or image output allowance.
	Embedding { model: String },
	/// Image envelopes depend on actual requested dimensions, quality and output encoding.
	Image {
		size: Option<String>,
		quality: Option<String>,
		output_format: String,
	},
}
/// Decoded image bytes rather than a remote URL with unverified origin.
#[derive(Clone, Debug)]
pub struct ImageResult {
	pub bytes: Vec<u8>,
	pub model: String,
	pub output_format: String,
	pub usage: TokenUsage,
}
/// Admission policy separate from provider capacity; rejection occurs before external work.
pub trait Allowance: Send + Sync {
	/// Checks application user/scope and operation policy for this actual attempt.
	fn check<'a>(
		&'a self,
		provider: &'a str,
		request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, ()>;
}
/// Actual provider outcome used for conservative, idempotent accounting settlement.
#[derive(Clone, Debug)]
pub struct BudgetOutcome {
	pub status: Option<u16>,
	pub response: Option<ProviderResponse>,
	pub uncertain: bool,
	pub error: Option<AiError>,
}
/// Application-owned reservation that never changes the provider outcome on settlement failure.
pub trait BudgetHold: Send + Sync {
	/// Optionally reduces the original output ceiling; raising it is ignored.
	fn max_output_tokens(&self) -> Option<u32> {
		None
	}
	/// Optionally adds a tighter absolute deadline.
	fn deadline(&self) -> Option<Instant> {
		None
	}
	/// Settles observed usage or uncertainty without replaying a paid request.
	fn settle<'a>(&'a self, outcome: &'a BudgetOutcome) -> AiFuture<'a, ()>;
}
/// Reserves cumulative budget at a normalized provider attempt, including custom adapters.
/// Use `HttpProviderBudget` for the exact JSON transport boundary on an HTTP account.
pub trait ProviderBudget: Send + Sync {
	/// Returns an independent hold before external work begins; errors deny dispatch.
	fn reserve<'a>(
		&'a self,
		provider: &'a str,
		request: &'a ProviderRequest,
		context: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn BudgetHold>>>;
}
/// Typed app-facing agent/progress events; no private prompt snapshots are included.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum AiEvent {
	#[serde(rename = "context.changed")]
	ContextChanged { context: super::ContextState },
	#[serde(rename = "text.delta")]
	TextDelta { delta: String },
	#[serde(rename = "tool.calling")]
	ToolCalling {
		id: String,
		name: String,
		arguments: Value,
	},
	#[serde(rename = "tool.success")]
	ToolSuccess {
		id: String,
		name: String,
		result: Value,
	},
	#[serde(rename = "tool.error")]
	ToolError {
		id: String,
		name: String,
		error: String,
	},
	#[serde(rename = "tool.progress")]
	ToolProgress { id: String, message: String },
	#[serde(rename = "run.completed")]
	Completed { request_id: String, text: String },
	#[serde(rename = "run.error")]
	Error { error: AiError },
	#[serde(rename = "provider-budget.settle-deferred")]
	SettlementDeferred { request_id: String },
}
