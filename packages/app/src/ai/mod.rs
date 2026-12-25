//! Request-isolated AI generation, application tools, durable tracking and provider adapters.

mod agent;
mod app_agent_tools;
pub use app_agent_tools::app_agent_tools;
mod agent_skills;
mod workspace_skills;
pub use workspace_skills::{
	install_skills, recover_skills_installation, workspace_skills, SkillCommandResult,
	SkillWorkspace, WorkspaceSkillDiscovery,
};
mod attached_rows;
mod catalog;
mod code_agent;
mod coding_diff;
mod coding_file_editor;
pub use coding_file_editor::CodingFileEditor;
#[cfg(feature = "image-processing")]
mod coding_image;
#[cfg(feature = "image-processing")]
pub use coding_image::{CodingImageReader, CodingImageViewer};
mod coding_plan;
pub use coding_plan::CodingPlan;
mod coding_shell;
mod running_command;
pub use running_command::CommandOutput;
pub use coding_shell::{CodingCommandResult, CodingCommandRunner, CodingShell, CodingShellOptions};
mod compaction;
mod computer;
mod console_history;
mod console_invocation;
mod console_stream;
mod contracts;
pub use computer::{
	ComputerAction, ComputerDriver, ComputerInput, ComputerPoint, ComputerSafetyCheck,
	ComputerTool, ComputerToolConfig,
};
mod agent_edits;
mod agent_files;
mod chunks;
mod defined_agent;
mod documents;
mod file_views;
mod generation;
mod text_generation;
pub use chunks::{chunk_embedding_text, EmbeddingTextChunk, EmbeddingTextChunkOptions};
mod hosted_image;
mod http;
pub use hosted_image::{HostedImageCall, HostedImageLoader, HostedImageOptions, HostedImageStore};
mod http_budget;
mod limiter;
mod provider_capacity;
mod provider_rate_limit_snapshot;
mod provider_selection;
pub use provider_capacity::ProviderRateLimiter;
mod pricing;
pub use pricing::{
	CostEstimate, ImagePrice, ModelPrice, PricingCatalog, RunCostSummary, RunUsageSummary,
	TierPriceChange,
};
mod agent_credit_budget;
mod agent_credits;
mod queued;
mod queued_constructor;
pub use limiter::ProviderLimits;
mod steering;
mod store;
mod user_files;
mod agent_input;
pub use agent_input::{AgentInputBuilder, AgentInputContext, AgentModelInput};
pub use agent::RunInstructions;
pub(crate) use agent::INVALID_AGENT_OUTPUT_CODE;
pub use agent::{AfterFinalOutput, Agent, AgentOptions, AgentResult, Tool, ToolContext, ToolOutput};
pub use agent_skills::{
	built_in_skills, merge_skills, parse_skill, skill_from_files, skill_instructions, skill_tools,
	AgentSkill, ParsedSkill,
};
pub use attached_rows::AttachedRowsReader;
pub use catalog::{AgentCatalog, AgentContextField, AgentDescription, CatalogTool};
pub use code_agent::{
	AgentInstructions, AgentInstructionsBuilder, AgentSpec, AgentSpecInput, AgentToolSelector,
	AgentTools,
};
#[doc(hidden)]
pub use compaction::CompactionCall;
mod context_state;
pub use context_state::{ContextReporter, ContextState, ContextStatus};
mod attention_notification;
mod conversation_attention;
pub use attention_notification::{
	conversation_subject, AttentionHolds, AttentionTarget, ConversationAttentionNotification,
	ATTENTION_NOTIFICATION_TYPE,
};
pub use conversation_attention::{
	AttentionDelivery, AttentionEvent, AttentionKind, AttentionRequest, AttentionSummary,
	AttentionUrgency, ConversationAttention,
};
mod conversation_list;
mod conversation_snapshot;
pub use conversation_list::ConversationListItem;
mod agent_past_conversations;
mod past_conversations;
pub use agent_past_conversations::{AgentPastConversations, ConversationSummarized};
pub use conversation_snapshot::{
	ConversationActivity, ConversationMessage, ConversationPage, ConversationRun,
	ConversationRunError, ConversationSnapshot, ConversationView,
};
pub use past_conversations::{
	ConversationFamily, ConversationReadPolicy, ConversationReader, PastConversation,
	PastConversationPage, PastTranscript, PastTranscriptMessage, PastTranscriptPage,
};
mod conversation_updates;
pub use console_invocation::ConsoleInvocation;
pub use console_stream::{console_run_error, ConsoleEventSink};
pub use contracts::*;
pub use conversation_updates::{ConversationObserver, ConversationUpdate, ConversationUpdateEvent};
pub use defined_agent::{
	parse_agent_definition, render_agent_instructions, AgentDefinition, AgentToolReference,
};
pub use documents::{
	is_model_document_type, matches_document_signature, DocumentPicture, DocumentPictures, DocumentSource, DocumentUploader,
	ModelDocument,
};
pub use file_views::{agent_file_target, AGENT_FILE_CHARACTERS};
pub use generation::{EmbeddingOptions, GeneratedImageStore, TrackedEmbedding, TrackedImage};
mod file_view_kind;
pub use agent_credit_budget::{RUN_CREDITS_EXHAUSTED_CODE, RUN_CREDIT_LIMIT_CODE};
pub use agent_credits::{AgentCredits, QueuedCredits, AI_CREDITS_EXHAUSTED_CODE};
pub use agent_files::{
	agent_from_files, format_agent_files, FileAgentStore, FormattedAgentFiles,
	StoredAgentDefinition,
};
pub use file_view_kind::{FileViewChange, FileViewKind, FileViewScope, FILE_VIEW_RESULT_BYTES};
pub use http::{default_provider_endpoint, ApiStyle, HttpProvider, ProviderEndpoint};
use http_budget::HttpBudgetCleanup;
pub use http_budget::{
	HttpBudgetHold, HttpBudgetInput, HttpBudgetReservation, HttpBudgetResult, HttpProviderBudget,
};
pub use provider_selection::{ProviderChoice, ProviderSelection};
pub use queued::{QueuedAgentRegistry, QueuedAgents, QueuedRun, QueuedRunHooks, QueuedRunReceipt};
mod queued_lifecycle;
pub use queued_lifecycle::{QueuedAgentEvent, QueuedAttemptScope, TakenSteering};
pub use queued_constructor::QueuedAgentState;
pub use steering::{InterruptReceipt, SteeringReceipt, AGENT_INTERRUPTED_CODE};
pub use store::{AiStore, AiStoreChanges, Conversation, StoredMessage, StoredRequest};
pub use text_generation::TextGenerationOptions;
pub use user_files::{
	validate_user_files, UserAttachment, UserFileResolver, UserImageResolver, MAX_USER_FILES,
};

use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

const DEFAULT_POLICY_TIMEOUT: Duration = Duration::from_secs(120);

/// Application-owned provider execution policy with no implicit live credentials.
pub struct AiOptions {
	pub providers: Vec<Arc<dyn Provider>>,
	/// Optional default order over the configured provider connections.
	pub provider_selection: Option<ProviderSelection>,
	/// Independent connection for embeddings and images when text provider selection differs.
	pub auxiliary_provider: Option<Arc<dyn Provider>>,
	pub max_concurrent: usize,
	pub requests_per_minute: Option<u32>,
	pub rate_limits: std::collections::BTreeMap<String, ProviderLimits>,
	/// Optional overall cap. The default uses provider progress and keeps bounded policy hooks.
	pub timeout: Duration,
	pub max_retries: usize,
	pub retry_base_delay: Duration,
	pub allowance: Option<Arc<dyn Allowance>>,
	pub budget: Option<Arc<dyn ProviderBudget>>,
	pub store: Option<Arc<AiStore>>,
	pub pricing: Option<Arc<PricingCatalog>>,
}
impl Default for AiOptions {
	/// Requires explicit providers and uses bounded concurrency with no implicit paid retries.
	fn default() -> Self {
		Self {
			providers: vec![],
			provider_selection: None,
			auxiliary_provider: None,
			max_concurrent: 8,
			requests_per_minute: None,
			rate_limits: Default::default(),
			timeout: Duration::MAX,
			max_retries: 0,
			retry_base_delay: Duration::from_secs(1),
			allowance: None,
			budget: None,
			store: None,
			pricing: Some(PricingCatalog::pinned_openai()),
		}
	}
}
/// Successful internal model turn with its independently tracked provider attempt identity.
pub struct Execution {
	pub response: ProviderResponse,
	pub provider: String,
	pub request_id: String,
}
/// Shared AI service; only capacity is shared, while errors/cancellation stay request-local.
pub struct Ai {
	options: AiOptions,
	capacity: Arc<Semaphore>,
	rate: Mutex<HashMap<String, VecDeque<Instant>>>,
}
impl Ai {
	/// Validates limits and provider identities before any network operation is possible.
	pub fn new(options: AiOptions) -> Result<Self, AiError> {
		let mut providers = HashSet::new();
		if options.providers.is_empty()
			|| options.max_concurrent == 0
			|| options.timeout.is_zero()
			|| options.max_retries > 8
			|| options.requests_per_minute == Some(0)
			|| options
				.providers
				.iter()
				.any(|provider| !providers.insert(provider.id().to_owned()))
		{
			return Err(AiError::new(
				ErrorKind::Configuration,
				"AI requires unique providers and positive bounded execution settings",
			));
		}
		for limits in options.rate_limits.values() {
			limits.validate()?;
		}
		if !options.rate_limits.is_empty() && options.store.is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"configured distributed provider limits require an AI store",
			));
		}
		let ai = Self {
			capacity: Arc::new(Semaphore::new(options.max_concurrent)),
			options,
			rate: Mutex::new(HashMap::new()),
		};
		ai.provider_routes(None, None)?;
		Ok(ai)
	}
	/// Returns optional durable tracking for the application and agent service.
	pub fn store(&self) -> Option<&Arc<AiStore>> {
		self.options.store.as_ref()
	}
	/// Returns the exact ordered provider identities and model selections used by execution.
	///
	/// This read-only projection performs no network operation and exposes no endpoint,
	/// credentials, capacity reservations or provider-specific configuration. Application
	/// sentinels remain identifiable by their configured provider id.
	pub fn provider_targets(&self, model: Option<&str>) -> Vec<(String, String)> {
		self.provider_targets_for(None, model).unwrap_or_default()
	}
	/// Resolves embeddings and images independently from text fallback order.
	fn auxiliary_provider(&self) -> Result<&Arc<dyn Provider>, AiError> {
		self.options
			.auxiliary_provider
			.as_ref()
			.or_else(|| {
				self.options
					.providers
					.iter()
					.find(|provider| provider.id() == "openai")
			})
			.or_else(|| {
				self.options
					.providers
					.first()
					.filter(|provider| default_provider_endpoint(provider.id()).is_none())
			})
			.ok_or_else(|| {
				AiError::new(
					ErrorKind::Configuration,
					"AI generation requires a configured OpenAI account",
				)
			})
	}
	/// Selects the first configured Responses account and the exact requested model for native context.
	fn compaction_target(
		&self,
		selection: Option<&ProviderSelection>,
		model: Option<&str>,
	) -> Result<Option<(compaction::ModelTarget, Option<std::num::NonZeroU32>)>, AiError> {
		Ok(self
			.provider_routes(selection, model)?
			.into_iter()
			.find_map(|(provider, model)| {
				Some((
					compaction::ModelTarget {
						account: provider.compaction_account()?,
						model: model.into(),
					},
					provider.compaction_threshold(),
				))
			}))
	}
	/// Generates text through normal policy, capacity, tracking and provider boundaries.
	pub async fn generate_text(
		&self,
		input: TextInput,
		context: CallContext,
	) -> Result<TextResult, AiError> {
		self.generate_text_with_options(input, context, TextGenerationOptions::default())
			.await
	}
	/// Validates the schema locally both before dispatch and after parsing provider output.
	pub async fn generate_structured(
		&self,
		input: TextInput,
		schema: StructuredSchema,
		context: CallContext,
	) -> Result<(Value, TextResult), AiError> {
		self.generate_structured_with_options(
			input,
			schema,
			context,
			TextGenerationOptions::default(),
		)
		.await
	}
	/// Executes one finite model turn and never retries after observable output.
	pub async fn execute(
		&self,
		request: ProviderRequest,
		mut context: CallContext,
	) -> Result<Execution, AiError> {
		context.direct_response = None;
		self.execute_with_audit(request, &mut context, None).await
	}

	/// Selects the durable audit boundary while sharing the same model execution policies.
	async fn execute_with_audit(
		&self,
		request: ProviderRequest,
		context: &mut CallContext,
		direct: Option<&TextGenerationOptions>,
	) -> Result<Execution, AiError> {
		request.validate_images()?;
		request.validate_documents()?;
		if request.max_output_tokens == 0 {
			return Err(AiError::new(
				ErrorKind::Request,
				"AI output token ceiling must be positive",
			));
		}
		context.auxiliary = None;
		let request_id = match context.request_id.take() {
			Some(id) if id.parse::<ulid::Ulid>().is_ok() => id,
			Some(_) => {
				return Err(AiError::new(
					ErrorKind::Request,
					"A stable request identity must be a ULID.",
				))
			}
			None => ulid::Ulid::new().to_string(),
		};
		let store = self
			.options
			.store
			.as_deref()
			.filter(|_| !direct.is_some_and(|options| options.untracked));
		if store.is_none()
			&& agent_credit_budget::AGENT_CREDIT_BUDGET
				.try_with(|_| ())
				.is_ok()
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"A paid AI tool call requires tracked provider work",
			));
		}
		if let Some(store) = store {
			if let Some(options) = direct {
				store
					.start_direct_text(&request_id, &request, context, options)
					.await?;
			} else {
				store.start_request(&request_id, &request, context).await?;
			}
		}
		let emitted = Arc::new(AtomicBool::new(false));
		context.request_id = Some(request_id.clone());
		if context.root_request_id.is_none() {
			context.root_request_id = Some(request_id.clone());
		}
		let original = context.events.clone();
		let live = context
			.model_context
			.as_ref()
			.and_then(|reporter| reporter.model_observer(&request_id));
		let observed = Arc::clone(&emitted);
		context.events = Some(Arc::new(move |event| {
			if matches!(&event,AiEvent::TextDelta {delta} if !delta.is_empty()) {
				observed.store(true, Ordering::Release);
			}
			if let Some(observer) = &live {
				observer.event(&event);
			}
			if let Some(sink) = &original {
				sink(event);
			}
		}));
		let result = self
			.execute_chain(&request, context, &request_id, &emitted, store)
			.await;
		if let Some(store) = store {
			let settlement = if let Some(options) = direct {
				store
					.finish_direct_text(&request_id, context, options, &result)
					.await
			} else {
				store.finish_request(&request_id, &result).await
			};
			if settlement.is_err() {
				context.emit(AiEvent::SettlementDeferred {
					request_id: request_id.clone(),
				});
			}
		}
		result
	}
	/// Tries configured providers in order while preserving each model's own retry/output boundary.
	async fn execute_chain(
		&self,
		request: &ProviderRequest,
		context: &CallContext,
		request_id: &str,
		emitted: &AtomicBool,
		store: Option<&AiStore>,
	) -> Result<Execution, AiError> {
		let document_input = request.has_documents();
		let native_coding = context.native_file_editor
			|| context.native_shell
			|| context.tool_images
			|| request.has_patch_history()
			|| request.has_shell_history()
			|| request.has_tool_images();
		let hosted_tools =
			request.requires_hosted_tools() || context.computer.is_some() || native_coding;
		let file_search = request.requires_file_search();
		let image_generation = request.requires_image_generation();
		let compaction = context.model_compaction.as_deref();
		let mut last = AiError::new(
			ErrorKind::Configuration,
			if document_input {
				"AI document input requires a Responses provider"
			} else if file_search {
				"AI hosted file search requires the configured OpenAI account"
			} else if image_generation {
				"hosted image generation requires the configured OpenAI account"
			} else if native_coding {
				"native coding tools require an OpenAI Responses connection"
			} else if context.computer.is_some() {
				"native computer use requires a compatible Responses provider"
			} else if hosted_tools {
				"AI hosted tools require a Responses provider"
			} else {
				"AI has no eligible provider"
			},
		);
		let mut attempts = 0usize;
		let mut known_cost = 0.0;
		let mut complete_cost = true;
		for (provider, model) in self.provider_routes(
			context.provider_selection.as_ref(),
			request.model.as_deref(),
		)? {
			if context.direct_response.is_some() && !provider.supports_direct_text() {
				continue;
			}
			if context
				.provider_run
				.as_ref()
				.and_then(|selected| selected.get())
				.is_some_and(|(id, selected_model)| id != provider.id() || selected_model != model)
			{
				continue;
			}
			if document_input && !provider.supports_document_inputs() {
				continue;
			}
			if hosted_tools && !provider.supports_hosted_tools() {
				continue;
			}
			if (file_search || image_generation || native_coding) && provider.id() != "openai" {
				continue;
			}
			let accepted_compaction = compaction.filter(|call| call.allows(provider, model));
			if accepted_compaction.is_none()
				&& compaction.is_some_and(CompactionCall::requires_origin)
			{
				continue;
			}
			let mut provider_context = context.clone();
			if accepted_compaction.is_none() {
				provider_context.model_compaction = None;
			}
			let mut request = request.clone();
			request.model = Some(model.to_owned());
			for retry in 0..=self.options.max_retries {
				attempts += 1;
				if let Some(call) = accepted_compaction {
					call.clear();
				}
				let result = self
					.attempt(
						provider,
						request.clone(),
						&provider_context,
						request_id,
						store,
					)
					.await;
				match result {
					Ok(mut response) => {
						if let Some(selected) = &context.provider_run {
							let _ = selected.set((provider.id().to_owned(), model.to_owned()));
						}
						if let Some(reporter) = &context.model_context {
							let model =
								request.model.as_deref().unwrap_or_else(|| provider.model());
							let (status, input) = if accepted_compaction
								.is_some_and(CompactionCall::observed_compaction)
							{
								(ContextStatus::Compacted, None)
							} else {
								(ContextStatus::Measured, response.usage.input_tokens)
							};
							reporter
								.record(
									context,
									model,
									provider.context_window_tokens(model),
									status,
									input,
								)
								.await?;
						}
						known_cost += response
							.usage
							.known_cost_usd
							.or(response.usage.cost_usd)
							.unwrap_or(0.0);
						complete_cost &= response.usage.cost_usd.is_some();
						response.usage.known_cost_usd = pricing::round_cost(known_cost);
						response.usage.cost_usd = if complete_cost {
							response.usage.known_cost_usd
						} else {
							None
						};
						if attempts > 1 {
							response.usage.provider_reported_cost_usd = None;
							response.usage.cost_source = response
								.usage
								.cost_usd
								.map(|_| "provider_attempt_aggregate".into());
						}
						return Ok(Execution {
							response,
							provider: provider.id().into(),
							request_id: request_id.into(),
						});
					}
					Err(error) => {
						if !error.is_provider_admission_refusal()
							&& (error.kind != ErrorKind::RateLimited || error.status.is_some())
						{
							let measured = error.usage.as_deref();
							known_cost += measured
								.and_then(|usage| usage.known_cost_usd.or(usage.cost_usd))
								.unwrap_or(0.0);
							complete_cost &= measured.and_then(|usage| usage.cost_usd).is_some();
						}
						if emitted.load(Ordering::Acquire) || context.cancellation.is_cancelled() {
							return Err(if context.cancellation.is_cancelled() {
								AiError::new(ErrorKind::Cancelled, "AI request cancelled")
							} else {
								let mut error = error;
								if error.code.as_deref() != Some(PROVIDER_INACTIVITY_TIMEOUT_CODE) {
									error.code = Some("stream_output".into());
								}
								error
							});
						}
						let accepted = context
							.provider_run
							.as_ref()
							.is_some_and(|selected| selected.get().is_some());
						if error.retryable() && retry < self.options.max_retries {
							let factor = 1u32 << retry.min(5);
							let delay = error
								.retry_after_ms
								.map(Duration::from_millis)
								.unwrap_or(self.options.retry_base_delay.saturating_mul(factor))
								.min(Duration::from_secs(30));
							self.wait(delay, context).await?;
							continue;
						}
						if accepted || !error.failoverable() {
							return Err(error);
						}
						last = error;
						break;
					}
				}
			}
			// Keep retries on the selected file account and preserve the requested model.
			if document_input || compaction.is_some_and(CompactionCall::requires_origin) {
				break;
			}
		}
		Err(last)
	}
	/// Tracks each actual provider boundary independently from its aggregate logical turn.
	async fn attempt(
		&self,
		provider: &dyn Provider,
		request: ProviderRequest,
		context: &CallContext,
		logical_id: &str,
		store: Option<&AiStore>,
	) -> Result<ProviderResponse, AiError> {
		let id = ulid::Ulid::new().to_string();
		let mut context = context.clone();
		context.parent_request_id = Some(logical_id.into());
		context.request_id = Some(id.clone());
		if let Some(store) = store {
			let mut audit = context.clone();
			audit.operation = format!("provider.attempt:{}", context.operation);
			if context.direct_response.is_some() {
				store.start_direct_attempt(&id, &request, &audit).await?;
			} else {
				store.start_request(&id, &request, &audit).await?;
			}
		}
		let dispatched = AtomicBool::new(false);
		let selected_model = request
			.model
			.as_deref()
			.unwrap_or_else(|| provider.model())
			.to_owned();
		let (result, rate_limit_snapshot) = provider_rate_limit_snapshot::capture_attempt(
			self.attempt_inner(provider, request, &context, &id, &dispatched),
		)
		.await;
		// A finalized attempt must include its private image receipts so a recovered run can
		// publish the same image reference without another provider request.
		let result = match result {
			Ok(mut response) => match hosted_image::retain_images(&context, &mut response).await {
				Ok(()) => Ok(response),
				Err(mut error) => {
					error.usage = Some(Box::new(response.usage));
					Err(error)
				}
			},
			Err(error) => Err(error),
		};
		let result = result.and_then(|response| {
			if context.direct_response.is_some()
				&& (response.text.trim().is_empty() || !response.tool_calls.is_empty())
			{
				let mut error = AiError::new(
					ErrorKind::InvalidOutput,
					"AI provider returned no direct text",
				);
				error.usage = Some(Box::new(response.usage));
				return Err(error);
			}
			Ok(response)
		});
		if let Some(store) = store {
			let audit = result
				.as_ref()
				.map(|response| Execution {
					response: response.clone(),
					provider: provider.id().into(),
					request_id: id.clone(),
				})
				.map_err(Clone::clone);
			if let Err(settlement) = store
				.finish_provider_request_with_output(
					&id,
					&audit,
					(provider.id(), &selected_model),
					None,
					rate_limit_snapshot.as_deref(),
				)
				.await
			{
				context.emit(AiEvent::SettlementDeferred {
					request_id: id.clone(),
				});
				if result.is_err() {
					return Err(settlement);
				}
			}
			if !dispatched.load(Ordering::Acquire) && result.is_err() {
				if let Err(settlement) = store.mark_denied(&id).await {
					context.emit(AiEvent::SettlementDeferred {
						request_id: id.clone(),
					});
					return Err(settlement);
				}
			}
		}
		result
	}
	/// Applies configured historical rates without replacing an authoritative provider bill.
	fn price_response(
		&self,
		provider: &str,
		response: &mut ProviderResponse,
		context: &CallContext,
	) {
		let image = matches!(context.auxiliary, Some(AuxiliaryOperation::Image { .. }));
		if image {
			let usage = &mut response.usage;
			usage.input_text_tokens = usage.input_text_tokens.or(usage.input_tokens);
			usage.input_image_tokens = usage.input_image_tokens.or(Some(0));
			usage.output_image_tokens = usage.output_image_tokens.or(usage.output_tokens);
			usage.cached_text_tokens = usage.cached_text_tokens.or(usage.cached_tokens);
		}
		if let Some(reported) = response.usage.provider_reported_cost_usd {
			response.usage.cost_usd = pricing::round_cost(reported);
			response.usage.known_cost_usd = response.usage.cost_usd;
			response.usage.cost_source =
				response.usage.cost_usd.map(|_| "provider_reported".into());
			return;
		}
		if let Some(catalog) = &self.options.pricing {
			if provider == "openai"
				&& response.usage.service_tier.is_none()
				&& context
					.direct_response
					.as_deref()
					.is_some_and(|tier| !matches!(tier, "" | "default"))
			{
				response.usage.cost_usd = None;
				response.usage.cost_source = None;
				return;
			}
			let model = match &context.auxiliary {
				Some(AuxiliaryOperation::Embedding { model }) => model,
				_ => &response.model,
			};
			let cost = catalog.cost(provider, model, &response.usage, image);
			response.usage.cost_usd = cost.cost_usd;
			response.usage.known_cost_usd = Some(cost.known_cost_usd);
			response.usage.cost_source = cost.source;
		}
	}
	/// Prices private measured error usage without exposing it in the serialized provider error.
	fn price_error(&self, provider: &str, model: &str, error: &mut AiError, context: &CallContext) {
		if let Some(usage) = error.usage.take() {
			let mut response = ProviderResponse {
				hosted_calls: vec![],
				citations: vec![],
				file_citations: vec![],
				text: String::new(),
				tool_calls: vec![],
				model: model.into(),
				usage: *usage,
				provider_response_id: None,
			};
			self.price_response(provider, &mut response, context);
			error.usage = Some(Box::new(response.usage));
		}
	}

	/// Reserves policies and provider capacity once for every actual HTTP attempt.
	async fn attempt_inner(
		&self,
		provider: &dyn Provider,
		mut request: ProviderRequest,
		context: &CallContext,
		request_id: &str,
		dispatched: &AtomicBool,
	) -> Result<ProviderResponse, AiError> {
		if context.cancellation.is_cancelled() {
			return Err(AiError::new(ErrorKind::Cancelled, "AI request cancelled"));
		}
		if request.model.is_none() {
			request.model = Some(provider.model().to_owned());
		}
		self.check_allowance(provider, &request, context).await?;
		let hold = match &self.options.budget {
			Some(budget) => {
				self.policy(budget.reserve(provider.id(), &request, context), context)
					.await?
			}
			None => None,
		};
		let mut context = context.clone();
		if let Some(hold) = &hold {
			if let Some(cap) = hold.max_output_tokens() {
				request.max_output_tokens = request.max_output_tokens.min(cap);
			}
			if let Some(deadline) = hold.deadline() {
				context.deadline = Some(context.deadline.map_or(deadline, |old| old.min(deadline)));
			}
		}
		let mut result = if request.max_output_tokens == 0 {
			Err(AiError::new(
				ErrorKind::Request,
				"AI budget denied the output allowance",
			))
		} else {
			self.run_bounded(provider, &request, &context, dispatched)
				.await
				.and_then(|response| {
					request.validate_hosted_output(&response)?;
					if context.computer.is_none()
						&& response
							.tool_calls
							.iter()
							.any(|call| call.name == computer::NATIVE_CALL)
					{
						let mut error = computer::interrupted();
						error.usage = Some(Box::new(response.usage));
						return Err(error);
					}
					if !context.native_shell
						&& response
							.tool_calls
							.iter()
							.any(|call| call.name == coding_shell::NATIVE_CALL)
					{
						let mut error = AiError::new(
							ErrorKind::InvalidOutput,
							"AI provider returned an unregistered shell action",
						);
						error.usage = Some(Box::new(response.usage));
						return Err(error);
					}
					Ok(response)
				})
		};
		if let Ok(response) = &mut result {
			self.price_response(provider.id(), response, &context);
		}
		if let Err(error) = &mut result {
			self.price_error(
				provider.id(),
				request.model.as_deref().unwrap_or_else(|| provider.model()),
				error,
				&context,
			);
		}
		if let Some(hold) = hold {
			let outcome = BudgetOutcome {
				status: result
					.as_ref()
					.err()
					.and_then(|error| error.status)
					.or_else(|| result.as_ref().ok().map(|_| 200)),
				response: result.as_ref().ok().cloned(),
				uncertain: dispatched.load(Ordering::Acquire)
					&& result.as_ref().err().is_some_and(|error| {
						matches!(
							error.kind,
							ErrorKind::Cancelled
								| ErrorKind::Timeout | ErrorKind::Unavailable
								| ErrorKind::InvalidOutput
						)
					}),
				error: result.as_ref().err().cloned(),
			};
			if !matches!(
				tokio::time::timeout(Duration::from_secs(5), hold.settle(&outcome)).await,
				Ok(Ok(()))
			) {
				context.emit(AiEvent::SettlementDeferred {
					request_id: request_id.into(),
				});
			}
		}
		result
	}
	/// Applies cancellation/deadline to admission and body consumption without blocking async threads.
	async fn run_bounded(
		&self,
		provider: &dyn Provider,
		request: &ProviderRequest,
		context: &CallContext,
		dispatched: &AtomicBool,
	) -> Result<ProviderResponse, AiError> {
		let _permit = self
			.policy(
				Box::pin(async {
					self.capacity
						.clone()
						.acquire_owned()
						.await
						.map_err(|_| AiError::new(ErrorKind::Cancelled, "AI service is closing"))
				}),
				context,
			)
			.await?;
		let reservation = self.reserve_rate(provider, request, context).await?;
		let budget_cleanup = HttpBudgetCleanup::for_provider(provider);
		let operation = async {
			dispatched.store(true, Ordering::Release);
			provider.complete(request, context).await
		};
		let operation = HttpBudgetCleanup::within(budget_cleanup.as_ref(), operation);
		let result = self.await_provider(provider, context, operation).await;
		if let Some(cleanup) = budget_cleanup {
			cleanup.finish().await;
		}
		if result
			.as_ref()
			.err()
			.is_some_and(AiError::is_provider_admission_refusal)
		{
			dispatched.store(false, Ordering::Release);
		}
		self.settle_rate(
			reservation.as_ref(),
			result.as_ref().ok().map(|response| &response.usage),
			dispatched.load(Ordering::Acquire),
			result.as_ref().err(),
			context,
		)
		.await;
		result
	}
	/// Selects durable capacity when configured, falling back to local RPM only for ephemeral services.
	async fn reserve_rate(
		&self,
		provider: &dyn Provider,
		request: &ProviderRequest,
		context: &CallContext,
	) -> Result<Option<limiter::CapacityReservation>, AiError> {
		if let Some(store) = &self.options.store {
			let limits = self
				.options
				.rate_limits
				.get(provider.id())
				.cloned()
				.unwrap_or_else(|| ProviderLimits {
					requests_per_minute: self.options.requests_per_minute.map(u64::from),
					..ProviderLimits::default()
				});
			if limits.enabled() {
				let model = request.model.as_deref().unwrap_or_else(|| provider.model());
				let estimated = context.estimated_tokens.unwrap_or_else(|| {
					serde_json::to_vec(request).map_or(u64::MAX, |bytes| {
						(bytes.len() as u64).saturating_add(u64::from(request.max_output_tokens))
					})
				});
				return self
					.policy(
						Box::pin(store.reserve_capacity(
							&provider.capacity_key(),
							model,
							&context.operation,
							estimated,
							&limits,
						)),
						context,
					)
					.await
					.map(Some);
			}
			return Ok(None);
		}
		self.admit_rate(provider.id())?;
		Ok(None)
	}
	/// Preserves provider outcomes if distributed capacity bookkeeping is temporarily unavailable.
	async fn settle_rate(
		&self,
		reservation: Option<&limiter::CapacityReservation>,
		usage: Option<&TokenUsage>,
		dispatched: bool,
		error: Option<&AiError>,
		context: &CallContext,
	) {
		if let (Some(store), Some(reservation)) = (&self.options.store, reservation) {
			let uncertain = error.is_some_and(|error| {
				matches!(
					error.kind,
					ErrorKind::Cancelled
						| ErrorKind::Timeout
						| ErrorKind::Unavailable
						| ErrorKind::InvalidOutput
				)
			});
			if !matches!(
				tokio::time::timeout(
					Duration::from_secs(5),
					store.settle_capacity(reservation, usage, dispatched, uncertain)
				)
				.await,
				Ok(Ok(()))
			) {
				context.emit(AiEvent::SettlementDeferred {
					request_id: context.parent_request_id.clone().unwrap_or_default(),
				});
			}
		}
	}
	/// Bounds an auxiliary provider operation while ensuring its distributed capacity is settled.
	async fn run_auxiliary<T: Send, F, S>(
		&self,
		provider: &dyn Provider,
		request: &ProviderRequest,
		context: &CallContext,
		dispatched: &AtomicBool,
		operation: F,
		summarize: &S,
	) -> Result<T, AiError>
	where
		F: FnOnce(CallContext) -> AiFuture<'static, T>,
		S: Fn(&T) -> ProviderResponse,
	{
		let _permit = self
			.policy(
				Box::pin(async {
					self.capacity
						.acquire()
						.await
						.map_err(|_| AiError::new(ErrorKind::Cancelled, "AI service is closing"))
				}),
				context,
			)
			.await?;
		let reservation = self.reserve_rate(provider, request, context).await?;
		let budget_cleanup = HttpBudgetCleanup::for_provider(provider);
		let work = async {
			dispatched.store(true, Ordering::Release);
			operation(context.clone()).await
		};
		let work = HttpBudgetCleanup::within(budget_cleanup.as_ref(), work);
		let result = self.await_provider(provider, context, work).await;
		if let Some(cleanup) = budget_cleanup {
			cleanup.finish().await;
		}
		if result
			.as_ref()
			.err()
			.is_some_and(AiError::is_provider_admission_refusal)
		{
			dispatched.store(false, Ordering::Release);
		}
		let response = result.as_ref().ok().map(summarize);
		self.settle_rate(
			reservation.as_ref(),
			response
				.as_ref()
				.map(|response| &response.usage)
				.or_else(|| {
					result
						.as_ref()
						.err()
						.and_then(|error| error.usage.as_deref())
				}),
			dispatched.load(Ordering::Acquire),
			result.as_ref().err(),
			context,
		)
		.await;
		result
	}

	/// Applies the caller's deadline around providers that manage their own progress.
	async fn await_provider<T>(
		&self,
		provider: &dyn Provider,
		context: &CallContext,
		operation: impl std::future::Future<Output = Result<T, AiError>>,
	) -> Result<T, AiError> {
		let limit = if provider.enforces_inactivity_timeout() {
			self.options.timeout
		} else {
			self.policy_timeout()
		};
		let timeout = context.timeout(limit);
		let work = async {
			if timeout == Duration::MAX {
				operation.await
			} else {
				tokio::time::timeout(timeout, operation)
					.await
					.unwrap_or_else(|_| {
						Err(AiError::new(
							ErrorKind::Timeout,
							"AI request deadline exceeded",
						))
					})
			}
		};
		tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "AI request cancelled")),
			result = work => result,
		}
	}

	/// Keeps the existing bound for policy hooks and custom adapters with no progress timer.
	fn policy_timeout(&self) -> Duration {
		if self.options.timeout == Duration::MAX {
			DEFAULT_POLICY_TIMEOUT
		} else {
			self.options.timeout
		}
	}

	/// Admits a provider request into an exact local rolling-minute capacity window.
	fn admit_rate(&self, provider: &str) -> Result<(), AiError> {
		let Some(limit) = self.options.requests_per_minute else {
			return Ok(());
		};
		let now = Instant::now();
		let mut all = self
			.rate
			.lock()
			.map_err(|_| AiError::new(ErrorKind::Unavailable, "AI local capacity unavailable"))?;
		let window = all.entry(provider.into()).or_default();
		while window
			.front()
			.is_some_and(|time| now.duration_since(*time) >= Duration::from_secs(60))
		{
			window.pop_front();
		}
		if window.len() >= limit as usize {
			let mut error = AiError::new(
				ErrorKind::RateLimited,
				"AI provider local request capacity is full",
			);
			error.retry_after_ms = window
				.front()
				.map(|time| 60000u64.saturating_sub(now.duration_since(*time).as_millis() as u64));
			return Err(error);
		}
		window.push_back(now);
		Ok(())
	}
	/// Waits between retry attempts while respecting cancellation and an existing absolute deadline.
	async fn wait(&self, delay: Duration, context: &CallContext) -> Result<(), AiError> {
		if context.timeout(self.options.timeout) < delay {
			return Err(AiError::new(
				ErrorKind::Timeout,
				"AI request deadline exceeded",
			));
		}
		tokio::select! {biased;_=context.cancellation.cancelled()=>Err(AiError::new(ErrorKind::Cancelled,"AI request cancelled")),_=tokio::time::sleep(delay)=>Ok(())}
	}
	/// Checks each provider route once per agent execution, and independent direct calls on their own.
	async fn check_allowance(
		&self,
		provider: &dyn Provider,
		request: &ProviderRequest,
		context: &CallContext,
	) -> Result<(), AiError> {
		let Some(allowance) = &self.options.allowance else {
			return Ok(());
		};
		if let Some(approvals) = &context.allowance_approvals {
			let key = (
				provider.id().to_owned(),
				request
					.model
					.as_deref()
					.unwrap_or_else(|| provider.model())
					.to_owned(),
			);
			if approvals.0.lock().await.contains(&key) {
				return Ok(());
			}
			self.policy(allowance.check(provider.id(), request, context), context)
				.await?;
			approvals.0.lock().await.insert(key);
			return Ok(());
		}
		self.policy(allowance.check(provider.id(), request, context), context)
			.await
	}

	/// Bounds policy hooks before external work while preserving caller cancellation.
	async fn policy<T>(
		&self,
		future: AiFuture<'_, T>,
		context: &CallContext,
	) -> Result<T, AiError> {
		tokio::select! { biased; _ = context.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "AI request cancelled")), result = tokio::time::timeout(context.timeout(self.policy_timeout()), future) => result.map_err(|_| AiError::new(ErrorKind::Timeout, "AI policy deadline exceeded"))? }
	}

	/// Applies the same allowance, budget, tracking, capacity and cancellation boundary to auxiliary APIs.
	async fn auxiliary<T: Send, F, S>(
		&self,
		request: ProviderRequest,
		mut context: CallContext,
		operation: F,
		summarize: S,
		generation_output: impl FnOnce(&T) -> Value,
	) -> Result<(String, T, TokenUsage), AiError>
	where
		F: FnOnce(CallContext) -> AiFuture<'static, T>,
		S: Fn(&T) -> ProviderResponse,
	{
		let request_id = match context.request_id.take() {
			Some(id) if id.parse::<ulid::Ulid>().is_ok() => id,
			Some(_) => {
				return Err(AiError::new(
					ErrorKind::Request,
					"A stable auxiliary request identity must be a ULID.",
				))
			}
			None => ulid::Ulid::new().to_string(),
		};
		let provider = self.auxiliary_provider()?;
		if let Some(store) = &self.options.store {
			store.start_request(&request_id, &request, &context).await?;
		}
		context.request_id = Some(request_id.clone());
		if context.root_request_id.is_none() {
			context.root_request_id = Some(request_id.clone());
		}
		let admission = async {
			if let Some(allowance) = &self.options.allowance {
				self.policy(allowance.check(provider.id(), &request, &context), &context)
					.await?;
			}
			match &self.options.budget {
				Some(budget) => {
					self.policy(budget.reserve(provider.id(), &request, &context), &context)
						.await
				}
				None => Ok(None),
			}
		}
		.await;
		let hold = match admission {
			Ok(hold) => hold,
			Err(error) => {
				if let Some(store) = &self.options.store {
					if store
						.finish_request(&request_id, &Err(error.clone()))
						.await
						.is_err() || store.mark_denied(&request_id).await.is_err()
					{
						context.emit(AiEvent::SettlementDeferred { request_id });
					}
				}
				return Err(error);
			}
		};
		let mut context = context;
		if let Some(hold) = &hold {
			if let Some(deadline) = hold.deadline() {
				context.deadline = Some(context.deadline.map_or(deadline, |old| old.min(deadline)));
			}
		}
		let dispatched = AtomicBool::new(false);
		let (mut result, rate_limit_snapshot) =
			provider_rate_limit_snapshot::capture_attempt(self.run_auxiliary(
				provider.as_ref(),
				&request,
				&context,
				&dispatched,
				operation,
				&summarize,
			))
			.await;
		if let Err(error) = &mut result {
			self.price_error(
				provider.id(),
				request.model.as_deref().unwrap_or_else(|| provider.model()),
				error,
				&context,
			);
		}
		let mut audit = result
			.as_ref()
			.map(|value| Execution {
				response: summarize(value),
				provider: provider.id().into(),
				request_id: request_id.clone(),
			})
			.map_err(Clone::clone);
		if let Ok(audit) = &mut audit {
			self.price_response(provider.id(), &mut audit.response, &context);
		}
		if let Some(hold) = hold {
			let outcome = BudgetOutcome {
				status: result
					.as_ref()
					.err()
					.and_then(|error| error.status)
					.or_else(|| result.as_ref().ok().map(|_| 200)),
				response: audit
					.as_ref()
					.ok()
					.map(|execution| execution.response.clone()),
				uncertain: dispatched.load(Ordering::Acquire)
					&& result.as_ref().err().is_some_and(|error| {
						matches!(
							error.kind,
							ErrorKind::Cancelled
								| ErrorKind::Timeout | ErrorKind::Unavailable
								| ErrorKind::InvalidOutput
						)
					}),
				error: result.as_ref().err().cloned(),
			};
			if !matches!(
				tokio::time::timeout(Duration::from_secs(5), hold.settle(&outcome)).await,
				Ok(Ok(()))
			) {
				context.emit(AiEvent::SettlementDeferred {
					request_id: request_id.clone(),
				});
			}
		}
		if let Some(store) = &self.options.store {
			let output = result.as_ref().ok().map(generation_output);
			let identity = (
				provider.id(),
				request.model.as_deref().unwrap_or_else(|| provider.model()),
			);
			if store
				.finish_provider_request_with_output(
					&request_id,
					&audit,
					identity,
					output.as_ref(),
					rate_limit_snapshot.as_deref(),
				)
				.await
				.is_err()
			{
				context.emit(AiEvent::SettlementDeferred {
					request_id: request_id.clone(),
				});
			}
			if !dispatched.load(Ordering::Acquire)
				&& audit.is_err()
				&& store.mark_denied(&request_id).await.is_err()
			{
				context.emit(AiEvent::SettlementDeferred {
					request_id: request_id.clone(),
				});
			}
		}
		Ok((request_id, result?, audit?.response.usage))
	}
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
