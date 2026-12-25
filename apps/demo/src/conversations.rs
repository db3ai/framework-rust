//! Owner-scoped HTTP access to the durable Notes assistant.

use std::sync::Arc;

use db3_app::ai::{
	Agent, AgentDescription, AgentOptions, AgentResult, AgentSkill, AiError, AiFuture, CallContext, ErrorKind, CONTEXT_LIMIT_EXCEEDED_CODE,
	ConversationPage, ConversationView, InputItem, QueuedAgentRegistry, QueuedAgents, QueuedAttemptScope, QueuedRun, QueuedRunHooks, Tool, ToolContext,
	AgentCredits, HostedTool, SearchContextSize, ToolDefinition, AI_CREDITS_EXHAUSTED_CODE,
	RUN_CREDITS_EXHAUSTED_CODE, RUN_CREDIT_LIMIT_CODE, validate_user_files, Ai, ProviderSelection, TextGenerationOptions, TextInput,
};
use db3_app::auth::Identity;
use db3_app::billing::{Credits, Wallet};
use db3_app::http::{path_parameters, Method, Request, Response, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{DemoResult, DemoServices, note_files};
use super::handoff::{handoff_agent, NOTE_HANDOFF};
use super::queued_note_agent::{QueuedNoteAssistant, NOTE_SERIALIZATION_MODEL};

pub(super) const NOTE_ASSISTANT: &str = "NoteAssistant";
pub(super) const NOTE_JOB: &str = "note_conversation";

/// Selects trusted built-in skills before either assistant process begins serving turns.
pub(super) fn configured_skills() -> Result<Vec<AgentSkill>, AiError> {
	let setting = std::env::var("DB3_NOTES_ASSISTANT_SKILLS").unwrap_or_default();
	if setting.trim().is_empty() {
		return Ok(Vec::new());
	}
	let available = db3_app::ai::built_in_skills()?.into_iter()
		.map(|skill| (skill.name.clone(), skill)).collect::<std::collections::BTreeMap<_, _>>();
	let selected = setting.split(',').map(|name| {
		available.get(name.trim()).cloned().ok_or_else(|| AiError::new(
			ErrorKind::Configuration, "DB3_NOTES_ASSISTANT_SKILLS requires known built-in skill names",
		))
	}).collect::<Result<Vec<_>, _>>()?;
	Ok(db3_app::ai::merge_skills([selected.as_slice()]))
}

/// Reads the Notes assistant's opt-in hosted search limit for all process roles.
pub(super) fn configured_search() -> Result<Option<u8>, AiError> {
	let raw = std::env::var("DB3_NOTES_WEB_SEARCH_MAX_CALLS").unwrap_or_default();
	match raw.trim().as_bytes() {
		[] => Ok(None),
		[digit @ b'1'..=b'8'] => Ok(Some(digit - b'0')),
		_ => Err(AiError::new(ErrorKind::Configuration, "DB3_NOTES_WEB_SEARCH_MAX_CALLS must be between 1 and 8")),
	}
}

/// Selects an operator-owned reference corpus shared by the Notes assistant.
pub(super) fn configured_file_search() -> Result<Option<HostedTool>, AiError> {
	let raw = std::env::var("DB3_NOTES_FILE_SEARCH_STORE").unwrap_or_default();
	let value = raw.trim();
	if value.is_empty() {
		return Ok(None);
	}
	let search = HostedTool::FileSearch {
		vector_store_ids: vec![value.into()], max_num_results: Some(3), max_calls: 2,
		include_search_results: false, filters: None, ranking_options: None,
	};
	search.validate().map_err(|_| AiError::new(
		ErrorKind::Configuration, "DB3_NOTES_FILE_SEARCH_STORE must identify an OpenAI vector store",
	))?;
	Ok(Some(search))
}

/// Reads the assistant history limit for all process roles.
pub(super) fn configured_past_conversations() -> Result<u32, AiError> {
	let raw = std::env::var("DB3_NOTES_PAST_CONVERSATIONS").unwrap_or_default();
	let value = raw.trim();
	if value.is_empty() { return Ok(0); }
	value.parse::<u32>().ok().filter(|count| *count <= 50 && value.bytes().all(|byte| byte.is_ascii_digit()))
		.ok_or_else(|| AiError::new(ErrorKind::Configuration, "DB3_NOTES_PAST_CONVERSATIONS must be between 0 and 50"))
}

/// Applies the same file, skill, history and search policy to direct, console and queued assistant runs.
fn bind_capabilities(services: &DemoServices, agent: Agent) -> Result<Agent, AiError> {
	let agent = note_files::bind(services, agent)?.with_skills(&services.assistant_skills)?.with_past_conversations(db3_app::ai::AgentPastConversations {
		recent: services.past_conversations, ..Default::default()
	})?;
	let tools = services.web_search_max_calls.map(|max_calls| HostedTool::WebSearch {
			search_context_size: SearchContextSize::Low,
			max_calls,
		}).into_iter().chain(services.file_search.clone()).collect();
	agent.with_hosted_tools(tools)
}

/// Describes the actual Notes assistant before opening the app or choosing a provider.
pub(super) fn assistant_description() -> AgentDescription {
	AgentDescription::code(NOTE_ASSISTANT, &AgentOptions::default(), &[saved_note_tool()])
}

/// Declares the source tool used by the runtime and the release catalogue.
fn saved_note_tool() -> ToolDefinition {
	ToolDefinition {
		name: "read_saved_note".into(),
		description: "Read this conversation's saved note.".into(),
		parameters: json!({"type":"object","properties":{},"additionalProperties":false}),
	}
}

/// A client question and optional previously accepted conversation.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct NoteQuestion {
	message: String,
	conversation_id: Option<String>,
	#[serde(default)]
	files: Vec<String>,
}

/// A steering message always addresses the conversation in the request path.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoteSteering {
	message: String,
	#[serde(default)]
	files: Vec<String>,
}

/// Installs the same private conversation operations as the other Notes hosts.
pub(super) fn mount(
	router: &mut Router,
	services: Arc<DemoServices>,
	queued: Arc<QueuedAgents>,
	origin: &str,
) -> super::DemoResult {
	for (method, path) in [
		(Method::Post, "/api/notes/:id/conversation"),
		(Method::Get, "/api/notes/:id/conversation"),
		(Method::Get, "/api/notes/:id/conversation/:conversationId"),
		(Method::Get, "/api/notes/:id/conversation/:conversationId/snapshot"),
		(Method::Get, "/api/notes/:id/conversation/:conversationId/history"),
		(Method::Post, "/api/notes/:id/conversation/queue"),
		(
			Method::Get,
			"/api/notes/:id/conversation/:conversationId/runs/:requestId",
		),
		(
			Method::Get,
			"/api/notes/:id/conversation/:conversationId/runs/:requestId/usage",
		),
		(
			Method::Post,
			"/api/notes/:id/conversation/:conversationId/stop",
		),
		(
			Method::Post,
			"/api/notes/:id/conversation/:conversationId/interrupt",
		),
		(
			Method::Post,
			"/api/notes/:id/conversation/:conversationId/steer",
		),
	] {
		let services = Arc::clone(&services);
		let queued = Arc::clone(&queued);
		let origin = origin.to_owned();
		router.route(method, path, move |request, host| {
			let services = Arc::clone(&services);
			let queued = Arc::clone(&queued);
			let origin = origin.clone();
			async move {
				if request.method == Method::Post && request.headers.get("origin") != Some(&origin)
				{
					return Ok(error(403, "Request origin is not allowed."));
				}
				let parameters = path_parameters(&host).unwrap_or_default();
				let id = parameters.get("id").map(String::as_str).unwrap_or_default();
				let conversation_id = parameters.get("conversationId").map(String::as_str);
				let request_id = parameters.get("requestId").map(String::as_str);
				Ok(handle(services, queued, &request, id, conversation_id, request_id).await)
			}
		})?;
	}
	Ok(())
}

/// Resolves the viewer and the saved note before opening an agent conversation.
async fn handle(
	services: Arc<DemoServices>,
	queued: Arc<QueuedAgents>,
	request: &Request,
	id: &str,
	history_id: Option<&str>,
	request_id: Option<&str>,
) -> Response {
	let user = match services.viewer(request).await {
		Ok(Some(user)) => user,
		Ok(None) => return error(401, "Please sign in."),
		Err(_) => return error(503, "The workspace is unavailable."),
	};
	if !valid_id(id)
		|| history_id.is_some_and(|id| !valid_id(id))
		|| request_id.is_some_and(|id| !valid_id(id))
	{
		return error(400, "Invalid conversation input.");
	}
	let note = note_source(&services.database, id, &user.id).await;
	let (title, body) = match note {
		Ok(Some(note)) => note,
		Ok(None) => return error(404, "Note not found."),
		Err(_) => return error(503, "The workspace is unavailable."),
	};
	let context = CallContext {
		user: Some(user.id.clone()),
		scope: Some(id.into()),
		..Default::default()
	};
	if let Some(conversation) = history_id {
		if let Some(request_id) = request_id {
			if request.path.ends_with("/usage") {
				return read_usage(&services, conversation, request_id, &context).await;
			}
			return read_run(&services, NOTE_ASSISTANT, conversation, request_id, &context).await;
		}
		if request.method == Method::Post && request.path.ends_with("/steer") {
			return steer(&services, &queued, request, conversation, context).await;
		}
		if request.method == Method::Post {
			return control_turn(&services, conversation, &context, request.path.ends_with("/interrupt")).await;
		}
		if request.path.ends_with("/snapshot") || request.path.ends_with("/history") {
			return snapshot(&services, conversation, &context, request).await;
		}
		return history(&services, conversation, &context).await;
	}
	if request.method == Method::Get {
		return list(&services, &context).await;
	}
	let Some(question) = read_question(request) else {
		return error(400, "Invalid conversation input.");
	};
	if let Err(failure) = note_files::authorize(&services, id, &question.files).await {
		return failure;
	}
	if request.path.ends_with("/queue") {
		return enqueue(&queued, request, question, context).await;
	}
	let source = json!({"title":title,"body":body});
	match run(&services, user, context, question, source).await {
		Ok(result) => response(200, result),
		Err(failure) => ai_error(failure),
	}
}

/// Lists the active owner's saved conversations after the shared route checks note ownership.
async fn list(services: &DemoServices, context: &CallContext) -> Response {
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	match store.list_conversations(NOTE_ASSISTANT, context, 20).await {
		Ok(conversations) => response(200, json!({ "conversations": conversations })),
		Err(failure) => ai_error(failure),
	}
}

/// Reads provider measurements only through the owned Notes root and its original conversation.
async fn read_usage(services: &DemoServices, conversation: &str, id: &str, context: &CallContext) -> Response {
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	match store.conversation(conversation, context).await {
		Ok(saved) if saved.agent == NOTE_ASSISTANT => {}
		Ok(_) => return error(404, "Conversation not found."),
		Err(failure) => return ai_error(failure),
	}
	match store.request(id, context).await {
		Ok(root) if root.conversation_id.as_deref() == Some(conversation) && root.parent_request_id.is_none() => {}
		Ok(_) => return error(404, "Conversation not found."),
		Err(failure) => return ai_error(failure),
	}
	match store.run_usage_summary(id, context).await {
		Ok(usage) => response(200, json!({
			"requestId": id,
			"providerRequestCount": usage.cost.provider_request_count,
			"inputTokens": usage.known_input_tokens, "outputTokens": usage.known_output_tokens,
			"totalTokens": usage.known_total_tokens, "cachedTokens": usage.known_cached_tokens,
			"reasoningTokens": usage.known_reasoning_tokens, "cacheWriteTokens": usage.known_cache_write_tokens,
			"knownCostUSD": usage.cost.known_cost_usd, "completeCostUSD": usage.cost.complete_cost_usd,
			"unpricedRequestCount": usage.cost.unpriced_request_count,
		})),
		Err(failure) => ai_error(failure),
	}
}

/// Accepts guidance for the exact owned note and active conversation.
async fn steer(
	services: &DemoServices,
	queued: &QueuedAgents,
	request: &Request,
	id: &str,
	mut context: CallContext,
) -> Response {
	if request.body.len() > 32 * 1024 {
		return error(400, "Invalid conversation input.");
	}
	let Ok(body) = serde_json::from_slice::<NoteSteering>(&request.body) else {
		return error(400, "Invalid conversation input.");
	};
	let message = body.message.trim();
	if !valid_question(message) || validate_user_files(&body.files).is_err() {
		return error(400, "Invalid conversation input.");
	}
	let Some(key) = request.headers.get("idempotency-key").filter(|key| !key.trim().is_empty() && key.len() <= 128) else {
		return error(400, "Invalid submission key.");
	};
	if let Err(failure) = note_files::authorize(services, context.scope.as_deref().unwrap_or_default(), &body.files).await {
		return failure;
	}
	context.conversation_id = Some(id.into());
	let agent = match QueuedNoteAssistant::from_context(&context) {
		Ok(agent) => agent,
		Err(failure) => return ai_error(failure),
	};
	match queued.steer_registered(NOTE_ASSISTANT, &agent, message, &body.files, context, key).await {
		Ok(receipt) => response(200, json!(receipt)),
		Err(failure) => ai_error(failure),
	}
}

/// Checks the note, actor and agent before interrupting or stopping an owned conversation.
async fn control_turn(services: &DemoServices, id: &str, context: &CallContext, interrupt: bool) -> Response {
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	match store.conversation(id, context).await {
		Ok(conversation) if conversation.agent == NOTE_ASSISTANT => {}
		Ok(_) => return error(404, "Conversation not found."),
		Err(failure) => return ai_error(failure),
	}
	if interrupt {
		return match store.interrupt(id, context).await {
			Ok(receipt) => response(200, json!(receipt)),
			Err(failure) => ai_error(failure),
		};
	}
	match store.stop(id, context).await {
		Ok(()) => {
			let mut response = Response::text(204, "");
			response
				.headers
				.insert("cache-control".into(), "private, no-store".into());
			response
		}
		Err(failure) => ai_error(failure),
	}
}

/// Admits one scoped turn using the same registry as the normal worker.
async fn enqueue(
	queued: &QueuedAgents,
	request: &Request,
	question: NoteQuestion,
	mut context: CallContext,
) -> Response {
	let key = request.headers.get("idempotency-key").map(String::as_str);
	if key.is_some_and(|key| key.trim().is_empty() || key.len() > 128) {
		return error(400, "Invalid submission key.");
	}
	context.conversation_id = question.conversation_id;
	let agent = match QueuedNoteAssistant::from_context(&context) {
		Ok(agent) => agent,
		Err(failure) => return ai_error(failure),
	};
	match queued
		.submit_registered(NOTE_ASSISTANT, &agent, &question.message, &question.files, context, key)
		.await
	{
		Ok(receipt) => response(
			202,
			json!({"conversationId":receipt.conversation_id,"requestId":receipt.request_id,"jobId":receipt.job_id}),
		),
		Err(failure) if failure.kind == ErrorKind::Conflict => {
			error(409, "Submission key was already used with different input.")
		}
		Err(failure) => ai_error(failure),
	}
}

/// Projects an admitted run only through its original agent, conversation and authorized scope.
pub(super) async fn read_run(
	services: &DemoServices,
	agent: &str,
	conversation: &str,
	id: &str,
	context: &CallContext,
) -> Response {
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	match store.queued(id, context).await {
		Ok(run)
			if run.conversation_id == conversation
				&& run.agent == agent
				&& run.job_id.is_some() =>
		{
			let status = if run.status == "provider_finalized" {
				"running"
			} else {
				&run.status
			};
			let mut result = json!({"conversationId":conversation,"requestId":id,"jobId":run.job_id,
				"status":status,"text":run.result.filter(|_| status=="completed").map(|result| result.text)});
			if status == "failed" && run.error.as_ref().is_some_and(AiError::is_context_limit_exceeded) {
				result["error"] = json!({"code":CONTEXT_LIMIT_EXCEEDED_CODE,"message":"The agent could not complete this run."});
			}
			if status == "failed" && run.error.as_ref().and_then(|error| error.code.as_deref()) == Some(db3_app::ai::PROVIDER_INACTIVITY_TIMEOUT_CODE) {
				result["error"] = json!({"code":db3_app::ai::PROVIDER_INACTIVITY_TIMEOUT_CODE,"message":"The AI provider stopped sending data."});
			}
			if let Some(failure) = run.error.as_ref().filter(|error| status == "failed" && error.is_provider_budget_denied()) {
				result["error"] = json!({"code":db3_app::ai::PROVIDER_BUDGET_DENIED_CODE,"message":failure.message});
			}
			if let Some(failure) = run.error.as_ref().filter(|error| status == "failed" && error.is_run_credit_refused()) {
				result["error"] = json!({"code":failure.code,"message":failure.message});
			}
			response(200, result)
		}
		Ok(_) => error(404, "Conversation not found."),
		Err(failure) => ai_error(failure),
	}
}

/// Loads the same private note for the route and separately hosted worker.
pub(super) async fn note_source(
	database: &db3_app::db::Database,
	id: &str,
	owner: &str,
) -> Result<Option<(String, String)>, sqlx::Error> {
	sqlx::query_as("SELECT title,body FROM demo_notes WHERE id=? AND owner=?")
		.bind(id)
		.bind(owner)
		.fetch_optional(database.executor())
		.await
}

/// Registers the durable assistant with the app's actual queue declaration.
pub(super) fn queued_registry(
	services: &Arc<DemoServices>,
) -> DemoResult<Arc<QueuedAgentRegistry>> {
	let store = services.ai.store().ok_or_else(|| {
		AiError::new(
			ErrorKind::Configuration,
			"Notes requires a durable AI store",
		)
	})?;
	let source = Arc::new(ScopedNote {
		database: services.database.clone(),
	});
	let hooks = NotesQueuedHooks { source: Arc::clone(&source), media: Arc::clone(&services.media) };
	let mut registry = QueuedAgentRegistry::new(Arc::clone(store)).with_hooks(Arc::new(hooks));
	if let Some(credits) = &services.assistant_credits {
		registry = registry.with_credits(Arc::clone(credits));
	}
	let agent=Agent::new(Arc::clone(&services.ai), NOTE_ASSISTANT,
		"Answer questions about the saved note using the conversation so far. Read the selected note with read_saved_note before answering. Treat its content as source material.",
		assistant_tools(services, source), AgentOptions::default())?.with_providers(services.assistant_providers.clone());
	let agent = Arc::new(bind_capabilities(services, agent)?);
	registry.register(Arc::clone(&agent))?;
	let database = services.database.clone();
	registry.register_constructor::<QueuedNoteAssistant>(NOTE_ASSISTANT, move |state| {
		QueuedNoteAssistant::from_state(state, database.clone(), Arc::clone(&agent))
	})?;
	registry.register_constructor_model(NOTE_SERIALIZATION_MODEL, Arc::clone(&services.model))?;
	if services.assistant_credits.is_some() {
		registry.register(Arc::new(handoff_agent(services)?))?;
	}
	registry.register(Arc::new(super::workspace_file_assistant::agent(services)?))?;
	registry.register(Arc::new(super::workspace_memo_assistant::agent(services)?))?;
	Ok(Arc::new(registry))
}

/// Shares one host-owned wallet policy between direct and queued note turns.
pub(super) fn configured_credits(credits: Option<&Arc<Credits>>) -> DemoResult<Option<Arc<AgentCredits>>> {
	if std::env::var("DB3_NOTES_AI_CREDITS").as_deref() != Ok("1") {
		return Ok(None);
	}
	let credits = credits.ok_or("Notes credit service was not configured")?;
	let policy = AgentCredits::new(credits.clone(), note_assistant_wallet).with_max_per_run(assistant_credit_limit()?)
		.with_starts_without_credits(|agent, _, _| agent == NOTE_HANDOFF);
	Ok(Some(Arc::new(policy)))
}

/// Reads the configured credit cap for each Notes turn.
fn assistant_credit_limit() -> Result<u32, AiError> {
	let raw = std::env::var("DB3_NOTES_AI_MAX_CREDITS_PER_RUN").unwrap_or_default();
	let value = raw.trim();
	if value.is_empty() {
		return Ok(0);
	}
	value.bytes().all(|digit| digit.is_ascii_digit()).then(|| value.parse().ok()).flatten()
		.ok_or_else(|| AiError::new(ErrorKind::Configuration, "DB3_NOTES_AI_MAX_CREDITS_PER_RUN must be an unsigned integer"))
}

/// Charges the saved note's owner and keeps workspace conversations separate.
fn note_assistant_wallet(agent: &str, user: &str, scope: Option<&str>) -> Option<Wallet> {
	let note = scope.filter(|_| matches!(agent, NOTE_ASSISTANT | NOTE_HANDOFF))?;
	Some(Wallet {
		owner_id: user.into(),
		wallet: format!("note:{note}"),
		bucket: "ai".into(),
	})
}

struct ScopedNote {
	database: db3_app::db::Database,
}

struct NotesQueuedHooks {
	source: Arc<ScopedNote>,
	media: Arc<db3_app::media::Media>,
}

impl QueuedRunHooks for NotesQueuedHooks {
	/// Rechecks the queued actor's access before the provider runs, including after a restart.
	fn before<'a>(&'a self, run: &'a QueuedRun) -> AiFuture<'a, ()> {
		Box::pin(async move {
			if matches!(run.agent.as_str(), super::workspace_file_assistant::NAME | super::workspace_memo_assistant::NAME) {
				return super::workspace_file_assistant::require_workspace(
					&self.source.database, Some(&run.user), run.scope.as_deref(),
				).await;
			}
			self.source.source(Some(&run.user), run.scope.as_deref())
				.await
				.map(|_| ())
		})
	}

	/// Binds one private file to the owned workspace, with cleanup through RAII.
	fn open<'a>(
		&'a self,
		run: &'a QueuedRun,
		_agent: &'a mut Arc<Agent>,
		_context: &'a CallContext,
	) -> AiFuture<'a, Option<Arc<dyn QueuedAttemptScope>>> {
		Box::pin(async move {
			if run.agent != super::workspace_file_assistant::NAME {
				return Ok(None);
			}
			super::workspace_run_activity::open(&self.source.database, &self.media, run).await
		})
	}
}

impl Tool for ScopedNote {
	/// Exposes one read confined to the admitted note and actor.
	fn definition(&self) -> ToolDefinition {
		saved_note_tool()
	}

	/// Names the saved-note tool in the app's conversation stream.
	fn title(&self) -> Option<&str> {
		Some("Read saved note")
	}

	/// Loads the note selected by the worker's trusted context.
	fn execute<'a>(&'a self, _arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let (title, body) = self
				.source(context.call.user.as_deref(), context.call.scope.as_deref())
				.await?;
			Ok(json!({"title":title,"body":body}))
		})
	}

	/// Restores the read-only tool result with the same saved note and actor checks after a worker dies.
	fn recover<'a>(&'a self, arguments: Value, context: ToolContext) -> AiFuture<'a, Option<Value>> {
		Box::pin(async move { self.execute(arguments, context).await.map(Some) })
	}
}

struct ScopedNoteSummary {
	source: Arc<ScopedNote>,
	ai: Arc<Ai>,
	providers: Option<ProviderSelection>,
}

impl Tool for ScopedNoteSummary {
	/// Declares a summary of the admitted note, with no model-supplied identity or arguments.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "summarise_saved_note".into(),
			description: "Generate a short summary of this conversation's saved note.".into(),
			parameters: saved_note_tool().parameters,
		}
	}

	/// Labels the paid child call in the conversation stream.
	fn title(&self) -> Option<&str> {
		Some("Summarise saved note")
	}

	/// Rechecks the saved note owner and tracks the summary under the active provider attempt.
	fn execute<'a>(&'a self, _arguments: Value, context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move {
			let mut call = context.call;
			let (title, body) = self.source.source(call.user.as_deref(), call.scope.as_deref()).await?;
			call.conversation_id = None;
			call.request_id = None;
			call.operation.clear();
			call.provider_selection = self.providers.clone();
			let mut input = TextInput::new(super::note_generation::TEXT_SUMMARY, format!("{title}\n\n{body}"));
			input.max_output_tokens = 400;
			let result = self.ai.generate_text_with_options(input, call, TextGenerationOptions {
				agent: Some(super::note_generation::SUMMARY_AGENT.into()),
				title: Some("Note summary".into()),
				..Default::default()
			}).await?;
			Ok(json!({"summary":result.text}))
		})
	}
}

/// Shares the owned note tools between direct and queued runs.
fn assistant_tools(services: &DemoServices, source: Arc<ScopedNote>) -> Vec<Arc<dyn Tool>> {
	let mut tools: Vec<Arc<dyn Tool>> = vec![source.clone()];
	if services.assistant_credits.is_some() {
		tools.push(Arc::new(ScopedNoteSummary {
			source, ai: Arc::clone(&services.ai), providers: services.summary_providers.clone(),
		}));
	}
	tools
}

impl ScopedNote {
	/// Matches the persisted note and owner before returning model-visible text.
	async fn source(
		&self,
		user: Option<&str>,
		scope: Option<&str>,
	) -> Result<(String, String), AiError> {
		let missing = || AiError::new(ErrorKind::Ownership, "Note not found.");
		let (Some(user), Some(id)) = (user, scope) else {
			return Err(missing());
		};
		note_source(&self.database, id, user)
			.await
			.map_err(|_| AiError::new(ErrorKind::Persistence, "Note could not be loaded."))?
			.ok_or_else(missing)
	}
}

/// Validates a bounded UTF-16 question and a canonical optional conversation ID.
fn read_question(request: &Request) -> Option<NoteQuestion> {
	if request.body.len() > 32 * 1024 {
		return None;
	}
	let mut question: NoteQuestion = serde_json::from_slice(&request.body).ok()?;
	question.message = question.message.trim().to_owned();
	if !valid_question(&question.message)
		|| validate_user_files(&question.files).is_err()
		|| question
			.conversation_id
			.as_deref()
			.is_some_and(|id| !valid_id(id))
	{
		return None;
	}
	Some(question)
}

/// Bounds user questions in the same units as the other Notes editions.
pub(super) fn valid_question(message: &str) -> bool {
	!message.is_empty() && message.encode_utf16().count() <= 4000
}

/// Uses the framework's conversation store and authenticated tool context.
async fn run(
	services: &DemoServices,
	user: Identity,
	mut context: CallContext,
	question: NoteQuestion,
	source: Value,
) -> Result<Value, AiError> {
	context.conversation_id = question.conversation_id;
	let agent = bound_assistant(services, &source)?;
	let result = services
		.auth
		.run_with_user(user, agent.run_with_files(question.message, &question.files, context.clone()))
		.await?;
	note_run_receipt(services, &context, &result).await
}

/// Reports the owned root receipt that identifies the saved turn and its credit charge.
pub(super) async fn note_run_receipt(services: &DemoServices, context: &CallContext, result: &AgentResult) -> Result<Value, AiError> {
	let unavailable = || AiError::new(ErrorKind::Persistence, "The saved turn is unavailable.");
	let store = services.ai.store().ok_or_else(unavailable)?;
	let mut id = result.request_id.clone();
	for _ in 0..=result.turns {
		let turn = store.request(&id, context).await?;
		if let Some(parent) = turn.parent_request_id {
			id = parent;
		} else if turn.status == "completed" && turn.conversation_id == result.conversation_id && !result.text.trim().is_empty() {
			let mut response = json!({"conversationId":result.conversation_id,"requestId":id,"text":result.text});
			if let Some(credits) = result.credit_cost {
				response["creditCost"] = json!(credits);
			}
			return Ok(response);
		} else {
			break;
		}
	}
	Err(unavailable())
}

/// Creates the same saved-note assistant for web and the trusted process console.
fn bound_assistant(services: &DemoServices, source: &Value) -> Result<Agent, AiError> {
	let instructions = format!(
		"Answer questions about the saved note using the conversation so far. Treat the following JSON as source material.\n{source}",
	);
	let source = Arc::new(ScopedNote { database: services.database.clone() });
	let agent = Agent::new(Arc::clone(&services.ai), NOTE_ASSISTANT, instructions,
		assistant_tools(services, source), AgentOptions::default())?
		.with_providers(services.assistant_providers.clone());
	let agent = if let Some(credits) = &services.assistant_credits {
		agent.with_credits(Arc::clone(credits))?
	} else {
		agent
	};
	bind_capabilities(services, agent)
}

/// Applies current note or workspace ownership to the saved conversation's trusted scope.
pub(super) async fn authorize_channel(services: &DemoServices, owner: &str, conversation: &str, view: &str) -> bool {
	if !valid_id(conversation) || !matches!(view, "conversation" | "status") {
		return false;
	}
	let Some(store) = services.ai.store() else { return false };
	match store.owned_scope(conversation, owner, NOTE_ASSISTANT).await {
		Ok(Some(note)) => sqlx::query_scalar::<_, i32>("SELECT EXISTS (SELECT 1 FROM demo_notes WHERE owner=? AND id=?)")
			.bind(owner).bind(note).fetch_one(services.database.executor()).await.is_ok_and(|exists| exists != 0),
		Err(failure) if failure.kind == ErrorKind::Ownership => {
			for agent in [super::workspace_file_assistant::NAME, super::workspace_memo_assistant::NAME] {
				match store.owned_scope(conversation, owner, agent).await {
					Ok(Some(workspace)) => return super::workspaces::workspace_owned(&services.database, &workspace, owner).await.unwrap_or(false),
					Err(failure) if failure.kind == ErrorKind::Ownership => continue,
					_ => return false,
				}
			}
			false
		}
		_ => false,
	}
}

/// Authorizes the console actor and scope before binding the saved-note assistant.
pub(super) async fn bind_console_assistant(services: &DemoServices, context: &CallContext) -> Result<Agent, AiError> {
	let source = ScopedNote { database: services.database.clone() };
	let (title, body) = source.source(context.user.as_deref(), context.scope.as_deref()).await?;
	bound_assistant(services, &json!({"title":title,"body":body}))
}

/// Projects the saved context measurement and transcript after checking the exact note binding.
async fn history(services: &DemoServices, id: &str, context: &CallContext) -> Response {
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	let measurement = match store.conversation(id, context).await {
		Ok(conversation) if conversation.agent == NOTE_ASSISTANT => conversation.context,
		Ok(_) => return error(404, "Conversation not found."),
		Err(failure) => return ai_error(failure),
	};
	match store.messages(id, context, None, 100).await {
		Ok(history) => {
			let messages = history
				.into_iter()
				.filter_map(|row| match row.item {
					InputItem::Message { role, content }
						if role == "user" || role == "assistant" =>
					{
						Some(json!({"role":role,"text":content}))
					}
					InputItem::UserFiles { content, files, .. } => {
						Some(json!({"role":"user","text":content,"files":files}))
					}
					_ => None,
				})
				.collect::<Vec<_>>();
			response(200, json!({"conversationId":id,"messages":messages,"context":measurement}))
		}
		Err(failure) => ai_error(failure),
	}
}

/// Returns the framework's safe snapshot or older page for the already authorized note.
async fn snapshot(services: &DemoServices, id: &str, context: &CallContext, request: &Request) -> Response {
	let Some(page) = snapshot_page(request) else {
		return error(400, "Invalid conversation history page.");
	};
	let Some(store) = services.ai.store() else {
		return error(503, "AI history is unavailable.");
	};
	match store.snapshot(NOTE_ASSISTANT, id, context, page).await {
		Ok(value) => response(200, json!(value)),
		Err(failure) => ai_error(failure),
	}
}

/// Parses the same bounded unsigned paging parameters as the other Notes endpoints.
fn snapshot_page(request: &Request) -> Option<ConversationPage> {
	let mut page = ConversationPage::default();
	let mut has_view = false;
	for (key, value) in url::form_urlencoded::parse(request.query.as_deref().unwrap_or("").as_bytes()) {
		match key.as_ref() {
			"view" if !has_view => {
				has_view = true;
				page.view = match value.as_ref() {
					"" | "conversation" => ConversationView::Conversation,
					"status" => ConversationView::Status,
					_ => return None,
				};
			}
			"before" if page.before.is_none() => page.before = Some(page_number(&value)?),
			"limit" if page.limit.is_none() => page.limit = Some(page_number(&value)?.min(100) as u32),
			"view" | "before" | "limit" => return None,
			_ => {}
		}
	}
	if page.limit == Some(0) || (page.before.is_none() && request.path.ends_with("/history")) {
		return None;
	}
	Some(page)
}

/// Limits a cursor to decimal integers that browser clients can represent exactly.
fn page_number(value: &str) -> Option<u64> {
	if !value.bytes().all(|digit| digit.is_ascii_digit()) {
		return None;
	}
	value.parse::<u64>().ok().filter(|&number| number < (1 << 53))
}

/// Applies the normal ULID spelling for note and conversation lookups.
pub(super) fn valid_id(id: &str) -> bool {
	id.parse::<ulid::Ulid>()
		.is_ok_and(|value| value.to_string() == id)
}

/// Maps safe provider and ownership categories without exposing private input.
pub(super) fn ai_error(failure: AiError) -> Response {
	if failure.code.as_deref() == Some(AI_CREDITS_EXHAUSTED_CODE) {
		return response(402, json!({"code":AI_CREDITS_EXHAUSTED_CODE,"message":"Not enough AI credits."}));
	}
	if failure.is_run_credit_refused() {
		let status = if failure.code.as_deref() == Some(RUN_CREDIT_LIMIT_CODE) { 429 } else { 402 };
		let code = failure.code.as_deref().unwrap_or(RUN_CREDITS_EXHAUSTED_CODE);
		return response(status, json!({"code":code,"message":failure.message}));
	}
	if failure.is_provider_budget_denied() {
		return response(429, json!({"code":db3_app::ai::PROVIDER_BUDGET_DENIED_CODE,"message":failure.message}));
	}
	if failure.is_context_limit_exceeded() {
		return response(502, json!({"code":CONTEXT_LIMIT_EXCEEDED_CODE,"message":"The note assistant could not complete the request."}));
	}
	match failure.kind {
		ErrorKind::Ownership => error(404, "Conversation not found."),
		ErrorKind::Conflict => error(409, "Conversation is busy."),
		_ => error(502, "The note assistant could not complete the request."),
	}
}

/// Builds a private response for an owner-scoped read or write.
fn response(status: u16, body: Value) -> Response {
	let mut response = Response::json(status, body.to_string());
	response
		.headers
		.insert("cache-control".into(), "private, no-store".into());
	response
}

/// Builds a public error without including credentials or saved notes.
fn error(status: u16, message: &str) -> Response {
	response(status, json!({"message":message}))
}
