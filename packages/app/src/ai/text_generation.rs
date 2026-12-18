//! Direct text calls group independent provider prompts in an owned transcript.

use super::store::{
	finish_tracked_request, insert_pending_request, now_ms, persistence, serialization,
};
use super::{
	Ai, AiError, AiStore, CallContext, ErrorKind, Execution, InputItem, ProviderRequest,
	StructuredSchema, TextInput, TextResult,
};
use serde_json::{Map, Value};
use sqlx::{MySql, Row, Transaction};
use ulid::Ulid;

/// Supplies trusted provider selection and tracking options for a direct call.
#[derive(Clone, Debug, Default)]
pub struct TextGenerationOptions {
	/// Skip request, attempt, conversation and message rows for this call.
	pub untracked: bool,
	/// Stable feature identity required when appending to an existing transcript.
	pub agent: Option<String>,
	/// Label stored on a newly created conversation.
	pub title: Option<String>,
	/// App-supplied metadata stored with the new conversation and logical request.
	pub metadata: Option<Map<String, Value>>,
	/// Optional OpenAI tier for this call. Defaults to Standard on OpenAI connections.
	pub service_tier: Option<String>,
	/// Ordered per-call provider and model choices. None inherits the context or application default.
	pub providers: Option<super::ProviderSelection>,
}

impl Ai {
	/// Generates from the supplied prompt and records it in the optional owned transcript.
	pub async fn generate_text_with_options(
		&self,
		input: TextInput,
		context: CallContext,
		options: TextGenerationOptions,
	) -> Result<TextResult, AiError> {
		self.generate_direct(ProviderRequest::text(input), context, options)
			.await
	}

	/// Validates a provider result locally after retaining the confirmed model outcome.
	pub async fn generate_structured_with_options(
		&self,
		input: TextInput,
		schema: StructuredSchema,
		context: CallContext,
		options: TextGenerationOptions,
	) -> Result<(Value, TextResult), AiError> {
		if schema.name.is_empty()
			|| schema.name.len() > 64
			|| !schema
				.name
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
			|| !schema.schema.is_object()
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"structured output schema name or shape is invalid",
			));
		}
		let validator = jsonschema::validator_for(&schema.schema)
			.map_err(|_| AiError::new(ErrorKind::Request, "structured output schema is invalid"))?;
		let mut request = ProviderRequest::text(input);
		request.schema = Some(schema);
		let result = self.generate_direct(request, context, options).await?;
		let data: Value = serde_json::from_str(&result.text).map_err(|_| {
			AiError::new(
				ErrorKind::InvalidOutput,
				"AI structured output is not valid JSON",
			)
		})?;
		if !validator.is_valid(&data) {
			return Err(AiError::new(
				ErrorKind::InvalidOutput,
				"AI structured output does not match the requested schema",
			));
		}
		Ok((data, result))
	}

	/// Dispatches through the same policy, retry and provider accounting path as other model calls.
	async fn generate_direct(
		&self,
		request: ProviderRequest,
		mut context: CallContext,
		mut options: TextGenerationOptions,
	) -> Result<TextResult, AiError> {
		if direct_prompt(&request)?.trim().is_empty() {
			return Err(AiError::new(
				ErrorKind::Request,
				"AI direct text requires a prompt",
			));
		}
		if options.service_tier.as_deref().is_some_and(|tier| {
			!matches!(
				tier,
				"default" | "auto" | "flex" | "priority" | "fast" | "ultrafast"
			)
		}) {
			return Err(AiError::new(
				ErrorKind::Request,
				"AI text service tier is invalid",
			));
		}
		if options.providers.is_some() {
			context.provider_selection = options.providers.take();
		}
		let routes = self.provider_routes(
			context.provider_selection.as_ref(),
			request.model.as_deref(),
		)?;
		let responses = routes
			.iter()
			.filter(|(provider, _)| provider.supports_direct_text());
		if responses.clone().next().is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"no configured AI provider supports Responses",
			));
		}
		if options
			.service_tier
			.as_deref()
			.is_some_and(|tier| tier != "default")
			&& responses.into_iter().any(|(provider, _)| {
				provider.id() != "openai"
					&& super::default_provider_endpoint(provider.id()).is_some()
			}) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"explicit AI service tiers require the OpenAI provider",
			));
		}
		if options.untracked && context.request_id.is_some() {
			return Err(AiError::new(
				ErrorKind::Request,
				"a stable AI request identity requires tracking",
			));
		}
		if context.operation.is_empty() {
			context.operation = if request.schema.is_some() {
				"responses.create.structured"
			} else {
				"responses.create"
			}
			.into();
		}
		if options.agent.is_none() {
			options.agent = Some(
				request
					.schema
					.as_ref()
					.map_or("DirectText", |schema| &schema.name)
					.into(),
			);
		}
		context.direct_response = Some(options.service_tier.clone().unwrap_or_default());
		context.provider_run = None;
		context.allowance_approvals = None;
		context.model_compaction = None;
		context.model_context = None;
		if options.untracked {
			context.conversation_id = None;
		}
		let execution = self
			.execute_with_audit(request, &mut context, Some(&options))
			.await?;
		Ok(TextResult {
			text: execution.response.text,
			model: execution.response.model,
			provider: execution.provider,
			usage: execution.response.usage,
			request_id: execution.request_id,
			conversation_id: context.conversation_id,
		})
	}
}

/// Extracts the sole user prompt from a normalized direct model request.
pub(super) fn direct_prompt(request: &ProviderRequest) -> Result<&str, AiError> {
	match request.input.as_slice() {
		[InputItem::Message { role, content }] if role == "user" => Ok(content),
		_ => Err(AiError::new(
			ErrorKind::Request,
			"AI direct text requires one user prompt",
		)),
	}
}

impl AiStore {
	/// Commits the pending request and its two input messages before provider work starts.
	pub(super) async fn start_direct_text(
		&self,
		id: &str,
		request: &ProviderRequest,
		context: &mut CallContext,
		options: &TextGenerationOptions,
	) -> Result<(), AiError> {
		let agent = options
			.agent
			.as_deref()
			.filter(|agent| !agent.trim().is_empty())
			.ok_or_else(|| {
				AiError::new(
					ErrorKind::Request,
					"an AI conversation requires an agent identity",
				)
			})?;
		if [&context.user, &context.scope, &options.title]
			.into_iter()
			.flatten()
			.any(|value| value.chars().count() > 255)
			|| agent.chars().count() > 255
		{
			return Err(AiError::new(
				ErrorKind::Request,
				"AI conversation identity or title is invalid",
			));
		}
		self.authorize_lineage(context).await?;
		let conversation = context
			.conversation_id
			.clone()
			.unwrap_or_else(|| Ulid::new().to_string());
		if conversation.parse::<Ulid>().is_err() {
			return Err(AiError::new(
				ErrorKind::Ownership,
				"AI conversation is unavailable",
			));
		}
		let mut transaction = self.database().pool().begin().await.map_err(persistence)?;
		let sequence = if context.conversation_id.is_some() {
			lock_transcript(&mut transaction, &conversation, context, agent).await?
		} else {
			let metadata = options
				.metadata
				.as_ref()
				.map(serde_json::to_string)
				.transpose()
				.map_err(serialization)?;
			sqlx::query("INSERT INTO db3_ai_conversations (id,user_id,scope_id,agent,status,updated_at_ms,title,metadata) VALUES (?,?,?,?,'idle',?,?,?)")
				.bind(&conversation).bind(&context.user).bind(&context.scope).bind(agent)
				.bind(now_ms()).bind(&options.title).bind(metadata)
				.execute(&mut *transaction).await.map_err(persistence)?;
			0
		};
		context.conversation_id = Some(conversation.clone());
		insert_pending_request(
			&mut *transaction,
			id,
			request,
			context,
			options.metadata.as_ref(),
		)
		.await?;
		append_text_items(
			&mut transaction,
			&conversation,
			id,
			sequence,
			[
				("system", request.instructions.as_str()),
				("user", direct_prompt(request)?),
			],
		)
		.await?;
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(&conversation).await;
		Ok(())
	}

	/// Tracks retries under the verified logical request, including app-owned unassigned conversations.
	pub(super) async fn start_direct_attempt(
		&self,
		id: &str,
		request: &ProviderRequest,
		context: &CallContext,
	) -> Result<(), AiError> {
		self.authorize_lineage(context).await?;
		insert_pending_request(self.database().pool(), id, request, context, None).await
	}

	/// Finalizes the logical request and writes confirmed assistant text in the same transaction.
	pub(super) async fn finish_direct_text(
		&self,
		id: &str,
		context: &CallContext,
		options: &TextGenerationOptions,
		result: &Result<Execution, AiError>,
	) -> Result<(), AiError> {
		let (Some(conversation), Some(agent)) = (&context.conversation_id, &options.agent) else {
			return Err(AiError::new(
				ErrorKind::Persistence,
				"AI direct request lost its conversation identity",
			));
		};
		let mut transaction = self.database().pool().begin().await.map_err(persistence)?;
		let sequence = lock_transcript(&mut transaction, conversation, context, agent).await?;
		finish_tracked_request(&mut *transaction, id, result, None, None, None).await?;
		if let Ok(execution) = result {
			append_text_items(
				&mut transaction,
				conversation,
				id,
				sequence,
				[("assistant", execution.response.text.as_str())],
			)
			.await?;
		}
		transaction.commit().await.map_err(persistence)?;
		self.notify_committed(conversation).await;
		Ok(())
	}
}

/// Locks only while allocating sequence numbers and verifies exact owner, scope and feature.
async fn lock_transcript(
	transaction: &mut Transaction<'_, MySql>,
	id: &str,
	context: &CallContext,
	agent: &str,
) -> Result<u64, AiError> {
	let denied = || AiError::new(ErrorKind::Ownership, "AI conversation is unavailable");
	let row = sqlx::query(
		"SELECT id,user_id,scope_id,agent,next_sequence FROM db3_ai_conversations WHERE id=? FOR UPDATE",
	)
	.bind(id)
	.fetch_optional(&mut **transaction)
	.await
	.map_err(persistence)?
	.ok_or_else(denied)?;
	if row.try_get::<String, _>("id").map_err(persistence)? != id
		|| row
			.try_get::<Option<String>, _>("user_id")
			.map_err(persistence)?
			!= context.user
		|| row
			.try_get::<Option<String>, _>("scope_id")
			.map_err(persistence)?
			!= context.scope
		|| row.try_get::<String, _>("agent").map_err(persistence)? != agent
	{
		return Err(denied());
	}
	row.try_get("next_sequence").map_err(persistence)
}

/// Appends a complete direct message batch and stamps its owned transcript.
async fn append_text_items<'a>(
	transaction: &mut Transaction<'_, MySql>,
	conversation: &str,
	request: &str,
	mut sequence: u64,
	items: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<(), AiError> {
	for (role, content) in items {
		let item = InputItem::Message {
			role: role.into(),
			content: content.into(),
		};
		sqlx::query("INSERT INTO db3_ai_messages (id,conversation_id,sequence_number,item,request_id) VALUES (?,?,?,?,?)")
			.bind(Ulid::new().to_string()).bind(conversation).bind(sequence)
			.bind(serde_json::to_string(&item).map_err(serialization)?).bind(request)
			.execute(&mut **transaction).await.map_err(persistence)?;
		sequence = sequence.checked_add(1).ok_or_else(|| {
			AiError::new(ErrorKind::Persistence, "AI transcript sequence exhausted")
		})?;
	}
	sqlx::query("UPDATE db3_ai_conversations SET next_sequence=?,updated_at_ms=? WHERE id=?")
		.bind(sequence)
		.bind(now_ms())
		.bind(conversation)
		.execute(&mut **transaction)
		.await
		.map_err(persistence)?;
	Ok(())
}
