//! Direct embeddings and generated images tracked under the ordinary AI request lifecycle.

use super::{
	store::{persistence, serialization},
	*,
};
use serde_json::json;
use sqlx::Row;

/// Controls storage of the completed embedding vector. Default tracking retains dimensions and usage.
#[derive(Clone, Copy, Default)]
pub struct EmbeddingOptions {
	pub retain_result: bool,
}

/// An embedding and its provider request identity.
pub struct TrackedEmbedding {
	pub request_id: String,
	pub result: EmbeddingResult,
}

/// App-owned storage for a verified image. The returned JSON reference is retained with the request.
pub trait GeneratedImageStore: Send + Sync {
	/// Saves the image under the application's authorized destination for this request.
	fn store<'a>(&'a self, request_id: &'a str, image: &'a ImageResult) -> AiFuture<'a, Value>;
}

/// Image bytes, their provider request identity and the optional saved storage reference.
pub struct TrackedImage {
	pub request_id: String,
	pub image: ImageResult,
	pub stored: Option<Value>,
}

impl Ai {
	/// Generates one embedding under ordinary policy and tracking, retaining dimensions by default.
	pub async fn generate_embedding(
		&self,
		text: &str,
		model: &str,
		context: CallContext,
	) -> Result<EmbeddingResult, AiError> {
		Ok(self
			.generate_embedding_with_options(text, model, EmbeddingOptions::default(), context)
			.await?
			.result)
	}

	/// Generates an embedding and returns its audit identity. Applications can opt into authorized exact-input recovery.
	pub async fn generate_embedding_with_options(
		&self,
		text: &str,
		model: &str,
		options: EmbeddingOptions,
		mut context: CallContext,
	) -> Result<TrackedEmbedding, AiError> {
		if text.is_empty() || model.trim().is_empty() {
			return Err(AiError::new(
				ErrorKind::Request,
				"embedding input and model must be supplied",
			));
		}
		if options.retain_result && self.store().is_none() {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"retaining an embedding requires request tracking",
			));
		}
		if context.operation.is_empty() {
			context.operation = "embeddings.create".into();
		}
		context.auxiliary = Some(AuxiliaryOperation::Embedding {
			model: model.into(),
		});
		let request = generation_request(text, model);
		let provider = Arc::clone(self.auxiliary_provider()?);
		let text = text.to_owned();
		let model = model.to_owned();
		let (request_id, mut result, usage) = self
			.auxiliary(
				request,
				context,
				move |context| {
					Box::pin(async move { provider.embedding(&text, &model, &context).await })
				},
				|result| generation_usage(&result.model, &result.usage),
				|result| {
					let mut output =
						json!({ "kind": "embedding", "dimensions": result.vector.len() });
					if options.retain_result {
						output["vector"] = json!(result.vector);
					}
					output
				},
			)
			.await?;
		result.usage = usage;
		Ok(TrackedEmbedding { request_id, result })
	}

	/// Generates image bytes under ordinary policy without selecting an application storage destination.
	pub async fn generate_image(
		&self,
		input: &ImageInput,
		context: CallContext,
	) -> Result<ImageResult, AiError> {
		Ok(self
			.generate_image_with_storage(input, None, context)
			.await?
			.image)
	}

	/// Generates an image once and records the app's storage reference alongside the audited provider outcome.
	pub async fn generate_image_with_storage(
		&self,
		input: &ImageInput,
		storage: Option<Arc<dyn GeneratedImageStore>>,
		mut context: CallContext,
	) -> Result<TrackedImage, AiError> {
		let mut input = input.clone();
		input.prompt = input
			.prompt
			.split_whitespace()
			.collect::<Vec<_>>()
			.join(" ");
		if input.prompt.is_empty() || input.model.trim().is_empty() {
			return Err(AiError::new(
				ErrorKind::Request,
				"image prompt and model must be supplied",
			));
		}
		if input.output_format.is_empty() {
			input.output_format = "png".into();
		}
		if !matches!(input.output_format.as_str(), "png" | "jpeg" | "webp") {
			return Err(AiError::new(
				ErrorKind::Request,
				"unsupported image output format",
			));
		}
		if context.operation.is_empty() {
			context.operation = "images.generate".into();
		}
		context.auxiliary = Some(AuxiliaryOperation::Image {
			size: input.size.clone(),
			quality: input.quality.clone(),
			output_format: input.output_format.clone(),
		});
		let request = generation_request(&input.prompt, &input.model);
		let provider = Arc::clone(self.auxiliary_provider()?);
		let (request_id, (mut image, stored), usage) = self.auxiliary(
			request,
			context,
			move |context| Box::pin(async move {
				let image = provider.image(&input, &context).await?;
				let stored = if let Some(storage) = storage {
					let id = context.request_id.as_deref().unwrap_or_default();
					match storage.store(id, &image).await {
						Ok(stored) => Some(stored),
						Err(mut error) => {
							error.usage = Some(Box::new(image.usage));
							return Err(error);
						}
					}
				} else {
					None
				};
				Ok((image, stored))
			}),
			|(image, _)| generation_usage(&image.model, &image.usage),
			|(image, stored)| json!({ "kind": "image", "outputFormat": image.output_format, "byteCount": image.bytes.len(), "stored": stored }),
		).await?;
		image.usage = usage;
		Ok(TrackedImage {
			request_id,
			image,
			stored,
		})
	}
}

impl AiStore {
	/// Reads a retained embedding only for the exact original text, requested model, actor, and scope.
	pub async fn retained_embedding(
		&self,
		id: &str,
		text: &str,
		model: &str,
		context: &CallContext,
	) -> Result<EmbeddingResult, AiError> {
		if context.user.is_none() || id.parse::<ulid::Ulid>().is_err() {
			return Err(unavailable());
		}
		let row = sqlx::query("SELECT user_id,scope_id,input,response FROM db3_ai_requests WHERE id=? AND status='completed'")
			.bind(id).fetch_optional(self.database.executor()).await.map_err(persistence)?.ok_or_else(unavailable)?;
		let user: Option<String> = row.try_get("user_id").map_err(persistence)?;
		let scope: Option<String> = row.try_get("scope_id").map_err(persistence)?;
		if user != context.user || scope != context.scope {
			return Err(unavailable());
		}
		let saved_input: String = row.try_get("input").map_err(persistence)?;
		let expected =
			serde_json::to_value(generation_request(text, model)).map_err(serialization)?;
		if serde_json::from_str::<Value>(&saved_input).map_err(serialization)? != expected {
			return Err(unavailable());
		}
		let response: Option<String> = row.try_get("response").map_err(persistence)?;
		let response: Value = serde_json::from_str(response.as_deref().ok_or_else(unavailable)?)
			.map_err(serialization)?;
		let output = &response["generation_output"];
		if output["kind"] != "embedding" || !output["vector"].is_array() {
			return Err(unavailable());
		}
		let vector: Vec<f32> =
			serde_json::from_value(output["vector"].clone()).map_err(serialization)?;
		if vector.is_empty()
			|| output["dimensions"].as_u64() != Some(vector.len() as u64)
			|| vector.iter().any(|value| !value.is_finite())
		{
			return Err(unavailable());
		}
		let response: ProviderResponse = serde_json::from_value(response).map_err(serialization)?;
		Ok(EmbeddingResult {
			vector,
			model: response.model,
			usage: response.usage,
		})
	}
}

/// Encodes the same tracked input for both generation and exact-result recovery.
fn generation_request(text: &str, model: &str) -> ProviderRequest {
	ProviderRequest::text(TextInput {
		instructions: String::new(),
		input: text.into(),
		model: Some(model.into()),
		max_output_tokens: 1,
	})
}

/// Shares normalized model usage with the existing audit and budget hooks.
fn generation_usage(model: &str, usage: &TokenUsage) -> ProviderResponse {
	ProviderResponse {
		hosted_calls: vec![],
		citations: vec![],
		file_citations: vec![],
		text: String::new(),
		tool_calls: vec![],
		model: model.into(),
		usage: usage.clone(),
		provider_response_id: None,
	}
}

/// Keeps missing, private, stale and non-retained results indistinguishable to a caller.
fn unavailable() -> AiError {
	AiError::new(ErrorKind::Ownership, "AI embedding result is unavailable")
}
