//! Verified terminal outputs of the Responses image generation tool.

use super::{AiError, AiFuture, CallContext, ErrorKind, HostedToolCall, HostedToolStatus, ModelImage, ProviderResponse, ToolContext};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fmt, sync::Arc};

pub(super) const MAX_IMAGE_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_IMAGE_FRAME_BYTES: usize = MAX_IMAGE_BYTES * 4 / 3 + 256 * 1024;

/// Trusted options for the Responses image generation tool.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HostedImageOptions {
	#[serde(skip_serializing_if = "Option::is_none")]
	pub model: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub size: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub quality: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub background: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub output_format: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub moderation: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub input_fidelity: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub input_image_mask: Option<Value>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub output_compression: Option<u8>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub partial_images: Option<u8>,
}

impl HostedImageOptions {
	/// Checks the image encoding, streaming and compression bounds at admission.
	pub(super) fn validate(&self) -> Result<(), AiError> {
		if self.output_format.as_deref().is_some_and(|value| !matches!(value, "png" | "jpeg" | "webp"))
			|| self.partial_images.is_some_and(|value| value > 3)
			|| self.output_compression.is_some_and(|value| value > 100)
			|| self.model.as_ref().is_some_and(|model| model.len() > 200)
			|| self.input_image_mask.as_ref().is_some_and(|mask|
				!mask.is_object() || serde_json::to_vec(mask).map_or(true, |bytes| bytes.len() > 16 * 1024))
		{
			return Err(AiError::new(ErrorKind::Request, "invalid hosted image generation settings"));
		}
		Ok(())
	}
}

/// A terminal image receipt with verified in-memory bytes and optional app storage metadata.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostedImageCall {
	pub id: String,
	pub status: HostedToolStatus,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub output_format: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub revised_prompt: Option<String>,
	pub byte_count: usize,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub stored: Option<Value>,
	#[serde(skip)]
	pub bytes: Arc<[u8]>,
}

impl fmt::Debug for HostedImageCall {
	/// Summarizes one response without including its private binary data.
	fn fmt(&self, context: &mut fmt::Formatter<'_>) -> fmt::Result {
		context.debug_struct("HostedImageCall").field("id", &self.id).field("status", &self.status)
			.field("output_format", &self.output_format).field("byte_count", &self.byte_count).finish()
	}
}

impl HostedImageCall {
	/// Parses the verified image from the terminal provider response.
	pub(super) fn parse(item: &Value) -> Result<Self, AiError> {
		let invalid = || AiError::new(ErrorKind::InvalidOutput, "provider returned invalid hosted image data");
		let id = item["id"].as_str().filter(|id| !id.is_empty() && id.len() <= 200).ok_or_else(invalid)?;
		let status = match item["status"].as_str() {
			Some("completed") => HostedToolStatus::Completed,
			Some("failed") => HostedToolStatus::Failed,
			Some("incomplete") => HostedToolStatus::Incomplete,
			_ => return Err(invalid()),
		};
		let revised_prompt = item["revised_prompt"].as_str().map(|prompt| prompt.chars().take(8192).collect());
		let (bytes, output_format) = if status == HostedToolStatus::Completed {
			let encoded = item["result"].as_str().filter(|encoded| encoded.len() <= ((MAX_IMAGE_BYTES+2)/3)*4).ok_or_else(invalid)?;
			let bytes = STANDARD.decode(encoded).map_err(|_| invalid())?;
			let format = ["png", "jpeg", "webp"].into_iter().find(|format|
				ModelImage::matches_signature(&format!("image/{format}"), &bytes)).ok_or_else(invalid)?;
			if bytes.len() > MAX_IMAGE_BYTES || item["output_format"].as_str().is_some_and(|expected| expected != format) {
				return Err(invalid());
			}
			(bytes, Some(format.to_owned()))
		} else {
			(Vec::new(), None)
		};
		Ok(Self { id: id.into(), status, output_format, revised_prompt, byte_count: bytes.len(), stored: None, bytes: bytes.into() })
	}

	/// Replays an active provider receipt using the native Responses item contract.
	pub(super) fn response_item(&self) -> Value {
		let result = (!self.bytes.is_empty()).then(|| STANDARD.encode(&*self.bytes));
		json!({"type":"image_generation_call","id":self.id,"status":self.status,"result":result})
	}

	/// Requires the recovered raster to match its original type and bounded size.
	pub(super) fn validate_bytes(&self, bytes: &[u8]) -> Result<(), AiError> {
		let valid = self.output_format.as_deref().is_some_and(|format|
			ModelImage::matches_signature(&format!("image/{format}"), bytes));
		if !valid || bytes.is_empty() || bytes.len() > MAX_IMAGE_BYTES || bytes.len() != self.byte_count {
			return Err(AiError::new(ErrorKind::InvalidOutput, "saved hosted image does not match its receipt"));
		}
		Ok(())
	}

	/// Provides bounded metadata for the tool card and saved conversation.
	pub(super) fn result(&self) -> Value {
		json!({"status":if self.status==HostedToolStatus::Completed{"success"}else{"error"},"outputFormat":self.output_format,
			"byteCount":self.byte_count,"revisedPrompt":self.revised_prompt,"stored":self.stored})
	}
}

/// Adopts a hosted image under the trusted tool scope and returns a private artifact reference.
pub type HostedImageStore =
	Arc<dyn for<'a> Fn(&'a ToolContext, &'a HostedImageCall) -> AiFuture<'a, Value> + Send + Sync>;

/// Reopens the exact saved hosted image using the application's authorized run scope.
pub type HostedImageLoader =
	Arc<dyn for<'a> Fn(&'a ToolContext, &'a HostedImageCall) -> AiFuture<'a, Arc<[u8]>> + Send + Sync>;

/// Recognizes an image receipt whose binary replay belongs to the active provider context.
pub(super) fn is_hosted_image(item: &super::InputItem) -> bool {
	matches!(item, super::InputItem::HostedToolCall { call: HostedToolCall::ImageGeneration { .. } })
}

/// Adopts verified output before the successful provider result becomes recoverable.
pub(super) async fn retain_images(context: &CallContext, response: &mut ProviderResponse) -> Result<(), AiError> {
	let Some(save) = &context.hosted_image_store else { return Ok(()); };
	for call in &mut response.hosted_calls {
		let HostedToolCall::ImageGeneration { image } = call else { continue; };
		if image.status == HostedToolStatus::Completed {
			let tool = ToolContext { call_id: image.id.clone(), call: context.clone() };
			let stored = save(&tool, image).await.map_err(|error| {
				AiError::new(ErrorKind::InvalidOutput, error.message)
			})?;
			if serde_json::to_vec(&stored).map_or(true, |bytes| bytes.len() > 128 * 1024) {
				return Err(AiError::new(ErrorKind::InvalidOutput, "hosted image storage returned an invalid receipt"));
			}
			image.stored = Some(stored);
			if context.compact_hosted_images {
				image.bytes = Arc::default();
			}
		}
	}
	Ok(())
}
