//! Workspace previews whose bytes are scoped to one live agent turn.

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::Semaphore;

use super::{
	AiError, AiFuture, ErrorKind, ImageDetail, ModelImage, Tool, ToolContext, ToolDefinition,
	ToolOutput,
};

const MAX_IMAGE_BYTES: u64 = 20_000_000;
const MAX_IMAGE_SIDE: u32 = 2048;
static PREVIEW_SLOTS: Semaphore = Semaphore::const_new(2);

/// Provides image bytes from the authorized workspace.
pub trait CodingImageReader: Send + Sync {
	/// Reads a regular file under the supplied byte limit, returning `None` for a missing file.
	fn read<'a>(&'a self, path: &'a str, max_bytes: u64) -> AiFuture<'a, Option<Vec<u8>>>;
}

/// Reads a workspace image, presents it to Responses and records a text receipt.
pub struct CodingImageViewer {
	reader: Arc<dyn CodingImageReader>,
}

impl CodingImageViewer {
	/// Binds the tool to the host's authorized workspace reader.
	pub fn new(reader: Arc<dyn CodingImageReader>) -> Self {
		Self { reader }
	}

	/// Produces the picture under a shared decode limit and returns reviewable text for history.
	async fn view(&self, arguments: Value) -> Result<ToolOutput, AiError> {
		let Some(path) = arguments["path"]
			.as_str()
			.filter(|path| !path.is_empty() && path.encode_utf16().count() <= 1000)
		else {
			return Ok(refusal(
				"Use a workspace image path of 1 to 1000 characters.",
			));
		};
		let permit = PREVIEW_SLOTS.acquire().await.map_err(|_| {
			AiError::new(
				ErrorKind::Unavailable,
				"workspace image processing is unavailable",
			)
		})?;
		let bytes = match self.reader.read(path.trim(), MAX_IMAGE_BYTES).await {
			Ok(Some(bytes)) if bytes.len() as u64 <= MAX_IMAGE_BYTES => bytes,
			Ok(Some(_)) => {
				return Ok(refusal(format!(
					"{path} is larger than {MAX_IMAGE_BYTES} bytes."
				)))
			}
			Ok(None) => return Ok(refusal(format!("{path} does not exist."))),
			Err(error) if error.kind == ErrorKind::Cancelled => return Err(error),
			Err(error) => return Ok(refusal(error.message)),
		};
		let rendered = tokio::task::spawn_blocking(move || {
			let _permit = permit;
			if !["image/png", "image/jpeg", "image/webp", "image/gif"]
				.iter()
				.any(|media_type| ModelImage::matches_signature(media_type, &bytes))
			{
				return None;
			}
			crate::media::fit_webp(&bytes, MAX_IMAGE_SIDE).ok()
		})
		.await
		.map_err(|_| AiError::new(ErrorKind::Tool, "workspace image processing failed"))?;
		let Some((webp, width, height)) = rendered else {
			return Ok(refusal(format!("{path} could not be read as an image.")));
		};
		let image = ModelImage::new("image/webp", webp, ImageDetail::High)?;
		Ok(ToolOutput {
			value: json!({
				"status":"success",
				"path":path,
				"width":width,
				"height":height,
				"note":"The picture was shown in the turn that viewed it and is not kept in the conversation."
			}),
			image: Some(image),
		})
	}
}

impl Tool for CodingImageViewer {
	/// Describes the same path input used by the TypeScript coding tool.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: "view_image".into(),
			description: "Look at an image, such as a screenshot.".into(),
			parameters: json!({
				"type":"object",
				"properties":{"path":{"type":"string","minLength":1,"maxLength":1000,"description":"Image file path."}},
				"required":["path"],
				"additionalProperties":false
			}),
		}
	}

	/// Labels image reads in tool activity.
	fn title(&self) -> Option<&str> {
		Some("View image")
	}

	/// Requires a provider that can receive an image in a function result.
	fn model_image_output(&self) -> bool {
		true
	}

	/// Returns the receipt for callers that only consume a tool's JSON result.
	fn execute<'a>(&'a self, arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async move { Ok(self.view(arguments).await?.value) })
	}

	/// Gives the active agent both the receipt and its transient picture.
	fn execute_with_output<'a>(
		&'a self,
		arguments: Value,
		_context: ToolContext,
	) -> AiFuture<'a, ToolOutput> {
		Box::pin(self.view(arguments))
	}
}

/// Gives the model a plain error result it can use to choose another path.
fn refusal(message: impl Into<String>) -> ToolOutput {
	ToolOutput {
		value: json!({"status":"error","message":message.into()}),
		image: None,
	}
}
