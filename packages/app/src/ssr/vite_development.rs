use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{RenderFuture, RenderModulesFuture, RenderRequest, RenderedApp, Renderer, RendererError};

const INPUT_LIMIT: usize = 2 * 1024 * 1024;
const OUTPUT_LIMIT: usize = 4 * 1024 * 1024;

/// Calls an app-owned Vite server entry through the local development launcher's Unix socket.
pub struct ViteDevelopmentRenderer {
	client: reqwest::Client,
}

impl ViteDevelopmentRenderer {
	/// Opens an HTTP client restricted to the supplied absolute socket path.
	pub fn new(socket: impl Into<PathBuf>) -> Result<Self, RendererError> {
		let socket = socket.into();
		if !socket.is_absolute() {
			return Err(RendererError::new("the Vite development renderer needs an absolute socket path"));
		}
		let client = reqwest::Client::builder()
			.unix_socket(socket)
			.no_proxy()
			.redirect(reqwest::redirect::Policy::none())
			.timeout(Duration::from_secs(4))
			.build()
			.map_err(|error| RendererError::new(format!("could not prepare the Vite renderer: {error}")))?;
		Ok(Self { client })
	}
}

/// Borrows the same authorized data used by the native document hydrator.
#[derive(Serialize)]
struct Input<'a> {
	url: &'a str,
	data: &'a serde_json::Value,
	build_id: &'a str,
}

/// Carries only the application renderer's markup and ordered module identifiers.
#[derive(Deserialize)]
struct Output {
	html: String,
	modules: Vec<String>,
}

impl Renderer for ViteDevelopmentRenderer {
	/// Runs the current Vite server entry for an individual native request.
	fn render<'a>(&'a self, request: &'a RenderRequest) -> RenderFuture<'a> {
		Box::pin(async move { self.render_with_modules(request).await.map(|(page, _)| page) })
	}

	/// Binds the supplied data to one development render and returns its module list.
	fn render_with_modules<'a>(&'a self, request: &'a RenderRequest) -> RenderModulesFuture<'a> {
		Box::pin(async move {
			if !request.url.starts_with('/') || request.build_id.is_empty() {
				return Err(RendererError::new("invalid Vite development render input"));
			}
			let input = serde_json::to_vec(&Input { url: &request.url, data: &request.public_data, build_id: &request.build_id })
				.map_err(|error| RendererError::new(format!("invalid Vite render data: {error}")))?;
			if input.len() > INPUT_LIMIT {
				return Err(RendererError::new("Vite development render input exceeds its limit"));
			}
			let mut reply = self.client.post("http://localhost/render")
				.header(reqwest::header::CONTENT_TYPE, "application/json").body(input).send().await
				.map_err(|error| RendererError::new(format!("the Vite renderer could not be reached: {error}")))?;
			if reply.status() != reqwest::StatusCode::OK {
				return Err(RendererError::new(format!("the Vite development renderer returned HTTP {}", reply.status().as_u16())));
			}
			let mut body = Vec::new();
			while let Some(chunk) = reply.chunk().await.map_err(|error| RendererError::new(format!("the Vite renderer response ended early: {error}")))? {
				if body.len() + chunk.len() > OUTPUT_LIMIT {
					return Err(RendererError::new("Vite development render output exceeds its limit"));
				}
				body.extend_from_slice(&chunk);
			}
			let output: Output = serde_json::from_slice(&body)
				.map_err(|error| RendererError::new(format!("invalid Vite render result: {error}")))?;
			Ok((RenderedApp::new(output.html, &request.build_id), output.modules))
		})
	}
}
