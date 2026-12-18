//! Bounded embedded JavaScript execution for bundled Vue server renderers.
//!
//! Bundles export a global DB3Renderer.render(input) returning HTML or an HTML/module result.
//! Each request receives a fresh runtime with no filesystem or network bindings.

use db3_app::ssr::{
	RenderFuture, RenderModulesFuture, RenderRequest, RenderedApp, Renderer, RendererError,
};
use rquickjs::{Array, Context, Promise, Runtime, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Explicit execution limits independent of HTTP request and worker limits.
#[derive(Clone, Debug)]
pub struct VueOptions {
	pub concurrency: usize,
	pub pending: usize,
	pub memory_bytes: usize,
	pub max_input_bytes: usize,
	pub max_output_bytes: usize,
	pub timeout: Duration,
}
impl Default for VueOptions {
	/// Bounds native rendering memory and allows a small queue without process multiplication.
	fn default() -> Self {
		Self {
			concurrency: 2,
			pending: 64,
			memory_bytes: 32 * 1024 * 1024,
			max_input_bytes: 2 * 1024 * 1024,
			max_output_bytes: 4 * 1024 * 1024,
			timeout: Duration::from_secs(2),
		}
	}
}
/// Reusable bundle and admission controls, with isolated JavaScript state per request.
pub struct VueRenderer {
	bundle: Arc<str>,
	build_id: String,
	options: VueOptions,
	slots: Arc<tokio::sync::Semaphore>,
	pending: Arc<tokio::sync::Semaphore>,
}
impl VueRenderer {
	/// Validates a trusted prebuilt bundle and its paired client build identity.
	pub fn new(
		bundle: impl Into<Arc<str>>,
		build_id: impl Into<String>,
		options: VueOptions,
	) -> Result<Self, RendererError> {
		let bundle = bundle.into();
		let build_id = build_id.into();
		if options.concurrency == 0
			|| options.pending < options.concurrency
			|| options.memory_bytes < 1024 * 1024
			|| options.timeout.is_zero()
			|| build_id.trim().is_empty()
			|| bundle.len() > 8 * 1024 * 1024
		{
			return Err(RendererError::new("invalid Vue renderer configuration"));
		}
		Ok(Self {
			bundle,
			build_id,
			slots: Arc::new(tokio::sync::Semaphore::new(options.concurrency)),
			pending: Arc::new(tokio::sync::Semaphore::new(options.pending)),
			options,
		})
	}
}
impl Renderer for VueRenderer {
	/// Adapts the tracked render to the original HTML-only output contract.
	fn render<'a>(&'a self, request: &'a RenderRequest) -> RenderFuture<'a> {
		Box::pin(async move { self.render_with_modules(request).await.map(|(app, _)| app) })
	}

	/// Renders within owned native capacity and retains the client module list.
	fn render_with_modules<'a>(&'a self, request: &'a RenderRequest) -> RenderModulesFuture<'a> {
		Box::pin(async move {
			if request.build_id != self.build_id {
				return Err(RendererError::new(
					"Vue request build does not match bundle",
				));
			}
			let input=serde_json::json!({"url":request.url,"data":request.public_data,"build_id":request.build_id}).to_string();
			if input.len() > self.options.max_input_bytes {
				return Err(RendererError::new("Vue render input exceeds limit"));
			}
			let pending = Arc::clone(&self.pending)
				.try_acquire_owned()
				.map_err(|_| RendererError::new("Vue renderer admission is full"))?;
			let slot = tokio::time::timeout(
				self.options.timeout,
				Arc::clone(&self.slots).acquire_owned(),
			)
			.await
			.map_err(|_| RendererError::new("Vue render admission timed out"))?
			.map_err(|_| RendererError::new("Vue renderer is closed"))?;
			let bundle = Arc::clone(&self.bundle);
			let build = self.build_id.clone();
			let options = self.options.clone();
			tokio::task::spawn_blocking(move || {
				let _pending = pending;
				let _slot = slot;
				let deadline = Instant::now() + options.timeout;
				let runtime = Runtime::new()
					.map_err(|_| RendererError::new("Vue runtime initialization failed"))?;
				runtime.set_memory_limit(options.memory_bytes);
				runtime.set_max_stack_size(1024 * 1024);
				runtime.set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));
				let context = Context::full(&runtime)
					.map_err(|_| RendererError::new("Vue context initialization failed"))?;
				let (html, modules) = context.with(|context| {
					context.eval::<(), _>(bundle.as_bytes()).map_err(|error| {
						RendererError::new(format!("Vue bundle evaluation failed: {error}"))
					})?;
					context
						.globals()
						.set("__db3_input", input)
						.map_err(|_| RendererError::new("Vue input binding failed"))?;
					let promise: Promise = context
						.eval("Promise.resolve(DB3Renderer.render(JSON.parse(__db3_input)))")
						.map_err(|error| {
							RendererError::new(format!("Vue render failed: {error}"))
						})?;
					let value = promise.finish::<Value>().map_err(|error| {
						RendererError::new(format!("Vue render completion failed: {error}"))
					})?;
					render_output(value, options.max_output_bytes)
				})?;
				Ok((RenderedApp::new(html, build), modules))
			})
			.await
			.map_err(|_| RendererError::new("Vue render task failed"))?
		})
	}
}

/// Validates the legacy HTML string or a structured result within one output budget.
fn render_output(value: Value<'_>, limit: usize) -> Result<(String, Vec<String>), RendererError> {
	let invalid = |error| RendererError::new(format!("Invalid Vue render output: {error}"));
	let (html, modules) = if let Some(html) = value.as_string() {
		(html.to_string().map_err(invalid)?, None)
	} else {
		let object = value.as_object().ok_or_else(|| {
			RendererError::new("Vue render output must be HTML or an HTML/module object")
		})?;
		let html: String = object.get("html").map_err(invalid)?;
		let modules: Array<'_> = object.get("modules").map_err(invalid)?;
		(html, Some(modules))
	};
	let output_limit = || RendererError::new("Vue render output exceeds limit");
	let mut remaining = limit.checked_sub(html.len()).ok_or_else(output_limit)?;
	let mut ids = Vec::new();
	if let Some(modules) = modules {
		for module in modules.iter::<String>() {
			let module = module.map_err(invalid)?;
			remaining = remaining
				.checked_sub(module.len().saturating_add(1))
				.ok_or_else(output_limit)?;
			ids.push(module);
		}
	}
	Ok((html, ids))
}
#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
