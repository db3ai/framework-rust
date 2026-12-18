//! Optional server-rendering contracts and safe, buffered document assembly.
//!
//! The host loads public page data once. An adapter renders its frontend bundle
//! with that data, and the framework embeds the same data for browser hydration.
//! This module does not execute JavaScript or provide a Vue renderer.

mod document;
mod head;
#[cfg(unix)]
mod vite_development;
mod vite_manifest;

pub use document::{escape_html_text, DocumentTemplate, APP_MARKER, HEAD_MARKER, STATE_MARKER, TITLE_MARKER};
pub use head::{render_document_head, DocumentHead, HeadAttributes, HeadScript};
#[cfg(unix)]
pub use vite_development::ViteDevelopmentRenderer;
pub use vite_manifest::{apply_vite_ssr_manifest, ViteSsrManifest, ViteSsrManifestOptions};

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use serde_json::Value;

use crate::http::Response;

/// Request-owned input shared by a frontend renderer and browser hydration.
///
/// Only data authorized for the current browser viewer belongs here: everything
/// in `public_data` enters the response document. Browser-visible does not mean
/// safe for shared caching. Authentication, database handles and secrets remain
/// in the host. Renderers must not retain request state in shared globals.
#[derive(Clone, Debug, PartialEq)]
pub struct RenderRequest {
	/// Request URL used by the frontend router, including any relevant query.
	pub url: String,
	/// Already-loaded page data; the renderer and browser receive identical JSON.
	pub public_data: Value,
	/// Identity of the paired frontend server/client build selected by the host.
	pub build_id: String,
}

impl RenderRequest {
	/// Creates isolated render input without loading data or starting a runtime.
	pub fn new(url: impl Into<String>, public_data: Value, build_id: impl Into<String>) -> Self {
		Self {
			url: url.into(),
			public_data,
			build_id: build_id.into(),
		}
	}
}

/// Buffered frontend output from one render invocation.
#[derive(Debug, Eq, PartialEq)]
pub struct RenderedApp {
	/// Trusted markup produced by the frontend renderer, inserted literally.
	///
	/// This is not an HTML sanitization boundary. The renderer must escape
	/// untrusted values and avoid unsafe raw HTML in frontend templates.
	pub html: String,
	/// Actual server-bundle identity, checked against the selected client build.
	pub build_id: String,
}

impl RenderedApp {
	/// Associates trusted frontend markup with the bundle that actually rendered it.
	pub fn new(html: impl Into<String>, build_id: impl Into<String>) -> Self {
		Self {
			html: html.into(),
			build_id: build_id.into(),
		}
	}
}

/// Private adapter failure, retained for server-side diagnostics only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RendererError {
	/// Adapter diagnostic that must never be copied into an HTTP response.
	pub detail: String,
}

impl RendererError {
	/// Records an adapter failure without deciding its public HTTP presentation.
	pub fn new(detail: impl Into<String>) -> Self {
		Self {
			detail: detail.into(),
		}
	}
}

impl fmt::Display for RendererError {
	/// Formats private diagnostics for explicit server-side logging.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str(&self.detail)
	}
}

impl Error for RendererError {}

/// Future for one render; borrowing ties its input to the individual invocation.
pub type RenderFuture<'a> =
	Pin<Box<dyn Future<Output = Result<RenderedApp, RendererError>> + Send + 'a>>;

/// Future for the rendered markup and request-specific client module IDs in render order.
pub type RenderModulesFuture<'a> =
	Pin<Box<dyn Future<Output = Result<(RenderedApp, Vec<String>), RendererError>> + Send + 'a>>;

/// Optional frontend-bundle adapter, independent of the HTTP server and host.
///
/// Implementations create fresh frontend application/router state per request,
/// render the supplied data without an unnecessary API round trip, and report
/// their actual bundle identity. Shared renderer processes may pool resources,
/// but must isolate request state. Return operational failures as `RendererError`;
/// Rust panics and process supervision remain the host's responsibility.
pub trait Renderer: Send + Sync {
	/// Renders trusted app markup using only this invocation's public page input.
	fn render<'a>(&'a self, request: &'a RenderRequest) -> RenderFuture<'a>;

	/// Renders the page and reports the modules used, when the renderer tracks them.
	fn render_with_modules<'a>(&'a self, request: &'a RenderRequest) -> RenderModulesFuture<'a> {
		Box::pin(async move { self.render(request).await.map(|app| (app, Vec::new())) })
	}
}

/// Cache policy explicitly selected by the host after loading and authorizing data.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CachePolicy {
	/// Prevents storage of personalized pages and is the default for every request.
	#[default]
	PrivateNoStore,
	/// Prevents storage without marking the response as personalized.
	NoStore,
	/// Permits shared caching only when all response data is public and viewer-independent.
	///
	/// This emits a header, not an application cache. The host owns invalidation,
	/// resource authorization and any required variation of the response.
	PublicMaxAge {
		/// Maximum age in seconds for this explicitly public response.
		seconds: u32,
	},
	/// Allows a public document to be served stale during revalidation.
	PublicStaleWhileRevalidate {
		/// Freshness lifetime in seconds.
		seconds: u32,
		/// Additional stale window in seconds.
		stale_seconds: u32,
	},
}

impl CachePolicy {
	/// Produces the HTTP directive without accepting arbitrary header content.
	pub(super) fn header_value(self) -> String {
		match self {
			Self::PrivateNoStore => "private, no-store".into(),
			Self::NoStore => "no-store".into(),
			Self::PublicMaxAge { seconds } => format!("public, max-age={seconds}"),
			Self::PublicStaleWhileRevalidate { seconds, stale_seconds } => {
				format!("public, max-age={seconds}, stale-while-revalidate={stale_seconds}")
			}
		}
	}
}

/// Host-owned page presentation; renderer output cannot change status or caching.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageOptions {
	/// Plain text title, escaped when the template includes `TITLE_MARKER`.
	pub title: String,
	/// HTTP status for a body-bearing response, normally 200 or 404.
	pub status: u16,
	/// Explicit caching policy; personalized responses should retain the default.
	pub cache_policy: CachePolicy,
}

impl Default for PageOptions {
	/// Defaults to a successful document that cannot be stored by shared caches.
	fn default() -> Self {
		Self {
			title: String::new(),
			status: 200,
			cache_policy: CachePolicy::PrivateNoStore,
		}
	}
}

/// Rendering or template failure retained outside the browser-facing response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SsrError {
	/// A trusted template lacks a required unique insertion point.
	InvalidTemplate(&'static str),
	/// The client build identifier is empty or whitespace-only.
	InvalidBuildId,
	/// Request/server-bundle identity does not match the template's client bundle.
	BuildMismatch {
		/// Build selected for the template and its client assets.
		expected: String,
		/// Build supplied by the request or returned by the renderer.
		actual: String,
	},
	/// Status is outside 200..600 or forbids a response body.
	InvalidStatus(u16),
	/// An adapter returned an operational failure with private diagnostic detail.
	Renderer(RendererError),
}

impl fmt::Display for SsrError {
	/// Formats actionable private diagnostics without defining public error copy.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::InvalidTemplate(reason) => write!(formatter, "invalid SSR template: {reason}"),
			Self::InvalidBuildId => {
				formatter.write_str("SSR client build identity must not be empty")
			}
			Self::BuildMismatch { expected, actual } => {
				write!(
					formatter,
					"SSR build mismatch: expected {expected:?}, got {actual:?}"
				)
			}
			Self::InvalidStatus(status) => {
				write!(formatter, "SSR status {status} cannot carry a page")
			}
			Self::Renderer(error) => write!(formatter, "SSR renderer failed: {error}"),
		}
	}
}

impl Error for SsrError {
	/// Preserves adapter failures for structured server diagnostics.
	fn source(&self) -> Option<&(dyn Error + 'static)> {
		match self {
			Self::Renderer(error) => Some(error),
			_ => None,
		}
	}
}

/// A safe HTTP response accompanied by optional server-only diagnostics.
///
/// Route adapters return `response` and explicitly log `error` when present.
/// Never serialize this whole structure as an API response.
#[derive(Debug)]
pub struct RenderOutcome {
	/// Successful HTML or a generic, non-cacheable 500 response.
	pub response: Response,
	/// Private failure metadata for the host's logging/monitoring boundary.
	pub error: Option<SsrError>,
}

impl RenderOutcome {
	/// Sanitizes a failed invocation and overrides any requested public caching.
	pub(super) fn failed(error: SsrError) -> Self {
		let mut response = Response::text(500, "Unable to render page");
		response.headers.insert(
			"cache-control".into(),
			CachePolicy::PrivateNoStore.header_value(),
		);
		Self {
			response,
			error: Some(error),
		}
	}
}

#[cfg(test)]
mod tests;
