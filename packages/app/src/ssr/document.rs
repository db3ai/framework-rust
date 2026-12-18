//! Validated template insertion and request-local hydration documents.

use std::collections::BTreeMap;

use serde_json::json;

use super::head::render_head_with_title;
use super::{
	apply_vite_ssr_manifest, DocumentHead, PageOptions, RenderOutcome, RenderRequest, Renderer,
	SsrError, ViteSsrManifest, ViteSsrManifestOptions,
};
use crate::http::Response;

/// Unique trusted-template marker inside the frontend application's mount node.
pub const APP_MARKER: &str = "<!--db3:app-->";
/// Unique marker replaced by a complete inert JSON script element, outside other scripts.
pub const STATE_MARKER: &str = "<!--db3:state-->";
/// Optional unique marker for escaped plain text, normally inside the title element.
pub const TITLE_MARKER: &str = "<!--db3:title-->";
/// Optional unique marker for the complete rendered head, including the title.
pub const HEAD_MARKER: &str = "<!--db3:head-->";

/// Compiled literal pieces of a trusted host-owned HTML document.
#[derive(Clone, Debug)]
enum Part {
	Literal(String),
	App,
	State,
	Title,
	Head,
}

/// Trusted document skeleton tied to a matching browser asset build.
///
/// The app marker occurs exactly once. A hydrating template also needs exactly
/// one state marker. Use a single title marker inside title text or a single head
/// marker inside the document head. Place state outside existing scripts.
/// No frontend assets are discovered or loaded here; the host's paired build
/// manifest supplies the document and correct client script references.
#[derive(Clone, Debug)]
pub struct DocumentTemplate {
	parts: Vec<Part>,
	client_build_id: String,
}

impl DocumentTemplate {
	/// Validates a host template with a hydration marker before its first use.
	pub fn new(
		html: impl Into<String>,
		client_build_id: impl Into<String>,
	) -> Result<Self, SsrError> {
		Self::compile(html.into(), client_build_id.into(), true)
	}

	/// Validates a server-only template and omits browser state from its documents.
	/// The build ID identifies the server template and its selected renderer.
	pub fn server_only(
		html: impl Into<String>,
		build_id: impl Into<String>,
	) -> Result<Self, SsrError> {
		Self::compile(html.into(), build_id.into(), false)
	}

	/// Compiles unique markers so rendered markup is always inserted literally.
	fn compile(html: String, client_build_id: String, hydrate: bool) -> Result<Self, SsrError> {
		if client_build_id.trim().is_empty() {
			return Err(SsrError::InvalidBuildId);
		}
		if html.match_indices(APP_MARKER).count() != 1 {
			return Err(SsrError::InvalidTemplate("expected exactly one app marker"));
		}
		if hydrate && html.match_indices(STATE_MARKER).count() != 1 {
			return Err(SsrError::InvalidTemplate(
				"expected exactly one state marker",
			));
		}
		if !hydrate && html.contains(STATE_MARKER) {
			return Err(SsrError::InvalidTemplate(
				"server-only template contains a state marker",
			));
		}
		if html.match_indices(TITLE_MARKER).count() > 1 {
			return Err(SsrError::InvalidTemplate("title marker must be unique"));
		}
		if html.match_indices(HEAD_MARKER).count() > 1
			|| html.contains(HEAD_MARKER) && html.contains(TITLE_MARKER)
		{
			return Err(SsrError::InvalidTemplate(
				"use a single head or title marker",
			));
		}
		let mut insertions = Vec::new();
		for (marker, part) in [
			(APP_MARKER, Part::App),
			(STATE_MARKER, Part::State),
			(TITLE_MARKER, Part::Title),
			(HEAD_MARKER, Part::Head),
		] {
			if let Some(offset) = html.find(marker) {
				insertions.push((offset, marker.len(), part));
			}
		}
		insertions.sort_by_key(|(offset, _, _)| *offset);
		let mut parts = Vec::new();
		let mut cursor = 0;
		for (offset, length, part) in insertions {
			parts.push(Part::Literal(html[cursor..offset].into()));
			parts.push(part);
			cursor = offset + length;
		}
		parts.push(Part::Literal(html[cursor..].into()));
		Ok(Self {
			parts,
			client_build_id,
		})
	}

	/// Returns the browser build selected when the trusted template was created.
	pub fn client_build_id(&self) -> &str {
		&self.client_build_id
	}

	/// Renders and assembles one isolated page with a sanitized failure response.
	///
	/// The request, renderer and template must name the same build. Hydrating templates
	/// embed the original browser data unchanged. Neither returned markup
	/// nor inserted data is scanned again for template markers. Cache policy and
	/// response status belong to the host rather than the frontend renderer.
	pub async fn render<R: Renderer + ?Sized>(
		&self,
		renderer: &R,
		request: RenderRequest,
		options: PageOptions,
	) -> RenderOutcome {
		self.render_with_head(renderer, request, options, &DocumentHead::default())
			.await
	}

	/// Renders an isolated document with request-owned head metadata.
	/// A nonempty head title takes precedence over the title in the page options.
	pub async fn render_with_head<R: Renderer + ?Sized>(
		&self,
		renderer: &R,
		request: RenderRequest,
		options: PageOptions,
		head: &DocumentHead,
	) -> RenderOutcome {
		self.render_page(renderer, request, options, head, None)
			.await
	}

	/// Renders a document and adds client files selected by the renderer's module IDs.
	/// The template, renderer and manifest must come from a paired release. The
	/// supplied head stays reusable because each render builds its own link list.
	pub async fn render_with_manifest<R: Renderer + ?Sized>(
		&self,
		renderer: &R,
		request: RenderRequest,
		options: PageOptions,
		head: &DocumentHead,
		manifest: &ViteSsrManifest,
		asset_options: ViteSsrManifestOptions,
	) -> RenderOutcome {
		self.render_page(
			renderer,
			request,
			options,
			head,
			Some((manifest, asset_options)),
		)
		.await
	}

	/// Shares validation, render isolation and document assembly across the public entry points.
	async fn render_page<R: Renderer + ?Sized>(
		&self,
		renderer: &R,
		request: RenderRequest,
		options: PageOptions,
		head: &DocumentHead,
		assets: Option<(&ViteSsrManifest, ViteSsrManifestOptions)>,
	) -> RenderOutcome {
		if let Err(error) = self.check_build(&request.build_id) {
			return RenderOutcome::failed(error);
		}
		if !(200..600).contains(&options.status) || [204, 205, 304].contains(&options.status) {
			return RenderOutcome::failed(SsrError::InvalidStatus(options.status));
		}
		let output = if assets.is_some() {
			renderer.render_with_modules(&request).await
		} else {
			renderer
				.render(&request)
				.await
				.map(|rendered| (rendered, Vec::new()))
		};
		let (rendered, modules) = match output {
			Ok(output) => output,
			Err(error) => return RenderOutcome::failed(SsrError::Renderer(error)),
		};
		if let Err(error) = self.check_build(&rendered.build_id) {
			return RenderOutcome::failed(error);
		}
		let linked_head = assets.map(|(manifest, asset_options)| {
			let mut linked = head.clone();
			apply_vite_ssr_manifest(
				&mut linked,
				manifest,
				modules.iter().map(String::as_str),
				asset_options,
			);
			linked
		});
		let head = linked_head.as_ref().unwrap_or(head);
		let title = if head.title.is_empty() {
			&options.title
		} else {
			&head.title
		};
		let mut document = String::new();
		for part in &self.parts {
			match part {
				Part::Literal(value) => document.push_str(value),
				Part::App => document.push_str(&rendered.html),
				Part::State => {
					let state = json!({
						"version": 1,
						"build_id": request.build_id,
						"url": request.url,
						"data": request.public_data,
					});
					document.push_str("<script id=\"db3-state\" type=\"application/json\">");
					document.push_str(&escape_json_for_html(&state.to_string()));
					document.push_str("</script>");
				}
				Part::Title => document.push_str(&escape_html_text(title)),
				Part::Head => document.push_str(&render_head_with_title(head, title)),
			}
		}
		RenderOutcome {
			response: Response {
				status: options.status,
				headers: BTreeMap::from([
					("content-type".into(), "text/html; charset=utf-8".into()),
					("cache-control".into(), options.cache_policy.header_value()),
				]),
				body: document.into_bytes(),
			},
			error: None,
		}
	}

	/// Rejects hydration across different frontend server and browser builds.
	fn check_build(&self, actual: &str) -> Result<(), SsrError> {
		if actual == self.client_build_id {
			Ok(())
		} else {
			Err(SsrError::BuildMismatch {
				expected: self.client_build_id.clone(),
				actual: actual.into(),
			})
		}
	}
}

/// Escapes JSON for inert script text while preserving its decoded JSON value.
///
/// Escaping `<` prevents case-insensitive HTML script-end recognition. The
/// additional escapes avoid HTML-sensitive characters and JavaScript separators
/// without HTML-entity encoding, which would corrupt JSON script contents.
fn escape_json_for_html(json: &str) -> String {
	let mut escaped = String::with_capacity(json.len());
	for character in json.chars() {
		match character {
			'<' => escaped.push_str("\\u003c"),
			'>' => escaped.push_str("\\u003e"),
			'&' => escaped.push_str("\\u0026"),
			'\u{2028}' => escaped.push_str("\\u2028"),
			'\u{2029}' => escaped.push_str("\\u2029"),
			_ => escaped.push(character),
		}
	}
	escaped
}

/// Escapes user text for an HTML element's text content, including the title.
pub fn escape_html_text(text: &str) -> String {
	let mut escaped = String::with_capacity(text.len());
	for character in text.chars() {
		match character {
			'&' => escaped.push_str("&amp;"),
			'<' => escaped.push_str("&lt;"),
			'>' => escaped.push_str("&gt;"),
			'"' => escaped.push_str("&quot;"),
			'\'' => escaped.push_str("&#39;"),
			_ => escaped.push(character),
		}
	}
	escaped
}
