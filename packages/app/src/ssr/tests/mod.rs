//! Behavioral verification of the optional renderer and document boundary.

mod head;
mod vite_manifest;

use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{json, Value};
use tokio::sync::Barrier;

use super::{
	CachePolicy, DocumentTemplate, PageOptions, RenderFuture, RenderOutcome, RenderRequest,
	RenderedApp, Renderer, RendererError, SsrError, APP_MARKER, HEAD_MARKER, STATE_MARKER, TITLE_MARKER,
};

const BUILD: &str = "frontend-2026-11-09";

/// A trusted external-renderer substitute with observable invocations.
struct FixedRenderer {
	markup: String,
	build: String,
	failure: Option<String>,
	calls: AtomicUsize,
}

impl FixedRenderer {
	/// Creates a renderer substitute without any shared request state.
	fn new(markup: impl Into<String>) -> Self {
		Self {
			markup: markup.into(),
			build: BUILD.into(),
			failure: None,
			calls: AtomicUsize::new(0),
		}
	}
}

impl Renderer for FixedRenderer {
	/// Returns the configured provider result while recording each boundary call.
	fn render<'a>(&'a self, _request: &'a RenderRequest) -> RenderFuture<'a> {
		self.calls.fetch_add(1, Ordering::SeqCst);
		Box::pin(async move {
			if let Some(detail) = &self.failure {
				Err(RendererError::new(detail))
			} else {
				Ok(RenderedApp::new(&self.markup, &self.build))
			}
		})
	}
}

/// Creates a real framework template with distinct app and hydration locations.
fn template() -> DocumentTemplate {
	DocumentTemplate::new(
		format!(
			"<!doctype html><html><head><title>{TITLE_MARKER}</title></head><body><main id=\"app\">{APP_MARKER}</main>{STATE_MARKER}</body></html>"
		),
		BUILD,
	)
	.unwrap()
}

/// Decodes the exact state the browser would read from the inert script element.
fn hydration_state(outcome: &RenderOutcome) -> Value {
	let document = std::str::from_utf8(&outcome.response.body).unwrap();
	let state = document
		.split_once("<script id=\"db3-state\" type=\"application/json\">")
		.unwrap()
		.1
		.split_once("</script>")
		.unwrap()
		.0;
	serde_json::from_str(state).unwrap()
}

/// Rejects ambiguous or absent hydration locations before any frontend work.
#[test]
fn validates_template_markers_and_build_identity() {
	for html in [
		String::new(),
		APP_MARKER.into(),
		STATE_MARKER.into(),
		format!("{APP_MARKER}{APP_MARKER}{STATE_MARKER}"),
		format!("{APP_MARKER}{STATE_MARKER}{STATE_MARKER}"),
		format!("{APP_MARKER}{STATE_MARKER}{TITLE_MARKER}{TITLE_MARKER}"),
		format!("{APP_MARKER}{STATE_MARKER}{HEAD_MARKER}{HEAD_MARKER}"),
		format!("{APP_MARKER}{STATE_MARKER}{TITLE_MARKER}{HEAD_MARKER}"),
	] {
		assert!(matches!(
			DocumentTemplate::new(html, BUILD),
			Err(SsrError::InvalidTemplate(_))
		));
	}
	let without_title = DocumentTemplate::new(format!("{APP_MARKER}{STATE_MARKER}"), BUILD);
	assert_eq!(without_title.unwrap().client_build_id(), BUILD);
	assert!(matches!(
		DocumentTemplate::new(format!("{APP_MARKER}{STATE_MARKER}"), " \n"),
		Err(SsrError::InvalidBuildId)
	));
}

/// Server-only templates render request data without serializing it into the document.
#[tokio::test]
async fn omits_state_only_for_server_only_templates() {
	let html = format!("<title>{TITLE_MARKER}</title>{APP_MARKER}");
	assert!(DocumentTemplate::new(&html, BUILD).is_err());
	assert!(DocumentTemplate::server_only(format!("{html}{STATE_MARKER}"), BUILD).is_err());
	let document = DocumentTemplate::server_only(html, BUILD).unwrap();
	let page = document
		.render(
			&FixedRenderer::new("<main>Private report</main>"),
			RenderRequest::new("/report", json!({"unused": "Only for the renderer"}), BUILD),
			PageOptions { title: "Private <report>".into(), status: 404, ..Default::default() },
		)
		.await;
	assert!(page.error.is_none());
	assert_eq!(page.response.status, 404);
	assert_eq!(page.response.headers.get("cache-control").unwrap(), "private, no-store");
	assert_eq!(
		std::str::from_utf8(&page.response.body).unwrap(),
		"<title>Private &lt;report&gt;</title><main>Private report</main>",
	);
}

/// Public state survives hostile HTML text unchanged without escaping its script.
#[tokio::test]
async fn embeds_json_without_script_breakout_and_escapes_title() {
	let renderer = FixedRenderer::new("<p>Already rendered</p>");
	let hostile = "</ScRiPt><script>alert('x')</script>&\u{2028}\u{2029}";
	let data = json!({ "value": hostile, "nested": [null, false, 2, "<>&"] });
	let outcome = template()
		.render(
			&renderer,
			RenderRequest::new("/notes?query=<script>", data.clone(), BUILD),
			PageOptions {
				title: "</title><script>'secret' & \"x\"</script>".into(),
				..Default::default()
			},
		)
		.await;
	assert!(outcome.error.is_none());
	assert_eq!(outcome.response.status, 200);
	let document = std::str::from_utf8(&outcome.response.body).unwrap();
	assert_eq!(document.matches("<script ").count(), 1);
	assert_eq!(document.matches("</script>").count(), 1);
	assert!(!document.contains("</ScRiPt>"));
	assert!(document.contains("\\u003c/ScRiPt\\u003e"));
	assert!(document.contains("\\u2028\\u2029"));
	assert!(document.contains("<title>&lt;/title&gt;&lt;script&gt;&#39;secret&#39; &amp; &quot;x&quot;&lt;/script&gt;</title>"));
	assert_eq!(
		hydration_state(&outcome),
		json!({
			"version": 1,
			"build_id": BUILD,
			"url": "/notes?query=<script>",
			"data": data,
		})
	);
}

/// Inserted markup is literal even when it resembles another template directive.
#[tokio::test]
async fn does_not_reprocess_inserted_markers_or_replacement_tokens() {
	let markup = format!("<p>$& $` $' {STATE_MARKER} {TITLE_MARKER} {APP_MARKER}</p>");
	let renderer = FixedRenderer::new(&markup);
	let outcome = template()
		.render(
			&renderer,
			RenderRequest::new("/notes", json!({ "marker": STATE_MARKER }), BUILD),
			PageOptions {
				title: "$& Notes".into(),
				..Default::default()
			},
		)
		.await;
	let document = std::str::from_utf8(&outcome.response.body).unwrap();
	assert!(document.contains(&format!("<main id=\"app\">{markup}</main>")));
	assert_eq!(document.matches("<script id=\"db3-state\"").count(), 1);
	assert_eq!(hydration_state(&outcome)["data"]["marker"], STATE_MARKER);
	assert!(document.contains("<title>$&amp; Notes</title>"));
}

/// Mismatched requests fail before rendering; mismatched server output never hydrates.
#[tokio::test]
async fn rejects_request_and_renderer_build_mismatches() {
	let mut renderer = FixedRenderer::new("<p>wrong build</p>");
	let request_mismatch = template()
		.render(
			&renderer,
			RenderRequest::new("/notes", json!({}), "old-request"),
			PageOptions::default(),
		)
		.await;
	assert_eq!(renderer.calls.load(Ordering::SeqCst), 0);
	assert_eq!(request_mismatch.response.status, 500);
	assert!(matches!(
		request_mismatch.error,
		Some(SsrError::BuildMismatch { .. })
	));
	renderer.build = "old-renderer".into();
	let renderer_mismatch = template()
		.render(
			&renderer,
			RenderRequest::new("/notes", json!({}), BUILD),
			PageOptions::default(),
		)
		.await;
	assert_eq!(renderer.calls.load(Ordering::SeqCst), 1);
	assert_eq!(renderer_mismatch.response.status, 500);
	assert_eq!(renderer_mismatch.response.body, b"Unable to render page");
	assert!(matches!(
		renderer_mismatch.error,
		Some(SsrError::BuildMismatch { .. })
	));
}

/// Renderer diagnostics stay private and failures override public-cache requests.
#[tokio::test]
async fn returns_safe_noncacheable_failure_with_private_diagnostic() {
	let mut renderer = FixedRenderer::new("unused");
	renderer.failure = Some("private renderer socket path and credential".into());
	let outcome = template()
		.render(
			&renderer,
			RenderRequest::new("/public", json!({}), BUILD),
			PageOptions {
				cache_policy: CachePolicy::PublicMaxAge { seconds: 3600 },
				..Default::default()
			},
		)
		.await;
	assert_eq!(outcome.response.status, 500);
	assert_eq!(outcome.response.body, b"Unable to render page");
	assert_eq!(
		outcome.response.headers["cache-control"],
		"private, no-store"
	);
	assert_eq!(
		outcome.error,
		Some(SsrError::Renderer(RendererError::new(
			"private renderer socket path and credential"
		)))
	);
}

/// Host-owned response policy defaults to private and supports explicit public pages.
#[tokio::test]
async fn preserves_explicit_status_and_cache_policy() {
	let renderer = FixedRenderer::new("<p>Missing</p>");
	let private = template()
		.render(
			&renderer,
			RenderRequest::new("/notes", json!({}), BUILD),
			PageOptions::default(),
		)
		.await;
	assert_eq!(
		private.response.headers["cache-control"],
		"private, no-store"
	);
	assert_eq!(
		private.response.headers["content-type"],
		"text/html; charset=utf-8"
	);
	let public = template()
		.render(
			&renderer,
			RenderRequest::new("/public/missing", json!({}), BUILD),
			PageOptions {
				status: 404,
				cache_policy: CachePolicy::PublicMaxAge { seconds: 60 },
				..Default::default()
			},
		)
		.await;
	assert_eq!(public.response.status, 404);
	assert_eq!(
		public.response.headers["cache-control"],
		"public, max-age=60"
	);
	for status in [101, 199, 204, 205, 304, 600] {
		let invalid = template()
			.render(
				&renderer,
				RenderRequest::new("/notes", json!({}), BUILD),
				PageOptions {
					status,
					..Default::default()
				},
			)
			.await;
		assert_eq!(invalid.response.status, 500);
		assert_eq!(invalid.error, Some(SsrError::InvalidStatus(status)));
	}
	assert_eq!(renderer.calls.load(Ordering::SeqCst), 2);
}

/// Renderer substitute that forces requests to overlap before reading their state.
struct ConcurrentRenderer {
	barrier: Barrier,
}

impl Renderer for ConcurrentRenderer {
	/// Reads only its borrowed invocation after another render has also started.
	fn render<'a>(&'a self, request: &'a RenderRequest) -> RenderFuture<'a> {
		Box::pin(async move {
			self.barrier.wait().await;
			Ok(RenderedApp::new(
				format!("<p>{}</p>", request.public_data["name"].as_str().unwrap()),
				&request.build_id,
			))
		})
	}
}

/// Concurrent renders share the renderer without mixing page data or browser state.
#[tokio::test]
async fn isolates_concurrent_page_data_and_hydration_state() {
	let renderer = ConcurrentRenderer {
		barrier: Barrier::new(2),
	};
	let template = template();
	let (first, second) = tokio::join!(
		template.render(
			&renderer,
			RenderRequest::new("/users/one", json!({ "name": "First viewer" }), BUILD),
			PageOptions::default(),
		),
		template.render(
			&renderer,
			RenderRequest::new("/users/two", json!({ "name": "Second viewer" }), BUILD),
			PageOptions::default(),
		),
	);
	assert!(first.error.is_none());
	assert!(second.error.is_none());
	let first_document = std::str::from_utf8(&first.response.body).unwrap();
	let second_document = std::str::from_utf8(&second.response.body).unwrap();
	assert!(first_document.contains("<p>First viewer</p>"));
	assert!(!first_document.contains("Second viewer"));
	assert!(second_document.contains("<p>Second viewer</p>"));
	assert!(!second_document.contains("First viewer"));
	assert_eq!(hydration_state(&first)["url"], "/users/one");
	assert_eq!(hydration_state(&first)["data"]["name"], "First viewer");
	assert_eq!(hydration_state(&second)["url"], "/users/two");
	assert_eq!(hydration_state(&second)["data"]["name"], "Second viewer");
}
