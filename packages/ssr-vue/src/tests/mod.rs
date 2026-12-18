use super::{VueOptions, VueRenderer};
use db3_app::ssr::{
	DocumentHead, DocumentTemplate, PageOptions, RenderRequest, Renderer, ViteSsrManifest,
	ViteSsrManifestOptions,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// Executes asynchronous bundle code in fresh request contexts under concurrent load.
#[tokio::test]
async fn isolates_requests_and_matches_build_identity() {
	let renderer=Arc::new(VueRenderer::new("var DB3Renderer={render:async input=>{globalThis.saved=input.data.value;await Promise.resolve();return '<p>'+globalThis.saved+'</p>'}};","test",VueOptions::default()).unwrap());
	let first = RenderRequest::new("/", json!({"value":"first"}), "test");
	let second = RenderRequest::new("/", json!({"value":"second"}), "test");
	let (a, b) = tokio::join!(renderer.render(&first), renderer.render(&second));
	assert_eq!(a.unwrap().html, "<p>first</p>");
	assert_eq!(b.unwrap().html, "<p>second</p>");
	assert!(renderer
		.render(&RenderRequest::new("/", json!({}), "wrong"))
		.await
		.is_err());
}
/// Interrupts runaway native execution and keeps the renderer usable after a failure.
#[tokio::test]
async fn bounds_cpu_memory_and_returned_data() {
	let renderer = VueRenderer::new(
		"var DB3Renderer={render:input=>{if(input.data.loop){while(true){}}return 'ok'}};",
		"test",
		VueOptions {
			timeout: Duration::from_millis(30),
			..Default::default()
		},
	)
	.unwrap();
	assert!(renderer
		.render(&RenderRequest::new("/", json!({"loop":true}), "test"))
		.await
		.is_err());
	assert_eq!(
		renderer
			.render(&RenderRequest::new("/", json!({}), "test"))
			.await
			.unwrap()
			.html,
		"ok"
	);
	let renderer = VueRenderer::new(
		"var DB3Renderer={render:()=> '12345'};",
		"test",
		VueOptions {
			max_output_bytes: 4,
			..Default::default()
		},
	)
	.unwrap();
	assert!(renderer
		.render(&RenderRequest::new("/", json!({}), "test"))
		.await
		.is_err());
}

/// Uses module observations from each embedded render and bounds that metadata with the HTML.
#[tokio::test]
async fn selects_manifest_assets_from_tracked_modules() {
	let renderer = VueRenderer::new(
		"var DB3Renderer={render:async input=>({html:'<main>Guide</main>',modules:[input.data.module]})};",
		"test",
		VueOptions { max_output_bytes: 80, ..Default::default() },
	).unwrap();
	let template = DocumentTemplate::server_only(
		"<head><!--db3:head--></head><body><!--db3:app--></body>",
		"test",
	)
	.unwrap();
	let manifest: ViteSsrManifest = serde_json::from_value(json!({
		"Guide.vue": ["assets/guide.css"], "Article.vue": ["assets/article.css"]
	}))
	.unwrap();
	let head = DocumentHead::default();
	let options = ViteSsrManifestOptions::default();
	let (guide, article) = tokio::join!(
		template.render_with_manifest(
			&renderer,
			RenderRequest::new("/guide", json!({"module":"Guide.vue"}), "test"),
			PageOptions::default(),
			&head,
			&manifest,
			options
		),
		template.render_with_manifest(
			&renderer,
			RenderRequest::new("/guide/article", json!({"module":"Article.vue"}), "test"),
			PageOptions::default(),
			&head,
			&manifest,
			options
		),
	);
	assert!(guide.error.is_none());
	assert!(article.error.is_none());
	let guide = String::from_utf8(guide.response.body).unwrap();
	let article = String::from_utf8(article.response.body).unwrap();
	assert!(guide.contains("/assets/guide.css"));
	assert!(!guide.contains("/assets/article.css"));
	assert!(article.contains("/assets/article.css"));
	assert!(!article.contains("/assets/guide.css"));
	assert!(head.link.is_empty());
	let oversized = RenderRequest::new("/", json!({"module":"x".repeat(100)}), "test");
	assert!(renderer.render_with_modules(&oversized).await.is_err());
}
