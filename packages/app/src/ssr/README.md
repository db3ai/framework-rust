# Optional frontend server rendering

Rust loads and authorizes page data once, then passes the public JSON to an
optional `Renderer`. The renderer uses the same Vue components as the client.
The framework assembles its returned HTML and embeds the same JSON for browser
hydration. The frontend does not need a duplicate Rust template or an API call
solely to fetch data that Rust already loaded.

This core module implements the buffered renderer contract, safe document assembly
and error boundary. The optional [`db3-ssr-vue`](../../../ssr-vue/README.md)
adapter executes prebundled Vue in isolated bounded QuickJS runtimes.
[`apps/demo`](../../../../apps/demo/README.md) uses one Vue rendering tree for
server HTML and real browser hydration. Streaming HTML and page caches remain
separate unimplemented capabilities.

## Public boundary

- `RenderRequest::new(url, public_data, build_id)` owns one request's browser-safe
  page data. Hydrating templates embed those values in the browser document.
  Authorize the data for its viewer before rendering. This can include that viewer's
  private notes; it does not mean the page is safe for shared caching. Keep
  credentials, services and unredacted account records outside this shape.
- `Renderer::render(&request)` returns `RenderedApp { html, build_id }` or a
  private `RendererError`. Its future borrows the individual request; implementations
  must also create fresh Vue application/router state for each invocation.
- `DocumentTemplate::new(html, client_build_id)` validates insertion markers at
  startup. The host supplies a template and client asset references from a paired
  build manifest. The renderer must report its **actual** server-bundle build ID,
  rather than echo an arbitrary request ID. All three identities must match.
- `template.render(renderer, request, PageOptions)` returns `RenderOutcome`.
  Return `outcome.response` from a route and explicitly log `outcome.error` on
  the server. Never serialize the whole outcome to a browser.
- `PageOptions` leaves status, title and cache policy with the host. The default
  is status 200 with `Cache-Control: private, no-store`. `PublicMaxAge` is an
  explicit assertion that this response is public and independent of the viewer;
  it sets a header and does not create an application cache.

The renderer returns trusted HTML. Vue templates must escape untrusted content;
raw HTML remains the application author's responsibility. The framework escapes
the title and hydration JSON, but does not sanitize renderer markup.

## Document contract

An application-owned template looks like:

```html
<!doctype html>
<html>
	<head><title><!--db3:title--></title></head>
	<body>
		<div id="app"><!--db3:app--></div>
		<!--db3:state-->
		<script type="module" src="/assets/client.BUILD.js"></script>
	</body>
</html>
```

`APP_MARKER` and `STATE_MARKER` must each occur exactly once. Use one optional
`TITLE_MARKER` inside the title or one `HEAD_MARKER` inside the document head.
Place the app marker inside Vue's mount node and state outside any existing
script. The template is trusted deployment material. Marker
validation does not parse HTML or verify that its script URLs belong to the
claimed build; the host's build-manifest adapter owns that relationship.

State is an inert `<script id="db3-state" type="application/json">` element:

```json
{
	"version": 1,
	"build_id": "frontend-build-identity",
	"url": "/notes",
	"data": { "notes": [] }
}
```

The browser reads its `textContent` with `JSON.parse`, checks the envelope version
and build identity, seeds the same page store, then hydrates the existing mount
node. The client entry must not mount a second empty application or immediately
reload the same initial page data. Browser lifecycle code can fetch later data
when navigation or an intentional refresh requires it.

JSON escapes `<`, `>`, `&`, U+2028 and U+2029, so an embedded `</script>` cannot
end the state element. JSON values still round-trip unchanged. Compiled template
parts are joined once; marker-like text and replacement tokens in inserted HTML,
titles or data never trigger a second substitution.

Operational renderer failures and build/status mismatches become a generic 500
with private/no-store caching. Private error details remain available separately
for logging. Rust panics and renderer-process supervision remain the host's
responsibility. A frontend renderer cannot choose response headers or expose
server errors through this interface.

## Server-only documents

Use `DocumentTemplate::server_only(html, build_id)` for read-only pages that need
server rendering without browser hydration. Use exactly one `APP_MARKER` and
optionally a `TITLE_MARKER` or `HEAD_MARKER`. The build ID identifies the server template and the
renderer paired with it. The response carries the renderer's markup, status,
title and cache policy. Use `escape_html_text` for text values in raw markup.
Notes uses this path for authenticated `GET /notes/:id/view` with or without
the optional Vue renderer.
[Notes native renderer](../../../../apps/demo/src/note_page.rs)

## Document head

Set a `DocumentHead` for each request and pass it to `render_with_head`. Supply
plain text for the title, description and social metadata. Give canonical links
an HTTP(S) URL derived from trusted app configuration. Scripts accept relative
URLs. Use application-owned script text and a JSON encoder for JSON-LD.

Set status and cache policy in `PageOptions`. `PublicStaleWhileRevalidate`
sets freshness and stale windows for viewer-independent pages. `NoStore`
keeps an error document out of caches. The Notes guide sets robots metadata
and `X-Robots-Tag` on the scoped 404.
[Notes public guide](../../../../apps/demo/src/guide.rs)

## Client build assets

Load a `ViteSsrManifest` from the paired client build. A `Renderer` can return
its HTML and ordered module IDs from `render_with_modules`.
`DocumentTemplate::render_with_manifest` uses that result to select stylesheet
and resource links for an isolated request. Use `apply_vite_ssr_manifest`
directly if the host already knows the module IDs.

The default preloads JavaScript. Use `ViteSsrManifestOptions` with
`preload_javascript: false` for a server-only page. The host serves the linked
assets from the paired release. The Notes guide uses compiled, hashed CSS and
the optional Vue workspace selects its packaged stylesheet through the same
manifest API.
[Manifest API](vite_manifest.rs) · [Notes public guide](../../../../apps/demo/src/guide.rs)

## Embedded Vue adapter

The implemented optional adapter runs a prebuilt browser-compatible Vue server
bundle in QuickJS, without filesystem, network or backend service bindings.
Every render has fresh globals and bounded input/output, memory, admission and
execution. Native slots remain held until actual execution finishes even if the
calling request is cancelled. The demo bundles the same Vue source for browser
hydration and includes paired assets, so runtime needs no Node renderer process.

The boundary also permits a future supervised persistent JavaScript process for
Node-specific modules. Vite development/HMR, static prerender pipelines and
streaming SSR remain open. Supporting a
specific prebundled Vue tree does not establish arbitrary Node module compatibility
or a performance claim.

Vue documents using the same components for server HTML and client hydration,
and warns against shared request state in
[its server-rendering guide](https://vuejs.org/guide/scaling-up/ssr).
Vite documents paired client/server builds, SSR manifests and prerendering in
[its SSR guide](https://vite.dev/guide/ssr). Adapter tests and the demo's real
Chrome verification establish the currently implemented rendering lifecycle.

## Verification

`cargo test -p db3-app ssr::` exercises real document assembly against a controlled
renderer boundary: overlapping requests, private failures, build mismatch,
missing/duplicate markers, script-breakout input, title escaping, literal marker
insertion and default/explicit cache behavior. The tests require neither Node,
Vue, a database nor a browser.
## Vite development renderer

On macOS and Linux, `ViteDevelopmentRenderer` implements `Renderer` using
the private Unix socket started by the Notes Vite development launcher.
Pass the normal `RenderRequest` to `DocumentTemplate` with data the browser
is authorized to see. The current server entry receives `url`, `data` and
`build_id` and returns HTML with optional module IDs. Development documents
can link live client assets and the Vite browser client on the app origin.
[Edition setup](../../../../docs/EDITION.md#develop-with-live-browser-assets)
