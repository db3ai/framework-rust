# Reviewed SSR contracts

TypeScript references: ssr/README.md, SsrRenderer/SsrRenderContext contracts,
renderSsrDocument tests and ViteSsrOptions. The core owns request isolation,
head/state escaping, trusted markup insertion, route ownership and paired build
identity. The consuming application owns Vue and its router/store. Vite development
middleware and Fastify lifecycle remain adapter-specific.

The Rust adapter executes an explicitly bundled, browser-compatible server
renderer in QuickJS with bounded native concurrency and per-request runtimes.
It supplies no backend service objects, keys, filesystem or network bindings to
JavaScript. One Vue source tree drives both server HTML and client hydration.
The demo's build script uses an existing Vue/esbuild installation. Runtime and
Rust tests use the included bundles. A render can return its module IDs so the
core selects assets from the paired client manifest. The output budget covers
HTML and module IDs together. Vite development and hot reload remain open.
