# Embedded Vue server rendering

This optional adapter implements the core `Renderer` contract with a bundled
JavaScript function `DB3Renderer.render({ url, data, build_id })`. The function
returns trusted HTML or `{ html, modules }`, either directly or through a Promise.
Pass `modules` as an ordered list of the client module IDs used for the current
render. `DocumentTemplate::render_with_manifest` uses those IDs to select
client assets. The output limit covers both HTML and module IDs. Applications
bundle the same Vue tree for server rendering and browser hydration.
`apps/demo` includes the client dependencies and the corresponding manifest.

Each render creates an isolated QuickJS runtime without filesystem or network
bindings. Two native rendering slots are enabled by default, with at most 64
accepted requests, a 32 MiB runtime memory cap, a two-second admission/execution
budget, bounded input/output, and an interrupt handler for runaway code.
Cancellation cannot release a running native slot prematurely. A failed render
cannot retain JavaScript globals for another request.

This supports prebuilt Vue render functions and server-renderer Promises. The
application owns the Vue router/store/data loading and any build pipeline;
Node-specific imports, native addons, DOM-dependent code and arbitrary server
module loading are not exposed. It is an optional delivery adapter, separate
from backend services and distributed workers.
