import { renderToString } from '@vue/server-renderer';
import { createDemoApp } from './app.js';
/** Renders the workspace and reports the modules used by this invocation. */
export async function render(input) {
	const context = { modules: new Set(['client/app.js']) };
	const html = await renderToString(createDemoApp(input.data), context);
	return { html, modules: [...context.modules] };
}
