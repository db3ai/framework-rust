import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer as createHttpServer } from 'node:http';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { createServer as createViteServer } from 'vite';
import { nativeDevelopmentWeb } from './nativeDevelopmentWeb.mjs';

export const viteDevelopmentBase = '/_db3/vite/';
const maxInputBytes = 2 * 1024 * 1024;
const maxOutputBytes = 4 * 1024 * 1024;

/**
 * Starts a native app behind Vite's single browser-facing development origin.
 * The app owns its routes and authorized data. An optional Unix socket lets
 * it render that projected data with the current Vite server entry.
 */
export async function runNativeDevelopment({ root, sourcePaths, serverEntry, documentTemplate, plugins = [] }) {
	const profile = JSON.parse(await readFile(resolve(root, 'db3.app.json'), 'utf8')).local;
	if (!profile?.ready || !profile.processes?.web?.length) throw new Error('The local profile needs a web command and ready message.');
	const options = process.argv.slice(2);
	const prebuilt = options.length === 1 && options[0] === '--prebuilt';
	if (options.length && !prebuilt) throw new Error('Use npm run dev or npm run dev -- --prebuilt.');
	const publicPort = portNumber(process.env.PORT || new URL(process.env.APP_ORIGIN || 'http://127.0.0.1:5173').port || '5173');
	const origin = process.env.APP_ORIGIN || `http://127.0.0.1:${publicPort}`;
	if (origin !== `http://127.0.0.1:${publicPort}` && origin !== `http://localhost:${publicPort}`) {
		throw new Error('Configure APP_ORIGIN as the HTTP loopback origin for the Vite listen port.');
	}
	const apiPort = portNumber(process.env.DB3_DEV_API_PORT || '3001');
	if (apiPort === publicPort) throw new Error('The Vite and native web ports must differ.');
	const directory = await mkdtemp(resolve(tmpdir(), 'db3-vite-'));
	const front = createHttpServer();
	const frontSockets = new Set();
	// Proxied and Vite WebSocket upgrades remain open after HTTP connection cleanup.
	front.on('connection', socket => {
		frontSockets.add(socket);
		socket.once('close', () => frontSockets.delete(socket));
	});
	const stopSignal = new AbortController();
	let vite;
	let renderer;
	let web;

	/** Treats a supervisor stop during startup or steady state as a local development exit. */
	const stop = () => stopSignal.abort();
	process.once('SIGINT', stop);
	process.once('SIGTERM', stop);

	try {
		const cacheDir = resolve(directory, 'cache');
		vite = await createViteServer({
			root, base: viteDevelopmentBase, configFile: false, envDir: false, appType: 'custom', publicDir: false,
			cacheDir, plugins: documentTemplate ? [...plugins, reloadDocument(root, documentTemplate)] : plugins,
			server: {
				host: '127.0.0.1', port: publicPort, strictPort: true, cors: false, origin,
				middlewareMode: { server: front }, ws: { server: front },
				fs: { allow: [...sourcePaths.map(path => resolve(root, path)), cacheDir] },
				watch: { ignored: ['**/target/**', '**/bin/**', '**/.db3/**', '**/framework-preview/**'] },
				proxy: { '^/(?!_db3/vite/)': {
					target: `http://127.0.0.1:${apiPort}`, ws: true,
					/** Keeps application requests off the native port during a handover. */
					bypass(request, response) {
						if (web?.ready) return;
						if (!response) return false;
						response.writeHead(503, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Retry-After': '1' });
						response.end(JSON.stringify({ message: 'The native development app is starting.' }));
						return request.url;
					},
				} },
			},
		});
		stopSignal.signal.throwIfAborted();
		front.on('request', (request, response) => {
			vite.middlewares(request, response, () => response.writeHead(404).end());
		});
		const socket = serverEntry ? resolve(directory, 'render.sock') : '';
		if (serverEntry) {
			renderer = createHttpServer({ requestTimeout: 5000, headersTimeout: 5000 }, (request, response) => {
				void renderPage(vite, serverEntry, documentTemplate, request, response);
			});
			renderer.listen(socket);
			await once(renderer, 'listening');
		}
		web = nativeDevelopmentWeb({
			root, profile, directory, prebuilt, signal: stopSignal.signal,
			environment: { ...process.env, NODE_ENV: 'development', HOST: '127.0.0.1', PORT: String(apiPort), APP_ORIGIN: origin, DB3_VITE_RENDER_SOCKET: socket },
			/** Refreshes connected browsers once the native process can serve the same origin. */
			onReload: () => vite.ws.send({ type: 'full-reload', path: '*' }),
		});
		await web.start(vite.watcher);
		front.listen(publicPort, '127.0.0.1');
		await once(front, 'listening', { signal: stopSignal.signal });
		process.stdout.write(`db3 development ready at ${origin}\n`);
		await web.wait();
	} catch (error) {
		if (!stopSignal.signal.aborted) throw error;
	} finally {
		stopSignal.abort();
		process.off('SIGINT', stop);
		process.off('SIGTERM', stop);
		try {
			const closed = await Promise.allSettled([web?.close(), vite?.close(), closeHttpServer(front, frontSockets), closeHttpServer(renderer)]);
			const failures = closed.filter(result => result.status === 'rejected').map(result => result.reason);
			if (failures.length) throw new AggregateError(failures, 'The development launcher could not close its resources.');
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	}
}

/** Reloads the document URL when a native-rendered HTML shell changes. */
function reloadDocument(root, template) {
	const source = resolve(root, '.' + template);
	return {
		name: 'db3-native-development-template',
		/** Emits a browser-wide refresh for the shell served at a native route. */
		handleHotUpdate({ file, server }) {
			if (file !== source) return;
			server.ws.send({ type: 'full-reload', path: '*' });
			return [];
		},
	};
}

/** Parses an explicit TCP port before starting either listener. */
function portNumber(value) {
	const port = Number(value);
	if (!/^\d+$/.test(value) || port < 1 || port > 65535) throw new Error('Use an explicit TCP port between 1 and 65535.');
	return port;
}

/** Dispatches an authorized page projection through Vite's current application renderer. */
async function renderPage(vite, entry, documentTemplate, request, response) {
	if (request.method !== 'POST' || request.url !== '/render') {
		response.writeHead(404).end();
		return;
	}
	try {
		let size = 0;
		const body = [];
		for await (const chunk of request) {
			size += chunk.length;
			if (size > maxInputBytes) {
				response.writeHead(413).end();
				return;
			}
			body.push(chunk);
		}
		const input = JSON.parse(Buffer.concat(body).toString('utf8'));
		if (!input || typeof input.url !== 'string' || !input.url.startsWith('/') || typeof input.build_id !== 'string' || !Object.hasOwn(input, 'data')) {
			response.writeHead(400).end();
			return;
		}
		const { render } = await vite.ssrLoadModule(entry);
		const rendered = await render(input);
		const html = typeof rendered === 'string' ? rendered : rendered?.html;
		const modules = rendered?.modules ?? [];
		if (typeof html !== 'string' || !Array.isArray(modules) || modules.some(value => typeof value !== 'string')) {
			throw new Error('The Vite server entry must return HTML and optional module IDs.');
		}
		const markup = documentTemplate ? await vite.transformIndexHtml(documentTemplate, html) : html;
		const json = JSON.stringify({ html: markup, modules });
		if (Buffer.byteLength(json) > maxOutputBytes) throw new Error('The Vite server entry exceeded the document limit.');
		response.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }).end(json);
	} catch (error) {
		vite.ssrFixStacktrace(error);
		console.error(error);
		response.writeHead(500).end();
	}
}

/** Closes only connections accepted by the supplied owned listener. */
async function closeHttpServer(server, sockets = []) {
	if (!server?.listening) return;
	const closed = new Promise((accept, reject) => {
		server.close(error => error ? reject(error) : accept());
	});
	server.closeAllConnections();
	for (const socket of sockets) socket.destroy();
	await closed;
}
