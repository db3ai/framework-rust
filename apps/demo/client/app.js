import { createSSRApp, h, reactive, onMounted, onUnmounted } from 'vue';
import { WebSocketClient } from '../../../packages/app/src/websocket/client.js';
import { signInWithPasskey, supportsPasskeys } from '../assets/auth/passkeys.mjs';

/** Creates the identical Vue component tree for embedded SSR and browser hydration. */
export function createDemoApp(initial) {
	return createSSRApp({
		/** Binds isolated rendering state and browser actions for one application instance. */
		setup() {
			const drafts = { title: '', body: '', prompt: '', answer: '', flowResult: null };
			const state = reactive({ ...initial, ...drafts, page: 'Overview', busy: false, error: '' });
			const account = reactive({ registering: false, name: '', email: '', password: '', challenge: '', code: '', browserPasskeys: false });
			let session = 0;
			/** Calls an application endpoint with same-origin session credentials. */
			async function request(path, data) {
				const response = await fetch(path, {
					method: data === undefined ? 'GET' : 'POST',
					headers: data === undefined ? {} : { 'Content-Type': 'application/json' },
					body: data === undefined ? undefined : JSON.stringify(data),
				});
				const result = await response.json();
				if (!response.ok) throw new Error(result.message || 'The action could not complete.');
				return result;
			}
			/** Calls one namespaced action on the installed Rust app. */
			function api(section, action, data) { return request(`/demo/${section}/${action}`, data); }
			/** Refreshes a safe viewer-scoped projection after committed app changes. */
			async function refresh() {
				const revision = session;
				const workspace = await api('workspace', 'show');
				if (revision === session) Object.assign(state, workspace);
			}
			/** Keeps busy/error state consistent across asynchronous user actions. */
			async function perform(operation) { state.busy = true; state.error = ''; try { await operation(); } catch (error) { state.error = error.message; } finally { state.busy = false; } }
			/** Signs into the isolated local demonstration account. */
			async function login() { await perform(async () => { await api('session', 'create', { email: 'demo@example.test', password: 'demo-workspace-password' }); await refresh(); connect(); }); }
			/** Registers an account or completes the sign-in proof requested by Auth. */
			async function submitAccount(event) {
				event.preventDefault();
				await perform(async () => {
					let result;
					if (account.challenge) {
						result = await request('/api/login/two-factor', { challenge: account.challenge, code: account.code });
					} else {
						const credentials = { email: account.email, password: account.password };
						result = account.registering
							? await request('/api/register', { ...credentials, name: account.name })
							: await request('/api/login', credentials);
					}
					account.password = '';
					account.code = '';
					account.challenge = result.twoFactor ?? '';
					if (account.challenge) return;
					account.registering = false;
					await refresh();
					connect();
				});
			}
			/** Signs in with the selected browser credential and refreshes the viewer. */
			async function submitPasskey() {
				await perform(async () => {
					await signInWithPasskey();
					account.password = '';
					await refresh();
					connect();
				});
			}
			/** Revokes the current session and closes its live subscription. */
			async function logout() {
				await perform(async () => {
					await request('/api/logout', {});
					session += 1;
					liveClient?.close();
					liveClient = null;
					Object.assign(state, drafts, { viewer: null, page: 'Overview', notes: [], files: [], inbox: [], jobs_pending: 0 });
					Object.assign(account, { name: '', email: '', password: '', challenge: '', code: '' });
					await refresh();
				});
			}
			/** Saves a real field-composed record before refreshing the browser view. */
			async function saveNote() { await perform(async () => { await api('note', 'create', { title: state.title, body: state.body }); state.title = ''; state.body = ''; await refresh(); }); }
			/** Dispatches durable AI work while the bounded Rust worker processes other jobs. */
			async function summarize(note) { await perform(async () => { await api('note', 'summarize', { id: note.id }); await refresh(); }); }
			/** Uses the framework AI and tool loop without a paid provider in demo mode. */
			async function ask() { await perform(async () => { const result = await api('ai', 'ask', { prompt: state.prompt }); state.answer = result.text; await refresh(); }); }
			/** Uploads a selected browser file into the app's scoped media library. */
			async function upload(event) { const file = event.target.files[0]; if (!file) return; await perform(async () => { const bytes = Array.from(new Uint8Array(await file.arrayBuffer())); await api('media', 'create', { name: file.name, mime_type: file.type || 'application/octet-stream', bytes }); await refresh(); }); }
			/** Runs the saved flow definition and reads its durable completion state. */
			async function runFlow() { await perform(async () => { state.flowResult = await api('flow', 'run', { text: state.prompt || 'A repeatable workflow on the Rust framework' }); await refresh(); }); }
			let liveClient = null;
			/** Reconnects the authorized shared socket and refreshes on committed updates. */
			function connect() {
				if (typeof WebSocket === 'undefined' || !state.viewer) return;
				liveClient?.close();
				liveClient = new WebSocketClient({ url: `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/demo/ws`, auth: 'cookie', onSubscribed: () => { refresh().catch(() => {}); } });
				liveClient.channel(`user:${state.viewer.id}`).on('changed', () => { refresh().catch(() => {}); });
				void liveClient.connect();
			}

			if (typeof window !== 'undefined') {
				onMounted(() => {
					document.documentElement.dataset.hydrated = 'true';
					account.browserPasskeys = state.passkey_enabled && supportsPasskeys();
					connect();
				});
				onUnmounted(() => { liveClient?.close(); });
			}
			/** Produces one consistently styled action button with a visible loading state. */
			function button(label, action, style = '') { return h('button', { class: `button ${style}`, disabled: state.busy, onClick: action }, label); }
			/** Renders the shared note collection and its durable job state. */
			function notes() {
				return state.notes.length ? state.notes.map(note => h('article', { class: 'note', key: note.id }, [
					h('div', { class: 'note-top' }, [h('h3', note.title), h('span', { class: `pill ${note.status === 'ready' ? 'success' : ''}` }, note.status)]),
					h('p', note.body),
					note.summary ? h('div', { class: 'summary' }, [h('span', { class: 'eyebrow' }, 'AI SUMMARY'), h('p', note.summary)]) : null,
					h('div', { class: 'note-footer' }, [
						h('code', note.id),
						h('a', { href: '/notes/assistant.html?note=' + encodeURIComponent(note.id) }, 'Ask about this note'),
						button(note.status === 'queued' || note.status === 'running' ? 'Summarizing…' : 'Summarize with AI', () => summarize(note), 'small'),
					]),
				])) : [h('div', { class: 'empty' }, 'Create a note to exercise fields, SQL, the queue, and AI together.')];
			}
			/** Renders an accessible field for the selected account action. */
			function accountInput(label, key, attributes) {
				return h('label', [label, h('input', {
					...attributes, required: true, name: key, value: account[key],
					onInput: event => { account[key] = event.target.value; },
				})]);
			}
			/** Renders the local demo entry or the prepared release's real account form. */
			function welcome() {
				if (state.demo_login && !state.password_recovery_enabled) return h('section', { class: 'welcome panel' }, [
					h('h2', 'A working Rust workspace'),
					h('p', 'Create notes, run AI jobs, upload files, and inspect durable workflows.'),
					button('Enter demo workspace', login),
				]);
				const title = account.challenge ? 'Verify your sign-in' : account.registering ? 'Create an account' : 'Sign in';
				const fields = account.challenge ? [
					accountInput('Authenticator or recovery code', 'code', { autocomplete: 'one-time-code', maxlength: 64 }),
				] : [
					account.registering ? accountInput('Name', 'name', { autocomplete: 'name', maxlength: 120 }) : null,
					accountInput('Email', 'email', { type: 'email', autocomplete: 'username', maxlength: 255 }),
					accountInput('Password', 'password', { type: 'password', autocomplete: account.registering ? 'new-password' : 'current-password', minlength: account.registering ? 12 : undefined, maxlength: 128 }),
				];
				return h('section', { class: 'welcome panel' }, [
					h('h2', { id: 'account-title' }, title),
					h('form', { class: 'account-form', 'aria-labelledby': 'account-title', onSubmit: submitAccount }, [
						...fields,
						h('button', { class: 'button', disabled: state.busy, type: 'submit' }, title),
					]),
					account.browserPasskeys && !account.challenge && !account.registering
						? button('Sign in with a passkey', submitPasskey, 'small') : null,
					button(account.challenge ? 'Use password again' : account.registering ? 'Sign in instead' : 'Create account', () => {
						account.registering = !account.challenge && !account.registering;
						account.challenge = '';
						account.password = '';
						account.code = '';
						state.error = '';
					}, 'small'),
					state.password_recovery_enabled && !account.challenge && !account.registering
						? h('p', [h('a', { href: '/auth/recovery.html' }, 'Forgot password?')]) : null,
					state.demo_login ? button('Enter demo workspace', login, 'small') : null,
				]);
			}
			/** Shows the provider mode and offers a session exit for real accounts. */
			function identity() {
				return h('div', { class: 'user' }, [
					h('span', { class: 'pill success' }, state.ai_mode),
					h('a', { href: '/notes/rooms.html' }, 'Collaboration'),
					state.viewer ? h('a', { href: '/auth/sessions.html' }, 'Signed-in devices') : null,
					state.viewer && state.passkey_enabled ? h('a', { href: '/auth/passkeys.html' }, 'Passkeys') : null,
					state.viewer ? h('a', { href: '/notes/features.html' }, 'Installed apps') : null,
					state.viewer && state.account_merge_enabled ? h('a', { href: '/auth/merge.html' }, 'Merge accounts') : null,
					state.viewer && state.web_push_enabled ? h('a', { href: '/notes/push.html' }, 'Device notifications') : null,
					state.viewer && (!state.demo_login || state.password_recovery_enabled) ? button('Sign out', logout, 'small') : null,
				]);
			}
			/** Chooses the main page while preserving the same SSR/client render structure. */
			function content() {
				if (!state.viewer) return welcome();
				if (state.page === 'Notes') return h('div', { class: 'stack' }, [h('section', { class: 'panel' }, [h('h2', 'Create a note'), h('input', { placeholder: 'Note title', value: state.title, onInput: event => state.title = event.target.value, maxlength: 120 }), h('textarea', { placeholder: 'What are you working on?', value: state.body, onInput: event => state.body = event.target.value, rows: 4 }), button('Save note', saveNote)]), ...notes()]);
				if (state.page === 'AI studio') return h('section', { class: 'panel stack' }, [h('div', { class: 'section-heading' }, [h('h2', 'Ask your workspace'), h('span', { class: 'pill' }, state.ai_mode)]), h('p', 'The agent can call the workspace notes tool. Requests, tool output, usage, and completion are recorded by the AI service.'), h('textarea', { rows: 5, placeholder: 'Summarize my notes, or ask a question…', value: state.prompt, onInput: event => state.prompt = event.target.value }), button('Run agent', ask), state.answer ? h('pre', { class: 'answer' }, state.answer) : null]);
				if (state.page === 'Files') return h('section', { class: 'panel stack' }, [h('h2', 'Workspace files'), h('p', 'Files are scoped to your media library and stored through the framework storage driver.'), h('label', { class: 'upload' }, [h('strong', 'Choose a file'), h('span', 'Up to 1 MB · private library'), h('input', { type: 'file', onChange: upload })]), ...state.files.map(file => h('div', { class: 'row file', key: file.id }, [h('span', '↗'), h('div', [h('strong', file.name), h('small', `${file.mime_type} · ${file.size} bytes`)]), h('a', { href: `/demo/media/download?id=${encodeURIComponent(file.id)}`, target: '_blank', rel: 'noopener' }, 'Download')]))]);
				if (state.page === 'Inbox') return h('section', { class: 'panel stack' }, [h('h2', 'Activity inbox'), h('p', 'Notifications are persisted after the underlying work commits.'), ...state.inbox.map(item => h('article', { class: 'inbox-item', key: item.id }, [h('strong', item.title || 'Workspace update'), h('p', item.body || item.message || ''), h('small', item.created_at || item.id)]))]);
				if (state.page === 'Flows') return h('section', { class: 'panel stack' }, [h('h2', 'A saved, repeatable workflow'), h('p', 'A versioned definition is compiled, validated, and executed with persisted steps and events.'), h('div', { class: 'flow' }, [h('div', 'Input text'), h('span', '→'), h('div', 'Normalize'), h('span', '→'), h('div', 'Summary')]), h('textarea', { rows: 3, placeholder: 'Try some text', value: state.prompt, onInput: event => state.prompt = event.target.value }), button('Run workflow', runFlow), state.flowResult ? h('pre', { class: 'answer' }, JSON.stringify(state.flowResult, null, 2)) : null]);
				return h('div', { class: 'stack' }, [h('div', { class: 'metrics' }, [['Notes', state.notes.length], ['Queued work', state.jobs_pending], ['Files', state.files.length], ['Inbox', state.inbox.length]].map(([label, value]) => h('div', { class: 'metric panel' }, [h('span', label), h('strong', value)]))), h('section', { class: 'hero panel' }, [h('div', [h('span', { class: 'eyebrow' }, 'RUST + VUE'), h('h2', 'Small processes. Concurrent work.'), h('p', 'The web host, async worker, scheduler, and application services share the same app definition. Jobs can run on another machine using the same database.')]), button('Create a note', () => state.page = 'Notes')]), h('div', { class: 'section-heading' }, [h('h2', 'Recent notes'), h('span', { class: 'muted' }, 'Durable state · live updates')]), ...notes().slice(0, 3), h('section', { class: 'panel' }, [h('h2', 'Services exercised by this app'), h('div', { class: 'service-grid' }, state.features.map(feature => h('span', { class: 'service' }, ['✓ ', feature])))])]);
			}
			return () => h('div', { class: 'shell' }, [h('aside', { class: 'sidebar' }, [h('div', { class: 'brand' }, [h('span', { class: 'brand-mark' }, 'd³'), h('div', [h('strong', 'db3'), h('small', 'RUST WORKSPACE')])]), h('div', { class: 'workspace-label' }, 'NOTES'), h('nav', ['Overview', 'Notes', 'AI studio', 'Files', 'Inbox', 'Flows'].map((page, index) => h('button', { class: state.page === page ? 'active' : '', onClick: () => state.page = page, 'aria-label': page, 'aria-current': state.page === page ? 'page' : undefined }, [h('span', { 'aria-hidden': 'true' }, ['◫', '▤', '✧', '▱', '◉', '⌘'][index]), page]))), h('div', { class: 'sidebar-bottom' }, [h('span', { class: 'status-dot' }), 'Rust backend online', h('small', 'Vue SSR · hydrated client')])]), h('main', [h('header', [h('div', [h('span', { class: 'eyebrow' }, 'WORKSPACE'), h('h1', state.page)]), identity()]), h('div', { class: 'content' }, [state.error ? h('div', { class: 'error', role: 'alert' }, state.error) : null, content()]), h('footer', 'db3 framework · Rust services · one shared Vue rendering tree')])]);
		},
	});
}
