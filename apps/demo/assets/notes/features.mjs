const navigation = document.querySelector('#feature-navigation');
const navigationStatus = document.querySelector('#feature-navigation-status');
const workspaceChoice = document.querySelector('#feature-workspace-choice');
const status = document.querySelector('#feature-status');
const panel = document.querySelector('#feature-panel');
const surface = panel.attachShadow({ mode: 'open' });
let apps = [];
let selection;
let requestRevision = 0;
let viewedWorkspace = currentWorkspace();

/** Reads the requested workspace as a selector for the host's authorization check. */
function currentWorkspace() {
	return new URLSearchParams(location.search).get('workspace') ?? '';
}

/** Encodes the feature identity separately from its app-relative view path. */
function viewLink(app, path) {
	return '#' + new URLSearchParams({ app: app.id, path }).toString();
}

/** Appends optional display fields as text, with a complete accessible count label. */
function describe(container, details) {
	if (details.badge) {
		const badge = document.createElement('span');
		badge.className = 'feature-badge';
		badge.textContent = details.badge.label;
		container.append(badge);
	}
	if (details.description) {
		const description = document.createElement('span');
		description.className = 'feature-badge';
		description.textContent = details.description;
		container.append(description);
	}
}

/** Rebuilds signed-in navigation from the latest admitted catalogue. */
function renderNavigation() {
	const groups = apps.map(app => {
		const group = document.createElement('div');
		const items = app.navigation.length ? app.navigation : [{ ...app, label: app.name, path: '' }];
		if (app.navigation.length) {
			const heading = document.createElement('h2');
			heading.textContent = app.name;
			describe(heading, app);
			group.append(heading);
		}
		for (const item of items) {
			const link = document.createElement('a');
			link.href = viewLink(app, item.path);
			link.textContent = item.label;
			describe(link, item);
			group.append(link);
		}
		return group;
	});
	navigation.replaceChildren(...groups);
	navigation.hidden = apps.length === 0;
}

/** Resolves only resources in the host's same-origin feature namespace. */
function resource(value) {
	const url = new URL(value, location.origin);
	if (url.origin !== location.origin || !['/assets/app-clients/', '/assets/workspace-app-clients/'].some(prefix => url.pathname.startsWith(prefix))) {
		throw new Error('Invalid feature resource.');
	}
	return url.href;
}

/** Loads one stylesheet into the selected feature's shadow root in the declared order. */
function stylesheet(url, container, signal) {
	return new Promise((resolve, reject) => {
		const link = document.createElement('link');
		link.rel = 'stylesheet';
		link.href = resource(url);
		link.addEventListener('load', resolve, { once: true, signal });
		link.addEventListener('error', reject, { once: true, signal });
		signal.addEventListener('abort', () => reject(signal.reason), { once: true });
		surface.insertBefore(link, container);
	});
}

/** Stops the mounted feature and detaches its markup and styles. */
function clearSelection() {
	const previous = selection;
	selection = undefined;
	previous?.controller.abort();
	panel.removeAttribute('aria-busy');
	try { previous?.dispose?.(); } catch { /* A failed cleanup still releases the owned DOM. */ }
	surface.replaceChildren();
}

/** Loads the selected module lazily and ignores completions from replaced views. */
async function selectView() {
	const parameters = new URLSearchParams(location.hash.slice(1));
	const app = apps.find(item => item.id === parameters.get('app'));
	for (const link of navigation.querySelectorAll('a')) {
		if (app && link.hash === location.hash) link.setAttribute('aria-current', 'page');
		else link.removeAttribute('aria-current');
	}
	if (!app) {
		clearSelection();
		status.textContent = apps.length ? 'Choose an app.' : 'No browser apps are installed.';
		return;
	}
	const path = parameters.get('path') ?? '';
	const workspace = currentWorkspace();
	const key = JSON.stringify([app.entry, app.styles, path, workspace]);
	if (selection?.key === key) return;
	clearSelection();
	const current = { key, controller: new AbortController() };
	selection = current;
	const { signal } = current.controller;
	status.textContent = '';
	panel.setAttribute('aria-busy', 'true');
	const container = document.createElement('div');
	surface.append(container);
	try {
		const [module] = await Promise.all([import(resource(app.entry)), ...app.styles.map(url => stylesheet(url, container, signal))]);
		if (!signal.aborted) {
			const scope = workspace ? Object.freeze({ type: 'organization', id: workspace }) : undefined;
			const dispose = await module.default(container, { path, signal, scope, refreshNavigation });
			if (typeof dispose === 'function') {
				if (signal.aborted) dispose();
				else current.dispose = dispose;
			}
		}
	} catch {
		if (selection === current) {
			clearSelection();
			status.textContent = 'The app could not be loaded.';
		}
	} finally {
		if (selection === current) panel.removeAttribute('aria-busy');
	}
}

/** Refreshes the current viewer's catalogue when returning to the page or after a feature change. */
async function refreshNavigation() {
	const revision = ++requestRevision;
	const workspace = currentWorkspace();
	const base = workspace ? '/api/note-workspaces/' + encodeURIComponent(workspace) : '/api';
	try {
		const [catalogue, menus] = await Promise.all([
			fetch(base + '/app-clients', { signal: AbortSignal.timeout(10_000) }),
			fetch(base + '/app-navigation', { signal: AbortSignal.timeout(10_000) }),
		]);
		if (revision !== requestRevision) return;
		if (catalogue.ok && menus.ok) {
			const [{ apps: compiled }, { apps: contributed, unavailable }] = await Promise.all([catalogue.json(), menus.json()]);
			if (revision !== requestRevision) return;
			const clients = new Map(compiled.map(client => [client.id, client]));
			apps = contributed.flatMap(menu => {
				const client = clients.get(menu.appId);
				return client ? [{ ...client, navigation: menu.items, badge: menu.badge, description: menu.description }] : [];
			});
			navigationStatus.hidden = unavailable.length === 0;
			navigationStatus.textContent = unavailable.length ? 'Some app navigation is unavailable.' : '';
			renderNavigation();
			await selectView();
			return;
		}
		const code = !catalogue.ok ? catalogue.status : menus.status;
		clearCatalogue(code === 401 ? 'Sign in to open installed apps.'
			: code === 404 && workspace ? 'Workspace not found.' : 'Installed apps are unavailable.');
	} catch {
		if (revision !== requestRevision) return;
		clearCatalogue('Installed apps are unavailable.');
	}
}

/** Removes old navigation, styles and mounted state when the current catalogue cannot be used. */
function clearCatalogue(message) {
	apps = [];
	navigationStatus.hidden = true;
	renderNavigation();
	clearSelection();
	status.textContent = message;
}

/** Lists workspace choices using the authenticated host directory. */
async function loadWorkspaces() {
	try {
		const reply = await fetch('/api/note-workspaces', { signal: AbortSignal.timeout(10_000) });
		if (!reply.ok) return;
		const { workspaces } = await reply.json();
		workspaceChoice.replaceChildren(new Option('Personal', ''), ...workspaces.map(workspace => new Option(workspace.name, workspace.id)));
		workspaceChoice.value = currentWorkspace();
		document.querySelector('#feature-workspace').hidden = workspaces.length === 0;
	} catch {
		document.querySelector('#feature-workspace').hidden = true;
	}
}

/** Changes workspace context before requesting a fresh, independently authorized view. */
function changeWorkspace() {
	const url = new URL(location.href);
	if (workspaceChoice.value) url.searchParams.set('workspace', workspaceChoice.value);
	else url.searchParams.delete('workspace');
	url.hash = '';
	history.pushState(null, '', url);
	syncWorkspace();
}

/** Refreshes scope changes without fetching both catalogues for ordinary view navigation. */
function syncWorkspace() {
	const workspace = currentWorkspace();
	if (workspace === viewedWorkspace) return;
	viewedWorkspace = workspace;
	workspaceChoice.value = workspace;
	clearCatalogue('');
	void refreshNavigation();
}

workspaceChoice.addEventListener('change', changeWorkspace);
window.addEventListener('hashchange', selectView);
window.addEventListener('popstate', syncWorkspace);
window.addEventListener('focus', refreshNavigation);
window.addEventListener('pagehide', () => {
	requestRevision++;
	clearSelection();
});
window.addEventListener('pageshow', event => {
	if (event.persisted) void refreshNavigation();
});
void loadWorkspaces();
void refreshNavigation();
