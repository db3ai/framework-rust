/** Opens the current workspace's activation-guarded memo in the installed feature panel. */
export default async function mount(container, { scope, signal }) {
	if (scope?.type !== 'organization') throw new Error('A workspace is required.');
	const workspace = encodeURIComponent(scope.id);
	const url = '/api/note-workspaces/' + workspace + '/memo';
	const form = document.createElement('form');
	const heading = document.createElement('h2');
	heading.textContent = 'Workspace memo';
	const label = document.createElement('label');
	label.textContent = 'Memo';
	const memo = document.createElement('textarea');
	memo.rows = 5;
	memo.maxLength = 4096;
	label.append(memo);
	const save = document.createElement('button');
	save.type = 'submit';
	save.textContent = 'Save memo';
	const status = document.createElement('p');
	status.setAttribute('role', 'status');
	memo.value = (await readMemo(url, signal)).text;
	if (signal.aborted) return;
	form.append(heading, label, save, status);
	form.addEventListener('submit', async event => {
		event.preventDefault();
		save.disabled = true;
		status.textContent = '';
		try {
			memo.value = (await readMemo(url, signal, { text: memo.value })).text;
			status.textContent = 'Memo saved.';
		} catch {
			if (!signal.aborted) status.textContent = 'The memo could not be saved.';
		} finally {
			save.disabled = false;
		}
	}, { signal });
	container.append(form);
	await mountWorkspaceUpload(container, workspace, signal);
}

/** Reads or saves the memo through the host's current workspace authorization. */
async function readMemo(url, signal, data) {
	const reply = await fetch(url, {
		signal,
		...(data === undefined ? {} : {
			method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(data),
		}),
	});
	if (!reply.ok) throw new Error('Workspace memo unavailable.');
	return reply.json();
}

const uploadRoute = '/api/apps/workspace_notes/workspaces/{organization}/files';

/** Reads the same extension allowlist and byte limit that the router enforces on the stream. */
async function readUploadPolicy(signal) {
	const reply = await fetch('/api/note-workspaces/openapi.json', { signal });
	if (!reply.ok) throw new Error('Upload policy unavailable.');
	const spec = await reply.json();
	const policy = spec.paths?.[uploadRoute]?.post?.['x-db3-upload'];
	if (typeof policy?.accept !== 'string' || !policy.accept || !Number.isSafeInteger(policy.maxBytes) || policy.maxBytes < 1) {
		throw new Error('Upload policy unavailable.');
	}
	return policy;
}

/** Mounts an upload form for the current workspace and discards results when its view closes. */
async function mountWorkspaceUpload(container, workspace, signal) {
	const section = document.createElement('section');
	const heading = document.createElement('h2');
	heading.textContent = 'Workspace files';
	const status = document.createElement('p');
	status.setAttribute('role', 'status');
	status.textContent = 'Loading upload options…';
	section.append(heading, status);
	container.append(section);
	let policy;
	try {
		policy = await readUploadPolicy(signal);
	} catch {
		if (!signal.aborted) status.textContent = 'File uploads are unavailable.';
		return;
	}
	if (signal.aborted) return;
	status.textContent = '';

	const form = document.createElement('form');
	const label = document.createElement('label');
	label.textContent = 'Workspace file';
	const input = document.createElement('input');
	input.type = 'file';
	input.accept = policy.accept;
	input.required = true;
	label.append(input);
	const limit = document.createElement('p');
	limit.textContent = 'Up to ' + policy.maxBytes.toLocaleString() + ' bytes.';
	const submit = document.createElement('button');
	submit.type = 'submit';
	submit.textContent = 'Upload file';
	const receipt = document.createElement('p');
	form.append(label, limit, submit, status, receipt);
	section.append(form);
	const target = uploadRoute.replace('{organization}', workspace);
	form.addEventListener('submit', async event => {
		event.preventDefault();
		const chosen = input.files?.[0];
		if (!chosen || submit.disabled) return;
		if (chosen.size > policy.maxBytes) {
			status.textContent = 'Choose a file within the upload size limit.';
			return;
		}
		input.disabled = true;
		submit.disabled = true;
		status.textContent = 'Uploading…';
		try {
			const file = await uploadWorkspaceFile(target, chosen, signal);
			if (signal.aborted) return;
			const download = document.createElement('a');
			download.href = target + '/' + encodeURIComponent(file.id);
			download.download = file.name;
			download.textContent = file.name;
			receipt.replaceChildren(download);
			input.value = '';
			status.textContent = 'File uploaded.';
		} catch (error) {
			if (!signal.aborted) status.textContent = error.message;
		} finally {
			input.disabled = false;
			submit.disabled = false;
		}
	}, { signal });
}

/** Sends the original browser file as a stream and returns the server's managed file receipt. */
async function uploadWorkspaceFile(target, file, signal) {
	const reply = await fetch(target, {
		method: 'POST', headers: { 'Content-Type': 'application/octet-stream', 'X-File-Name': encodeURIComponent(file.name) },
		body: file, signal,
	}).catch(() => { throw new Error('The file could not be uploaded.'); });
	const result = await reply.json().catch(() => null);
	if (!reply.ok || typeof result?.file?.id !== 'string' || typeof result.file.name !== 'string') {
		throw new Error(typeof result?.message === 'string' ? result.message : 'The file could not be uploaded.');
	}
	return result.file;
}
