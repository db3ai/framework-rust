const settings = '/api/account/passkeys';
const signIn = '/api/login/passkey';

/** Detects the standard browser WebAuthn JSON methods used by Notes. */
export function supportsPasskeys() {
	return typeof PublicKeyCredential !== 'undefined'
		&& typeof PublicKeyCredential.parseCreationOptionsFromJSON === 'function'
		&& typeof PublicKeyCredential.parseRequestOptionsFromJSON === 'function'
		&& typeof PublicKeyCredential.prototype.toJSON === 'function';
}

/** Fetches one same-origin passkey action through the Notes session cookie. */
async function request(path, body) {
	const response = await fetch(path, {
		method: body === undefined ? 'GET' : 'POST',
		headers: body === undefined ? {} : { 'Content-Type': 'application/json' },
		body: body === undefined ? undefined : JSON.stringify(body),
	});
	const result = await response.json();
	if (!response.ok) throw new Error(result.message || 'Passkeys could not complete the request.');
	return result;
}

/** Returns a signed WebAuthn response in the browser's standard JSON form. */
function credentialJSON(credential) {
	if (!(credential instanceof PublicKeyCredential)) throw new Error('No passkey was selected.');
	return credential.toJSON();
}

/** Performs email-free sign-in with the discoverable credential selected in the browser. */
export async function signInWithPasskey() {
	const { state, options } = await request(signIn + '/options', {});
	const publicKey = PublicKeyCredential.parseRequestOptionsFromJSON(options);
	const credential = await navigator.credentials.get({ publicKey });
	await request(signIn, { state, response: credentialJSON(credential) });
}

/** Enrolls a new credential for the signed-in Notes account. */
async function addPasskey() {
	const { state, options } = await request(settings + '/options', {});
	const publicKey = PublicKeyCredential.parseCreationOptionsFromJSON(options);
	const credential = await navigator.credentials.create({ publicKey });
	await request(settings, { state, response: credentialJSON(credential) });
}

/** Manages a signed-in account's passkeys on the dedicated settings page. */
async function mountPasskeySettings(list) {
	const add = document.querySelector('#passkey-add');
	const status = document.querySelector('#passkey-status');
	const error = document.querySelector('#passkey-error');
	let busy = false;

	/** Runs one settings action and re-reads the resulting credential inventory. */
	async function perform(action) {
		if (busy) return;
		busy = true;
		add.disabled = true;
		error.textContent = '';
		try {
			await action?.();
			const { passkeys } = await request(settings);
			list.replaceChildren(...passkeys.map(render));
			status.textContent = passkeys.length ? '' : 'This account has no passkeys.';
			add.hidden = !supportsPasskeys();
		} catch (cause) {
			status.textContent = '';
			error.textContent = cause.message || 'Passkey settings are unavailable.';
		} finally {
			busy = false;
			add.disabled = false;
		}
	}

	/** Renders this credential's public name and account-owned management actions. */
	function render(passkey) {
		const item = document.createElement('li');
		const title = document.createElement('h2');
		title.textContent = passkey.name;
		const form = document.createElement('form');
		const label = document.createElement('label');
		label.textContent = 'Passkey name';
		const name = document.createElement('input');
		name.value = passkey.name;
		name.maxLength = 120;
		name.required = true;
		label.append(name);
		const save = document.createElement('button');
		save.type = 'submit';
		save.textContent = 'Save name';
		const remove = document.createElement('button');
		remove.type = 'button';
		remove.className = 'text-button';
		remove.textContent = 'Remove';
		remove.setAttribute('aria-label', 'Remove ' + passkey.name);
		const path = settings + '/' + encodeURIComponent(passkey.id);
		form.addEventListener('submit', event => {
			event.preventDefault();
			void perform(() => request(path + '/rename', { name: name.value }));
		});
		remove.addEventListener('click', () => {
			if (window.confirm(`Remove “${passkey.name}” from this account?`)) void perform(() => request(path + '/remove', {}));
		});
		form.append(label, save, ' ', remove);
		item.append(title, form);
		return item;
	}

	add.addEventListener('click', () => void perform(addPasskey));
	await perform();
}

const list = typeof document === 'undefined' ? null : document.querySelector('#passkey-list');
if (list) void mountPasskeySettings(list);
