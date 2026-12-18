const path = '/api/account/merge';
const source = document.querySelector('#source-form');
const factor = document.querySelector('#factor-form');
const confirmation = document.querySelector('#confirm-form');
const cancel = document.querySelector('#cancel-merge');
const back = document.querySelector('#merge-back');
const status = document.querySelector('#merge-status');
const error = document.querySelector('#merge-error');
let challenge = '';
let sourceId = '';
let currentStep = '';
let busy = false;

/** Sends proof only through the same-origin Notes API. */
async function exchange(pathname, method = 'GET', body) {
	const reply = await fetch(pathname, {
		method,
		credentials: 'same-origin',
		headers: body ? { 'Content-Type': 'application/json' } : {},
		body: body ? JSON.stringify(body) : undefined,
	});
	if (reply.status === 204) return;
	const data = await reply.json();
	if (!reply.ok) throw new Error(data.message || 'Notes could not complete the request.');
	return data;
}

/** Moves keyboard focus to the heading for the next required action. */
function show(step) {
	currentStep = step;
	for (const name of ['source', 'factor', 'confirm', 'success']) {
		document.querySelector('#' + name + '-step').hidden = name !== step;
	}
	cancel.hidden = step === 'source' || step === 'success';
	back.hidden = !cancel.hidden;
	document.querySelector('#' + step + '-step h2').focus();
}

/** Displays a projection of an already verified account. */
function accountLabel(user) {
	return user.name ? `${user.name} (${user.email})` : user.email;
}

/** Prompts for an authenticator code or displays the authenticated source. */
function stepAfterProof(result) {
	challenge = result.twoFactor ?? '';
	if (challenge) {
		show('factor');
		return;
	}
	const { source: account } = result;
	sourceId = account.id;
	document.querySelector('#source').textContent = accountLabel(account);
	confirmation.reset();
	show('confirm');
}

/** Serializes user actions and reports safe errors in the current step. */
async function perform(operation) {
	if (busy) return;
	busy = true;
	error.textContent = '';
	for (const form of [source, factor, confirmation]) form.querySelector('fieldset').disabled = true;
	cancel.disabled = true;
	try {
		await operation();
	} catch (failure) {
		error.textContent = failure.message || 'Notes could not complete the request.';
	} finally {
		for (const form of [source, factor, confirmation]) form.querySelector('fieldset').disabled = false;
		cancel.disabled = false;
		busy = false;
	}
}

/** Authenticates the source's credentials while retaining the destination session. */
async function verifyPassword(event) {
	event.preventDefault();
	const input = Object.fromEntries(new FormData(source));
	source.elements.password.value = '';
	await perform(async () => stepAfterProof(await exchange(path + '/source', 'POST', input)));
}

/** Sends a code with the session-bound source challenge. */
async function verifyFactor(event) {
	event.preventDefault();
	const code = factor.elements.code.value;
	factor.reset();
	await perform(async () => stepAfterProof(await exchange(path + '/source', 'POST', { challenge, code })));
}

/** Transfers only the account displayed in this confirmation step. */
async function confirm(event) {
	event.preventDefault();
	await perform(async () => {
		await exchange(path, 'POST', { confirm: true, sourceId });
		sourceId = '';
		challenge = '';
		show('success');
	});
}

/** Releases any verified source session before returning the person to Notes. */
async function cancelMerge() {
	await perform(async () => {
		await exchange(path, 'DELETE');
		location.assign('/');
	});
}

/** Loads Google's optional account chooser with a nonce minted for this session. */
async function mountGoogle(clientId, nonce) {
	const script = document.createElement('script');
	script.src = 'https://accounts.google.com/gsi/client';
	await new Promise((resolve, reject) => {
		script.addEventListener('load', resolve, { once: true });
		script.addEventListener('error', reject, { once: true });
		document.head.append(script);
	});
	const google = window.google.accounts.id;
	google.initialize({
		client_id: clientId,
		nonce,
		auto_select: false,
		/** Accepts Google credentials while the person is choosing a source. */
		callback({ credential }) {
			if (currentStep !== 'source') return;
			void perform(async () => stepAfterProof(await exchange(path + '/source', 'POST', { credential, nonce })));
		},
	});
	const button = document.querySelector('#merge-google');
	button.hidden = false;
	google.renderButton(button, { theme: 'outline', size: 'large', text: 'signin_with' });
}

/** Loads the current destination before displaying any credential fields. */
async function start() {
	await perform(async () => {
		const [{ destination, googleNonce }, { googleClientId }] = await Promise.all([
			exchange(path), exchange('/api/config'),
		]);
		document.querySelector('#destination').textContent = accountLabel(destination);
		document.querySelector('#destination-line').hidden = false;
		show('source');
		if (googleNonce && googleClientId) {
			void mountGoogle(googleClientId, googleNonce).catch(() => {
				if (currentStep === 'source') status.textContent = 'Google sign-in is unavailable. Reload to try again.';
			});
		}
	});
	status.textContent = '';
}

source.addEventListener('submit', verifyPassword);
factor.addEventListener('submit', verifyFactor);
confirmation.addEventListener('submit', confirm);
cancel.addEventListener('click', cancelMerge);
void start();
