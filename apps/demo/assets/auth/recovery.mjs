const requestForm = document.querySelector('#request-form');
const resetForm = document.querySelector('#reset-form');
const requestStatus = document.querySelector('#request-status');
const resetError = document.querySelector('#reset-error');
const views = [...document.querySelectorAll('main section')];

/**
 * Shows one recovery step and clears secrets when leaving the reset form.
 * @param {'request'|'reset'|'complete'} step - The current recovery step.
 * @param {boolean} focus - Whether a user interaction changed the visible step.
 */
function show(step, focus) {
	for (const view of views) view.hidden = view.id !== step;
	if (step !== 'reset') {
		resetForm.reset();
		resetError.textContent = '';
	}
	if (focus) document.querySelector('#' + step + ' h1').focus();
}

/** Reads the step from the fragment. The fragment never contains a credential. */
function selectStep() {
	show(location.hash === '#reset' ? 'reset' : 'request', true);
}

/**
 * Exchanges a form submission for the public JSON acknowledgement from Notes.
 * @param {string} path - An app-owned password endpoint.
 * @param {Record<string, string>} body - Only the fields accepted by that endpoint.
 * @param {number} status - The expected successful response status.
 * @returns {Promise<boolean>} Whether the action completed.
 */
async function submit(path, body, status) {
	const response = await fetch(path, {
		method: 'POST',
		credentials: 'same-origin',
		headers: { 'Content-Type': 'application/json' },
		body: JSON.stringify(body),
	});
	return response.status === status && (await response.json()).ok === true;
}

/** Accepts email input and presents the same acknowledgement for every accepted address. */
async function requestCode(event) {
	event.preventDefault();
	const fieldset = requestForm.querySelector('fieldset');
	if (fieldset.disabled) return;
	const { email } = Object.fromEntries(new FormData(requestForm));
	fieldset.disabled = true;
	requestStatus.textContent = 'Requesting a code…';
	try {
		requestStatus.textContent = await submit('/api/password/forgot', { email }, 202)
			? 'If an account matches that email, we’ll send a reset code.'
			: 'We couldn’t request a code. Try again shortly.';
	} catch {
		requestStatus.textContent = 'We couldn’t request a code. Try again shortly.';
	} finally {
		fieldset.disabled = false;
	}
}

/** Confirms the new password and consumes the proof through Auth before returning to sign-in. */
async function changePassword(event) {
	event.preventDefault();
	const fieldset = resetForm.querySelector('fieldset');
	if (fieldset.disabled) return;
	const { token, password, confirm } = Object.fromEntries(new FormData(resetForm));
	resetError.textContent = '';
	if (password !== confirm) {
		resetError.textContent = 'The passwords do not match.';
		resetForm.elements.confirm.focus();
		return;
	}
	fieldset.disabled = true;
	try {
		if (await submit('/api/password/reset', { token: token.trim(), password }, 200)) show('complete', true);
		else resetError.textContent = 'We couldn’t change the password. Check your reset code and try again.';
	} catch {
		resetError.textContent = 'We couldn’t reach Notes. Try again shortly.';
	} finally {
		fieldset.disabled = false;
	}
}

/** Enables requests only when this Notes instance has a recovery delivery configured. */
async function initialize() {
	show(location.hash === '#reset' ? 'reset' : 'request', false);
	requestForm.addEventListener('submit', requestCode);
	resetForm.addEventListener('submit', changePassword);
	resetForm.querySelector('fieldset').disabled = false;
	window.addEventListener('hashchange', selectStep);
	try {
		const response = await fetch('/api/config', { cache: 'no-store' });
		if (response.ok && (await response.json()).passwordRecoveryEnabled === true) {
			requestForm.querySelector('fieldset').disabled = false;
			return;
		}
	} catch {
		// Keep redemption available while the request capability is unavailable.
	}
	requestStatus.textContent = 'Code delivery is unavailable. You can still use a code you already received.';
}

void initialize();
