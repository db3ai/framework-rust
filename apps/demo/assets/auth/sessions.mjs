const path = '/api/account/sessions';
const list = document.querySelector('#sessions');
const status = document.querySelector('#session-status');
const error = document.querySelector('#session-error');
const revokeAll = document.querySelector('#revoke-all');
const passwordSettings = document.querySelector('#password-settings');
const passwordForm = document.querySelector('#change-password');
const passwordInputs = passwordForm.querySelector('fieldset');
const passwordError = document.querySelector('#password-error');
const passwordEffect = document.querySelector('#password-effect');
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short' });

/** Renders display metadata as text and offers a targeted action on other devices. */
function deviceItem(session) {
	const item = document.createElement('li');
	const title = document.createElement('h2');
	title.textContent = session.current ? `${session.label} · This device` : session.label;
	item.append(title);
	const parts = [session.location, session.ipAddress];
	if (session.lastUsedAt) parts.push(`Last active ${dateFormat.format(new Date(session.lastUsedAt))}`);
	const details = parts.filter(Boolean).join(' · ');
	if (details) {
		const description = document.createElement('p');
		description.textContent = details;
		item.append(description);
	}
	if (!session.current) {
		const button = document.createElement('button');
		button.type = 'button';
		button.textContent = 'Sign out';
		button.setAttribute('aria-label', `Sign out of ${session.label}`);
		button.addEventListener('click', () => revoke(`${encodeURIComponent(session.id)}/revoke`, 'Device signed out.'));
		item.append(button);
	}
	return item;
}

/** Clears private settings after the current session has ended. */
function showSignedOut(message) {
	list.replaceChildren();
	revokeAll.hidden = true;
	passwordSettings.hidden = true;
	passwordForm.reset();
	status.textContent = message;
}

/** Refreshes the authenticated view and handles a cookie that has ended elsewhere. */
async function refresh(message = '') {
	const response = await fetch(path);
	if (response.status === 401) {
		showSignedOut(message || 'Sign in to see your devices.');
		return false;
	}
	if (!response.ok) throw new Error('Could not load your devices.');
	const { sessions } = await response.json();
	list.replaceChildren(...sessions.map(deviceItem));
	revokeAll.hidden = false;
	status.textContent = message || (sessions.length ? '' : 'No active devices.');
	return true;
}

/** Serializes settings actions and reloads the authoritative inventory after a change. */
async function revoke(action, message) {
	const controls = [revokeAll, ...list.querySelectorAll('button')];
	for (const button of controls) button.disabled = true;
	error.textContent = '';
	try {
		const response = await fetch(`${path}/${action}`, { method: 'POST' });
		if (response.status === 401 || response.status === 404) {
			await refresh();
			return;
		}
		if (!response.ok) throw new Error('Could not sign out the device.');
		await refresh(message);
	} catch {
		error.textContent = 'Could not update your devices. Try again.';
	} finally {
		for (const button of controls) button.disabled = false;
	}
}

/** Enables the form only when the device belongs to an account with a password provider. */
async function showPasswordSettings() {
	const response = await fetch('/api/auth/providers');
	if (response.status === 401) {
		await refresh();
		return;
	}
	if (!response.ok) throw new Error('Could not load your sign-in methods.');
	const { providers, passwordChangeRenewsSession } = await response.json();
	passwordEffect.textContent = passwordChangeRenewsSession
		? 'Changing your password signs out your other devices.'
		: 'Changing your password signs you out on every device.';
	passwordSettings.hidden = !providers.some(provider => provider.provider === 'password');
}

/** Applies the server's session outcome and clears the submitted passwords. */
async function changePassword(event) {
	event.preventDefault();
	if (passwordInputs.disabled) return;
	const values = new FormData(passwordForm);
	passwordInputs.disabled = true;
	passwordError.textContent = '';
	try {
		const response = await fetch('/api/account/password', {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({ currentPassword: values.get('currentPassword'), password: values.get('password') }),
		});
		if (response.ok) {
			const { sessionRenewed } = await response.json();
			if (sessionRenewed) {
				passwordForm.reset();
				list.replaceChildren();
				const message = 'Password changed. Other devices were signed out.';
				status.textContent = message;
				await refresh(message).catch(() => {
					error.textContent = 'Could not reload your devices. Reload the page to try again.';
				});
				return;
			}
			showSignedOut('Password changed. Sign in again.');
			return;
		}
		if (response.status === 401) {
			const { message } = await response.json();
			if (message === 'Current password is incorrect.') {
				passwordError.textContent = message;
				return;
			}
			await refresh();
			return;
		}
		throw new Error('Could not change your password.');
	} catch {
		passwordError.textContent = 'Could not change your password. Try again.';
	} finally {
		passwordInputs.disabled = false;
	}
}

revokeAll.addEventListener('click', () => revoke('revoke-all', 'Signed out everywhere.'));
passwordForm.addEventListener('submit', changePassword);
refresh().then(active => active && showPasswordSettings()).catch(() => {
	status.textContent = '';
	error.textContent = 'Could not load your account settings. Reload the page to try again.';
});
