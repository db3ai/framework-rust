self.addEventListener('push', event => {
	let data = {};
	try { data = event.data ? event.data.json() : {}; } catch { data = { title: 'New notification', body: event.data ? event.data.text() : '' }; }
	const options = { body: data.body || '', data: { href: data.href || '/' }, icon: data.icon, tag: data.tag, renotify: Boolean(data.tag) };
	event.waitUntil(self.registration.showNotification(data.title || 'New notification', options));
});
self.addEventListener('notificationclick', event => {
	event.notification.close();
	const target = new URL(event.notification.data && event.notification.data.href || '/', self.location.origin).href;
	event.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then(async windows => {
		const same = windows.find(client => client.url === target) || windows.find(client => new URL(client.url).origin === self.location.origin);
		if (!same) return self.clients.openWindow(target);
		await same.focus();
		if (same.url !== target && 'navigate' in same) return same.navigate(target);
	}));
});
