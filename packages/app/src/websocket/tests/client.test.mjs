import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
const source = await readFile(new URL('../client.js', import.meta.url), 'utf8');
const { WebSocketClient } = await import(`data:text/javascript;base64,${Buffer.from(source).toString('base64')}`);

/** Native-compatible external browser transport fixture with observable protocol frames. */
class Socket {
	/** Constructs one unopened fixture without starting a connection or timer. */
	constructor() { this.readyState = 0; this.bufferedAmount = 0; this.sent = []; }
	/** Observes the actual serialized application transport frame. */
	send(value) { this.sent.push(JSON.parse(value)); }
	/** Opens the external fixture and delivers its native event. */
	open() { this.readyState = 1; this.onopen?.({}); }
	/** Delivers one server protocol envelope through the native event surface. */
	receive(value) { this.onmessage?.({ data: JSON.stringify(value) }); }
	/** Closes asynchronously like a native browser socket. */
	close(code = 1000) { if (this.readyState === 3) return; this.readyState = 3; queueMicrotask(() => this.onclose?.({ code })); }
}

/** Verifies explicit cookie/public framing and independent identical-listener ownership. */
test('cookie client owns channel listeners and never queues disconnected commands', async () => {
	const sockets = [];
	const client = new WebSocketClient({ url: 'ws://example.invalid/ws', auth: 'cookie', reconnect: false, createSocket: () => { const socket = new Socket(); sockets.push(socket); return socket; } });
	let deliveries = 0;
	try {
		assert.equal(client.send({ offline: true }), false);
		const channel = client.channel('user:one');
		const callback = () => { deliveries++; };
		const first = channel.on('changed', callback);
		const second = channel.on('changed', callback);
		await client.connect();
		const socket = sockets[0]; socket.open();
		assert.deepEqual(socket.sent, [{ type: 'authenticate', token: null }]);
		socket.receive({ type: 'ready' });
		assert.equal(client.state, 'connected');
		assert.equal(socket.sent.filter(frame => frame.data?.type === 'channel.subscribe').length, 1);
		socket.receive({ type: 'message', data: { type: 'channel.event', channel: 'user:one', event: 'changed', data: {} } });
		assert.equal(deliveries, 2);
		first(); first();
		socket.receive({ type: 'message', data: { type: 'channel.event', channel: 'user:one', event: 'changed', data: {} } });
		assert.equal(deliveries, 3);
		assert.equal(socket.sent.filter(frame => frame.data?.type === 'channel.unsubscribe').length, 0);
		second();
		assert.equal(socket.sent.filter(frame => frame.data?.type === 'channel.unsubscribe').length, 1);
	} finally { client.close(); }
});

/** Prevents a late async token lookup from creating a socket after its application owner disposes it. */
test('closing during token acquisition prevents a stale connection', async () => {
	let resolve;
	let count = 0;
	const client = new WebSocketClient({ url: 'ws://example.invalid/ws', token: () => new Promise(complete => { resolve = complete; }), createSocket: () => { count++; return new Socket(); } });
	const connecting = client.connect();
	client.close(); resolve('fixture-token'); await connecting;
	assert.equal(count, 0); assert.equal(client.state, 'closed'); assert.equal(client.send({}), false);
});

/** Uses fresh credentials on explicit reconnect and stops automatic retries after authentication denial. */
test('credentials refresh and protocol denials retain no offline write queue', async () => {
	let token = 'first-fixture-token';
	const sockets = [];
	const client = new WebSocketClient({ url: 'ws://example.invalid/ws', token: () => token, createSocket: () => { const socket = new Socket(); sockets.push(socket); return socket; } });
	try {
		await client.connect(); sockets[0].open(); assert.equal(sockets[0].sent[0].token, token);
		sockets[0].close(4401); await new Promise(resolve => setImmediate(resolve)); assert.equal(client.state, 'denied');
		token = 'second-fixture-token'; await client.connect(); sockets[1].open(); assert.equal(sockets[1].sent[0].token, token);
		assert.equal(client.send({ beforeReady: true }), false);
		sockets[1].receive({ type: 'ready' }); assert.equal(client.send({ ready: true }), true);
		assert.deepEqual(sockets[1].sent[1], { type: 'message', data: { ready: true } });
	} finally { client.close(); }
});
