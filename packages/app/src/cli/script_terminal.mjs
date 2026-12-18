import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { start } from 'node:repl';
import { inspect, isDeepStrictEqual } from 'node:util';

/** Maps persistent JavaScript bindings to work owned by one native application process. */
async function runTerminal(executable) {
	const worker = spawn(executable, ['repl:bridge'], { stdio: ['pipe', 'pipe', 'inherit'], detached: process.platform !== 'win32' });
	const lines = createInterface({ input: worker.stdout, crlfDelay: Infinity });
	const pending = new Map();
	let next = 0;
	let closing = false;
	let failure;
	let terminal;
	const exited = new Promise(resolve => worker.once('close', (code, signal) => resolve({ code, signal })));

	/** Releases active RPC calls and the prompt if the host becomes unavailable. */
	function fail(error) {
		if (closing || failure) return;
		failure = error;
		for (const request of pending.values()) request.reject(error);
		pending.clear();
		terminal?.close();
	}

	/** Sends structured arguments through private stdio owned by this terminal. */
	function invoke(action, params = {}) {
		if (failure || closing) return Promise.reject(failure ?? new Error('The console is closed.'));
		const id = ++next;
		const message = JSON.stringify({ id, action, ...params });
		return new Promise((resolve, reject) => {
			pending.set(id, { resolve, reject });
			worker.stdin.write(message + '\n', error => { if (error) fail(error); });
		});
	}

	/** Completes one host request while leaving ordinary evaluation failures recoverable. */
	function receive(line) {
		try {
			const reply = JSON.parse(line);
			const request = pending.get(reply.id);
			if (!request) throw new Error('Unknown response ID.');
			pending.delete(reply.id);
			if (reply.error) request.reject(new Error(reply.error));
			else request.resolve(reply.value);
		} catch {
			fail(new Error('The native console returned an invalid response.'));
		}
	}

	/** Closes this session on an external interruption, including while the host is starting. */
	function interrupt() { fail(new Error('The console was interrupted.')); }

	worker.once('error', fail);
	worker.stdin.on('error', fail);
	worker.stdout.on('error', fail);
	lines.on('error', fail);
	lines.on('line', receive);
	exited.then(({ code, signal }) => fail(new Error(`The native console closed (${code ?? signal}).`)));
	process.once('SIGTERM', interrupt);
	try {
		const description = await invoke('describe');
		const models = Object.fromEntries(Object.entries(description.models).map(([name, model]) => [
			name, bindModel(name, model.primaryKey, invoke),
		]));
		const services = {
			directory: description.directory,
			db: { migrations: { check: () => invoke('call', { name: 'db:check' }) } },
			call: (name, data = null) => invoke('call', { name, data }),
		};
		const bindings = { ...models, models, app: () => services };
		const interactive = Boolean(process.stdout.isTTY);
		process.stdout.write('DB3 REPL. Use app(), models and model names. Type .exit or press Ctrl+D to quit.\n');
		terminal = start({ prompt: 'db3> ', input: process.stdin, output: process.stdout, terminal: interactive,
			useGlobal: false, ignoreUndefined: true,
			writer: value => inspect(value, { colors: interactive, depth: 6, getters: false }),
		});
		/** Restores model and app bindings after the standard Node reset command. */
		function install() {
			for (const [name, value] of Object.entries(bindings)) {
				Object.defineProperty(terminal.context, name, { value, configurable: true, enumerable: true, writable: true });
			}
		}
		install();
		terminal.on('reset', install);
		terminal.once('error', fail);
		process.stdin.once('error', fail);
		process.stdout.once('error', fail);
		await new Promise(resolve => terminal.once('exit', resolve));
	} finally {
		closing = true;
		process.off('SIGTERM', interrupt);
		process.stdin.off('error', fail);
		process.stdout.off('error', fail);
		terminal?.close();
		worker.stdin.end();
		const deadline = setTimeout(() => worker.kill('SIGKILL'), 5000);
		const { code, signal } = await exited;
		clearTimeout(deadline);
		lines.close();
		if (!failure && code !== 0) failure = new Error(`The native console exited (${code ?? signal}).`);
	}
	if (failure) throw failure;
}

/** Provides the query builder and record operations for one registered native model. */
function bindModel(model, primaryKey, invoke) {
	/** Exposes field projections while persisting subsequent edits through their owning model. */
	function record(data, persisted = true) {
		const row = { ...data };
		let baseline = persisted ? structuredClone(data) : undefined;
		let saving = false;
		/** Applies one save while preserving local edits made during the round trip. */
		async function save() {
			if (saving) throw new Error('This record already has a save in progress.');
			if (baseline && baseline[primaryKey] == null) throw new Error('Cannot save a record without its primary key.');
			const submitted = structuredClone(row);
			const values = Object.fromEntries(Object.entries(submitted).filter(([key, value]) =>
				!baseline || !isDeepStrictEqual(value, baseline[key])));
			saving = true;
			try {
				const saved = await invoke('save', { model, key: baseline?.[primaryKey], values });
				baseline = structuredClone(saved);
				const current = structuredClone(row);
				for (const [key, value] of Object.entries(saved)) {
					if (isDeepStrictEqual(current[key], submitted[key])) row[key] = value;
				}
				return row;
			} finally {
				saving = false;
			}
		}
		Object.defineProperty(row, 'save', { value: save });
		return row;
	}

	/** Collects data-only filters, then executes them against the live model. */
	function query() {
		const where = [];
		const order = [];
		let limit;
		const run = (result, values) => invoke('query', { model, where, order, limit, result, values });
		return {
			/** Adds equality predicates using model field names. */
			where(field, value) {
				const entries = typeof field === 'string' ? [[field, value]] : Object.entries(field);
				for (const [field, value] of entries) {
					if (value === undefined) throw new Error('A query value is required.');
					where.push({ field, value });
				}
				return this;
			},
			/** Adds logical-field ordering for the result rows. */
			orderBy(field, direction = 'asc') {
				order.push({ field, direction });
				return this;
			},
			/** Sets how many rows the query hydrates. */
			limit(count) {
				if (!Number.isSafeInteger(count) || count < 0 || count > 0xffffffff) throw new Error('Query limit must be a nonnegative 32-bit integer.');
				limit = count;
				return this;
			},
			/** Returns every matching record in the selected page. */
			async all() { return (await run('all')).map(data => record(data)); },
			/** Returns the first hydrated record, if it exists. */
			async first() { const data = await run('first'); return data ? record(data) : undefined; },
			/** Counts records matching the predicates without hydrating them. */
			count() { return run('count'); },
			/** Writes trusted values to matching rows through their native fields. */
			patch(values) {
				if (!values || typeof values !== 'object' || Array.isArray(values)) throw new TypeError('Patch values must be a record.');
				return run('patch', { ...values });
			},
		};
	}
	return Object.freeze({ query, where: (field, value) => query().where(field, value),
		find: key => query().where(primaryKey, key).first(), create: (values = {}) => record(values, false) });
}

try {
	await runTerminal(process.argv[1]);
} catch (error) {
	console.error(error.message);
	process.exitCode = 1;
}
