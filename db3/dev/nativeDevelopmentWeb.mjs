import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { constants } from 'node:fs';
import { copyFile } from 'node:fs/promises';
import { basename, isAbsolute, relative, resolve, sep } from 'node:path';

/** Owns the one native web role and any compiler process started for its preview. */
export function nativeDevelopmentWeb({ root, profile, directory, environment, signal, prebuilt, onReload }) {
	const command = profile.processes.web;
	let current;
	let compiler;
	let lastGood;
	let watcher;
	let debounce;
	let transition;
	let started = false;
	let changes = 0;
	let handled = 0;
	let ready = false;

	/** Runs the declared native build and keeps a launchable copy separate from the compiler output. */
	async function build() {
		signal.throwIfAborted();
		compiler = launch(profile.build, root, environment);
		try {
			const [code, terminated] = await compiler.closed;
			signal.throwIfAborted();
			if (code !== 0) throw new Error(`The native compiler exited with ${terminated ?? `code ${code}`}.`);
		} finally {
			compiler = undefined;
		}
		const slot = lastGood?.slot === 0 ? 1 : 0;
		const executable = resolve(directory, `web-${slot}`);
		await copyFile(resolve(root, command[0]), executable, constants.COPYFILE_FICLONE);
		return { slot, command: [executable, ...command.slice(1)] };
	}

	/** Launches a candidate and exposes it to requests only after its normal readiness message. */
	async function startWeb(argv) {
		signal.throwIfAborted();
		const web = launch(argv, root, environment, profile.ready);
		current = web;
		try {
			await web.waitForReady(signal);
			signal.throwIfAborted();
			if (web.finished) throw new Error('The native web process exited before serving.');
			ready = true;
			void web.closed.then(([code, terminated]) => {
				if (current === web && !signal.aborted) {
					ready = false;
					if (!prebuilt) console.error(`db3 native web exited with ${terminated ?? `code ${code}`}. Save a source edit to build again.`);
				}
			});
		} catch (error) {
			await web.stop();
			if (current === web) current = undefined;
			throw error;
		}
	}

	/** Hands over the listener to a successful build and restores the last ready binary on startup failure. */
	async function replace(candidate) {
		const previous = current;
		current = undefined;
		ready = false;
		await previous?.stop();
		try {
			await startWeb(candidate.command);
			lastGood = candidate;
			console.log('db3 native web reloaded.');
		} catch (error) {
			signal.throwIfAborted();
			console.error(`db3 native restart failed. Restoring the previous build. ${error.message}`);
			await startWeb(lastGood.command);
			console.log('db3 native web restored.');
		}
		onReload();
	}

	/** Serializes rebuilds and discards builds superseded by a newer source event. */
	async function rebuild() {
		while (!signal.aborted && handled < changes) {
			const revision = changes;
			try {
				const candidate = await build();
				if (revision === changes) await replace(candidate);
			} catch (error) {
				if (!signal.aborted) console.error(`db3 native build could not be activated. ${error.message}`);
			}
			handled = revision;
		}
	}

	/** Coalesces one editor save and queues follow-up edits behind any current build. */
	function schedule() {
		if (signal.aborted || !started || transition || handled === changes) return;
		clearTimeout(debounce);
		debounce = setTimeout(() => {
			transition = rebuild().finally(() => {
				transition = undefined;
				schedule();
			});
		}, 120);
	}

	/** Responds to compiler inputs reported by Vite's filesystem watcher. */
	function edited(event, path) {
		if (!['add', 'change', 'unlink'].includes(event) || !nativeSource(profile.runtime, relative(root, path))) return;
		changes++;
		schedule();
	}

	return {
		get ready() { return ready; },
		/** Builds the current source, or selects the requested prebuilt web role. */
		async start(viteWatcher) {
			if (!prebuilt) {
				if (!Array.isArray(profile.build) || !profile.build.length) throw new Error('The local profile needs a native build command.');
				watcher = viteWatcher;
				watcher.on('all', edited);
				lastGood = await build();
			}
			await startWeb(lastGood?.command ?? command);
			started = true;
			schedule();
		},
		/** Waits for an explicit stop, or for the only web process in prebuilt mode. */
		async wait() {
			if (signal.aborted) return;
			const stopping = once(signal, 'abort');
			if (!prebuilt) { await stopping; return; }
			const [code, terminated] = await Promise.race([stopping, current.closed]);
			if (!signal.aborted) throw new Error(`The native web process exited with ${terminated ?? `code ${code}`}.`);
		},
		/** Stops accepting edits and drains only the processes owned by this preview. */
		async close() {
			clearTimeout(debounce);
			watcher?.off('all', edited);
			await Promise.all([current?.stop(), compiler?.stop(), transition]);
		},
	};
}

/** Selects native sources and compiler manifests within the development checkout. */
function nativeSource(runtime, path) {
	if (isAbsolute(path) || path === '..' || path.startsWith(`..${sep}`)) return false;
	const file = basename(path);
	if (runtime === 'go') return file.endsWith('.go') || ['go.mod', 'go.sum', 'go.work', 'go.work.sum'].includes(file);
	return runtime === 'rust' && (file.endsWith('.rs') || ['Cargo.toml', 'Cargo.lock'].includes(file) || path === `.cargo${sep}config.toml`);
}

/** Runs a literal local profile command in its own process group. */
function launch([program, ...args], root, env, marker) {
	const child = spawn(program, args, { cwd: root, env, detached: true, stdio: ['ignore', marker ? 'pipe' : 'inherit', 'inherit'] });
	const closed = once(child, 'close');
	void closed.catch(() => {});
	let stopping;
	let finished = false;
	child.once('close', () => { finished = true; });

	/** Signals only this foreground command and its descendant processes. */
	function killGroup(kind) {
		if (!child.pid || finished) return;
		try { process.kill(-child.pid, kind); }
		catch (error) { if (error.code !== 'ESRCH') throw error; }
	}

	return {
		closed,
		get finished() { return finished || child.exitCode !== null || child.signalCode !== null; },
		/** Observes the web role's readiness marker without repeatedly calling its endpoints. */
		async waitForReady(signal) {
			const ready = Promise.withResolvers();
			let pending = '';
			/** Recognizes a readiness marker even when the line spans stream chunks. */
			function output(chunk) {
				pending += chunk.toString('utf8');
				if (pending.includes(marker)) ready.resolve();
				pending = pending.slice(-marker.length);
			}
			child.stdout.on('data', output);
			child.stdout.pipe(process.stdout, { end: false });
			const timeout = setTimeout(() => ready.reject(new Error('The native web process did not report readiness.')), 40_000);
			const stopped = Promise.withResolvers();
			/** Cancels only this readiness wait when its preview stops. */
			const cancel = () => stopped.reject(signal.reason);
			signal.addEventListener('abort', cancel, { once: true });
			try {
				signal.throwIfAborted();
				await Promise.race([ready.promise, stopped.promise, closed.then(([code, terminated]) => {
					throw new Error(`The native web process exited before readiness with ${terminated ?? `code ${code}`}.`);
				})]);
			} finally {
				clearTimeout(timeout);
				child.stdout.off('data', output);
				signal.removeEventListener('abort', cancel);
			}
		},
		/** Gives the process group time to exit and then fences any remaining descendants. */
		stop() {
			return stopping ??= (async () => {
				if (!child.pid || finished) return;
				killGroup('SIGTERM');
				const force = setTimeout(() => killGroup('SIGKILL'), 5000);
				try { await closed; } finally { clearTimeout(force); }
			})();
		},
	};
}
