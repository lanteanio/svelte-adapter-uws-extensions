/**
 * Worker-thread harness for createTaskRunner.
 *
 * Loaded as the entry point of every worker thread spawned by a task
 * registered with the `worker` option. Responsibilities:
 *
 *   - Import the user's handler file (the file whose default export is
 *     the handler) once at startup.
 *   - For each `run` message from the main thread, build a fresh
 *     AbortController, invoke the handler with the standard context,
 *     and post back either `result` or `error`.
 *   - For each `abort` message, fire the AbortController of the matching
 *     in-flight run.
 *
 * This file is internal. The leading underscore in the filename is a
 * signal to consumers that they should not import it directly. It is
 * shipped in the package because the main module spawns workers from its
 * URL.
 *
 * @module svelte-adapter-uws-extensions/postgres/_worker-harness
 */

import { parentPort, workerData } from 'node:worker_threads';
import { serialiseErrorForTransport } from './_tasks-errors.js';

if (!parentPort) {
	throw new Error('worker harness: must be loaded as a worker thread entry');
}
if (!workerData || typeof workerData.handlerPath !== 'string') {
	throw new Error('worker harness: workerData.handlerPath is required');
}

const handlerPromise = (async () => {
	const mod = await import(workerData.handlerPath);
	const fn = mod.default;
	if (typeof fn !== 'function') {
		throw new Error(`worker harness: ${workerData.handlerPath} must default-export a function`);
	}
	return fn;
})();

/** @type {Map<string, AbortController>} */
const controllers = new Map();

const MAX_WORKER_CONTROLLERS = 10_000_000;

parentPort.on('message', async (msg) => {
	if (msg && msg.type === 'run') {
		const id = msg.id;
		// Per-worker cap on in-flight controllers. Mirrors the
		// MAX_REGISTRY_PENDING_REQUESTS shape: a leaking dispatcher (pump
		// loop never awaits) hits the cap before the heap fills with
		// orphaned controllers.
		if (controllers.size >= MAX_WORKER_CONTROLLERS) {
			parentPort.postMessage({
				type: 'error',
				id,
				error: { name: 'Error', message: 'worker harness: in-flight controller cap exceeded' }
			});
			return;
		}
		const controller = new AbortController();
		controllers.set(id, controller);

		let handler;
		try {
			handler = await handlerPromise;
		} catch (err) {
			controllers.delete(id);
			parentPort.postMessage({ type: 'error', id, error: serialiseErrorForTransport(err) });
			return;
		}

		try {
			// Shutdown may already have handed this claim back to another runner.
			if (msg.start && Atomics.exchange(msg.start, 0, 1) !== 0) return;
			const result = await handler({
				input: msg.input,
				idempotencyKey: msg.idempotencyKey,
				requestId: msg.requestId ?? null,
				traceContext: msg.traceContext ?? null,
				fence: msg.fence,
				signal: controller.signal,
				attempt: msg.attempt
			});
			parentPort.postMessage({ type: 'result', id, result });
		} catch (err) {
			parentPort.postMessage({ type: 'error', id, error: serialiseErrorForTransport(err) });
		} finally {
			controllers.delete(id);
		}
		return;
	}

	if (msg && msg.type === 'abort') {
		const c = controllers.get(msg.id);
		if (c) c.abort(new Error('fence lost'));
		return;
	}
});
