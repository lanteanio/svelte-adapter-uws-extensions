import { operationError } from '../shared/errors.js';
import { clearTimer, setTimer } from '../shared/runtime.js';

// Internal ownership bridge between the client factory and long-lived consumers.
// Caller-owned pools deliberately do not register a shutdown lifecycle here.
const lifecycles = new WeakMap();

// How long end() waits, for all consumers of a client together.
export const PG_CLOSE_WAIT_MS = 5000;
const owedWork = new WeakMap();

/**
 * Keep `client.end()` from finishing before `work` settles. This also covers a
 * wrapper around a caller-owned pool, whose end() leaves the pool open.
 */
export function holdPgClose(client, work) {
	let pending = owedWork.get(client);
	if (!pending) owedWork.set(client, pending = new Set());
	const held = Promise.resolve(work).catch(() => {}).then(() => { pending.delete(held); });
	pending.add(held);
}

export async function settlePgWork(client) {
	// A later `sveltekit:shutdown` listener may destroy its runner only after
	// the client's own listener has called end(). Let it register its work.
	await undefined;
	const pending = owedWork.get(client);
	if (!pending?.size) return;
	let timer;
	let expired = false;
	const deadline = new Promise(resolve => {
		timer = setTimer(() => { expired = true; resolve(); }, PG_CLOSE_WAIT_MS);
	});
	try {
		while (pending.size && !expired) await Promise.race([Promise.all(pending), deadline]);
	} finally { clearTimer(timer); }
}

export function registerPgLifecycle(client, lifecycle) {
	lifecycles.set(client, lifecycle);
}

export function ownsPgPool(client) {
	return lifecycles.has(client);
}

export function assertPgOpen(client) {
	if (lifecycles.get(client)?.closing) throw operationError('PG_CLIENT_CLOSING', 'postgres client is closing');
}

export function onPgShutdown(client, stop) {
	const lifecycle = lifecycles.get(client);
	if (!lifecycle) return () => {};
	assertPgOpen(client);
	lifecycle.stoppers.add(stop);
	return () => lifecycle.stoppers.delete(stop);
}
