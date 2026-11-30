import { operationError } from '../shared/errors.js';
// Internal ownership bridge between the client factory and long-lived consumers.
// Caller-owned pools deliberately do not register a shutdown lifecycle here.
const lifecycles = new WeakMap();

export function registerPgLifecycle(client, lifecycle) {
	lifecycles.set(client, lifecycle);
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
