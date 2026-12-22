/**
 * Breakers the application wrote itself.
 *
 * `success()` and `failure()` are typed `=> void`, which an async function
 * satisfies, and nobody waits for them. Option validation hands every module
 * a view of such a breaker that handles the promises. A breaker made by
 * `createCircuitBreaker` is passed on as it is.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/breaker-containment
 */

import { breakerStates } from './breaker-observation.js';
import { handleRejection } from './callbacks.js';
import { emitRegisteredFailure } from './diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';

/** One view per breaker, also across copies of the package: modules recognize a shared breaker by identity. */
const views = globalThis[Symbol.for('svelte-adapter-uws-extensions.breaker.views.v1')] ??= new WeakMap();

/** Breakers whose last promise rejected: one report per failure streak. */
const failing = new WeakSet();

/** Handle what a method of a breaker returned. */
export function settleVerdict(b, result) {
	if (typeof result !== 'object' || result === null || typeof result.then !== 'function') return;
	b = views.get(b) ?? b;
	handleRejection(result.then(() => { failing.delete(b); }), (error) => {
		if (failing.has(b)) return;
		failing.add(b);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.BREAKER_CALLBACK, { error });
	});
}

/**
 * @template T
 * @param {T} breaker
 * @returns {T}
 */
export function containBreaker(breaker) {
	const b = /** @type {any} */ (breaker);
	if (typeof b !== 'object' || b === null || breakerStates.has(b)) return breaker;
	let view = views.get(b);
	if (view) return view;
	view = {
		get state() { return b.state; },
		get isHealthy() { return b.isHealthy; },
		get failures() { return b.failures; },
		success(...args) { settleVerdict(b, b.success(...args)); },
		failure(...args) { settleVerdict(b, b.failure(...args)); }
	};
	// An observer may lack the rest, and callers ask whether it is there.
	// All but guard() are looked up on each access, because one can be added later.
	if (b.guard !== undefined) view.guard = (...args) => b.guard(...args);
	for (const name of ['stateOf', 'failuresOf', 'reset', 'subscribe', 'destroy']) {
		Object.defineProperty(view, name, { enumerable: true, get: () => b[name] === undefined ? undefined : (...args) => b[name](...args) });
	}
	views.set(b, view);
	views.set(view, view);
	return view;
}
