/**
 * Who has to reload when a source of remote messages, such as a pub/sub bus,
 * starts late.
 *
 * Connections that subscribed before missed what was sent until then. That is
 * only true of a source they could count on: the first one of its kind on the
 * worker, one that starts while `init` is still running, or one that ran here
 * before. A source added later, such as a bus per tenant, cannot tell which
 * topics are its own, and would make the clients of all the others reload.
 *
 * @module svelte-adapter-uws-extensions/shared/late-start
 */
import { WRAPPED_PLATFORM } from './topic-generation.js';

const STATE = Symbol.for('svelte-adapter-uws-extensions.late-start.v1');

/**
 * `up` counts the sources that run, `waiting` holds the topics each of them is
 * about to notify. Shared by every bundled copy of this module.
 * @typedef {{ up: number, waiting: Set<Set<string>> }} Starts
 * @type {WeakMap<object, Map<string, Starts>>}
 */
const workers = /** @type {any} */ (globalThis)[STATE] ??= new WeakMap();

/** The worker's platform behind a bus wrap and a connection's own copy. */
function workerPlatform(platform) {
	let owner = platform[WRAPPED_PLATFORM] ?? platform;
	for (let p = owner; p !== null; p = Object.getPrototypeOf(p)) {
		if (Object.hasOwn(p, 'publish') && !Object.hasOwn(p, 'constructor')) owner = p;
	}
	return owner;
}

/**
 * @param {any} platform
 * @param {string} kind
 * @returns {Starts}
 */
export function startsOn(platform, kind) {
	const worker = workerPlatform(platform);
	let kinds = workers.get(worker);
	if (kinds === undefined) workers.set(worker, kinds = new Map());
	let starts = kinds.get(kind);
	if (starts === undefined) kinds.set(kind, starts = { up: 0, waiting: new Set() });
	return starts;
}

/**
 * Whether connections could count on a source that starts now.
 * @param {any} platform
 * @param {Starts} starts
 * @param {Starts | null} ranOn - where this source ran last
 */
export function countedOn(platform, starts, ranOn) {
	return ranOn === starts || starts.up === 0 || platform.ready === false;
}
