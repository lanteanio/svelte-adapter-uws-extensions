/**
 * Coordinates subscribe-ack generations with durable replay stores without
 * reading the store during subscribe.
 *
 * On a platform backed by a replay store, initial subscribe acknowledgements
 * omit `epoch` (`undefined`), so the client adopts the stored generation from
 * the first numbered live frame instead of locking onto a stale or baseline
 * value. During reconnect, the resume hook records the store-confirmed
 * generation for each resumed topic on that connection's platform; the
 * immediately following subscribe acknowledgement consumes and returns it.
 *
 * @module svelte-adapter-uws-extensions/shared/topic-generation
 */

import { setImmediateTimer } from './runtime.js';

/** On a bus wrap: the platform whose connections it publishes to. */
export const WRAPPED_PLATFORM = Symbol.for('svelte-adapter-uws-extensions.wrapped-platform.v1');
const STATE = Symbol.for('svelte-adapter-uws-extensions.topic-generation-state.v1');
// On a topicEpoch installed by this module: the wrapped method, or null on a bus wrap.
const SOURCE = Symbol.for('svelte-adapter-uws-extensions.topic-epoch-source.v1');

/**
 * Shared across duplicate bundle copies of this module via globalThis.
 * @type {{ replayPlatforms: WeakSet<object>, resumeEpochs: WeakMap<object, Map<string, { epoch: number | null, token: object }>> }}
 */
const state = /** @type {any} */ (globalThis)[STATE] ??= {
	replayPlatforms: new WeakSet(),
	resumeEpochs: new WeakMap()
};

/** @param {unknown} epoch @returns {epoch is number} */
function isGeneration(epoch) {
	return typeof epoch === 'number' && epoch >= 0 && epoch <= 0xffffffff && Number.isInteger(epoch);
}

/** @param {any} platform @returns {object | null} */
function baseOf(platform) {
	if (!platform || typeof platform !== 'object') return null;
	const base = platform[WRAPPED_PLATFORM] ?? platform;
	return base && typeof base === 'object' ? base : null;
}

/**
 * The object whose `topicEpoch` every per-connection clone inherits: the
 * worker platform, also when a clone carries an assignment of its own.
 * @param {any} platform
 */
function epochOwner(platform) {
	let owner = null;
	for (let p = platform; p !== null && p !== undefined; p = Object.getPrototypeOf(p)) {
		if (Object.hasOwn(p, 'topicEpoch')) owner = p;
	}
	return owner;
}

/**
 * Whether `asked` or its owning platform carries a replay store or has been
 * marked as participating in durable replay.
 * @param {any} asked
 * @param {any} owner
 * @returns {boolean}
 */
function hasReplayStore(asked, owner) {
	if (typeof asked?.replay?.cachedEpoch === 'function' || typeof owner?.replay?.cachedEpoch === 'function') return true;
	if (asked && typeof asked === 'object' && state.replayPlatforms.has(asked)) return true;
	if (owner && typeof owner === 'object' && state.replayPlatforms.has(owner)) return true;
	return false;
}

/**
 * What the platform's replay store last observed for `topic`. Its baseline 0
 * means nothing yet.
 * @param {any} platform @param {string} topic
 * @returns {number}
 */
function cachedGeneration(platform, topic) {
	const replay = platform?.replay;
	const epoch = typeof replay?.cachedEpoch === 'function' ? replay.cachedEpoch(topic) : 0;
	return isGeneration(epoch) ? epoch : 0;
}

/**
 * Consume the store-confirmed generation recorded during resume for `topic`
 * on this connection's platform. Returns `undefined` when none was recorded,
 * `null` when resume confirmed the topic has no stored generation, or the
 * confirmed integer generation.
 * @param {any} platform @param {string} topic
 * @returns {number | null | undefined}
 */
function takeResumeGeneration(platform, topic) {
	if (!platform || typeof platform !== 'object') return undefined;
	const map = state.resumeEpochs.get(platform);
	if (!map || !map.has(topic)) return undefined;
	const entry = map.get(topic);
	map.delete(topic);
	if (map.size === 0) state.resumeEpochs.delete(platform);
	return entry && typeof entry === 'object' ? entry.epoch : entry;
}

/**
 * Mark a platform (and its owning worker platform) as backed by a durable
 * replay store and install the subscribe-ack coordinator on it. Never throws.
 * @param {any} platform
 */
export function markReplayPlatform(platform) {
	try {
		const base = baseOf(platform);
		if (base === null) return;
		if (!state.replayPlatforms.has(base)) {
			state.replayPlatforms.add(base);
			const owner = epochOwner(base);
			if (owner !== null) state.replayPlatforms.add(owner);
		}
		answerAcks(base);
	} catch { /* best-effort coordination */ }
}

/**
 * Record the store-confirmed generation read during resume for `topic` on
 * this connection's platform, so the subscribe acknowledgement that follows
 * carries that exact generation (or omits `epoch` when `epoch` is `null`).
 * Expires at the end of the turn so paths that never send a `subscribed`
 * acknowledgement (standalone `resume`, revoked subscriptions) cannot leak
 * stale generations into later cold subscribes. Never throws.
 *
 * @param {any} platform
 * @param {string} topic
 * @param {number | null} epoch
 */
export function noteResumeGeneration(platform, topic, epoch) {
	if (typeof topic !== 'string' || (epoch !== null && !isGeneration(epoch))) return;
	try {
		const target = baseOf(platform);
		if (target === null) return;
		markReplayPlatform(target);
		let map = state.resumeEpochs.get(target);
		if (map === undefined) state.resumeEpochs.set(target, map = new Map());
		const token = {};
		map.set(topic, { epoch, token });
		setImmediateTimer(() => {
			const current = state.resumeEpochs.get(target);
			if (current?.get(topic)?.token !== token) return;
			current.delete(topic);
			if (current.size === 0) state.resumeEpochs.delete(target);
		});
	} catch { /* the resume itself goes on */ }
}

function installAckCoordinator(target, owner) {
	const source = target?.topicEpoch;
	if (typeof source !== 'function' || source[SOURCE] !== undefined) return;
	/** @this {any} @param {string} topic */
	function topicEpoch(topic) {
		const asked = this ?? target;
		const resumed = takeResumeGeneration(asked, topic);
		if (resumed !== undefined) return resumed === null ? undefined : resumed;
		if (hasReplayStore(asked, owner)) return undefined;
		return source.call(asked, topic);
	}
	topicEpoch[SOURCE] = source;
	try { target.topicEpoch = topicEpoch; } catch { /* a frozen platform keeps its own answer */ }
}

/**
 * Coordinate subscribe-ack epochs on a worker platform (and any per-connection
 * override) so replay-backed platforms omit `epoch` on initial subscribe and
 * echo the store-confirmed generation right after resume, while non-replay
 * platforms keep their own `topicEpoch` untouched.
 *
 * @param {any} platform
 */
export function answerAcks(platform) {
	const base = baseOf(platform);
	if (base === null) return;
	const owner = epochOwner(base);
	if (owner !== null) installAckCoordinator(owner, owner);
	if (base !== owner && Object.hasOwn(base, 'topicEpoch')) {
		installAckCoordinator(base, owner ?? base);
	}
}

/**
 * `topicEpoch` for a bus wrap of `platform`.
 *
 * When installed onto the underlying worker or connection platform (for
 * example `ctx.platform.topicEpoch = wrapped.topicEpoch`), returns the
 * store-confirmed generation right after resume and `undefined` on initial
 * subscribe for replay-backed platforms so clients adopt the generation from
 * the first live frame instead of locking onto a cold or stale cache entry.
 *
 * When called directly on the wrapped platform itself, returns the replay
 * store's positive cached generation when warm, `undefined` when a replay
 * store is attached with an unobserved topic, or delegates to `platform.topicEpoch`
 * when no replay store is attached.
 *
 * @param {any} platform
 * @returns {((topic: string) => number | undefined) | undefined}
 */
export function wrapTopicEpoch(platform) {
	const source = platform.topicEpoch;
	if (typeof source !== 'function' && typeof platform.replay?.cachedEpoch !== 'function') return undefined;
	const base = baseOf(platform) ?? platform;
	const root = epochOwner(base) ?? base;
	let asking = false;
	/** @this {any} @param {string} topic */
	function topicEpoch(topic) {
		const asked = this;
		const isPlatformCall = asked === root || (asked != null && typeof asked === 'object' && Object.prototype.isPrototypeOf.call(root, asked));
		if (isPlatformCall) {
			const resumed = takeResumeGeneration(asked, topic);
			if (resumed !== undefined) return resumed === null ? undefined : resumed;
			if (hasReplayStore(asked, root)) return undefined;
		} else {
			const resumed = takeResumeGeneration(base, topic);
			if (resumed !== undefined) return resumed === null ? undefined : resumed;
			const cached = cachedGeneration(platform, topic);
			if (cached > 0) return cached;
			if (hasReplayStore(platform, root)) return undefined;
		}
		// The result may itself be installed as the platform's method.
		const own = asking ? source : platform.topicEpoch;
		if (typeof own !== 'function') return 0;
		asking = true;
		try { return own.call(isPlatformCall ? asked : platform, topic); } finally { asking = false; }
	}
	topicEpoch[SOURCE] = null;
	return topicEpoch;
}
