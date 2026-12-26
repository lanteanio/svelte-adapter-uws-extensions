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
import { MAX_REPLAY_EPOCH_CACHE_TOPICS } from './caps.js';

/** On a bus wrap: the platform whose connections it publishes to. */
export const WRAPPED_PLATFORM = Symbol.for('svelte-adapter-uws-extensions.wrapped-platform.v1');
const STATE = Symbol.for('svelte-adapter-uws-extensions.topic-generation-state.v1');
// On a topicEpoch installed by this module: the wrapped method, or null on a bus wrap.
const SOURCE = Symbol.for('svelte-adapter-uws-extensions.topic-epoch-source.v1');
// The adapter installs this hook on the worker. Per-connection clones
// inherit it even if an open hook binds publish or replaces topicEpoch.
const SYNC_TOPIC_EPOCH = Symbol.for('adapter-uws.platform.sync-topic-epoch');

/**
 * Shared across duplicate bundle copies of this module via globalThis.
 * @type {{
 *   workers?: WeakSet<object>,
 *   replayPlatforms: WeakSet<object>,
 *   peerTopics?: WeakMap<object, Set<string> | null>,
 *   resumeEpochs: WeakMap<object, Map<string, { epoch: number | null, token: object }>>
 * }}
 */
const state = /** @type {any} */ (globalThis)[STATE] ??= {
	replayPlatforms: new WeakSet(),
	resumeEpochs: new WeakMap()
};

const workers = state.workers ??= new WeakSet();
const peerTopics = state.peerTopics ??= new WeakMap();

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
 * A connection can inherit a coordinated worker's reader or override it.
 * An ordinary prototype method may be shared by unrelated workers.
 * @param {any} platform
 */
function epochOwner(platform) {
	for (let p = Object.getPrototypeOf(platform); p !== null; p = Object.getPrototypeOf(p)) {
		if (workers.has(p) || Object.hasOwn(p, SYNC_TOPIC_EPOCH)) return p;
	}
	return platform;
}

/**
 * A receiver with just a resume hook may see a peer publish before its
 * first subscription. Remember only that topic. The store could reset
 * before the subscriber sees its first live frame.
 * @param {any} platform @param {string} topic @param {any} options
 * @returns {boolean} whether the options describe a stored event
 */
export function notePeerReplay(platform, topic, options) {
	if (options.epoch === undefined || typeof options.seq !== 'number') return false;
	let topics = peerTopics.get(platform);
	if (topics === undefined) topics = openPeerTopics(platform);
	if (topics === null) return true;
	topics.add(topic);
	// At the cache bound use the same policy as a local replay publisher.
	// Evicting a topic would let a cold ack lose its first reconnect gap.
	if (topics.size > MAX_REPLAY_EPOCH_CACHE_TOPICS) coverAllTopics(platform);
	return true;
}

/**
 * The topics noted for a platform's worker, or null once every topic of it
 * counts as a replay topic. Also kept under a connection platform that
 * inherits the worker, so a relayed frame costs one lookup.
 * @param {any} platform
 * @returns {Set<string> | null}
 */
function openPeerTopics(platform) {
	const owner = workers.has(platform) ? platform : epochOwner(platform);
	const topics = state.replayPlatforms.has(owner) ? null : peerTopics.get(owner) ?? new Set();
	peerTopics.set(owner, topics);
	if (owner !== platform) peerTopics.set(platform, topics);
	return topics;
}

/** The worker whose connections a platform publishes to, the same for a bus wrap and for every connection's platform. @param {any} platform */
export function platformWorker(platform) {
	try { return epochOwner(baseOf(platform)); }
	catch { return platform; }
}

/** @param {any} platform */
function coverAllTopics(platform) {
	const owner = epochOwner(platform);
	for (const target of [platform, owner]) {
		state.replayPlatforms.add(target);
		peerTopics.set(target, null);
	}
}

/**
 * Whether the receiver or its worker participates in replay for this topic.
 * @param {any} asked
 * @param {any} owner
 * @param {string} topic
 * @returns {boolean}
 */
function hasReplayStore(asked, owner, topic) {
	if (state.replayPlatforms.has(asked) || typeof asked?.replay?.cachedEpoch === 'function') return true;
	if (owner !== asked && (state.replayPlatforms.has(owner) || typeof owner.replay?.cachedEpoch === 'function')) return true;
	return peerTopics.get(owner)?.has(topic) === true;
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
		if (state.replayPlatforms.has(base)) {
			// A publisher can replace its reader between writes. Recheck the
			// method without walking a known worker's prototype chain again.
			if (workers.has(base)) return installAckCoordinator(base, base);
		} else {
			coverAllTopics(base);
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
	const inherited = !Object.hasOwn(target, 'topicEpoch');
	/** @this {any} @param {string} topic */
	function topicEpoch(topic) {
		const asked = this ?? target;
		if (hasReplayStore(asked, owner, topic)) return takeResumeGeneration(asked, topic) ?? undefined;
		// An inherited getter can select a different reader per connection
		// and that reader can change after activation.
		const reader = inherited ? Reflect.get(Object.getPrototypeOf(target), 'topicEpoch', asked) : source;
		return reader.call(asked, topic);
	}
	topicEpoch[SOURCE] = source;
	try {
		if (inherited) Object.defineProperty(target, 'topicEpoch', { value: topicEpoch, writable: true, configurable: true });
		else target.topicEpoch = topicEpoch;
	} catch { /* a frozen platform keeps its own answer */ }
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
	workers.add(owner);
	installAckCoordinator(owner, owner);
	if (base !== owner && Object.hasOwn(base, 'topicEpoch')) {
		installAckCoordinator(base, owner);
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
 * store's cached generation (0 for an unobserved topic) without consuming
 * the connection's pending acknowledgement, or delegates to `platform.topicEpoch`
 * when no replay store is attached.
 *
 * @param {any} platform
 * @returns {((topic: string) => number | undefined) | undefined}
 */
export function wrapTopicEpoch(platform) {
	const source = platform.topicEpoch;
	if (typeof source !== 'function' && typeof platform.replay?.cachedEpoch !== 'function') return undefined;
	const base = baseOf(platform) ?? platform;
	let root = epochOwner(base);
	let asking = false;
	/** @this {any} @param {string} topic */
	function topicEpoch(topic) {
		const asked = this;
		const direct = asked == null || asked[WRAPPED_PLATFORM] === base;
		// A connection can be wrapped before its worker is activated.
		if (!direct && root === base && !workers.has(base)) root = epochOwner(base);
		const isPlatformCall = !direct && (asked === root || Object.prototype.isPrototypeOf.call(root, asked));
		if (isPlatformCall) {
			if (hasReplayStore(asked, root, topic)) return takeResumeGeneration(asked, topic) ?? undefined;
		} else if (hasReplayStore(base, root, topic)) {
			// A cache read must never consume another receiver's acknowledgement.
			return cachedGeneration(platform, topic);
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
