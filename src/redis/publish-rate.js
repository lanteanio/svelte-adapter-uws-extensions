/**
 * Cluster-wide publish-rate aggregator for svelte-adapter-uws.
 *
 * Each instance broadcasts its own per-topic slice (sampled from
 * `platform.pressure.topPublishers`) on a Redis pub/sub channel; every
 * instance maintains a sliding-window view of all instances' slices and
 * merges them into a cluster-wide top-N. No leader election - each
 * instance is its own aggregator. Storage cost is `O(instances * topN)`
 * per instance, bounded and small.
 *
 * Why this exists: `platform.pressure.topPublishers` is per-instance.
 * In an N-instance cluster, a topic that's hot across every instance
 * looks the same locally as one that's only hot here - but it warrants
 * a different response. Cluster-wide pressure is genuine load; local-only
 * is a hot-shard signal. The cluster `topPublisher` admission rule
 * (`shared/admission.js`) uses per-instance sampled rates and total-rate bounds
 * to shed at the cluster layer; the prometheus `wireClusterPublishRateMetrics` wirer exposes
 * the merged view as gauges alongside the per-instance ones.
 *
 * Wire envelope on `{channel}`:
 *   `{instanceId, ts, publishRate, slice: [{topic, messagesPerSec, bytesPerSec}, ...]}`
 *
 * Receivers merge into a per-instanceId map; entries older than
 * `staleAfter` are aged out on each merge.
 *
 * @module svelte-adapter-uws-extensions/redis/publish-rate
 */

import { observeBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { assert } from '../shared/assert.js';
import { randomBytes, wallEpoch, monotonicNow, setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { MAX_AGGREGATOR_REMOTE_INSTANCES, MAX_REMOTE_SLICE_ENTRIES } from '../shared/caps.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { startingActivation } from '../shared/redis-start.js';
import { openSubscriber, closeConnection } from '../shared/redis-subscriber.js';
import { resolvePlatformContract } from '../shared/platform-contract.js';
import { operationError } from '../shared/errors.js';
import { registerAdmissionRate } from '../shared/_publish-rate-admission.js';
import { defineOptions, option, renewedLifetime, timerCeiling } from '../shared/options.js';
import { handleRejection, synchronous } from '../shared/callbacks.js';

/**
 * @typedef {Object} ClusterSubject
 * @property {string} topic
 * @property {number} count - Local subscriber count for this topic on the contributing instance.
 */

/**
 * @typedef {Object} PublishRateAggregatorOptions
 * @property {import('#adapter/platform-contract').PlatformContract} [platformContract] - The receiving adapter's worker capabilities. Defaults to the active adapter's production contract.
 * @property {string} [channel='uws:pressure:rates'] - Redis pub/sub channel for slice broadcasts.
 * @property {number} [publishInterval=5000] - How often this instance broadcasts its slice (ms). Shorter than `staleAfter`; a third of it when only `staleAfter` is set and the default does not fit.
 * @property {number} [staleAfter=12000] - Drop a remote instance's slice from the merge if no fresher one arrives within this window (ms). Three intervals when only `publishInterval` is set and the default does not fit.
 * @property {number} [topN=20] - Cap on the per-instance slice and on the merged result. Bounds storage cost.
 * @property {() => ClusterSubject[]} [subjects] - Optional contributor for cluster-wide subscriber counts. Called fresh on every broadcast tick to gather this instance's per-topic subscriber list. Sorted descending by count and capped at `topN`. When wired, the broadcast envelope grows a `subs` field; `subscribersOf(topic)` returns the merged sum.
 * @property {import('../shared/breaker.js').BreakerObserver} [breaker]
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 */

/**
 * @typedef {Object} ClusterTopicRate
 * @property {string} topic
 * @property {number} messagesPerSec - Sum across contributing instances.
 * @property {number} bytesPerSec - Sum across contributing instances.
 * @property {number} contributingInstances - How many instances had this topic in their last broadcast slice.
 */

const DEFAULT_CHANNEL = 'uws:pressure:rates';
const DEFAULT_PUBLISH_INTERVAL_MS = 5000;
const DEFAULT_STALE_AFTER_MS = 12000;
const DEFAULT_TOP_N = 20;
const DEFAULT_TOPIC_RATE_PER_SEC = 5000;

const validateOptions = defineOptions({
	factory: 'createPublishRateAggregator',
	label: 'publish-rate',
	types: 'PublishRateAggregatorOptions in redis/publish-rate.d.ts'
}, {
	// Compared with the string channel ioredis delivers.
	channel: option.string,
	platformContract: option.known,
	publishInterval: timerCeiling(),
	staleAfter: option.known,
	topN: option.known,
	topicPublishRatePerSec: option.known,
	subjects: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

export function createPublishRateAggregator(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const platformCaps = resolvePlatformContract(options.platformContract, 'publish-rate', [['pressure', 'object']]);
	if (!client || !client.redis) {
		throw new Error('publish-rate: client (from createRedisClient) is required');
	}
	const channel = options.channel || DEFAULT_CHANNEL;
	const givenInterval = options.publishInterval ?? DEFAULT_PUBLISH_INTERVAL_MS;
	if (typeof givenInterval !== 'number' || !Number.isFinite(givenInterval) || givenInterval < 1) {
		throw new Error('publish-rate: publishInterval must be a positive number (ms)');
	}
	const givenStaleAfter = options.staleAfter ?? DEFAULT_STALE_AFTER_MS;
	if (typeof givenStaleAfter !== 'number' || !Number.isFinite(givenStaleAfter) || givenStaleAfter < 1) {
		throw new Error('publish-rate: staleAfter must be a positive number (ms)');
	}
	const [staleAfter, publishInterval] = renewedLifetime(
		'publish-rate',
		{ name: 'staleAfter', given: options.staleAfter, fallback: DEFAULT_STALE_AFTER_MS },
		{ name: 'publishInterval', given: options.publishInterval, fallback: DEFAULT_PUBLISH_INTERVAL_MS }
	);
	const topN = options.topN ?? DEFAULT_TOP_N;
	if (!Number.isInteger(topN) || topN < 1) {
		throw new Error('publish-rate: topN must be a positive integer');
	}
	// Cluster-wide per-topic messages/sec threshold for onPublishRate crossings.
	// Mirrors the adapter's pressure.topicPublishRatePerSec (default 5000); the
	// difference is that this rate is the cluster-wide SUM across instances. Set
	// false to disable crossing callbacks.
	const topicRateThreshold = options.topicPublishRatePerSec === false
		? null
		: (options.topicPublishRatePerSec ?? DEFAULT_TOPIC_RATE_PER_SEC);
	if (topicRateThreshold !== null &&
		(typeof topicRateThreshold !== 'number' || !Number.isFinite(topicRateThreshold) || topicRateThreshold < 0)) {
		throw new Error('publish-rate: topicPublishRatePerSec must be a non-negative number or false');
	}
	const subjects = synchronous(options.subjects);
	if (subjects !== undefined && typeof subjects !== 'function') {
		throw new Error('publish-rate: subjects must be a function returning Array<{topic, count}>');
	}
	const breaker = observeBreaker(options.breaker);

	const m = options.metrics;
	const mBroadcasts = m?.counter('cluster_publish_rate_broadcasts_total', 'Slices broadcast by this instance');
	const mReceived = m?.counter('cluster_publish_rate_received_total', 'Slices received from sibling instances');
	const mParseErrors = m?.counter('cluster_publish_rate_parse_errors_total', 'Malformed slice envelopes dropped on receive');
	const mRemoteEvicted = m?.counter('cluster_publish_rate_remote_evicted_total', 'Tracked sibling instances evicted to admit a newer one at the tracking bound');
	const mRemoteDropped = m?.counter('cluster_publish_rate_remote_dropped_total', 'Slice envelopes dropped because the tracking bound is full of fresher instances');
	const mInstanceCount = m?.gauge('cluster_publish_rate_instance_count', 'Number of sibling instances contributing slices (excluding self) at scrape time');

	const instanceId = randomBytes(8).toString('hex');
	const redis = client.redis;

	/**
	 * Per-remote-instance slice cache. Local slice is read fresh from
	 * platform on each merge so it's always current.
	 * @type {Map<string, { receivedAt: number, publishRate?: number, slice: Array<{topic: string, messagesPerSec: number, bytesPerSec: number}> }>}
	 */
	const remoteSlices = new Map();

	/**
	 * Per-remote-instance subscriber-count cache. Same staleness rules as
	 * `remoteSlices`. Local count is read fresh from `subjects()` on each
	 * `subscribersOf(topic)` query so it's always current.
	 * @type {Map<string, { receivedAt: number, subs: Map<string, number> }>}
	 */
	const remoteSubs = new Map();

	let activePlatform = null;
	let subscriber = null;
	// Inbound bus guard for the aggregation channel.
	const busValidator = createBusValidator({});
	let publishTimer = null;
	let activated = false;
	// The activation in flight, shared by overlapping activate() calls, and
	// the signal deactivate() cancels it with.
	let activation = null;
	let cancelAttempt = null;
	let remoteInstancesWarnFired = false;

	// Merged-view memo. computeMerged runs on EVERY rateOf/topPublishers read
	// (the admission hot path can query many topics inside one evaluation), yet
	// its inputs only change when a sibling slice arrives, a stale entry is
	// pruned, or the adapter publishes a fresh local pressure sample (which
	// assigns a NEW topPublishers array reference - the reference is stable
	// within a sampling window). Key the cache on those signals and the
	// O(instances x topN) merge + sort runs once per change, not once per
	// lookup. The cached array and its entries are shared read-only views;
	// every mutating consumer path copies (computeTopPublishers slices).
	let mergedCache = null;
	let mergedCacheLocalRef = undefined;
	let mergedRev = 0;
	let mergedCacheRev = -1;
	let admissionCache = null;
	let admissionLocalRef;
	let admissionLocalRate;
	let admissionRev = -1;

	/**
	 * onPublishRate subscribers. Each holds a callback and the set of topics it
	 * has already seen at or above the configured `topicPublishRatePerSec`, so a
	 * topic fires once on the rising edge and re-arms only after it drops below.
	 * @type {Array<{ callback: (events: ClusterTopicRate[]) => void, over: Set<string> }>}
	 */
	const rateSubscribers = [];

	if (mInstanceCount) {
		mInstanceCount.collect(() => {
			pruneStale();
			mInstanceCount.set(remoteSlices.size);
		});
	}

	function pruneStale() {
		// Receipt and expiry use this process's monotonic clock, including for
		// sub-second windows. Sender clocks may differ across replicas.
		const nowTs = monotonicNow();
		for (const [id, entry] of remoteSlices) {
			if (nowTs - entry.receivedAt > staleAfter) {
				remoteSlices.delete(id);
				mergedRev++;
			}
		}
		for (const [id, entry] of remoteSubs) {
			if (nowTs - entry.receivedAt > staleAfter) remoteSubs.delete(id);
		}
	}

	function snapshotLocalSlice() {
		const top = activePlatform?.pressure?.topPublishers;
		if (!Array.isArray(top)) return [];
		return top.length > topN ? top.slice(0, topN) : top.slice();
	}

	function readLocalSubjects() {
		if (!subjects) return null;
		let raw;
		try { raw = subjects(); } catch { return []; }
		return Array.isArray(raw) ? raw : [];
	}

	function snapshotLocalSubjects() {
		const raw = readLocalSubjects();
		if (raw === null) return null;
		// Dedupe by topic (sum counts) and cap at topN by descending count.
		const merged = new Map();
		for (const s of raw) {
			if (!s || typeof s.topic !== 'string') continue;
			const c = Number(s.count) || 0;
			merged.set(s.topic, (merged.get(s.topic) || 0) + c);
		}
		const arr = [];
		for (const [topic, count] of merged) arr.push({ topic, count });
		arr.sort((a, b) => b.count - a.count);
		return arr.length > topN ? arr.slice(0, topN) : arr;
	}

	async function broadcastSlice() {
		if (!activated) return;
		const slice = snapshotLocalSlice();
		const subs = snapshotLocalSubjects();
		const publishRate = activePlatform?.pressure?.publishRate;
		const payload = subs === null
			? { instanceId, ts: wallEpoch(), slice, publishRate }
			: { instanceId, ts: wallEpoch(), slice, publishRate, subs };
		const envelope = JSON.stringify(payload);
		try {
			await sendRegardless(breaker, () => redis.publish(channel, envelope));
			mBroadcasts?.inc();
		} catch {
			// best-effort: a missed broadcast just means our slice is invisible
			// to the cluster for one tick; the next one will land.
		}
	}

	async function activateOnce(platform) {
		if (platform !== activePlatform || !platform) platformCaps.assertWorker(platform);
		if (activated || activation) {
			activePlatform = platform || activePlatform;
			if (activation) return activation;
			return;
		}
		activePlatform = platform;

		const sub = openSubscriber(client, 'publish-rate');
		subscriber = sub;
		sub.on('error', (err) => {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBLISH_RATE_SUBSCRIBER, { error: err });
		});
		sub.on('message', (ch, raw) => {
			if (ch !== channel) return;
			// Cap raw bytes before JSON.parse, like every sibling bus module.
			if (!busValidator.acceptRaw(raw)) { mParseErrors?.inc(); return; }
			let env;
			try { env = JSON.parse(raw); } catch { mParseErrors?.inc(); return; }
			if (!env || typeof env !== 'object') { mParseErrors?.inc(); return; }
			if (env.instanceId === instanceId) return; // echo suppression
			if (typeof env.instanceId !== 'string' || !Array.isArray(env.slice)) {
				mParseErrors?.inc();
				return;
			}
			assert(
				env.instanceId !== instanceId,
				'publish-rate.echo-suppression',
				{ instanceId: env.instanceId }
			);
			// A heartbeat is fresh for one staleAfter window on this receiver's clock.
			const receivedAt = monotonicNow();
			if (remoteSlices.size >= MAX_AGGREGATOR_REMOTE_INSTANCES && !remoteSlices.has(env.instanceId)) {
				// At the bound, admit a newcomer only by evicting an entry that
				// is genuinely STALE, and drop it otherwise.
				//
				// Neither of the obvious rules works. Refusing every newcomer
				// lets a flood of forged ids hold the table from cold and lock
				// real siblings out. Always evicting the oldest is no better:
				// a newly received envelope is never older than
				// what is tracked and the eviction always fires - a flood that
				// merely refreshes faster than `publishInterval` then evicts
				// live siblings and the aggregate goes blind anyway.
				// Evicting only past `staleAfter` means a live fleet is never
				// displaced by traffic, whatever its rate.
				//
				// Residual: a cold table can still be filled by forged ids
				// until their entries age out. Closing that needs authenticated
				// bus envelopes, which is a larger design change than a bound.
				//
				// Entries are kept in least-recently-refreshed order (the
				// delete-then-set below), so the candidate is the first key -
				// no scan, which at a 10,000-entry bound would itself be a
				// ~50us-per-envelope CPU amplifier.
				//
				// Reported on the first arrival at the bound, whichever way it
				// goes: a full table of live siblings drops every newcomer, and
				// that is when the aggregate is blind.
				if (!remoteInstancesWarnFired) {
					remoteInstancesWarnFired = true;
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBLISH_RATE_REMOTE_CAP, {
						attributes: { maxRemoteInstances: MAX_AGGREGATOR_REMOTE_INSTANCES }
					});
				}
				const oldestId = remoteSlices.keys().next().value;
				const oldest = oldestId === undefined ? undefined : remoteSlices.get(oldestId);
				if (!oldest || (receivedAt - oldest.receivedAt) <= staleAfter) {
					mRemoteDropped?.inc();
					return;
				}
				remoteSlices.delete(oldestId);
				remoteSubs.delete(oldestId);
				mRemoteEvicted?.inc();
			}
			mReceived?.inc();
			// Delete-then-set keeps the Map in least-recently-refreshed order,
			// which is what makes the O(1) eviction candidate above correct.
			remoteSlices.delete(env.instanceId);
			// Copy only when the envelope actually exceeds the bound: the
			// normal case is a topN-sized slice arriving once per publish
			// interval per sibling, and an unconditional copy is pure churn.
			const slice = env.slice.length > MAX_REMOTE_SLICE_ENTRIES
				? env.slice.slice(0, MAX_REMOTE_SLICE_ENTRIES)
				: env.slice;
			remoteSlices.set(env.instanceId, { receivedAt, slice, publishRate: env.publishRate });
			mergedRev++;
			if (Array.isArray(env.subs)) {
				const subsMap = new Map();
				const subs = env.subs.length > MAX_REMOTE_SLICE_ENTRIES
					? env.subs.slice(0, MAX_REMOTE_SLICE_ENTRIES)
					: env.subs;
				for (const s of subs) {
					if (!s || typeof s.topic !== 'string') continue;
					const c = Number(s.count) || 0;
					subsMap.set(s.topic, (subsMap.get(s.topic) || 0) + c);
				}
				remoteSubs.set(env.instanceId, { receivedAt, subs: subsMap });
			}
		});
		// A deactivate() meanwhile closes this connection and cancels the
		// attempt, which then rejects at once, even when the SUBSCRIBE is never
		// answered, and starts no timer.
		let cancel;
		const cancelled = new Promise((resolve) => { cancel = resolve; });
		cancelAttempt = cancel;
		const subscribed = sub.subscribe(channel).then(() => true);
		const current = Promise.race([subscribed, cancelled]).then((ok) => {
			if (ok !== true || subscriber !== sub) throw deactivatedError();
			cancelAttempt = null;
			activation = null;
			activated = true;
			// First broadcast on the next tick (so subscribers in this same
			// process can't race against an in-flight subscribe). Each tick also
			// evaluates threshold crossings over the freshly-merged view.
			publishTimer = setIntervalTimer(tick, publishInterval);
			if (publishTimer.unref) publishTimer.unref();
		}, (err) => {
			if (subscriber !== sub) throw deactivatedError();
			// Left inactive, so the next activate() tries again.
			cancelAttempt = null;
			activation = null;
			subscriber = null;
			activePlatform = null;
			closeConnection(sub);
			throw err;
		});
		activation = current;
		return current;
	}

	const starting = startingActivation(redis, activateOnce);

	function deactivatedError() {
		return operationError('BUS_DEACTIVATED', 'publish-rate: deactivated during activation');
	}

	// Everything is reset before anything could be awaited, so an activate()
	// right after starts from a clean slate.
	async function deactivate() {
		starting.cancel(deactivatedError());
		activated = false;
		activation = null;
		const cancel = cancelAttempt;
		cancelAttempt = null;
		if (publishTimer) {
			clearIntervalTimer(publishTimer);
			publishTimer = null;
		}
		const sub = subscriber;
		subscriber = null;
		remoteSlices.clear();
		remoteSubs.clear();
		mergedRev++;
		admissionCache = null;
		// Reset each subscriber's over-set: after the merged view is torn down,
		// a re-activate should treat a still-hot topic as a fresh crossing
		// rather than suppress it against a stale pre-deactivate over-set.
		for (const rs of rateSubscribers) rs.over = new Set();
		activePlatform = null;
		if (cancel) cancel(false);
		// Closed at once: a QUIT waits in the offline queue while Redis is
		// unreachable, and closing the connection ends its subscription anyway.
		if (sub) closeConnection(sub);
	}

	/**
	 * Merge the local slice (read fresh from platform.pressure.topPublishers)
	 * with the cached remote slices (stale dropped) into the full cluster-wide
	 * list, sorted descending by messagesPerSec. UNCAPPED: the top-N cap is
	 * applied by computeTopPublishers for the display / storage-bounded
	 * consumers; crossing detection needs the full set so a topic that stays
	 * above the threshold but is pushed out of the top-N display by hotter
	 * topics is not spuriously re-armed and re-fired.
	 */
	function computeMerged() {
		pruneStale();

		// Memo hit: nothing arrived, nothing pruned, and the adapter has not
		// published a new local sample (same topPublishers array reference).
		const localRef = activePlatform?.pressure?.topPublishers;
		if (mergedCache !== null && mergedCacheRev === mergedRev && mergedCacheLocalRef === localRef) {
			return mergedCache;
		}

		/** @type {Map<string, { topic: string, messagesPerSec: number, bytesPerSec: number, instances: Set<string> }>} */
		const merged = new Map();

		function add(slice, fromInstance) {
			if (!Array.isArray(slice)) return;
			for (const t of slice) {
				if (!t || typeof t.topic !== 'string') continue;
				const cur = merged.get(t.topic);
				if (cur) {
					cur.messagesPerSec += Number(t.messagesPerSec) || 0;
					cur.bytesPerSec += Number(t.bytesPerSec) || 0;
					cur.instances.add(fromInstance);
				} else {
					merged.set(t.topic, {
						topic: t.topic,
						messagesPerSec: Number(t.messagesPerSec) || 0,
						bytesPerSec: Number(t.bytesPerSec) || 0,
						instances: new Set([fromInstance])
					});
				}
			}
		}

		add(snapshotLocalSlice(), instanceId);
		for (const [id, entry] of remoteSlices) add(entry.slice, id);

		/** @type {ClusterTopicRate[]} */
		const result = [];
		for (const v of merged.values()) {
			result.push({
				topic: v.topic,
				messagesPerSec: v.messagesPerSec,
				bytesPerSec: v.bytesPerSec,
				contributingInstances: v.instances.size
			});
		}
		result.sort((a, b) => b.messagesPerSec - a.messagesPerSec);
		mergedCache = result;
		mergedCacheRev = mergedRev;
		mergedCacheLocalRef = localRef;
		return result;
	}

	// Top-N-capped view for the display / storage-bounded consumers (the
	// topPublishers getter). Crossing detection uses computeMerged (uncapped)
	// instead, so the edge-trigger contract holds beyond the top-N. Always a
	// fresh array (slice) so a caller can never mutate the memoized view.
	function computeTopPublishers() {
		const result = computeMerged();
		return result.slice(0, Math.min(result.length, topN));
	}

	/**
	 * Lookup helper for display-oriented sampled per-topic queries.
	 * Returns the cluster-wide messagesPerSec for a topic, summed across
	 * contributing instances, or 0 if the topic is not in the merged
	 * top-N. Pure memory lookup; no Redis traffic on the hot path. Reads the
	 * memoized merged view in place (the top-N view is its first N entries -
	 * it is sorted descending), so a many-topic admission evaluation inside
	 * one sampling window costs one merge, not one per topic.
	 */
	function rateOf(topic) {
		const merged = computeMerged();
		const n = Math.min(merged.length, topN);
		for (let i = 0; i < n; i++) {
			if (merged[i].topic === topic) return merged[i].messagesPerSec;
		}
		return 0;
	}

	// A sampled topic contributes its reported rate. The adapter reports the
	// head of its per-topic rates sorted descending, so a topic it omits
	// published no faster than the last one it lists, and no faster than the
	// instance's whole sampled publish rate (both counters cover the same
	// logical-origin window). An omitted topic is charged the smaller of the
	// two. A slice that is not a valid descending list, or a missing/invalid
	// total (including old peers), provides no finite bound. Never subtract
	// large totals to derive small bounds.
	function admissionSlice(slice, publishRate) {
		const rates = new Map();
		let sum = 0;
		let last = Infinity;
		let valid = Array.isArray(slice);
		for (const entry of slice ?? []) {
			if (!entry || typeof entry.topic !== 'string') { valid = false; continue; }
			const rate = entry.messagesPerSec;
			if (typeof rate !== 'number' || !Number.isFinite(rate) || rate < 0 || rates.has(entry.topic)) {
				valid = false;
				rates.set(entry.topic, Infinity);
				continue;
			}
			if (rate > last) valid = false;
			last = rate;
			rates.set(entry.topic, rate);
			sum += rate;
		}
		const omitted = valid && typeof publishRate === 'number' && Number.isFinite(publishRate) && publishRate >= 0 && publishRate >= sum
			? Math.min(publishRate, last) : Infinity;
		return { rates, omitted };
	}

	function rateForAdmission(topic) {
		pruneStale();
		const localRef = activePlatform?.pressure?.topPublishers;
		const localRate = activePlatform?.pressure?.publishRate;
		if (!admissionCache || admissionRev !== mergedRev || admissionLocalRef !== localRef || !Object.is(admissionLocalRate, localRate)) {
			const slices = [admissionSlice(snapshotLocalSlice(), localRate)];
			for (const entry of remoteSlices.values()) slices.push(admissionSlice(entry.slice, entry.publishRate));
			const known = new Map();
			let unknown = 0;
			for (const slice of slices) {
				unknown += slice.omitted;
				for (const key of slice.rates.keys()) known.set(key, undefined);
			}
			admissionCache = { slices, known, unknown };
			admissionRev = mergedRev;
			admissionLocalRef = localRef;
			admissionLocalRate = localRate;
		}
		const { slices, known, unknown } = admissionCache;
		// Cache only sampled topics: arbitrary topic lookups cannot grow memory.
		const cached = known.get(topic);
		if (cached !== undefined) return cached;
		if (!known.has(topic)) return unknown;
		let total = 0;
		for (const slice of slices) total += slice.rates.get(topic) ?? slice.omitted;
		known.set(topic, total);
		return total;
	}

	/**
	 * Cluster-wide subscriber count for a topic, summed across this
	 * instance's live local count (read fresh from `subjects()` on every
	 * call) and all non-stale remote contributions. Returns 0 when no
	 * `subjects` callback was wired and no remote instance has reported
	 * the topic. Pure memory lookup; no Redis traffic on the hot path.
	 *
	 * Eventually-consistent within `publishInterval`; staleness bound by
	 * `staleAfter`. Callers needing exact counts should track a Redis SET
	 * cluster-wide and `SCARD` it instead.
	 */
	function subscribersOf(topic) {
		pruneStale();
		let total = 0;
		const local = readLocalSubjects();
		if (local && typeof topic === 'string') {
			for (const s of local) {
				if (s?.topic === topic) total += Number(s.count) || 0;
			}
		}
		for (const entry of remoteSubs.values()) {
			const c = entry.subs.get(topic);
			if (c) total += c;
		}
		return total;
	}

	/**
	 * Register a callback that fires when one or more topics cross the configured
	 * cluster-wide `topicPublishRatePerSec` threshold. Mirrors the adapter's
	 * `platform.onPublishRate(cb)` (per-instance) at the cluster layer. Evaluated
	 * once per broadcast tick over the merged view, edge-triggered: a topic fires
	 * the tick it rises to or above the threshold and does not fire again until
	 * it drops below and rises once more. The callback receives the array of
	 * `ClusterTopicRate` entries that crossed on this tick; a throwing callback is
	 * contained (logged, never breaks the timer or a sibling). Returns an
	 * unsubscribe function. No-op (never fires) when `topicPublishRatePerSec` is
	 * `false`.
	 *
	 * @param {(events: ClusterTopicRate[]) => void} callback
	 * @returns {() => void}
	 */
	function onPublishRate(callback) {
		if (typeof callback !== 'function') {
			throw new Error('publish-rate: onPublishRate callback must be a function');
		}
		const sub = { callback, over: new Set() };
		rateSubscribers.push(sub);
		return function unsubscribe() {
			const i = rateSubscribers.indexOf(sub);
			if (i !== -1) rateSubscribers.splice(i, 1);
		};
	}

	// Edge-triggered crossing detection over the merged view. Runs once per
	// broadcast tick (never on the per-message receive path), no-op when no
	// subscriber is registered or the threshold is disabled.
	function evaluateCrossings() {
		if (rateSubscribers.length === 0 || topicRateThreshold === null) return;
		// UNCAPPED merged view (see computeMerged): a topic above threshold but
		// outside the top-N display must still be tracked, or the edge-trigger
		// would re-fire it when top-N churn pushes it out and back in.
		const overNow = computeMerged().filter((t) => t.messagesPerSec >= topicRateThreshold);
		const overTopics = new Set(overNow.map((t) => t.topic));
		// Snapshot subscribers so a callback that (un)subscribes mid-loop cannot
		// perturb this tick. A subscriber's over-set is updated BEFORE its callback
		// runs, so a throwing callback does not re-fire the same crossing next tick.
		for (const sub of rateSubscribers.slice()) {
			const crossings = overNow.filter((t) => !sub.over.has(t.topic));
			sub.over = overTopics;
			if (crossings.length > 0) {
				const failed = (err) => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBLISH_RATE_LISTENER, { error: err });
				try { handleRejection(sub.callback(crossings), failed); } catch (err) { failed(err); }
			}
		}
	}

	// One scheduler tick: broadcast this instance's slice, then evaluate
	// threshold crossings over the freshly-merged view.
	async function tick() {
		await broadcastSlice();
		evaluateCrossings();
	}

	return registerAdmissionRate({
		instanceId,
		activate: starting.activate,
		deactivate,
		get topPublishers() { return computeTopPublishers(); },
		rateOf,
		subscribersOf,
		onPublishRate,
		/** Force an immediate broadcast tick. Useful in tests; bypasses the timer. */
		_broadcastNow() { return broadcastSlice(); },
		/** Force an immediate crossing evaluation over the current merged view. Tests only. */
		_evaluateCrossingsNow() { return evaluateCrossings(); }
	}, rateForAdmission);
}
