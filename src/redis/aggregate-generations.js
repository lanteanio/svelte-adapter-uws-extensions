/**
 * Redis-backed aggregate reset generations for `svelte-realtime`
 * (`realtime({ aggregateGenerationStore })`), implementing its
 * `AggregateGenerationStore` contract.
 *
 * `live.aggregate(..., { forget: 'reset' })` re-keys its privacy noise when an
 * erasure resets it. Without a shared store each worker keeps its own reset
 * history, so after the first erasure two workers publish differently noised
 * values for the same aggregate, and a reader who sees both can difference the
 * noise away. This store keeps one generation per aggregate topic that every
 * worker reads and advances.
 *
 * Storage, all under one hash tag per namespace so every script runs on one
 * Cluster slot:
 *   - `aggregate-generation:{<namespace>}:counter` - the last issued erasure
 *     sequence, a canonical unsigned 128-bit decimal string.
 *   - `aggregate-generation:{<namespace>}:marks` - a hash of topic -> the
 *     topic's high-water mark (same format). Marks are never evicted.
 * Neither key expires. Sequences are decimal strings throughout: Lua numbers
 * cannot hold 128 bits, so the scripts compare by length, then by characters,
 * and increment digit by digit. The state must survive restarts and failover
 * (persistence on, no eviction): a namespace whose counter or marks were lost
 * would hand out its sequences again, so after any data loss the application
 * moves to a new namespace.
 *
 * Reads and writes all run as scripts, which Redis executes on the master,
 * so a replica read never restores an older generation.
 *
 * @module svelte-adapter-uws-extensions/redis/aggregate-generations
 */

import { evalCached } from '../shared/eval-cached.js';
import { setTimer } from '../shared/runtime.js';
import { isCluster, keySlot } from '../shared/cluster.js';
import { defineOptions, option } from '../shared/options.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';

/** The largest unsigned 128-bit integer; issuance refuses past it. */
const MAX_SEQUENCE = '340282366920938463463374607431768211455';

const NAMESPACE_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;
const SEQUENCE_PATTERN = /^(0|[1-9][0-9]{0,38})$/;

/** Longest topic accepted, in UTF-16 units; a hash field per topic is kept forever. */
const MAX_TOPIC_LENGTH = 1024;

const DEFAULT_MAX_TOPICS = 100_000;

/** Decimal helpers shared by the scripts. ARGV[1] is always the largest sequence. */
const LUA_DECIMAL = `
local MAX = ARGV[1]
local function less(a, b)
  if #a ~= #b then return #a < #b end
  return a < b
end
local function canonical(s)
  if s == '0' then return true end
  if #s > #MAX or not string.match(s, '^[1-9][0-9]*$') then return false end
  return not less(MAX, s)
end
`;

/**
 * Issue the next erasure sequence: the counter plus one.
 *
 * KEYS[1] = counter key
 * ARGV[1] = the largest sequence
 */
const ISSUE_SCRIPT = `-- AGGREGATE_ISSUE_V1
${LUA_DECIMAL}
local current = redis.call('GET', KEYS[1]) or '0'
if not canonical(current) then
  return redis.error_reply('AGGREGATE_CORRUPT the stored counter is not a canonical sequence')
end
if current == MAX then
  return redis.error_reply('AGGREGATE_EXHAUSTED the erasure sequence reached 2^128-1')
end
local digits = {}
local carry = 1
for i = #current, 1, -1 do
  local d = string.byte(current, i) - 48 + carry
  if d == 10 then
    d = 0
    carry = 1
  else
    carry = 0
  end
  digits[i] = string.char(48 + d)
end
local nextSequence = table.concat(digits)
if carry == 1 then nextSequence = '1' .. nextSequence end
redis.call('SET', KEYS[1], nextSequence)
return nextSequence
`;

/**
 * Advance a topic's mark to max(mark, sequence) if the sequence was issued.
 *
 * KEYS[1] = counter key, KEYS[2] = marks hash
 * ARGV[1] = the largest sequence, ARGV[2] = topic, ARGV[3] = sequence,
 * ARGV[4] = topic capacity, ARGV[5] = '1' to write the mark even when it does
 * not change (so a WAIT after it covers the mark this call answers)
 *
 * Returns {mark, 1} when it wrote, {mark, 0} when it did not.
 */
const ADVANCE_SCRIPT = `-- AGGREGATE_ADVANCE_V1
${LUA_DECIMAL}
local issued = redis.call('GET', KEYS[1]) or '0'
if not canonical(issued) then
  return redis.error_reply('AGGREGATE_CORRUPT the stored counter is not a canonical sequence')
end
local sequence = ARGV[3]
if sequence == '0' or less(issued, sequence) then
  return redis.error_reply('AGGREGATE_UNISSUED the erasure sequence was not issued in this namespace')
end
local mark = redis.call('HGET', KEYS[2], ARGV[2])
if mark then
  if not canonical(mark) then
    return redis.error_reply('AGGREGATE_CORRUPT the stored mark is not a canonical sequence')
  end
else
  if redis.call('HLEN', KEYS[2]) >= tonumber(ARGV[4]) then
    return redis.error_reply('AGGREGATE_CAPACITY the namespace holds its maximum number of topics')
  end
  mark = '0'
end
if less(mark, sequence) then
  redis.call('HSET', KEYS[2], ARGV[2], sequence)
  return {sequence, 1}
end
if ARGV[5] == '1' then
  redis.call('HSET', KEYS[2], ARGV[2], mark)
  return {mark, 1}
end
return {mark, 0}
`;

/**
 * Read a topic's mark on the master.
 *
 * KEYS[1] = marks hash
 * ARGV[1] = the largest sequence, ARGV[2] = topic, ARGV[3] = '1' to write an
 * existing mark back (so a WAIT after it covers the mark this call answers)
 */
const READ_SCRIPT = `-- AGGREGATE_READ_V1
${LUA_DECIMAL}
local mark = redis.call('HGET', KEYS[1], ARGV[2])
if not mark then return '0' end
if not canonical(mark) then
  return redis.error_reply('AGGREGATE_CORRUPT the stored mark is not a canonical sequence')
end
if ARGV[3] == '1' then redis.call('HSET', KEYS[1], ARGV[2], mark) end
return mark
`;

/** Error codes a store operation can throw, as the `code` property. */
const SCRIPT_ERRORS = {
	AGGREGATE_EXHAUSTED: 'EXHAUSTED',
	AGGREGATE_UNISSUED: 'UNISSUED',
	AGGREGATE_CAPACITY: 'CAPACITY',
	AGGREGATE_CORRUPT: 'CORRUPT'
};

/**
 * @param {string} code
 * @param {string} message
 * @param {unknown} [cause]
 */
function storeError(code, message, cause) {
	const error = new Error('aggregate generation store: ' + message, cause === undefined ? undefined : { cause });
	/** @type {any} */ (error).code = code;
	return error;
}

/** Rethrow a script's error reply with its code, any other failure as it is. */
function scriptFailure(err) {
	const message = err && typeof err.message === 'string' ? err.message : '';
	for (const [prefix, code] of Object.entries(SCRIPT_ERRORS)) {
		if (message.includes(prefix)) return storeError(code, message.slice(message.indexOf(prefix) + prefix.length + 1), err);
	}
	return err;
}

/** A redirect or a transient Cluster state: the slot moved or is moving. */
function isRedirect(err) {
	const message = err && typeof err.message === 'string' ? err.message : '';
	return /^(MOVED|ASK|TRYAGAIN|CLUSTERDOWN)\b/.test(message);
}

/** Refresh a Cluster client's slot map; wait briefly first for a slot still moving. */
async function refreshSlots(cluster, err) {
	if (!/^MOVED\b/.test(err.message)) await new Promise((resolve) => setTimer(resolve, 100));
	if (typeof cluster.refreshSlotsCache === 'function') {
		await new Promise((resolve) => cluster.refreshSlotsCache(() => resolve()));
	}
}

/**
 * @typedef {Object} AggregateGenerationStoreOptions
 * @property {string} namespace - The store namespace: 1-128 ASCII letters,
 *   digits, underscores or hyphens. Every worker uses the same one.
 * @property {number} [maxTopics=100000] - Topics the namespace keeps a mark for.
 *   Advancing a new topic past it is refused; existing marks are never evicted.
 * @property {'replicated'} [durability] - Run every operation on a connection of
 *   its own to the namespace's master and confirm it with
 *   `WAIT minReplicas replicationTimeoutMs`; throw when fewer replicas
 *   acknowledged it.
 * @property {number} [minReplicas=1] - Replicas that must acknowledge a write
 *   under `durability: 'replicated'`.
 * @property {number} [replicationTimeoutMs=1000] - The WAIT timeout, at least 1.
 */

const validateOptions = defineOptions({
	factory: 'createAggregateGenerationStore',
	label: 'aggregate generation store',
	types: 'AggregateGenerationStoreOptions in redis/aggregate-generations.d.ts'
}, {
	namespace: option.known,
	maxTopics: option.positiveInteger,
	durability: option.known,
	minReplicas: option.positiveInteger,
	replicationTimeoutMs: option.positiveInteger
});

/**
 * Create a Redis-backed `AggregateGenerationStore`.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {AggregateGenerationStoreOptions} options
 */
export function createAggregateGenerationStore(client, options) {
	options = validateOptions(options ?? {});
	const namespace = options.namespace;
	if (typeof namespace !== 'string' || !NAMESPACE_PATTERN.test(namespace)) {
		throw new Error('aggregate generation store: namespace must be 1-128 ASCII letters, digits, underscores or hyphens, got ' + JSON.stringify(namespace));
	}
	const maxTopics = options.maxTopics ?? DEFAULT_MAX_TOPICS;
	if (options.durability !== undefined && options.durability !== 'replicated') {
		throw new Error(`aggregate generation store: durability must be 'replicated' or undefined, got ${options.durability}`);
	}
	const replicated = options.durability === 'replicated';
	const minReplicas = options.minReplicas ?? 1;
	const replicationTimeoutMs = options.replicationTimeoutMs ?? 1000;

	const redis = client.redis;
	const counterKey = client.key('aggregate-generation:{' + namespace + '}:counter');
	const marksKey = client.key('aggregate-generation:{' + namespace + '}:marks');
	const onCluster = isCluster(redis);
	const outerPrefix = typeof redis.options?.keyPrefix === 'string' ? redis.options.keyPrefix : '';
	const slot = keySlot(outerPrefix + counterKey);
	// A prefix whose first `{` opens an empty or unclosed tag hashes each key
	// whole, so the two keys land on different slots.
	if (onCluster && slot !== keySlot(outerPrefix + marksKey)) {
		throw new Error('aggregate generation store: the key prefix contains an empty or unmatched hash tag, which splits the namespace across Cluster slots; use a prefix without braces or with a complete, non-empty {tag}');
	}
	// Cluster node connections take their command deadline from the Cluster's
	// node options, which the store cannot change; a deadline no longer than
	// the WAIT timeout would cut every confirmation short.
	const nodeTimeout = onCluster ? redis.options?.redisOptions?.commandTimeout : undefined;
	if (replicated && typeof nodeTimeout === 'number' && nodeTimeout <= replicationTimeoutMs) {
		throw new Error(`aggregate generation store: replicationTimeoutMs (${replicationTimeoutMs}) must be shorter than the Cluster node commandTimeout (${nodeTimeout})`);
	}
	const replicatedFlag = replicated ? '1' : '0';

	/** @param {string} sequence */
	const token = (sequence) => Object.freeze({ namespace, sequence });

	/** @param {unknown} topic */
	function checkTopic(topic) {
		if (typeof topic !== 'string' || topic.length === 0 || topic.length > MAX_TOPIC_LENGTH) {
			throw new TypeError('aggregate generation store: topic must be a non-empty string of at most ' + MAX_TOPIC_LENGTH + ' characters');
		}
	}

	// Under `replicated` every operation is one pipeline on the store's own
	// client: the script, then WAIT. The pipeline carries the namespace key, so
	// the client sends both to the key's master over one connection and WAIT
	// counts exactly that write. A redirect refreshes the slot map and retries
	// once. A WAIT holds up only this store's connection, and on a standalone
	// server its command deadline leaves room for the WAIT timeout.
	/** @type {any} */
	let own = null;
	let connectionFailing = false;

	function ownConnection() {
		if (own === null || own.status === 'end') {
			const conn = client.duplicate({ commandTimeout: replicationTimeoutMs + 5000 });
			conn.on('error', (error) => {
				if (connectionFailing) return;
				connectionFailing = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.AGGREGATE_GENERATION_CONNECTION, { error });
			});
			conn.on('ready', () => { connectionFailing = false; });
			own = conn;
		}
		return own;
	}

	/**
	 * Run one store script. Under `replicated`, with WAIT behind it in one
	 * pipeline, and refuse a write fewer than `minReplicas` replicas confirmed.
	 * @param {string} script
	 * @param {string[]} keys
	 * @param {Array<string | number>} args
	 * @param {(reply: any) => boolean} wrote
	 */
	async function run(script, keys, args, wrote) {
		if (!replicated) {
			try {
				return await evalCached(redis, script, keys.length, ...keys, ...args);
			} catch (err) {
				throw scriptFailure(err);
			}
		}
		const conn = ownConnection();
		for (let attempt = 0; ; attempt++) {
			// A plain EVAL, not the cached EVALSHA: the client resends a script
			// that answered NOSCRIPT outside the pipeline, after the WAIT.
			const results = await conn.pipeline().eval(script, keys.length, ...keys, ...args).wait(minReplicas, replicationTimeoutMs).exec();
			const [scriptError, reply] = results[0];
			if (scriptError) {
				// A Cluster client follows no redirect inside a pipeline and does
				// not refresh its slot map on its own: refresh it and retry once.
				if (attempt === 0 && onCluster && isRedirect(scriptError)) {
					await refreshSlots(conn, scriptError);
					continue;
				}
				throw scriptFailure(scriptError);
			}
			if (wrote(reply)) {
				const [waitError, acknowledged] = results[1];
				if (waitError) throw waitError;
				if (Number(acknowledged) < minReplicas) {
					throw storeError('REPLICATION', `the write reached ${acknowledged} of ${minReplicas} replicas within ${replicationTimeoutMs} ms`);
				}
			}
			return reply;
		}
	}

	return {
		/** The store namespace every token carries. */
		namespace,

		/**
		 * Durably allocate the next erasure identity: the last sequence plus
		 * one, starting at 1, never reused while the stored counter survives.
		 * Refuses at 2^128-1. A reply lost on the way leaves a gap; that
		 * sequence is never handed out again.
		 * @returns {Promise<{ namespace: string, sequence: string }>}
		 */
		async issueErasure() {
			const reply = await run(ISSUE_SCRIPT, [counterKey], [MAX_SEQUENCE], () => true);
			return token(String(reply));
		},

		/**
		 * Read a topic's high-water mark from the master, sequence "0" for a
		 * topic never reset.
		 * @param {string} topic
		 * @returns {Promise<{ namespace: string, sequence: string }>}
		 */
		async readGeneration(topic) {
			checkTopic(topic);
			const mark = String(await run(READ_SCRIPT, [marksKey], [MAX_SEQUENCE, topic, replicatedFlag], (m) => String(m) !== '0'));
			return token(mark);
		},

		/**
		 * Validate that `erasure` was issued by this namespace and atomically
		 * persist max(mark, erasure.sequence) for the topic. Returns the topic's
		 * committed mark, also for a duplicate or older token, which change
		 * nothing. Refuses an invalid, foreign or unissued token, and a new topic
		 * once the namespace holds `maxTopics` marks.
		 * @param {string} topic
		 * @param {{ namespace: string, sequence: string }} erasure
		 * @returns {Promise<{ namespace: string, sequence: string }>}
		 */
		async advanceGeneration(topic, erasure) {
			checkTopic(topic);
			if (erasure === null || typeof erasure !== 'object') throw storeError('INVALID', 'the erasure token must be an object');
			const { namespace: tokenNamespace, sequence } = erasure;
			if (tokenNamespace !== namespace) throw storeError('NAMESPACE', 'the erasure token belongs to another namespace');
			if (typeof sequence !== 'string' || !SEQUENCE_PATTERN.test(sequence) || sequence === '0'
				|| (sequence.length === MAX_SEQUENCE.length && sequence > MAX_SEQUENCE)) {
				throw storeError('INVALID', 'the erasure sequence must be a canonical decimal between 1 and 2^128-1');
			}
			const reply = await run(ADVANCE_SCRIPT, [counterKey, marksKey], [MAX_SEQUENCE, topic, sequence, maxTopics, replicatedFlag],
				(r) => Number(r[1]) === 1);
			return token(String(reply[0]));
		}
	};
}
