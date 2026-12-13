/**
 * Cluster-shared delivery controls for svelte-realtime's outbound webhooks: a
 * first-attempt admission gate, a retry budget and an endpoint-ejection circuit
 * breaker backed by Redis, so a fleet of instances shares one allowance per
 * destination, one retry budget per endpoint and one view of a failing
 * endpoint instead of each deciding in isolation.
 *
 * Each takes the options and has the members of the adapter's in-process
 * control of the same name (`createWebhookAdmission` / `createRetryBudget` /
 * `createWebhookBreaker` from `svelte-adapter-uws/plugins/webhooks`), with the
 * fleet in place of the instance wherever the state lives in Redis, and
 * answers asynchronously where the adapter's answers at once.
 * svelte-realtime forwards all three controls.
 *
 *   import { configureWebhooks } from 'svelte-realtime/server';
 *   import { createWebhookAdmission, createRetryBudget, createWebhookBreaker } from 'svelte-adapter-uws-extensions/redis/webhook-controls';
 *   configureWebhooks({
 *     admission: createWebhookAdmission(redisClient),
 *     budget: createRetryBudget(redisClient),
 *     breaker: createWebhookBreaker(redisClient)
 *   });
 *
 * For direct calls, the adapter takes the gate as `hooks.admission`:
 *
 *   deliverWebhook(config, topic, event, data, { admission: createWebhookAdmission(redisClient), key });
 *
 * The budget and the breaker are keyed
 * by the webhook registration id so each endpoint's state is isolated; the
 * admission gate is keyed by the destination address the delivery pinned.
 *
 * @module svelte-adapter-uws-extensions/redis/webhook-controls
 */

import { needsClusterTag } from '../shared/cluster.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { withBreaker } from '../shared/breaker.js';
import { brandedInstance } from '../shared/errors.js';
import { evalCached } from '../shared/eval-cached.js';
import { monotonicNow } from '../shared/runtime.js';
import { scanAndUnlink } from '../shared/redis-scan.js';
import { defineOptions, option } from '../shared/options.js';

/** The adapter's default for every control's `maxKeys`. */
const MAX_KEYS_DEFAULT = 1024;

/**
 * How long the shared failure count outlives the latest failure, unless
 * `resetMs` is longer. The adapter's count never expires: failures count toward
 * the threshold until a success clears them. A key in Redis needs an expiry, or
 * an endpoint that stops failing and is never delivered to again keeps its
 * count forever; a day keeps failures up to a day apart consecutive, and the
 * count does not depend on how short `resetMs` is.
 */
const FAILURE_RETENTION_MS = 24 * 60 * 60 * 1000;

/**
 * How long a reclaim pass of the breaker's table that freed nothing waits
 * before running again, as on the adapter.
 */
const SWEEP_RETRY_MS = 1000;

/** Shared release function for a healthy circuit. */
const NOOP = () => {};

/**
 * An option these controls no longer take, refused at construction with what
 * replaces it. A delivery control is a safety limit, so a configuration that
 * names one must not run on the generic unknown-option warning.
 *
 * @param {string} message
 */
const removed = (message) => () => {
	throw new Error(message);
};

const CIRCUIT_OPEN_BRAND = Symbol.for('lantean.error.webhook-circuit-open.v1');

/**
 * Thrown by a cluster breaker's `guard` when an endpoint's circuit is open.
 * Mirrors the adapter's error code (`WEBHOOK_CIRCUIT_OPEN`) so a consumer sees
 * the same contract whether the in-process or the cluster breaker is wired. The
 * class is defined locally to keep this module free of an adapter runtime import,
 * and the shared brand lets `instanceof` match across both packages.
 */
export class WebhookCircuitOpenError extends Error {
	constructor() {
		super('outbound webhook: endpoint circuit open');
		this.name = 'WebhookCircuitOpenError';
		/** @type {'WEBHOOK_CIRCUIT_OPEN'} */
		this.code = 'WEBHOOK_CIRCUIT_OPEN';
		Object.defineProperty(this, CIRCUIT_OPEN_BRAND, { value: true });
	}

	/** @param {unknown} value */
	static [Symbol.hasInstance](value) {
		return brandedInstance(this, WebhookCircuitOpenError, CIRCUIT_OPEN_BRAND, value);
	}
}

// One hash and one sorted set hold every key of a gate (a destination) or of a
// retry budget (an endpoint), under one hash tag so both live in one Cluster
// slot and a script can read them together. The hash maps a key to
// `<tokens> <refilledAtMs>`; the sorted set scores it by the millisecond its
// bucket is full again (`+inf` without a refill). A bucket that is full holds
// nothing down, so it is the one entry a new key may replace at the `maxKeys`
// cap. Named-only buckets may expire as a whole once full. An unnamed bucket
// keeps its slot until reset() clears the control.
//
// KEYS[1] = tokens hash, KEYS[2] = full-at sorted set
// ARGV[1] = capacity, ARGV[2] = refillPerSec, ARGV[3] = maxKeys,
// ARGV[4] = key expiry in ms (0 = none), ARGV[5] = the bucket's key
// Returns 1 when a token was taken, 0 when none was left.
const ADMISSION_TAKE_SCRIPT = `
-- WEBHOOK_ADMISSION_TAKE_V1
pcall(redis.replicate_commands)
local tokensKey = KEYS[1]
local fullKey = KEYS[2]
local capacity = tonumber(ARGV[1])
local refillPerSec = tonumber(ARGV[2])
local maxKeys = tonumber(ARGV[3])
local ttlMs = tonumber(ARGV[4])
local destination = ARGV[5]
if capacity == nil or refillPerSec == nil or maxKeys == nil or ttlMs == nil or destination == nil then
  return redis.error_reply('WEBHOOK_ADMISSION_TAKE: capacity/refillPerSec/maxKeys/ttlMs must be numeric')
end

local rtime = redis.call('TIME')
local now = tonumber(rtime[1]) * 1000 + math.floor(tonumber(rtime[2]) / 1000)

local tokens = nil
local ts = nil
local raw = redis.call('HGET', tokensKey, destination)
if raw then
  local sep = string.find(raw, ' ', 1, true)
  if sep then
    tokens = tonumber(string.sub(raw, 1, sep - 1))
    ts = tonumber(string.sub(raw, sep + 1))
  end
end

if tokens == nil or ts == nil then
  if capacity < 1 then return 0 end
  -- A destination with no bucket needs a slot. At the cap it takes the slot
  -- of a destination whose bucket has refilled to full, and is refused when
  -- every tracked destination is still spending. The '' slot is the caller's
  -- global one: it is neither capped nor given away.
  if not raw and destination ~= '' and redis.call('ZCARD', fullKey) >= maxKeys then
    local full = redis.call('ZRANGEBYSCORE', fullKey, '-inf', now, 'LIMIT', 0, 2)
    local victim = nil
    for i = 1, #full do
      if full[i] ~= '' then
        victim = full[i]
        break
      end
    end
    if victim == nil then
      return 0
    end
    redis.call('ZREM', fullKey, victim)
    redis.call('HDEL', tokensKey, victim)
  end
  tokens = capacity
  ts = now
elseif now > ts then
  tokens = tokens + (now - ts) / 1000 * refillPerSec
  ts = now
end
if tokens > capacity then
  tokens = capacity
end

if tokens < 1 then return 0 end
tokens = tokens - 1

redis.call('HSET', tokensKey, destination, string.format('%.17g', tokens) .. ' ' .. string.format('%.17g', ts))
if tokens >= capacity then
  redis.call('ZADD', fullKey, string.format('%.17g', ts), destination)
elseif refillPerSec > 0 then
  redis.call('ZADD', fullKey, string.format('%.17g', ts + (capacity - tokens) / refillPerSec * 1000), destination)
else
  redis.call('ZADD', fullKey, '+inf', destination)
end
if ttlMs > 0 and destination ~= '' and redis.call('HEXISTS', tokensKey, '') == 0 then
  redis.call('PEXPIRE', tokensKey, ARGV[4])
  redis.call('PEXPIRE', fullKey, ARGV[4])
else
  redis.call('PERSIST', tokensKey)
  redis.call('PERSIST', fullKey)
end
return 1
`;

// Read-only: the tokens a destination holds now, as a decimal string so a
// fraction survives the reply. No bucket means nothing was spent.
//
// KEYS[1] = tokens hash
// ARGV[1] = capacity, ARGV[2] = refillPerSec, ARGV[3] = destination
const ADMISSION_TOKENS_SCRIPT = `
-- WEBHOOK_ADMISSION_TOKENS_V1
local capacity = tonumber(ARGV[1])
local refillPerSec = tonumber(ARGV[2])
if capacity == nil or refillPerSec == nil or ARGV[3] == nil then
  return redis.error_reply('WEBHOOK_ADMISSION_TOKENS: capacity/refillPerSec must be numeric')
end
local raw = redis.call('HGET', KEYS[1], ARGV[3])
local tokens = nil
local ts = nil
if raw then
  local sep = string.find(raw, ' ', 1, true)
  if sep then
    tokens = tonumber(string.sub(raw, 1, sep - 1))
    ts = tonumber(string.sub(raw, sep + 1))
  end
end
if tokens == nil or ts == nil then
  return string.format('%.17g', capacity)
end
local rtime = redis.call('TIME')
local now = tonumber(rtime[1]) * 1000 + math.floor(tonumber(rtime[2]) / 1000)
if now > ts then
  tokens = tokens + (now - ts) / 1000 * refillPerSec
end
if tokens > capacity then
  tokens = capacity
end
return string.format('%.17g', tokens)
`;

// Hand one destination its full allowance back, or every destination's.
// A named bucket can be reclaimed as soon as it is full. The unnamed bucket
// stays reserved, even when full.
//
// KEYS[1] = tokens hash, KEYS[2] = full-at sorted set
// ARGV[1] = '1' for every destination, '0' for the one in ARGV[2]; ARGV[3] = capacity
const ADMISSION_RESET_SCRIPT = `
-- WEBHOOK_ADMISSION_RESET_V1
if ARGV[1] == '1' then
  redis.call('DEL', KEYS[1], KEYS[2])
elseif ARGV[2] == '' then
  if redis.call('HEXISTS', KEYS[1], '') == 1 then
    redis.call('HSET', KEYS[1], '', ARGV[3] .. ' 0')
    redis.call('ZADD', KEYS[2], 0, '')
  end
else
  redis.call('HDEL', KEYS[1], ARGV[2])
  redis.call('ZREM', KEYS[2], ARGV[2])
end
return 1
`;

/** The adapter's token-bucket options, which the gate and the budget both take. */
const BUCKET_OPTIONS = {
	capacity: option.known,
	refillPerSec: option.known,
	maxKeys: option.known,
	breaker: option.collaborator
};

const validateWebhookAdmissionOptions = defineOptions({
	factory: 'createWebhookAdmission',
	label: 'redis webhook admission',
	types: 'RedisWebhookAdmissionOptions in redis/webhook-controls.d.ts'
}, BUCKET_OPTIONS);

const validateRetryBudgetOptions = defineOptions({
	factory: 'createRetryBudget',
	label: 'redis retry budget',
	types: 'RedisRetryBudgetOptions in redis/webhook-controls.d.ts'
}, {
	...BUCKET_OPTIONS,
	intervalMs: removed(
		'redis retry budget: intervalMs was removed. The budget refills continuously, as the adapter\'s ' +
		'createRetryBudget does: pass refillPerSec: capacity * 1000 / intervalMs for the same rate'
	)
});

// The optional key is a string in all three controls. Never merge an
// out-of-contract value with another endpoint by coercing it.
function keyOf(key) {
	if (!key) return ''; // The adapter routes every falsy key to the default slot.
	if (typeof key !== 'string') throw new TypeError('webhook control key must be a string');
	return key;
}

/**
 * One token bucket per key, shared by the fleet, as the adapter builds both its
 * admission gate and its retry budget from one bucket: `take(key)` consumes one
 * token and resolves to whether it had one, and tokens refill continuously at
 * `refillPerSec` up to `capacity`, on the Redis server's clock.
 *
 * `maxKeys` bounds how many keys hold an allowance down at once, for the whole
 * fleet rather than per instance: at the cap a new key takes the slot of one
 * whose bucket has refilled to full, and is refused when every tracked key is
 * still spending. That is the adapter's rule, and it is what makes
 * `maxKeys * capacity` a bound on the burst and `maxKeys * refillPerSec` on the
 * sustained rate: churning keys never hands a drained bucket back. Keys that
 * keep spending can hold every slot, and a new key is then refused until one
 * of them refills. Redis checks the next refill by score on each miss. The
 * adapter backs off after an unsuccessful scan of its in-memory table.
 *
 * Every control on one client key prefix and `base` shares one state, so give
 * them the same options. With `refillPerSec: 0` an allowance never returns by
 * itself and the keys carry no expiry; `reset` hands it back.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {string} label - prefixes the option refusals, as the adapter's do
 * @param {{ capacity?: number, refillPerSec?: number, maxKeys?: number, breaker?: object }} options
 * @param {string} base - the key both Redis keys extend; carries the hash tag
 */
function createSharedBuckets(client, label, options, base) {
	keepClientCommandDataOutOfErrors(client);
	const capacity = options.capacity ?? 100;
	const refillPerSec = options.refillPerSec ?? 10;
	const maxKeys = options.maxKeys ?? MAX_KEYS_DEFAULT;
	if (!Number.isFinite(capacity) || capacity <= 0) {
		throw new Error(label + ': capacity must be a positive number');
	}
	if (!Number.isFinite(refillPerSec) || refillPerSec < 0) {
		throw new Error(label + ': refillPerSec must be a non-negative number');
	}
	if (!Number.isInteger(maxKeys) || maxKeys < 1) {
		throw new Error(label + ': maxKeys must be a positive integer');
	}
	needsClusterTag(client);
	const redis = client.redis;
	const b = options.breaker;
	const tokensKey = client.key(base + ':tokens');
	const fullKey = client.key(base + ':full');
	// An empty bucket is full again after capacity / refillPerSec seconds, so
	// that long after the last take a named-only table can expire.
	// A span Redis cannot take as an expiry is left without one.
	const refillMs = refillPerSec > 0 ? Math.ceil(capacity / refillPerSec * 1000) : 0;
	const ttlMs = Number.isSafeInteger(refillMs) ? refillMs : 0;

	return {
		async take(key) {
			const k = keyOf(key);
			const res = await withBreaker(b, () => evalCached(
				redis, ADMISSION_TAKE_SCRIPT, 2, tokensKey, fullKey,
				capacity, refillPerSec, maxKeys, ttlMs, k
			));
			return Number(res) === 1;
		},

		async tokensFor(key) {
			const k = keyOf(key);
			const res = await withBreaker(b, () => evalCached(
				redis, ADMISSION_TOKENS_SCRIPT, 1, tokensKey,
				capacity, refillPerSec, k
			));
			return Number(res);
		},

		async reset(key) {
			const all = key === undefined;
			const k = keyOf(key);
			await withBreaker(b, () => evalCached(
				redis, ADMISSION_RESET_SCRIPT, 2, tokensKey, fullKey,
				all ? '1' : '0', k, capacity
			));
		}
	};
}

/**
 * Create a Redis-backed first-attempt admission gate: one token bucket per
 * destination, shared across the fleet, with the options and members of the
 * adapter's `createWebhookAdmission`. The delivery path passes
 * `<address>:<port>` for every address it pinned the socket to, as it does to
 * the adapter's gate.
 *
 * A Redis error rejects `take`. The adapter's delivery admits on a rejected
 * `take` (a shared gate having a bad minute must not become an outbound
 * outage), so a store outage fails open at the delivery layer; only a `false`
 * refuses.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {{ capacity?: number, refillPerSec?: number, maxKeys?: number, breaker?: object }} [options]
 */
export function createWebhookAdmission(client, options = {}) {
	options = validateWebhookAdmissionOptions(options ?? {});
	return createSharedBuckets(client, 'redis webhook admission', options, 'whadmission:{gate}');
}

/**
 * Create a Redis-backed retry budget: one token bucket per endpoint (keyed by
 * the webhook registration id), shared across the fleet, with the options and
 * members of the adapter's `createRetryBudget`. It caps retry amplification: a
 * storm of failing deliveries to one endpoint cannot launch unbounded retry
 * work anywhere in the fleet.
 *
 * A Redis error rejects `take`, and the adapter's delivery retries on a
 * rejected `take`, so a store outage fails open there as well.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {{ capacity?: number, refillPerSec?: number, maxKeys?: number, breaker?: object }} [options]
 */
export function createRetryBudget(client, options = {}) {
	options = validateRetryBudgetOptions(options ?? {});
	return createSharedBuckets(client, 'redis retry budget', options, 'whbudget:{budget}');
}

const validateWebhookBreakerOptions = defineOptions({
	factory: 'createWebhookBreaker',
	label: 'redis webhook breaker',
	types: 'RedisWebhookBreakerOptions in redis/webhook-controls.d.ts'
}, {
	failureThreshold: option.known,
	resetMs: option.known,
	maxKeys: option.known,
	probeConcurrency: removed(
		'redis webhook breaker: probeConcurrency was removed. The breaker admits one half-open probe per ' +
		'reset window, as the adapter\'s createWebhookBreaker does'
	),
	breaker: option.collaborator
});

/**
 * Create a Redis-backed endpoint-ejection breaker shared across the fleet, with
 * the options and members of the adapter's `createWebhookBreaker`. Failures
 * increment a shared per-endpoint count; when the count across the fleet
 * reaches `failureThreshold` the endpoint's circuit opens and deliveries
 * fast-fail (`guard` throws). After `resetMs` the next `guard` lets one
 * half-open probe through: its success closes the circuit, its failure re-opens
 * it and restarts the window. If the probe ends without a verdict, calling the
 * release function returned by `guard` lets the next delivery probe at once.
 *
 * `guard` is SYNCHRONOUS (the delivery path calls it inline), so it reads this
 * instance's view of the circuits, which each `failure` round trip refreshes
 * from the shared count: an instance learns an endpoint is ejected on its next
 * `failure()`, and with leader-gated fan-out (one instance delivers) that view
 * is authoritative. `failure` and `success` return a promise that never rejects
 * (a backend blip degrades to no ejection, never a broken delivery path);
 * `reset` rejects on a Redis error.
 *
 * The shared count is cleared by a success and expires `max(resetMs, 24 h)`
 * after the latest failure; the adapter's count never expires, so failures
 * more than a day apart count here as a new run. `maxKeys` bounds the keys
 * this instance tracks, with the adapter's rule: at the cap a new key takes
 * the slot of one with no failure since its last success, and when there is
 * none it goes untracked and is never ejected on this instance, rather than an
 * ejected endpoint being dropped. An untracked key's failures still count
 * toward the shared count another instance may act on.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {{ failureThreshold?: number, resetMs?: number, maxKeys?: number, breaker?: object }} [options]
 */
export function createWebhookBreaker(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateWebhookBreakerOptions(options ?? {});
	const failureThreshold = options.failureThreshold ?? 5;
	const resetMs = options.resetMs ?? 30000;
	const maxKeys = options.maxKeys ?? MAX_KEYS_DEFAULT;
	if (!Number.isInteger(failureThreshold) || failureThreshold < 1) {
		throw new Error('redis webhook breaker: failureThreshold must be a positive integer');
	}
	if (!Number.isFinite(resetMs) || resetMs < 0) {
		throw new Error('redis webhook breaker: resetMs must be a non-negative number');
	}
	if (!Number.isInteger(maxKeys) || maxKeys < 1) {
		throw new Error('redis webhook breaker: maxKeys must be a positive integer');
	}
	// PEXPIRE takes a whole number of milliseconds within the integer range.
	const failureTtlMs = Math.max(Math.min(Math.ceil(resetMs), Number.MAX_SAFE_INTEGER), FAILURE_RETENTION_MS);
	const redis = client.redis;
	const b = options.breaker;

	/**
	 * This instance's circuits, kept exactly as the adapter keeps its own
	 * (svelte-adapter-uws src/plugins/webhooks/controls.js, createWebhookBreaker):
	 * `state`, whether the key has failed since its last success (`failing`,
	 * the adapter's `failures > 0`), and when the circuit opened. `guard`,
	 * `success` and `failure` create an entry for a key they have not seen; at
	 * `maxKeys` entries a new key reclaims only entries that hold no failure
	 * record, and when none can be reclaimed it gets a detached healthy state:
	 * it goes untracked here and is never ejected here, instead of an ejected
	 * endpoint being let back in. The '' slot of a caller that names no key is
	 * never refused. What differs from the adapter is only when a circuit opens:
	 * on the count the whole fleet shares, read back by each `failure`.
	 *
	 * @type {Map<string, { state: 'healthy' | 'broken' | 'probing', failing: boolean, openedAt: number, cleared: number, activeProbe: (() => void) | undefined }>}
	 */
	const states = new Map();
	let sweepBlockedUntil = 0;
	const failKey = (k) => client.key('whbreaker:fail:' + k);

	/** An entry that is healthy with no failure since its last success is one a fresh key starts as. */
	function holdsFailureRecord(s) {
		return s.state !== 'healthy' || s.failing;
	}

	function stateFor(k) {
		let s = states.get(k);
		if (s) return s;
		s = { state: 'healthy', failing: false, openedAt: 0, cleared: 0, activeProbe: undefined };
		if (k !== '' && states.size >= maxKeys) {
			const nowMs = monotonicNow();
			let freed = 0;
			if (nowMs >= sweepBlockedUntil) {
				for (const [key, entry] of states) {
					if (key !== '' && !holdsFailureRecord(entry)) { states.delete(key); freed++; }
				}
				if (freed === 0) sweepBlockedUntil = nowMs + SWEEP_RETRY_MS;
			}
			if (freed === 0) return s;
		}
		states.set(k, s);
		return s;
	}

	/** Back to the state a fresh key starts in; a failure already in flight no longer opens it. */
	function clear(s) {
		s.state = 'healthy';
		s.failing = false;
		s.openedAt = 0;
		s.cleared++;
		s.activeProbe = undefined;
	}

	return {
		/**
		 * The key's circuit, for tests and observability. Reads only: a key with
		 * no entry has recorded no failure and is healthy.
		 */
		stateOf(key) {
			const s = states.get(keyOf(key));
			return s === undefined ? 'healthy' : s.state;
		},

		guard(key) {
			const k = keyOf(key);
			const s = stateFor(k);
			if (s.state === 'healthy') return NOOP;
			if (s.state === 'broken' && monotonicNow() - s.openedAt >= resetMs) {
				// A release owns only the current probe of this slot. A verdict or
				// reset clears that ownership before any Redis round trip.
				const release = () => {
					if (states.get(k) !== s || s.activeProbe !== release) return;
					s.activeProbe = undefined;
					s.state = 'broken';
				};
				s.state = 'probing';
				s.activeProbe = release;
				return release;
			}
			throw new WebhookCircuitOpenError();
		},

		success(key) {
			const k = keyOf(key);
			clear(stateFor(k)); // healthy here at once; guard sees it now
			return withBreaker(b, () => redis.del(failKey(k))).then(() => {}, () => {});
		},

		failure(_err, key) {
			const k = keyOf(key);
			const s = stateFor(k);
			if (s.state === 'probing') {
				// The half-open probe failed: re-open and restart the reset window.
				s.activeProbe = undefined;
				s.state = 'broken';
				s.openedAt = monotonicNow();
			}
			s.failing = true;
			const cleared = s.cleared;
			const counter = failKey(k);
			return withBreaker(b, async () => {
				const [[incrError, count], [expiryError]] = await redis.multi()
					.incr(counter).pexpire(counter, failureTtlMs).exec();
				if (incrError) throw incrError;
				if (expiryError) throw expiryError;
				return count;
			}).then((count) => {
				// A success or reset during the request clears this failure locally.
				if (s.state === 'healthy' && s.cleared === cleared && Number(count) >= failureThreshold) {
					s.state = 'broken';
					s.openedAt = monotonicNow();
				}
			}, () => {});
		},

		async reset(key) {
			// Slots just became reclaimable, so let the next miss look again.
			sweepBlockedUntil = 0;
			if (key === undefined) {
				for (const s of states.values()) clear(s);
				states.clear();
				const prefix = client.key('whbreaker:fail:').replace(/[\\*?[\]]/g, '\\$&');
				await withBreaker(b, () => scanAndUnlink(redis, prefix + '*'));
				return;
			}
			const k = keyOf(key);
			const s = states.get(k);
			if (s !== undefined) clear(s);
			await withBreaker(b, () => redis.del(failKey(k)));
		}
	};
}
