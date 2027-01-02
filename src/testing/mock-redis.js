import { createHash } from 'node:crypto';
import { createMockLua } from './_mock-lua.js';
import { wallEpoch, randomU32, setTimer } from '../shared/runtime.js';
import { keySlot } from '../shared/cluster.js';
import { FOLLOWS_WRITES } from '../shared/script-write.js';
import { createRedisFaultController, isRedisDisconnectError } from './_store-faults.js';

/**
 * The matcher SCAN MATCH, KEYS and PSUBSCRIBE all run through in Redis,
 * ported operation-for-operation from `stringmatchlen()` in `util.c` rather
 * than translated into a JS regular expression.
 *
 * The translation approach was wrong in three ways that a glob-shaped test
 * reaches, all verified against a live server. A reversed range (`[c-a]`)
 * makes the regex constructor THROW `Range out of order in character
 * class`, turning a scan into a hard error, where Redis silently swaps the
 * endpoints and matches. A leading `]` (`[]abc]`) is a literal member in
 * most glob dialects but not this one: Redis breaks out of the class
 * immediately, leaving it empty so nothing matches, and reading it as a
 * member made the double LOOSER than production. And `[a-]` is a range from
 * `a` to `]` with the endpoints swapped - matching `]^_`a` - not the two
 * members `a` and `-`. The regex form also backtracked catastrophically:
 * `*a*a*...*b` took 148 s where this form returns immediately, because the
 * `skipLonger` flag below is what stops a failed tail re-running for every
 * earlier `*` position.
 *
 * Fidelity here is needed. A double that matches loosely lets a
 * tenant-isolation or purge-completeness test pass against semantics
 * production does not have, and reports the bug as fixed.
 *
 * `plen` is carried alongside `pi` rather than derived, because the port
 * depends on the C original's habit of reading one past the pattern - where
 * C sees its NUL terminator, this sees `undefined`, and the length is what
 * distinguishes "the byte is `]`" from "there is no byte".
 *
 * @param {string} p pattern
 * @param {number} pi index into the pattern
 * @param {number} plen pattern bytes remaining from `pi`
 * @param {string} s subject
 * @param {number} si index into the subject
 * @param {number} slen subject bytes remaining from `si`
 * @param {{ skipLonger: boolean }} state shared across the recursion
 * @returns {boolean}
 */
function matchLen(p, pi, plen, s, si, slen, state) {
	while (plen && slen) {
		switch (p[pi]) {
			case '*':
				while (plen && p[pi + 1] === '*') { pi++; plen--; }
				if (plen === 1) return true; // trailing '*' matches the rest
				while (slen) {
					if (matchLen(p, pi + 1, plen - 1, s, si, slen, state)) return true;
					if (state.skipLonger) return false;
					si++; slen--;
				}
				// The tail matched at NO offset in what is left of the subject.
				// Any earlier '*' could only try a later offset, which is a
				// subset of what just failed, so the whole search can stop.
				state.skipLonger = true;
				return false;
			case '?':
				si++; slen--;
				break;
			case '[': {
				pi++; plen--;
				const negated = p[pi] === '^';
				if (negated) { pi++; plen--; }
				let match = false;
				for (;;) {
					if (p[pi] === '\\' && plen >= 2) {
						pi++; plen--;
						if (p[pi] === s[si]) match = true;
					} else if (p[pi] === ']') {
						break;
					} else if (plen === 0) {
						// Unterminated class: step back so the outer advance
						// lands past the end rather than one beyond it.
						pi--; plen++;
						break;
					} else if (plen >= 3 && p[pi + 1] === '-') {
						let start = p.charCodeAt(pi);
						let end = p.charCodeAt(pi + 2);
						if (start > end) { const t = start; start = end; end = t; }
						const c = s.charCodeAt(si);
						pi += 2; plen -= 2;
						if (c >= start && c <= end) match = true;
					} else if (p[pi] === s[si]) {
						match = true;
					}
					pi++; plen--;
				}
				if (negated) match = !match;
				if (!match) return false;
				si++; slen--;
				break;
			}
			case '\\':
				if (plen >= 2) { pi++; plen--; }
				// falls through - an escaped byte compares literally
			default:
				if (p[pi] !== s[si]) return false;
				si++; slen--;
				break;
		}
		pi++; plen--;
		if (slen === 0) {
			while (p[pi] === '*') { pi++; plen--; }
			break;
		}
	}
	return plen === 0 && slen === 0;
}

/**
 * Does `key` match a Redis glob `pattern`?
 * @param {string} pattern
 * @param {string} key
 * @returns {boolean}
 */
function globMatch(pattern, key) {
	const p = String(pattern);
	const s = String(key);
	return matchLen(p, 0, p.length, s, 0, s.length, { skipLonger: false });
}

const MIN_REDIS_INTEGER = -9223372036854775808n;
const MAX_REDIS_INTEGER = 9223372036854775807n;

function parseRedisInteger(text) {
	if (!/^(?:0|-?[1-9][0-9]{0,18})$/.test(text)) throw new Error('ERR value is not an integer or out of range');
	const integer = BigInt(text);
	if (integer < MIN_REDIS_INTEGER || integer > MAX_REDIS_INTEGER) throw new Error('ERR value is not an integer or out of range');
	return integer;
}

function incrementRedisInteger(previous, delta) {
	const next = parseRedisInteger(previous) + parseRedisInteger(delta);
	if (next < MIN_REDIS_INTEGER || next > MAX_REDIS_INTEGER) throw new Error('ERR increment or decrement would overflow');
	return next;
}

/**
 * In-memory mock that implements the subset of ioredis used by the extensions.
 * No real Redis connection needed.
 *
 * Clock determinism: every wall-clock read in this double goes through the
 * injectable runtime seam (`wallEpoch` from ../shared/runtime.js), never
 * `Date.now()`. Under the native default that returns the real wall clock; under
 * a seeded simulation harness that overrides `clock.wallEpoch` it returns the
 * virtual clock, so a replay advances field TTLs, stream ids, rate-limit
 * windows, and the TIME command in lockstep with the rest of the system. The
 * RNG used for TIME's sub-millisecond jitter routes through the same seam
 * (`randomU32`), so a seed reproduces it.
 *
 * @param {string} [keyPrefix]
 * @param {{ cluster?: boolean, nodeCount?: number, faultEngine?: any, commandFaults?: any, faultRng?: any }} [options] - When
 *   `cluster` is true the double models a multi-master cluster topology: a
 *   pipeline or transaction that spans more than one node's slots silently
 *   no-ops the off-node commands (the ioredis multi-slot hazard), so a
 *   cross-slot batch that would break in production is catchable in a unit test.
 *   `nodeCount` (default 3) sets how many masters the slot space is split across.
 *   `commandFaults` and `faultRng` enable deterministic command fault injection
 *   (READONLY, OOM, NOSCRIPT, DISCONNECT).
 */
export function mockRedisClient(keyPrefix = '', options = {}) {
	const clusterMode = options.cluster === true;
	const nodeCount = Number.isInteger(options.nodeCount) && options.nodeCount > 0
		? options.nodeCount
		: 3;
	// Optional seeded fault engine for cross-instance pub/sub delivery (a
	// simulation harness passes one). When set, each PUBLISH delivery to a
	// subscriber is drawn independently and deferred on the seam timer
	// (drop / delay / reorder / duplicate / corrupt). Absent (the default, and
	// every native / integration caller) => delivery stays synchronous and inline,
	// so existing behaviour is unchanged. The engine exposes `plan(payload) ->
	// [{ delayMs, payload }]` (the adapter's createFaultEngine shape).
	const relayFaultEngine = (options.faultEngine && typeof options.faultEngine.plan === 'function')
		? options.faultEngine
		: null;
	const store = new Map();       // key -> value (string)
	const stringExpiry = new Map(); // key -> expireAtMs (SET ... EX/PX/EXAT/PXAT)
	const collectionExpiry = new Map(); // key -> expireAtMs for hashes, sorted sets and streams
	class CollectionMap extends Map {
		get(key) { pruneExpiredCollection(key); return super.get(key); }
		has(key) { pruneExpiredCollection(key); return super.has(key); }
		set(key, value) { pruneExpiredCollection(key); return super.set(key, value); }
		delete(key) {
			const deleted = super.delete(key);
			if (deleted) collectionExpiry.delete(key);
			return deleted;
		}
	}
	const sortedSets = new CollectionMap();  // key -> [{score, member}]
	const hashes = new CollectionMap();      // key -> Map<field, value>
	const hashFieldExpiry = new Map(); // key -> Map<field, expireAtMs> (Redis 7.4+ HEXPIRE)
	const streams = new CollectionMap();     // key -> [{id, fields: [[k, v], ...]}]
	// A stream's last-id is retained independently of its entries: XDEL removes
	// entries but does NOT rewind it, so re-adding a deleted id still fails on
	// real Redis. Deriving it from the tail entry instead would let a purge
	// followed by a re-publish silently reuse an id production refuses.
	const streamLastIds = new Map(); // key -> last id ever added
	const pubsubHandlers = [];     // {channel, handler}
	const functionLibraries = new Map(); // libname -> code
	const luaLibraries = new Map();
	let interpreter;
	let scriptNotifications;

	function runAtomic(invoke) {
		const pending = [];
		scriptNotifications = pending;
		try { return invoke(); }
		finally {
			scriptNotifications = undefined;
			// Redis makes a script's writes visible before subscribers can send
			// a command in response, even if a later statement in the script fails.
			for (const deliver of pending) {
				try { deliver(); } catch { /* a subscriber cannot fail the publisher */ }
			}
		}
	}
	const registeredFunctions = new Map(); // funcName -> (keys, args) => unknown
	const evalShapedCommands = new Set(); // defineCommand names: (numKeys, ...keys, ...argv)
	const faultController = createRedisFaultController(
		options.commandFaults,
		options.faultRng,
		(cmd) => evalShapedCommands.has(cmd)
	);
	const scriptDigests = new Map(); // script -> SHA1, the server script cache EVAL fills
	const scriptsByDigest = new Map(); // SHA1 -> script, what EVALSHA runs

	function cacheScript(script) {
		let sha = scriptDigests.get(script);
		if (sha === undefined) {
			sha = createHash('sha1').update(script).digest('hex');
			scriptDigests.set(script, sha);
			scriptsByDigest.set(sha, script);
		}
		return sha;
	}

	// The server clock for this double. Reads the EXACT wall-clock seam
	// (`wallEpoch`), not the ~1Hz-cached `now()`: a Redis server's clock is
	// precise, and the integration-tier callers (the clock-skew sampler) compare
	// against the same exact seam, so a coarse cached read would inject phantom
	// drift. Under the native default `wallEpoch()` is the real wall clock; under
	// a seeded simulation harness that overrides `clock.wallEpoch` it is the
	// virtual clock. Every wall-clock-dependent path in the double (field TTL
	// pruning, HEXPIRE/HTTL, XADD stream ids, the TIME command, and Lua scripts) reads through here, so they all advance in lockstep with
	// the rest of the system under replay.
	function serverNowMs() {
		return wallEpoch();
	}

	// Redis TIME reply for the current server clock: [unixSeconds, microseconds]
	// as strings, exactly the shape real Redis (and ioredis) return. The eval
	// path that needs a clock-skew-safe timestamp recombines it the same way the
	// real Lua does (`tonumber(t[1]) * 1000 + floor(tonumber(t[2]) / 1000)`),
	// which round-trips back to serverNowMs() at millisecond resolution.
	//
	// Real Redis TIME has microsecond resolution; the seam clock here is only
	// millisecond-resolution, so the sub-millisecond micros are filled from the
	// injectable RNG seam (`randomU32`). Two reads inside the same virtual
	// millisecond therefore differ in their sub-ms micros yet reproduce exactly
	// under a fixed seed. The jitter is bounded to [0, 999] micros so it can
	// never round up into the millisecond component the recombination keeps.
	function timeReply() {
		const ms = serverNowMs();
		const seconds = Math.floor(ms / 1000);
		const subMs = randomU32() % 1000;
		const micros = (ms % 1000) * 1000 + subMs;
		return [String(seconds), String(micros)];
	}

	// Cluster topology model. Real Redis Cluster assigns the 16384 hash slots as
	// contiguous ranges across the masters, so a key's owning node is a pure
	// function of its slot. We split the slot space into `nodeCount` equal
	// contiguous ranges - any slot->node function works for modeling the hazard
	// as long as same-slot keys always land on the same node, which contiguous
	// ranges guarantee. The exact range boundaries are topology-dependent in a
	// real cluster, but the property the hazard test depends on - "two keys on
	// different slots CAN live on different nodes, two keys on the same slot
	// never do" - holds for this mapping.
	const SLOTS_PER_NODE = Math.ceil(16384 / nodeCount);
	function nodeForSlot(slot) {
		return Math.floor(slot / SLOTS_PER_NODE);
	}

	// The keys a command touches, used only to resolve its owning cluster node.
	// Most commands key on their first argument; eval/evalsha take their keys
	// from the slice after numKeys; a handful are keyless (routed to any node).
	function commandKeys(method, args) {
		const m = String(method).toLowerCase();
		if (m === 'eval' || m === 'evalsha') {
			const numKeys = Number(args[1]) || 0;
			return args.slice(2, 2 + numKeys).map(String);
		}
		// A defineCommand-registered script command has the eval SHAPE minus the
		// script argument: numKeys leads, then the keys. Without this the generic
		// fallback below would read numKeys as the key and mis-slot the command
		// (a cluster-mode pipeline would then no-op it with a phantom MOVED).
		if (evalShapedCommands.has(m)) {
			const numKeys = Number(args[0]) || 0;
			return args.slice(1, 1 + numKeys).map(String);
		}
		// Keyless commands: no slot, so they run on whichever node the batch
		// landed on (never no-op'd by the multi-slot hazard).
		const keyless = new Set([
			'publish', 'spublish', 'subscribe', 'psubscribe', 'ssubscribe',
			'unsubscribe', 'punsubscribe', 'sunsubscribe', 'time', 'wait',
			'info', 'scan', 'ping', 'function', 'multi', 'exec'
		]);
		if (keyless.has(m)) return [];
		return args.length > 0 ? [String(args[0])] : [];
	}

	// The cluster node a single command is routed to, or null when the command
	// has no key (keyless commands ride along with the batch's target node).
	function nodeForCommand(method, args) {
		const keys = commandKeys(method, args);
		if (keys.length === 0) return null;
		return nodeForSlot(keySlot(keys[0]));
	}

	// Lazy expiry of TTL'd string keys (SET ... EX/PX/EXAT/PXAT). Real Redis
	// drops a key once the server clock passes its deadline; the mock checks at
	// access time. A key stays alive while `now <= expireAt` and is gone once
	// `now > expireAt`, matching real Redis's strict `now > when` expired test -
	// so a read AT the exact deadline still sees the key, one ms past it does
	// not. Idempotent.
	//
	// WHO prunes: the DIRECT string surface - get / incr / exists / del / set's
	// NX/XX gate - because the callers that rely on modeled string TTL (the
	// forget tombstone; an NX re-acquire after a lease lapses) drive a VIRTUAL
	// clock they advance explicitly, so expiry is deterministic.
	// WHO deliberately does NOT: the eval-path compare-and-set scripts (fence /
	// lock heartbeat + release, idempotency acquire/commit/abort) are
	// TTL-inert. A lease's renew loop refreshes its
	// TTL THROUGH those inert paths, and the leader/lock/fence unit tests run on
	// REAL timers (no virtual clock); if the eval heartbeat pruned, a renew
	// interval that briefly starved past the lease would expire a still-renewing
	// lease and flake the test. Keeping the eval path inert makes those tests
	// depend on their compare-and-set logic, not on wall-clock scheduling.
	function pruneExpiredString(key) {
		const expireAt = stringExpiry.get(key);
		if (expireAt === undefined) return;
		if (serverNowMs() > expireAt) {
			store.delete(key);
			stringExpiry.delete(key);
		}
	}

	function pruneExpiredCollection(key) {
		const at = collectionExpiry.get(key);
		if (at === undefined || serverNowMs() <= at) return;
		hashes.delete(key);
		sortedSets.delete(key);
		streams.delete(key);
		hashFieldExpiry.delete(key);
		streamLastIds.delete(key);
	}

	// Lazy expiry of TTL'd hash fields. Real Redis 7.4+ expires fields at
	// background-task time; the mock checks at read time. Idempotent.
	function pruneExpiredFields(key, fields) {
		const ex = hashFieldExpiry.get(key);
		if (!ex) return;
		const h = hashes.get(key);
		const now = serverNowMs();
		let droppedAny = false;
		for (const field of fields ?? ex.keys()) {
			if (ex.get(field) <= now) {
				ex.delete(field);
				if (h) h.delete(field);
				droppedAny = true;
			}
		}
		if (ex.size === 0) hashFieldExpiry.delete(key);
		if (droppedAny && h && h.size === 0) hashes.delete(key);
	}

	function clearFieldExpiry(key, fields) {
		const ex = hashFieldExpiry.get(key);
		if (!ex) return;
		for (const f of fields) ex.delete(String(f));
		if (ex.size === 0) hashFieldExpiry.delete(key);
	}

	function parseHashFieldExpireArgs(args) {
		let condition = null;
		let i = 0;
		while (i < args.length) {
			const a = String(args[i]).toUpperCase();
			if (a === 'NX' || a === 'XX' || a === 'GT' || a === 'LT') {
				condition = a;
				i++;
			} else if (a === 'FIELDS') {
				i++;
				break;
			} else {
				throw new Error('mock-redis: HEXPIRE/HPEXPIRE: unexpected arg ' + a);
			}
		}
		const numFields = Number(args[i++]);
		const fields = [];
		for (let j = 0; j < numFields; j++) fields.push(String(args[i + j]));
		return { condition, fields };
	}

	function _hexpireCore(key, ttlMs, rest) {
		pruneExpiredFields(key);
		const { condition, fields } = parseHashFieldExpireArgs(rest);
		const h = hashes.get(key);
		const out = [];
		const newExpireAt = serverNowMs() + ttlMs;
		for (const field of fields) {
			if (!h || !h.has(field)) {
				out.push(-2);
				continue;
			}
			let ex = hashFieldExpiry.get(key);
			const currentExpireAt = ex?.get(field);
			if (condition === 'NX' && currentExpireAt !== undefined) { out.push(0); continue; }
			if (condition === 'XX' && currentExpireAt === undefined) { out.push(0); continue; }
			if (condition === 'GT' && currentExpireAt !== undefined && newExpireAt <= currentExpireAt) { out.push(0); continue; }
			if (condition === 'LT' && currentExpireAt !== undefined && newExpireAt >= currentExpireAt) { out.push(0); continue; }
			if (!ex) {
				ex = new Map();
				hashFieldExpiry.set(key, ex);
			}
			ex.set(field, newExpireAt);
			out.push(1);
		}
		return out;
	}

	function _httlCore(key, rest, divisor) {
		pruneExpiredFields(key);
		if (String(rest[0]).toUpperCase() !== 'FIELDS') {
			throw new Error('mock-redis: HTTL/HPTTL requires FIELDS keyword');
		}
		const numFields = Number(rest[1]);
		const fields = [];
		for (let j = 0; j < numFields; j++) fields.push(String(rest[2 + j]));
		const h = hashes.get(key);
		const ex = hashFieldExpiry.get(key);
		const out = [];
		const now = serverNowMs();
		for (const field of fields) {
			if (!h || !h.has(field)) { out.push(-2); continue; }
			const expireAt = ex?.get(field);
			if (expireAt === undefined) { out.push(-1); continue; }
			const remainingMs = expireAt - now;
			if (remainingMs <= 0) { out.push(-2); continue; }
			out.push(divisor === 1 ? remainingMs : Math.ceil(remainingMs / divisor));
		}
		return out;
	}

	function compareStreamIds(a, b) {
		const [aMs, aSeq] = a.split('-').map(BigInt);
		const [bMs, bSeq] = b.split('-').map(BigInt);
		if (aMs !== bMs) return aMs < bMs ? -1 : 1;
		return aSeq === bSeq ? 0 : aSeq < bSeq ? -1 : 1;
	}

	function parseStreamRange(s, upper = false) {
		const max = '18446744073709551615';
		if (s === '-') return { id: '0-0', exclusive: false };
		if (s === '+') return { id: max + '-' + max, exclusive: false };
		const exclusive = String(s).startsWith('(');
		const raw = exclusive ? String(s).slice(1) : String(s);
		const id = raw.includes('-') ? raw : raw + '-' + (upper ? max : '0');
		return { id, exclusive };
	}

	function redisScore(value) {
		const text = String(value).toLowerCase();
		if (text === '-inf') return -Infinity;
		if (text === '+inf' || text === 'inf') return Infinity;
		const number = Number(text);
		if (!text.trim() || Number.isNaN(number)) throw new Error('ERR value is not a valid float');
		return number;
	}

	function scoreText(score) {
		return score === Infinity ? 'inf' : score === -Infinity ? '-inf' : String(score);
	}

	function scoreRange(min, max) {
		const lowerExclusive = String(min).startsWith('(');
		const upperExclusive = String(max).startsWith('(');
		const lower = redisScore(lowerExclusive ? min.slice(1) : min);
		const upper = redisScore(upperExclusive ? max.slice(1) : max);
		return score => (score > lower || (!lowerExclusive && score === lower)) && (score < upper || (!upperExclusive && score === upper));
	}

	function mockRedis() {
		let evalStarted = 0;
		const listeners = new Map();
		const subscribedChannels = new Set();
		const subscribedPatterns = new Set();
		const shardedChannels = new Set();

		const commands = {
			// String ops
			get(key) { pruneExpiredString(key); return store.has(key) ? store.get(key) : null; },
			getex(key, mode, value) {
				if (hashes.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
				const found = commands.get(key), option = String(mode ?? '').toUpperCase();
				if (found === null) return null;
				if (option === 'PX') commands.pexpire(key, value);
				else if (option === 'EX') commands.expire(key, value);
				else if (option === 'PERSIST') stringExpiry.delete(key);
				return found;
			},
			// Inclusive byte range of a string value; '' for a missing key, as Redis.
			getrange(key, start, end) {
				pruneExpiredString(key);
				if (hashes.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
				if (!store.has(key)) return '';
				const bytes = Buffer.from(String(store.get(key)), 'utf8');
				const from = Number(start), to = Number(end);
				return bytes.subarray(from, to < 0 ? bytes.length + to + 1 : to + 1).toString('utf8');
			},
			set(key, val, ...flags) {
				// Real Redis SET accepts NX / XX / EX / PX / EXAT / PXAT / KEEPTTL
				// flags. The mock honors the conditional gates (NX / XX) and now
				// also the TTL flags: an EX/PX/EXAT/PXAT deadline is recorded so the
				// key lazily expires on the server clock (see pruneExpiredString), a
				// plain SET clears any prior TTL, and KEEPTTL preserves it - matching
				// real Redis. TTL flags used to be ignored, which hid the fact that a
				// PX-bounded key (e.g. a forget tombstone or a lock lease) eventually
				// vanishes; a simulation harness that advances the clock now sees it.
				pruneExpiredString(key); // NX/XX must gate against post-expiry state
				let nx = false;
				let xx = false;
				let keepTtl = false;
				let expireAt; // undefined => clear any existing TTL on write
				for (let i = 0; i < flags.length; i++) {
					const f = String(flags[i]).toUpperCase();
					if (f === 'NX') nx = true;
					else if (f === 'XX') xx = true;
					else if (f === 'KEEPTTL') keepTtl = true;
					else if (f === 'EX') expireAt = serverNowMs() + Number(flags[++i]) * 1000;
					else if (f === 'PX') expireAt = serverNowMs() + Number(flags[++i]);
					else if (f === 'EXAT') expireAt = Number(flags[++i]) * 1000;
					else if (f === 'PXAT') expireAt = Number(flags[++i]);
				}
				if (nx && store.has(key)) return null;
				if (xx && !store.has(key)) return null;
				store.set(key, String(val));
				if (expireAt !== undefined) stringExpiry.set(key, expireAt);
				else if (!keepTtl) stringExpiry.delete(key);
				return 'OK';
			},
			incr(key) { return commands.incrby(key, 1); },
			incrby(key, increment) {
				pruneExpiredString(key); // an expired counter restarts at 0, TTL cleared
				const value = store.get(key) ?? '0';
				if (hashes.has(key) || sortedSets.has(key) || streams.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
				const next = incrementRedisInteger(value, increment);
				store.set(key, next.toString());
				return Number(next);
			},
			del(...keys) {
				let count = 0;
				for (const k of keys) {
					pruneExpiredString(k); // an already-expired string key counts as absent (returns 0)
					if (store.delete(k)) count++;
					stringExpiry.delete(k);
					if (sortedSets.delete(k)) count++;
					if (hashes.delete(k)) count++;
					hashFieldExpiry.delete(k);
					if (streams.delete(k)) count++;
					// DEL drops the stream object entirely, so unlike XDEL it
					// DOES reset the last-id - a re-created stream starts over.
					streamLastIds.delete(k);
				}
				return count;
			},
			rename(key, destination) {
				if (!commands.exists(key)) throw new Error('ERR no such key');
				if (key === destination) return 'OK';
				const collections = [store, hashes, sortedSets, streams];
				const source = collections.find(map => map.has(key));
				const value = source.get(key);
				const expiry = source === store ? stringExpiry : collectionExpiry;
				const deadline = expiry.get(key), fieldExpiry = hashFieldExpiry.get(key), lastId = streamLastIds.get(key);
				commands.del(destination, key);
				source.set(destination, value);
				if (deadline !== undefined) expiry.set(destination, deadline);
				if (fieldExpiry) hashFieldExpiry.set(destination, fieldExpiry);
				if (lastId) streamLastIds.set(destination, lastId);
				return 'OK';
			},
			unlink(...keys) {
				return commands.del(...keys);
			},
			exists(...keys) {
				// Real EXISTS counts every existing key argument (duplicates count);
				// an expired string key reads as absent.
				let count = 0;
				for (const key of keys) {
					pruneExpiredString(key);
					if (store.has(key) || sortedSets.has(key) || hashes.has(key) || streams.has(key)) count++;
				}
				return count;
			},
			type(key) {
				pruneExpiredString(key);
				if (store.has(key)) return 'string';
				if (hashes.has(key)) return 'hash';
				if (sortedSets.has(key)) return 'zset';
				if (streams.has(key)) return 'stream';
				return 'none';
			},
			expire(key, seconds, flag) {
				return commands.pexpire(key, Number(seconds) * 1000, flag);
			},
			pttl(key) {
				pruneExpiredString(key);
				if (!store.has(key) && !sortedSets.has(key) && !hashes.has(key) && !streams.has(key)) return -2;
				const expires = store.has(key) ? stringExpiry : collectionExpiry;
				const at = expires.get(key);
				return at === undefined ? -1 : Math.max(0, at - serverNowMs());
			},
			pexpire(key, ms, flag) {
				pruneExpiredString(key);
				if (!store.has(key) && !sortedSets.has(key) && !hashes.has(key) && !streams.has(key)) return 0;
				const expires = store.has(key) ? stringExpiry : collectionExpiry;
				const next = serverNowMs() + Number(ms);
				const current = expires.get(key);
				const condition = String(flag ?? '').toUpperCase();
				if (condition === 'GT' && (current === undefined || next <= current)) return 0;
				if (condition === 'LT' && current !== undefined && next >= current) return 0;
				if (condition === 'NX' && current !== undefined) return 0;
				if (condition === 'XX' && current === undefined) return 0;
				if (Number(ms) <= 0) return commands.del(key);
				expires.set(key, next);
				return 1;
			},

			// Replication ack stub. Tests configure behavior via:
			//   redis._waitAcks: number to override the ack count
			//   redis._waitError: an Error to throw from wait()
			// Default: return numReplicas so tests that don't care about
			// replication see no behavior change.
			wait(numReplicas) {
				if (r._waitError) throw r._waitError;
				const v = r._waitAcks;
				if (typeof v === 'number') return v;
				return Number(numReplicas);
			},

			// Sorted set ops
			zadd(key, ...args) {
				const mode = ['NX', 'XX'].includes(String(args[0]).toUpperCase()) ? String(args.shift()).toUpperCase() : null;
				if (args.length < 2 || args.length % 2 !== 0) throw new Error('ERR syntax error');
				// Validate and parse all pairs before mutating the keyspace.
				const pairs = [];
				for (let i = 0; i < args.length; i += 2) {
					pairs.push([redisScore(args[i]), args[i + 1]]);
				}
				if (mode === 'XX' && !sortedSets.has(key)) return 0;
				if (!sortedSets.has(key)) sortedSets.set(key, []);
				const set = sortedSets.get(key);
				const byMember = new Map();
				for (const entry of set) byMember.set(String(entry.member), entry);
				// Real Redis ZADD upserts: a sorted set holds unique members, so an
				// existing member's score is updated in place rather than duplicated.
				// Returns the count of NEW members added (0 on a pure update).
				let added = 0;
				for (const [score, member] of pairs) {
					const mKey = String(member);
					const existing = byMember.get(mKey);
					if ((existing && mode === 'NX') || (!existing && mode === 'XX')) continue;
					if (existing) {
						existing.score = score;
					} else {
						const entry = { score, member };
						set.push(entry);
						byMember.set(mKey, entry);
						added++;
					}
				}
				set.sort((a, b) => a.score - b.score || Buffer.compare(Buffer.from(String(a.member)), Buffer.from(String(b.member))));
				return added;
			},
			zcard(key) {
				const set = sortedSets.get(key);
				return set ? set.length : 0;
			},
			async zscan(key, cursor, ...args) {
				let count = 10, pattern = '*';
				for (let i = 0; i < args.length; i += 2) {
					const option = String(args[i]).toUpperCase();
					if (args[i + 1] === undefined) throw new Error('ERR syntax error');
					if (option === 'MATCH') pattern = String(args[i + 1]);
					else if (option === 'COUNT') {
						count = Number(args[i + 1]);
						if (!Number.isSafeInteger(count) || count < 1) throw new Error('ERR syntax error');
					} else throw new Error('ERR syntax error');
				}
				const start = Number(cursor);
				if (!Number.isSafeInteger(start) || start < 0) throw new Error('ERR invalid cursor');
				const values = sortedSets.get(key) ?? [];
				const end = start + count;
				const page = values.slice(start, end).filter(e => globMatch(pattern, String(e.member)));
				return [end >= values.length ? '0' : String(end), page.flatMap(e => [String(e.member), String(e.score)])];
			},
			zscore(key, member) {
				const entry = sortedSets.get(key)?.find((e) => String(e.member) === String(member));
				return entry ? scoreText(entry.score) : null;
			},
			zrank(key, member) {
				const set = sortedSets.get(key);
				if (!set) return null;
				const idx = set.findIndex((e) => String(e.member) === String(member));
				return idx === -1 ? null : idx;
			},
			zcount(key, min, max) {
				const matches = scoreRange(min, max);
				return (sortedSets.get(key) ?? []).filter(entry => matches(entry.score)).length;
			},
			zrange(key, start, stop, scores) {
				start = Number(start);
				stop = Number(stop);
				const set = sortedSets.get(key);
				if (!set) return [];
				const len = set.length;
				const s = start < 0 ? Math.max(0, len + start) : Math.min(start, len);
				const e = stop < 0 ? len + stop : Math.min(stop, len - 1);
				if (s > e) return [];
				const entries = set.slice(s, e + 1);
				return String(scores).toUpperCase() === 'WITHSCORES' ? entries.flatMap(entry => [entry.member, scoreText(entry.score)]) : entries.map(entry => entry.member);
			},
			zrevrange(key, start, stop) {
				const set = sortedSets.get(key);
				if (!set) return [];
				// Highest score first (descending); ties keep ascending insertion order reversed.
				const rev = set.slice().reverse();
				const len = rev.length;
				const s = start < 0 ? Math.max(0, len + start) : Math.min(start, len);
				const e = stop < 0 ? len + stop : Math.min(stop, len - 1);
				if (s > e) return [];
				return rev.slice(s, e + 1).map((entry) => entry.member);
			},
			zrangebyscore(key, min, max, ...extra) {
				const matches = scoreRange(min, max);
				let result = (sortedSets.get(key) ?? []).filter(entry => matches(entry.score));
				const limitIdx = extra.findIndex(flag => String(flag).toUpperCase() === 'LIMIT');
				if (limitIdx !== -1) {
					const offset = Number(extra[limitIdx + 1]);
					const count = Number(extra[limitIdx + 2]);
					if (offset < 0) return [];
					result = result.slice(offset, count < 0 ? undefined : offset + count);
				}
				return extra.some(flag => String(flag).toUpperCase() === 'WITHSCORES')
					? result.flatMap(entry => [entry.member, scoreText(entry.score)]) : result.map(entry => entry.member);
			},
			zremrangebyrank(key, start, stop) {
				const set = sortedSets.get(key);
				if (!set) return 0;
				const removed = set.splice(start, stop - start + 1);
				if (set.length === 0) sortedSets.delete(key);
				return removed.length;
			},
			zremrangebyscore(key, min, max) {
				const matches = scoreRange(min, max);
				const set = sortedSets.get(key);
				if (!set) return 0;
				let removed = 0;
				for (let i = set.length - 1; i >= 0; i--) {
					if (matches(set[i].score)) { set.splice(i, 1); removed++; }
				}
				if (set.length === 0) sortedSets.delete(key);
				return removed;
			},
			zrem(key, ...members) {
				const set = sortedSets.get(key);
				if (!set) return 0;
				const want = new Set(members.map((m) => String(m)));
				let removed = 0;
				for (let i = set.length - 1; i >= 0; i--) {
					if (want.has(String(set[i].member))) { set.splice(i, 1); removed++; }
				}
				if (set.length === 0) sortedSets.delete(key);
				return removed;
			},

			// Stream ops
			xadd(key, ...args) {
				let i = 0;
				let maxLen = -1;
				if (args[i] === 'MAXLEN' || args[i] === 'maxlen') {
					i++;
					if (args[i] === '~' || args[i] === '=') i++;
					maxLen = Number(args[i]);
					i++;
				}
				const idArg = String(args[i++]);
				const fields = [];
				while (i < args.length) {
					fields.push([String(args[i]), String(args[i + 1])]);
					i += 2;
				}
				if (!streams.has(key)) streams.set(key, []);
				const stream = streams.get(key);

				let resolvedId;
				// The retained last-id, not the tail entry: XDEL leaves the
				// former in place, so both branches below have to consult it.
				const lastId = streamLastIds.get(key);
				if (idArg === '*') {
					// Auto-id timestamp comes from the server clock seam, so a
					// seeded harness produces the same stream ids on replay. The
					// sequence disambiguation (same-ms collisions) stays
					// deterministic, matching real Redis XADD * semantics.
					const ms = serverNowMs();
					if (lastId !== undefined) {
						const [lastMs, lastSeq] = lastId.split('-').map(BigInt);
						resolvedId = BigInt(ms) <= lastMs
							? `${lastMs}-${lastSeq + 1n}`
							: `${ms}-0`;
					} else {
						resolvedId = `${ms}-0`;
					}
				} else {
					resolvedId = idArg.includes('-') ? idArg : idArg + '-0';
					if (lastId !== undefined && compareStreamIds(lastId, resolvedId) >= 0) {
						throw new Error('ERR The ID specified in XADD is equal or smaller than the target stream top item');
					}
				}

				stream.push({ id: resolvedId, fields });
				streamLastIds.set(key, resolvedId);
				if (maxLen >= 0 && stream.length > maxLen) {
					stream.splice(0, stream.length - maxLen);
				}
				return resolvedId;
			},
			xrange(key, start, end, ...rest) {
				let count = -1;
				for (let i = 0; i < rest.length; i++) {
					if (rest[i] === 'COUNT' || rest[i] === 'count') {
						count = Number(rest[i + 1]);
						break;
					}
				}
				const stream = streams.get(key);
				if (!stream) return [];
				const startCmp = parseStreamRange(start);
				const endCmp = parseStreamRange(end, true);
				const out = [];
				for (const entry of stream) {
					const from = compareStreamIds(entry.id, startCmp.id);
					if (from < 0 || (startCmp.exclusive && from === 0)) continue;
					const through = compareStreamIds(entry.id, endCmp.id);
					if (through > 0 || (endCmp.exclusive && through === 0)) break;
					const flat = [];
					for (const [f, v] of entry.fields) flat.push(f, v);
					out.push([entry.id, flat]);
					if (count > 0 && out.length >= count) break;
				}
				return out;
			},
			xdel(key, ...ids) {
				// Absent before this: the streams replay backend's `purgeUser`
				// wraps its XDEL in a best-effort `catch {}`, so a missing
				// command was swallowed and the purge reported deleting nothing
				// while claiming success - a right-to-erasure path proving
				// itself against a double that silently did not erase.
				const stream = streams.get(key);
				if (!stream) return 0;
				// A bare ms id addresses `<ms>-0`, as XADD resolves it.
				const want = new Set(ids.map((id) => {
					const s = String(id);
					return s.includes('-') ? s : s + '-0';
				}));
				let removed = 0;
				for (let i = stream.length - 1; i >= 0; i--) {
					if (want.has(stream[i].id)) { stream.splice(i, 1); removed++; }
				}
				// `streamLastIds` deliberately untouched: real XDEL does not
				// rewind the last-id, so re-adding a purged id still fails.
				return removed;
			},
			xlen(key) {
				const stream = streams.get(key);
				return stream ? stream.length : 0;
			},

			// Hash ops
			hset(key, ...args) {
				pruneExpiredString(key);
				if (store.has(key)) throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
				const fields = typeof args[0] === 'object' ? Object.keys(args[0]) : args.filter((_, i) => i % 2 === 0).map(String);
				pruneExpiredFields(key, fields);
				if (!hashes.has(key)) hashes.set(key, new Map());
				const h = hashes.get(key);
				let added = 0;
				const touchedFields = [];
				if (args.length === 2) {
					const f = String(args[0]);
					if (!h.has(f)) added++;
					h.set(f, String(args[1]));
					touchedFields.push(f);
				} else if (typeof args[0] === 'object' && args[0] !== null) {
					for (const [f, v] of Object.entries(args[0])) {
						const fs = String(f);
						if (!h.has(fs)) added++;
						h.set(fs, String(v));
						touchedFields.push(fs);
					}
				} else {
					for (let i = 0; i < args.length; i += 2) {
						const f = String(args[i]);
						if (!h.has(f)) added++;
						h.set(f, String(args[i + 1]));
						touchedFields.push(f);
					}
				}
				// Real Redis 7.4+: HSET on an existing field with a TTL clears that TTL.
				// Mirror that semantics so callers cannot accidentally rely on the TTL
				// persisting across an HSET-overwrite. New fields get no TTL by default.
				clearFieldExpiry(key, touchedFields);
				return added;
			},
			hmset(key, ...args) {
				pruneExpiredFields(key);
				if (!hashes.has(key)) hashes.set(key, new Map());
				const h = hashes.get(key);
				const touchedFields = [];
				if (typeof args[0] === 'object' && args[0] !== null) {
					for (const [f, v] of Object.entries(args[0])) {
						const fs = String(f);
						h.set(fs, String(v));
						touchedFields.push(fs);
					}
				} else {
					for (let i = 0; i < args.length; i += 2) {
						const fs = String(args[i]);
						h.set(fs, String(args[i + 1]));
						touchedFields.push(fs);
					}
				}
				clearFieldExpiry(key, touchedFields);
				return 'OK';
			},
			hget(key, field) {
				pruneExpiredFields(key, [String(field)]);
				const h = hashes.get(key);
				return h ? (h.get(String(field)) ?? null) : null;
			},
			hmget(key, ...fields) {
				pruneExpiredFields(key, fields.map(String));
				const h = hashes.get(key);
				return fields.map((f) => (h ? (h.get(String(f)) ?? null) : null));
			},
			hgetall(key) {
				pruneExpiredFields(key);
				const h = hashes.get(key);
				if (!h) return {};
				// Built exactly the way ioredis builds it (Command.js
				// `replyToObject`): a normal object, but with defineProperty
				// for any key already present on it, so '__proto__' lands as
				// an ordinary own data property instead of hitting the
				// prototype setter. A null-prototype object would be SAFER
				// than production and would hide prototype-sensitive consumer
				// bugs, which is the opposite of what a double is for.
				const result = {};
				for (const [k, v] of h) {
					if (k in result) Object.defineProperty(result, k, { value: v, writable: true, enumerable: true, configurable: true });
					else result[k] = v;
				}
				return result;
			},
			hscan(key, cursor, ...args) {
				pruneExpiredFields(key);
				let pattern = '*';
				for (let i = 0; i < args.length; i++) {
					if (String(args[i]).toUpperCase() === 'MATCH') pattern = String(args[++i]);
					else if (String(args[i]).toUpperCase() === 'COUNT') i++;
				}
				const entries = [];
				for (const [field, value] of hashes.get(key) || []) {
					if (globMatch(pattern, field)) entries.push(field, value);
				}
				return ['0', entries];
			},
			hvals(key) {
				pruneExpiredFields(key);
				const h = hashes.get(key);
				return h ? [...h.values()] : [];
			},
			hexists(key, field) {
				pruneExpiredFields(key);
				const h = hashes.get(key);
				return h && h.has(String(field)) ? 1 : 0;
			},
			hdel(key, ...fields) {
				pruneExpiredFields(key, fields.map(String));
				const h = hashes.get(key);
				if (!h) return 0;
				let count = 0;
				for (const f of fields) {
					if (h.delete(String(f))) count++;
				}
				clearFieldExpiry(key, fields);
				if (h.size === 0) hashes.delete(key);
				return count;
			},
			hlen(key) {
				// Redis may still count expired fields until they are reclaimed.
				const h = hashes.get(key);
				return h ? h.size : 0;
			},
			hkeys(key) {
				pruneExpiredFields(key);
				const h = hashes.get(key);
				return h ? [...h.keys()] : [];
			},
			hincrby(key, field, delta) {
				const fs = String(field);
				pruneExpiredFields(key, [fs]);
				const h = hashes.get(key) ?? new Map();
				const next = incrementRedisInteger(h.get(fs) ?? '0', delta);
				if (!hashes.has(key)) hashes.set(key, h);
				h.set(fs, next.toString());
				return Number(next);
			},

			// Redis 7.4+: per-field TTL primitives.
			// Returns an array of integers, one per requested field:
			//   1  = TTL set / refreshed
			//   0  = condition failed (NX with existing TTL, XX with no TTL, etc.)
			//  -2  = field does not exist on the hash
			hexpire(key, ttlSec, ...rest) {
				return _hexpireCore(key, Number(ttlSec) * 1000, rest);
			},
			hpexpire(key, ttlMs, ...rest) {
				return _hexpireCore(key, Number(ttlMs), rest);
			},
			httl(key, ...rest) {
				return _httlCore(key, rest, 1000);
			},
			hpttl(key, ...rest) {
				return _httlCore(key, rest, 1);
			},

			// Pub/sub
			publish(channel, message) {
				// Like Redis, report how many subscribers received the message.
				let receivers = 0;
				for (const handler of pubsubHandlers) {
					if (!handler.channels.has(channel)) continue;
					receivers++;
					const msgListener = handler.listeners.get('message');
					if (!msgListener) continue;
					if (relayFaultEngine) {
						// Each subscriber's delivery is drawn independently and deferred on
						// the seam timer, modeling cross-instance pub/sub unreliability. The
						// timers are refed so a delayed / reordered relay still lands before
						// the run quiesces. A byte-flipped payload reaches the subscriber
						// as-is and then either fails JSON.parse, is dropped by the bus
						// envelope-shape / validator gate, or parses to a valid-but-mutated
						// envelope that is delivered - all reproducible under a seed.
						const plan = relayFaultEngine.plan(message);
						for (const d of plan) {
							const payload = d.payload;
							setTimer(() => { try { msgListener(channel, payload); } catch { /* receiver errors are not the publisher's */ } }, d.delayMs);
						}
					} else if (scriptNotifications) {
						scriptNotifications.push(() => msgListener(channel, message));
					} else {
						msgListener(channel, message);
					}
				}
				return receivers;
			},
			time: timeReply,
			persist(key) {
				pruneExpiredString(key);
				pruneExpiredCollection(key);
				const expires = store.has(key) ? stringExpiry : collectionExpiry;
				return expires.delete(key) ? 1 : 0;
			},
			pexpireat(key, at) { return commands.pexpire(key, Number(at) - serverNowMs()); },
			zincrby(key, increment, member) {
				const score = Number(commands.zscore(key, member) ?? 0) + Number(increment);
				commands.zadd(key, score, member);
				return String(score);
			},
			zrangebylex(key, min, max, ...limit) {
				return lexMembers(key, min, max, false, limit);
			},
			zrevrangebylex(key, max, min, ...limit) {
				return lexMembers(key, min, max, true, limit);
			},
			zlexcount(key, min, max) {
				return lexMembers(key, min, max, false, []).length;
			}
		};

		function lexMembers(key, min, max, reverse, limit) {
			function bound(value) {
				if (value === '-' || value === '+') return value;
				if (typeof value !== 'string' || (value[0] !== '[' && value[0] !== '(')) throw new Error('ERR min or max not valid string range item');
				return { bytes: Buffer.from(value.slice(1)), inclusive: value[0] === '[' };
			}
			const lower = bound(min), upper = bound(max);
			let offset = 0, count = -1;
			if (limit.length) {
				if (limit.length !== 3 || String(limit[0]).toUpperCase() !== 'LIMIT') throw new Error('ERR syntax error');
				offset = Number(limit[1]);
				count = Number(limit[2]);
				if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(count)) throw new Error('ERR value is not an integer or out of range');
			}
			const result = [];
			if (offset < 0 || count === 0) return result;
			const members = sortedSets.get(key) ?? [];
			for (let n = 0; n < members.length; n++) {
				const member = members[reverse ? members.length - n - 1 : n].member;
				const bytes = Buffer.from(String(member));
				const lo = lower === '-' ? 1 : lower === '+' ? -1 : bytes.compare(lower.bytes);
				const hi = upper === '+' ? -1 : upper === '-' ? 1 : bytes.compare(upper.bytes);
				if (lo < 0 || (lo === 0 && !lower.inclusive) || hi > 0 || (hi === 0 && !upper.inclusive)) continue;
				if (offset > 0) { offset--; continue; }
				result.push(String(member));
				if (result.length === count) break;
			}
			return result;
		}

		function luaServer() {
			return interpreter ??= createMockLua((name, args) => {
				if (!Object.hasOwn(commands, name)) throw new Error('ERR Unknown Redis command called from script: ' + name);
				const reply = commands[name](...args);
				if (name === 'hgetall') return Object.entries(reply).flat();
				if (name === 'type') return { ok: reply };
				if ((name === 'set' || name === 'hmset') && reply === 'OK') return { ok: 'OK' };
				return reply;
			});
		}

		let pendingDisconnectBox = null;
		let suppressEvalFault = 0;
		function checkCommandFault(name, args) {
			const box = pendingDisconnectBox;
			pendingDisconnectBox = null;
			const fault = faultController.check(name, args);
			if (fault) {
				if (fault.isDisconnect && box) box.error = fault.error;
				throw fault.error;
			}
		}

		function callEvalNoDoubleFault(script, numKeys, ...args) {
			suppressEvalFault++;
			try {
				return r.eval(script, numKeys, ...args);
			} finally {
				suppressEvalFault--;
			}
		}

		const r = {
			...Object.fromEntries(Object.entries(commands).map(([name, command]) => [name, async (...args) => {
				checkCommandFault(name, args);
				return command(...args);
			}])),
			async subscribe(...channels) {
				checkCommandFault('subscribe', channels);
				// Real ioredis SUBSCRIBE accepts variadic channels and reports
				// the new total count. Single-arg callers continue to work.
				for (const ch of channels) subscribedChannels.add(ch);
				return subscribedChannels.size;
			},
			async unsubscribe(...channels) {
				checkCommandFault('unsubscribe', channels);
				if (channels.length === 0) {
					// Zero-arg unsubscribe = "drop everything" per ioredis semantics.
					subscribedChannels.clear();
					return 0;
				}
				for (const ch of channels) subscribedChannels.delete(ch);
				return subscribedChannels.size;
			},
			// Pattern-subscribe stubs. Pattern matching is not simulated
			// (publish() never fires pmessage); tests that exercise pmessage
			// fish the listener out of `_listeners` and dispatch directly.
			async psubscribe(pattern) {
				checkCommandFault('psubscribe', [pattern]);
				subscribedPatterns.add(pattern);
				return 1;
			},
			async punsubscribe(pattern) {
				checkCommandFault('punsubscribe', [pattern]);
				subscribedPatterns.delete(pattern);
				return 1;
			},
			// Sharded pub/sub. In a single-process mock there is no actual
			// shard topology, so SPUBLISH / SSUBSCRIBE behave the same as
			// regular pub/sub but dispatched on a separate `smessage`
			// channel set so consumers using one model don't see traffic
			// from the other.
			async spublish(channel, message) {
				checkCommandFault('spublish', [channel, message]);
				for (const handler of pubsubHandlers) {
					if (handler.shardedChannels && handler.shardedChannels.has(channel)) {
						const listener = handler.listeners.get('smessage');
						if (listener) listener(channel, message);
					}
				}
				return 1;
			},
			async ssubscribe(...channels) {
				checkCommandFault('ssubscribe', channels);
				for (const ch of channels) shardedChannels.add(ch);
				return channels.length;
			},
			async sunsubscribe(...channels) {
				checkCommandFault('sunsubscribe', channels);
				if (channels.length === 0) {
					shardedChannels.clear();
					return 0;
				}
				for (const ch of channels) shardedChannels.delete(ch);
				return channels.length;
			},
			// Server INFO stub. Tests can override `_info` (a string) to
			// drive version detection in callers. Default reports 7.4.0 since
			// the mock now supports per-field HEXPIRE; callers that probe the
			// server version to gate on Redis 7.4+ (e.g. presence) see a
			// compatible server out of the box.
			async info(...args) {
				checkCommandFault('info', args);
				return r._info ?? '# Server\nredis_version:7.4.0\n';
			},

			// Redis TIME command. Returns [unixSeconds, microseconds] as strings,
			// the exact shape real Redis (and ioredis's `.time()`) return, sourced
			// from the server clock seam. The clock-skew sampler (redis/clock-skew.js)
			// and any caller that wants a clock-skew-safe timestamp read this; under
			// a seeded simulation harness it returns the virtual clock, so skew is
			// reproducible or deliberately injectable with no real Redis.
			// Through `get`, so that a test that replaces it, to play an outage or
			// to watch the reads, meets the sessions that are read and extended too.
			async getex(key, mode, value) {
				checkCommandFault('getex', [key, mode, value]);
				const found = await r.get(key);
				commands.getex(key, mode, value);
				return found;
			},

			async time() {
				checkCommandFault('time', []);
				return timeReply();
			},

			// Explicit test handlers override the corresponding loaded Lua function.
			async function(subcommand, ...args) {
				checkCommandFault('function', [subcommand, ...args]);
				const sub = String(subcommand).toUpperCase();
				if (sub === 'LOAD') {
					const replace = String(args[0]).toUpperCase() === 'REPLACE';
					const code = replace ? args[1] : args[0];
					const m = String(code).match(/^#!lua\s+name=(\S+)/);
					if (!m) throw new Error('ERR Missing library name in shebang');
					const libname = m[1];
					if (!replace && functionLibraries.has(libname)) {
						throw new Error('ERR Library already exists');
					}

					const next = luaServer().library(code);
					for (const [otherName, other] of luaLibraries) {
						if (otherName !== libname && [...next.functions.keys()].some(name => other.functions.has(name))) {
							next.close();
							throw new Error('ERR Function already exists');
						}
					}
					luaLibraries.get(libname)?.close();
					luaLibraries.set(libname, next);
					functionLibraries.set(libname, code);
					return libname;
				}
				if (sub === 'DELETE') {
					const libname = args[0];
					if (!functionLibraries.has(libname)) {
						throw new Error('ERR Library not found');
					}
					luaLibraries.get(libname)?.close();
					luaLibraries.delete(libname);
					functionLibraries.delete(libname);
					return 'OK';
				}
				if (sub === 'LIST') {
					return [...functionLibraries.keys()];
				}
				if (sub === 'FLUSH') {
					for (const library of luaLibraries.values()) library.close();
					luaLibraries.clear();
					functionLibraries.clear();
					return 'OK';
				}
				throw new Error('ERR mock-redis: unsupported FUNCTION subcommand ' + sub);
			},
			async fcall(funcName, numKeys, ...rest) {
				checkCommandFault('fcall', [funcName, numKeys, ...rest]);
				let handler = registeredFunctions.get(funcName);
				if (!handler) for (const library of luaLibraries.values()) {
					handler = library.functions.get(funcName);
					if (handler) break;
				}
				if (!handler) {
					throw new Error(`ERR Function not found: ${funcName}`);
				}
				const n = Number(numKeys);
				const keys = rest.slice(0, n);
				const args = rest.slice(n);
				return registeredFunctions.has(funcName) ? handler(keys, args) : runAtomic(() => handler(keys, args));
			},

			// A Redis script runs synchronously across its reads and writes. The
			// Promise boundary belongs to the public command, never redis.call.
			async script(subcommand, ...args) {
				checkCommandFault('script', [subcommand, ...args]);
				switch (String(subcommand).toUpperCase()) {
					case 'LOAD':
						luaServer().compile(args[0]);
						return cacheScript(args[0]);
					case 'EXISTS': return args.map(sha => scriptsByDigest.has(String(sha).toLowerCase()) ? 1 : 0);
					case 'FLUSH': scriptDigests.clear(); scriptsByDigest.clear(); interpreter?.flush(); return 'OK';
					default: throw new Error('ERR unknown SCRIPT subcommand');
				}
			},

			async evalsha(sha, numKeys, ...args) {
				checkCommandFault('evalsha', [sha, numKeys, ...args]);
				const script = scriptsByDigest.get(String(sha).toLowerCase());
				if (script === undefined) throw new Error('NOSCRIPT No matching script. Please use EVAL.');
				return callEvalNoDoubleFault(script, numKeys, ...args);
			},

			async eval(script, numKeys, ...args) {
				if (suppressEvalFault === 0) checkCommandFault('eval', [script, numKeys, ...args]);
				evalStarted++;
				if (!scriptDigests.has(script)) luaServer().compile(script);
				cacheScript(script);
				return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
			},

			// Scan
			async scan(cursor, ...args) {
				checkCommandFault('scan', [cursor, ...args]);
				// Simple mock: return all matching keys in one go
				const matchIdx = args.indexOf('MATCH');
				const pattern = matchIdx !== -1 ? args[matchIdx + 1] : '*';

				for (const key of collectionExpiry.keys()) pruneExpiredCollection(key);
				const allKeys = [...store.keys(), ...sortedSets.keys(), ...hashes.keys(), ...streams.keys()];
				const matched = allKeys.filter((k) => globMatch(pattern, k));
				return ['0', matched];
			},

			// Pipeline support for batched commands. The collected commands run
			// through the shared batch executor (see execBatch below), which in
			// cluster mode models the ioredis multi-slot hazard.
			pipeline() {
				return makeBatch();
			},

			// MULTI / EXEC transaction support. A real Redis MULTI on a cluster is
			// still confined to a single node, so it carries the SAME multi-slot
			// hazard as a pipeline: a transaction referencing keys on more than one
			// node no-ops the off-node commands. The mock therefore shares the batch
			// executor with pipeline(); in cluster mode a cross-node MULTI surfaces
			// the off-node drops, and in standalone mode all commands run (the mock
			// does not model Redis-side rollback - tests that need true
			// transactional all-or-nothing semantics belong on the integration tier).
			multi() {
				return makeBatch();
			},

			// Lifecycle
			duplicate(/* overrides */) {
				const dup = mockRedis();
				// Register this duplicate as a pub/sub receiver
				pubsubHandlers.push({
					channels: dup._subscribedChannels,
					shardedChannels: dup._shardedChannels,
					listeners: dup._listeners
				});
				return dup;
			},
			async quit() {},
			disconnect() {},

			// Event handling
			on(event, fn) {
				listeners.set(event, fn);
				return r;
			},

			defineCommand(name, { lua }) {
				const cmdName = String(name).toLowerCase();
				r[name] = async (numKeys, ...args) => {
					// A ScriptWrite, possibly of another copy of this package.
					const write = typeof args[args.length - 1]?.sent === 'function' ? args.pop() : null;
					checkCommandFault(cmdName, [numKeys, ...args]);
					// A connection double can refuse the send before delegating
					// to eval. Once any script ran, assume a lost reply is possible.
					const before = evalStarted;
					try { return await callEvalNoDoubleFault(lua, numKeys, ...args); }
					finally { if (evalStarted !== before) write?.sent(); }
				};
				r[name][FOLLOWS_WRITES] = true;
				// Record the eval shape so commandKeys slots a pipelined call of
				// this command correctly (numKeys leads, then the keys).
				evalShapedCommands.add(cmdName);
			},

			_subscribedChannels: subscribedChannels,
			_subscribedPatterns: subscribedPatterns,
			_shardedChannels: shardedChannels,
			_listeners: listeners
		};

		// Execute a collected batch in ioredis pipeline shape: an array of
		// [err, value] tuples index-aligned with the commands.
		//
		// In standalone (default) mode every command runs - the mock has a single
		// keyspace, so there is no node to be off. In cluster mode the batch models
		// the ioredis multi-slot hazard: a single pipeline / transaction is
		// delivered to ONE node (the node owning the first keyed command's slot).
		// Every command whose key belongs to a different node is silently NO-OP'd -
		// it never touches the store, and its result slot carries a MOVED
		// placeholder error (never a thrown rejection), exactly as a real cluster
		// pipeline surfaces it. A same-slot (or same-node) batch runs in full; a
		// cross-slot batch that spans nodes leaves the off-node writes unapplied, so
		// the regression is catchable here instead of only against a live cluster.
		//
		// Every command is issued before the first reply is awaited, and the
		// in-memory ops are synchronous, so a batch applies as an ordered unit with
		// no foreign command interleaving mid-batch.
		async function execBatch(commands) {
			let targetNode = null;
			if (clusterMode) {
				for (const { method, args } of commands) {
					const node = nodeForCommand(method, args);
					if (node !== null) { targetNode = node; break; }
				}
			}
			// Every command is started before any reply is awaited, so no foreign
			// command can run between two commands of the batch.
			const started = [];
			for (const { method: m, args } of commands) {
				if (clusterMode && targetNode !== null) {
					const node = nodeForCommand(m, args);
					if (node !== null && node !== targetNode) {
						// Off-node command: the cluster delivered the whole pipeline to
						// targetNode, which does not own this slot, so it is dropped
						// with a MOVED reply rather than run.
						const slot = keySlot(commandKeys(m, args)[0]);
						started.push([
							new Error('MOVED ' + slot + ' mock-node-' + node),
							undefined
						]);
						continue;
					}
				}
				const box = { error: null };
				let pending;
				let syncErr = null;
				pendingDisconnectBox = box;
				try {
					pending = Promise.resolve(r[m](...args));
				} catch (err) {
					syncErr = err;
				} finally {
					pendingDisconnectBox = null;
				}
				if (box.error) {
					if (pending) pending.catch(() => {});
					for (const prev of started) Promise.resolve(prev).catch(() => {});
					throw box.error;
				}
				if (syncErr !== null) {
					if (isRedisDisconnectError(syncErr)) {
						for (const prev of started) Promise.resolve(prev).catch(() => {});
						throw syncErr;
					}
					started.push([syncErr, null]);
					continue;
				}
				started.push(pending.then((result) => [null, result], (err) => {
					if (isRedisDisconnectError(err)) throw err;
					return [err, null];
				}));
			}
			return Promise.all(started);
		}

		// Build a pipeline/transaction collector. Chained command calls accumulate;
		// exec() runs them through execBatch.
		function makeBatch() {
			const commands = [];
			// Like ioredis, a batch offers only the scripts defined before it was
			// created; one defined later is not a method of this batch.
			const defined = new Set(evalShapedCommands);
			const p = new Proxy({}, {
				get(_, method) {
					if (method === 'exec') {
						return () => execBatch(commands);
					}
					if (evalShapedCommands.has(method) && !defined.has(method)) return undefined;
					return (...args) => {
						commands.push({ method, args });
						return p;
					};
				}
			});
			return p;
		}

		return r;
	}

	const redis = mockRedis();

	return {
		redis,
		keyPrefix,
		key(k) { return keyPrefix + k; },
		duplicate(overrides) { return redis.duplicate(overrides); },
		async quit() {},
		// Test helpers
		_store: store,
		_sortedSets: sortedSets,
		_hashes: hashes,
		_streams: streams,
		_pubsubHandlers: pubsubHandlers,
		_functionLibraries: functionLibraries,
		_registerFunction(funcName, handler) {
			registeredFunctions.set(funcName, handler);
		},
		_unregisterFunction(funcName) {
			registeredFunctions.delete(funcName);
		},
		// Cluster-mode introspection. `_cluster` reports whether the multi-slot
		// hazard is modeled; `_slotOf` and `_nodeOf` expose the same slot->node
		// mapping the batch executor uses, so a test can build a key pair that is
		// guaranteed same-node (a batch that must succeed) or cross-node (a batch
		// whose off-node commands must no-op).
		_cluster: clusterMode,
		_slotOf(key) { return keySlot(String(key)); },
		_nodeOf(key) { return Math.floor(keySlot(String(key)) / Math.ceil(16384 / nodeCount)); },
		// Deterministic command fault injection controls (READONLY, OOM, NOSCRIPT, DISCONNECT).
		_injectFault(spec) { faultController.injectFault(spec); },
		_setCommandFaults(faults) { faultController.setConfig(faults); },
		_clearFaults() { faultController.clear(); },
		_faultStats() { return faultController.stats(); }
	};
}
