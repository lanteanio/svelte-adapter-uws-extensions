import { isDeepStrictEqual } from 'node:util';
import { createHash } from 'node:crypto';
import { createMockLua, hasLua } from './_mock-lua.js';
import { wallEpoch, randomU32, setTimer } from '../shared/runtime.js';
import { keySlot } from '../shared/cluster.js';
import { evaluateAlarmGeneration } from './_alarm-generation.js';
import { topicTenantScope } from '../shared/tenant-topic.js';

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
 * Fidelity here is load-bearing. A double that matches loosely lets a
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
 * @param {{ cluster?: boolean, nodeCount?: number }} [options] - When
 *   `cluster` is true the double models a multi-master cluster topology: a
 *   pipeline or transaction that spans more than one node's slots silently
 *   no-ops the off-node commands (the ioredis multi-slot hazard), so a
 *   cross-slot batch that would break in production is catchable in a unit test.
 *   `nodeCount` (default 3) sets how many masters the slot space is split across.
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
	// pruning, HEXPIRE/HTTL, XADD stream ids, the TIME command, and the rate-limit
	// / ban evaluators) reads through here, so they all advance in lockstep with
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

	// Millisecond timestamp derived through the TIME command, recombined exactly
	// as the real token-bucket / ban Lua does:
	//   `tonumber(t[1]) * 1000 + floor(tonumber(t[2]) / 1000)`.
	// Scripts that the real Lua clocks with `redis.call('TIME')` MUST source their
	// `now` here, not from a raw wall read, so the mirrored-JS path matches the
	// Lua bit-for-bit (the sub-ms jitter in TIME is discarded by floor(/1000), so
	// this round-trips back to serverNowMs() at millisecond resolution).
	function evalTimeNowMs() {
		const t = timeReply();
		return Number(t[0]) * 1000 + Math.floor(Number(t[1]) / 1000);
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
		const [aMs, aSeq] = a.split('-').map(Number);
		const [bMs, bSeq] = b.split('-').map(Number);
		if (aMs !== bMs) return aMs - bMs;
		return aSeq - bSeq;
	}

	function parseStreamRange(s) {
		if (s === '-') return { id: '0-0', exclusive: false };
		if (s === '+') return { id: '99999999999999-99999999999999', exclusive: false };
		const exclusive = String(s).startsWith('(');
		const raw = exclusive ? String(s).slice(1) : String(s);
		const id = raw.includes('-') ? raw : raw + '-0';
		return { id, exclusive };
	}

	function mockRedis() {
		const listeners = new Map();
		const subscribedChannels = new Set();
		const subscribedPatterns = new Set();
		const shardedChannels = new Set();

		const commands = {
			// String ops
			get(key) { pruneExpiredString(key); return store.has(key) ? store.get(key) : null; },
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
			incr(key) {
				pruneExpiredString(key); // an expired counter restarts at 0, TTL cleared
				const value = store.get(key) ?? '0';
				if (!/^(?:0|-?[1-9][0-9]{0,18})$/.test(value)) throw new Error('ERR value is not an integer or out of range');
				const previous = BigInt(value);
				if (previous < -9223372036854775808n || previous > 9223372036854775807n) throw new Error('ERR value is not an integer or out of range');
				if (previous === 9223372036854775807n) throw new Error('ERR increment or decrement would overflow');
				const next = previous + 1n;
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
				const [score, member] = args;
				if (mode === 'XX' && !sortedSets.has(key)) return 0;
				if (!sortedSets.has(key)) sortedSets.set(key, []);
				const set = sortedSets.get(key);
				// Real Redis ZADD upserts: a sorted set holds unique members, so an
				// existing member's score is updated in place rather than duplicated.
				// Returns the count of NEW members added (0 on a pure update).
				const existing = set.find((e) => String(e.member) === String(member));
				if ((existing && mode === 'NX') || (!existing && mode === 'XX')) return 0;
				let added = 0;
				if (existing) {
					existing.score = Number(score);
				} else {
					set.push({ score: Number(score), member });
					added = 1;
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
				return entry ? String(entry.score) : null;
			},
			zcount(key, min, max) {
				const set = sortedSets.get(key);
				if (!set) return 0;
				const lo = min === '-inf' ? -Infinity : Number(min);
				const hi = max === '+inf' ? Infinity : Number(max);
				let n = 0;
				for (const e of set) if (e.score >= lo && e.score <= hi) n++;
				return n;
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
				return String(scores).toUpperCase() === 'WITHSCORES' ? entries.flatMap(entry => [entry.member, String(entry.score)]) : entries.map(entry => entry.member);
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
				const set = sortedSets.get(key);
				if (!set) return [];
				const lo = min === '-inf' ? -Infinity : Number(min);
				const hi = max === '+inf' ? Infinity : Number(max);
				let result = set.filter((e) => e.score >= lo && e.score <= hi).map((e) => e.member);
				const limitIdx = extra.indexOf('LIMIT');
				if (limitIdx !== -1) {
					const offset = Number(extra[limitIdx + 1]);
					const count = Number(extra[limitIdx + 2]);
					result = result.slice(offset, offset + count);
				}
				return result;
			},
			zremrangebyrank(key, start, stop) {
				const set = sortedSets.get(key);
				if (!set) return 0;
				const removed = set.splice(start, stop - start + 1);
				return removed.length;
			},
			zremrangebyscore(key, min, max) {
				const set = sortedSets.get(key);
				if (!set) return 0;
				// Inclusive bounds only (the exclusive `(` prefix is treated as
				// inclusive; 1ms of slack is immaterial against a multi-second TTL).
				const lo = min === '-inf' ? -Infinity : Number(typeof min === 'string' && min[0] === '(' ? min.slice(1) : min);
				const hi = max === '+inf' ? Infinity : Number(typeof max === 'string' && max[0] === '(' ? max.slice(1) : max);
				let removed = 0;
				for (let i = set.length - 1; i >= 0; i--) {
					if (set[i].score >= lo && set[i].score <= hi) { set.splice(i, 1); removed++; }
				}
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
						const [lastMs, lastSeq] = lastId.split('-').map(Number);
						resolvedId = ms <= lastMs
							? `${lastMs}-${lastSeq + 1}`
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
				const endCmp = parseStreamRange(end);
				const out = [];
				for (const entry of stream) {
					if (compareStreamIds(entry.id, startCmp.id) < 0) continue;
					if (startCmp.exclusive && entry.id === startCmp.id) continue;
					if (compareStreamIds(entry.id, endCmp.id) > 0) break;
					if (endCmp.exclusive && entry.id === endCmp.id) continue;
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
				pruneExpiredFields(key);
				if (!hashes.has(key)) hashes.set(key, new Map());
				const h = hashes.get(key);
				const fs = String(field);
				const next = (Number(h.get(fs)) || 0) + Number(delta);
				h.set(fs, String(next));
				return next;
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
			const result = [];
			for (const { member } of sortedSets.get(key) ?? []) {
				const bytes = Buffer.from(String(member));
				const lo = lower === '-' ? 1 : lower === '+' ? -1 : bytes.compare(lower.bytes);
				const hi = upper === '+' ? -1 : upper === '-' ? 1 : bytes.compare(upper.bytes);
				if ((lo > 0 || (lo === 0 && lower.inclusive)) && (hi < 0 || (hi === 0 && upper.inclusive))) result.push(String(member));
			}
			if (reverse) result.reverse();
			if (!limit.length) return result;
			if (limit.length !== 3 || String(limit[0]).toUpperCase() !== 'LIMIT') throw new Error('ERR syntax error');
			const offset = Number(limit[1]), count = Number(limit[2]);
			if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(count)) throw new Error('ERR value is not an integer or out of range');
			return offset < 0 ? [] : result.slice(offset, count < 0 ? undefined : offset + count);
		}

		function luaServer() {
			return interpreter ??= createMockLua((name, args) => {
				if (!Object.hasOwn(commands, name)) throw new Error('ERR Unknown Redis command called from script: ' + name);
				const reply = commands[name](...args);
				if (name === 'hgetall') return Object.entries(reply).flat();
				if ((name === 'set' || name === 'hmset') && reply === 'OK') return { ok: 'OK' };
				return reply;
			});
		}

		const r = {
			...Object.fromEntries(Object.entries(commands).map(([name, command]) => [name, async (...args) => command(...args)])),
			async subscribe(...channels) {
				// Real ioredis SUBSCRIBE accepts variadic channels and reports
				// the new total count. Single-arg callers continue to work.
				for (const ch of channels) subscribedChannels.add(ch);
				return subscribedChannels.size;
			},
			async unsubscribe(...channels) {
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
				subscribedPatterns.add(pattern);
				return 1;
			},
			async punsubscribe(pattern) {
				subscribedPatterns.delete(pattern);
				return 1;
			},
			// Sharded pub/sub. In a single-process mock there is no actual
			// shard topology, so SPUBLISH / SSUBSCRIBE behave the same as
			// regular pub/sub but dispatched on a separate `smessage`
			// channel set so consumers using one model don't see traffic
			// from the other.
			async spublish(channel, message) {
				for (const handler of pubsubHandlers) {
					if (handler.shardedChannels && handler.shardedChannels.has(channel)) {
						const listener = handler.listeners.get('smessage');
						if (listener) listener(channel, message);
					}
				}
				return 1;
			},
			async ssubscribe(...channels) {
				for (const ch of channels) shardedChannels.add(ch);
				return channels.length;
			},
			async sunsubscribe(...channels) {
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
			async info(/* section */) {
				return r._info ?? '# Server\nredis_version:7.4.0\n';
			},

			// Redis TIME command. Returns [unixSeconds, microseconds] as strings,
			// the exact shape real Redis (and ioredis's `.time()`) return, sourced
			// from the server clock seam. The clock-skew sampler (redis/clock-skew.js)
			// and any caller that wants a clock-skew-safe timestamp read this; under
			// a seeded simulation harness it returns the virtual clock, so skew is
			// reproducible or deliberately injectable with no real Redis.
			async time() {
				return timeReply();
			},

			// Explicit test handlers override the corresponding loaded Lua function.
			async function(subcommand, ...args) {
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
					if (hasLua) {
						const next = luaServer().library(code);
						for (const [otherName, other] of luaLibraries) {
							if (otherName !== libname && [...next.functions.keys()].some(name => other.functions.has(name))) {
								next.close();
								throw new Error('ERR Function already exists');
							}
						}
						luaLibraries.get(libname)?.close();
						luaLibraries.set(libname, next);
					}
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
				switch (String(subcommand).toUpperCase()) {
					case 'LOAD':
						if (hasLua) luaServer().compile(args[0]);
						return cacheScript(args[0]);
					case 'EXISTS': return args.map(sha => scriptsByDigest.has(String(sha).toLowerCase()) ? 1 : 0);
					case 'FLUSH': scriptDigests.clear(); scriptsByDigest.clear(); interpreter?.flush(); return 'OK';
					default: throw new Error('ERR unknown SCRIPT subcommand');
				}
			},

			async evalsha(sha, numKeys, ...args) {
				const script = scriptsByDigest.get(String(sha).toLowerCase());
				if (script === undefined) throw new Error('NOSCRIPT No matching script. Please use EVAL.');
				return r.eval(script, numKeys, ...args);
			},

			async eval(script, numKeys, ...args) {
				if (hasLua && !scriptDigests.has(script)) luaServer().compile(script);
				cacheScript(script);
				// These guarantees depend on the exact script body, including guards,
				// numeric comparisons and expiry calls. The marker selects the VM;
				// every statement and every Redis call comes from the source.
				if (hasLua && /PRESENCE_|SESSION_(?:ADOPT|ERASE|SETTLE)|DLQ_|REPLAY_(?:TOPIC|SEED|CLEAR)_|IDEM_|local v = redis\.call\('GET', KEYS\[1\]\)/.test(script)) {
					return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
				}
				if (script.includes('-- CURSOR_ERASE_V1')) {
					if (hasLua) return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
					return runAtomic(() => evalCursorErase(args));
				}
				if (script.includes('-- CURSOR_REMOVE_SNAPSHOT')) {
					if (hasLua) return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
					const [key, field, activation] = args;
					let current;
					try { current = JSON.parse(commands.hget(key, field))?.activation; } catch { /* malformed snapshots can be removed */ }
					if (activation !== '' && current > Number(activation)) return -1;
					return commands.hdel(key, field);
				}
				if (script.includes('-- CURSOR_SNAPSHOT_V1')) {
					if (hasLua) return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
					const [key, prefix, ttl] = args;
					const fields = [];
					for (let i = 3; i < args.length; i += 2) {
						const field = args[i], value = args[i + 1];
						const marker = commands.hget(key, prefix + field);
						if (marker !== null) {
							let erased, activation;
							try { erased = JSON.parse(marker)?.activation; activation = JSON.parse(value)?.activation; } catch { continue; }
							if ((typeof erased !== 'string' && typeof erased !== 'number') || erased === '' || !(activation > Number(erased))) continue;
						}
						fields.push(field, value);
					}
					if (fields.length) { commands.hset(key, ...fields); commands.expire(key, Number(ttl)); }
					return fields.length / 2;
				}
				if (script.includes('-- SMOOTH_')) return evalSmooth(script, args);
				if (script.includes('-- AGGREGATE_')) return evalAggregate(script, args);
				if (script.includes('-- WEBHOOK_ADMISSION_')) return evalWebhookAdmission(script, args);
				// Registry event routed by the user's row key; the key only
				// picks the node, the script publishes.
				if (script.includes('REGISTRY_ANNOUNCE')) {
					return r.publish(String(args[numKeys]), args[numKeys + 1]).then(() => 1);
				}
				if (script.includes('ORDERED_ALARM_GENERATIONS_V2')) {
					return evaluateAlarmGeneration(args, { sortedSets, hashes });
				}
				if (script.includes('-- DLQ_BACKGROUND_METRICS')) {
					const [lease, order, owner, leaseMs, ttlMs] = args;
					const existing = commands.get(lease);
					if (existing !== null && existing !== owner) return [0];
					commands.set(lease, owner, 'PX', Number(leaseMs));
					const time = serverNowMs();
					const min = Number(ttlMs) > 0 ? '(' + (time - Number(ttlMs)) : '-inf';
					const first = commands.zrangebyscore(order, min, '+inf', 'WITHSCORES', 'LIMIT', 0, 1);
					return [1, commands.zcount(order, min, '+inf'), first[1] ?? 0, time];
				}
				if (script.includes('-- DLQ_FENCE_CLOCK')) {
					const [fence, generationKey, ttl, generation] = args;
					pruneExpiredString(fence);
					pruneExpiredString(generationKey);
					const prior = store.get(fence) ?? null;
					const previousGeneration = store.get(generationKey) ?? null;
					const now = serverNowMs();
					if (ttl !== undefined) {
						store.set(fence, String(Math.max(now, Number(prior) || now)));
						stringExpiry.set(fence, now + Number(ttl));
						store.set(generationKey, generation);
						stringExpiry.set(generationKey, now + Number(ttl));
					}
					return [now, prior, previousGeneration];
				}
				for (const operation of ['ADD', 'DROP', 'PAGE_STATE', 'PAGE_BACKFILL', 'PAGE_PRUNE', 'READ_PAGE']) {
					if (script.startsWith('-- DLQ_' + operation)) return evalDeadLetter(numKeys, args, operation);
				}

				if (script.includes('RATELIMIT_LEGACY_UNLINK')) {
					const [key] = args;
					pruneExpiredString(key);
					return store.has(key) ? r.del(key) : 0;
				}
				if (script.includes('IDEM_OWNERSHIP')) return evalIdempotencyOwnership(args);
				if (script.includes('IDEM_ERASE_OWNER')) return evalIdempotencyErase(args, false);
				if (script.includes('IDEM_ERASE_LEGACY')) return evalIdempotencyErase(args, true);
				// live.forget cluster owner force-evict (membership HDEL +
				// in-script ownership check + leave-mirrored succession).
				// Marker-dispatched first: the script also mentions HDEL/HSET/
				// HGETALL, which later content sniffs would misroute.
				if (script.includes('OWNER_FORGET_EVICT')) {
					return evalOwnerForgetEvict(args);
				}
				// Ban script (atomic ban with Redis TIME)
				if (script.includes('-- RATELIMIT_MANUAL_BAN')) {
					return evalBanScript(args);
				}
				// Read-only / alternate-refill rate-limit scripts. EVERY rate-limit
				// script mentions bannedUntil and would otherwise route to the
				// SPENDING evaluator below; each carries a unique marker comment so a
				// read-only peek or a sliding/gcra consume is dispatched to the
				// matching evaluator FIRST (before COMPOSITE_CONSUME and bannedUntil).
				if (script.includes('-- PEEK_WINDOW')) {
					return evalPeekRateLimit(args);
				}
				if (script.includes('-- SLIDING_PEEK')) {
					return evalSlidingRateLimit(args, true);
				}
				if (script.includes('-- SLIDING_CONSUME')) {
					return evalSlidingRateLimit(args, false);
				}
				if (script.includes('-- GCRA_PEEK')) {
					return evalGcraRateLimit(args, true);
				}
				if (script.includes('-- GCRA_CONSUME')) {
					return evalGcraRateLimit(args, false);
				}
				if (script.includes('-- COMPOSITE_PEEK')) {
					return evalCompositeRateLimit(numKeys, args, true);
				}
				// Composite multi-dimension rate limit (all-or-nothing consume).
				// Dispatched before the single-bucket token bucket: both scripts
				// mention bannedUntil, the marker disambiguates.
				if (script.includes('COMPOSITE_CONSUME')) {
					return evalCompositeRateLimit(numKeys, args, false);
				}
				// Rate limit script (token bucket)
				if (script.includes('bannedUntil')) {
					return evalRateLimit(args);
				}
				// Replay topic registry and seed state (see redis/_replay-topics.js)
				if (script.includes('REPLAY_EPOCH_V1')) return evalReplayEpoch(args);
				if (script.includes('REPLAY_ERASE_WITH_FLOOR')) {
					const [key, floorKey, format, ...members] = args;
					let removed = 0;
					for (const member of members) {
						const score = format === 'stream' ? Number(member.split('-')[0]) : Number(commands.zscore(key, member));
						const count = format === 'stream' ? commands.xdel(key, member) : commands.zrem(key, member);
						removed += count;
						const floor = replayCallerFloor(floorKey);
						if (count && floor !== undefined && score > Number(floor)) store.set(floorKey, 'f:' + score);
					}
					return removed;
				}
				if (script.includes('REPLAY_READ_V1')) return evalReplayRead(args);
				if (script.includes('REPLAY_STREAM_READ_V1')) return evalReplayStreamRead(args);
				if (script.includes('REPLAY_TOPIC_RESERVE')) return evalReplayTopicReserve(args);
				if (script.includes('REPLAY_TOPIC_CANDIDATES')) return evalReplayTopicCandidates(args);
				if (script.includes('REPLAY_TOPIC_EVICT')) return evalReplayTopicEvict(args);
				if (script.includes('REPLAY_TOPIC_SETTLE')) return evalReplayTopicSettle(args);
				if (script.includes('REPLAY_TOPIC_TOUCH')) return evalReplayTopicTouch(args);
				if (script.includes('REPLAY_SEED_LEASE')) return evalReplaySeedLease(args);
				if (script.includes('REPLAY_SEED_PROBE')) return evalReplaySeedProbe(args);
				if (script.includes('REPLAY_SEED_PROGRESS')) return evalReplaySeedProgress(args);
				if (script.includes('REPLAY_SEED_FINISH')) return evalReplaySeedFinish(args);
				if (script.includes('REPLAY_CLEAR_TOPIC')) return evalReplayClearTopic(args);
				// Replay publish script (atomic incr + zadd + trim)
				if (script.includes('zremrangebyrank') && script.includes('cjson.encode')) {
					return evalReplayPublish(numKeys, args);
				}
				// Streams replay idempotent publish script (hget cache, then incr + xadd + hset)
				if (script.includes('xadd') && script.includes('hget') && script.includes('hset')) {
					return evalIdmpStreamReplayPublish(numKeys, args);
				}
				// Streams replay publish script (atomic incr + xadd MAXLEN)
				if (script.includes('xadd') && script.includes('MAXLEN')) {
					return evalStreamReplayPublish(numKeys, args);
				}
				if (script.includes('PRESENCE_FINALIZE')) return evalPresenceFinalize(args, numKeys);
				if (script.includes('PRESENCE_RESTORE')) return evalPresenceRestore(args, numKeys);
				if (script.includes('PRESENCE_ROLLBACK')) return evalPresenceRollback(args, numKeys);
				// Presence JOIN (Design G: per-user hash + per-topic hash, HPEXPIRE field TTL)
				if (script.includes('PRESENCE_JOIN') && script.includes('HPEXPIRE')) {
					return evalPresenceJoinG(args, numKeys);
				}
				// Presence UPDATE (field-level durable merge into the per-topic hash value)
				if (script.includes('PRESENCE_UPDATE')) {
					return evalPresenceUpdate(args);
				}
				// Presence LEAVE (HDEL, then count the live memberships left)
				if (script.includes('PRESENCE_LEAVE')) {
					return evalPresenceLeaveG(args, numKeys);
				}
				// Presence COUNT (live fields of the per-topic hash)
				if (script.includes('PRESENCE_COUNT')) {
					pruneExpiredFields(args[0]);
					return hashes.get(args[0])?.size ?? 0;
				}
				// Presence join script (hset + expire, no dedup scan) - legacy
				if (script.includes('hset') && script.includes('expire') && !script.includes('hdel') && !script.includes('suffix')) {
					return evalPresenceJoin(args);
				}
				// Presence leave script (hdel + check remaining by suffix) - legacy
				if (script.includes('hdel') && script.includes('suffix')) {
					return evalPresenceLeave(args);
				}
				// Stale field cleanup script (server-side HGETALL + HDEL)
				if (script.includes('CLEANUP_STALE')) {
					return evalCleanupStale(args);
				}
				// Count dedup script (presence: deduplicated by userKey via | separator)
				if (script.includes('seen[userKey] = true') && script.includes('pairs(seen)')) {
					return evalCountDedupScript(args);
				}
				// Count script (server-side live entry count)
				if (script.includes('count = count + 1') && !script.includes('hdel') && !script.includes('hset')) {
					return evalCountScript(args);
				}
				// List script (server-side presence list with dedup)
				if (script.includes('seen[userKey]') && script.includes('best[userKey]')) {
					return evalListScript(args);
				}
				if (script.includes('GROUP_LEAVE')) {
					const h = hashes.get(args[0]);
					h?.delete(args[1]);
					const now = Number(args[2]);
					const memberTtlMs = Number(args[3]);
					let liveCount = 0;
					for (const [field, value] of h ?? []) {
						try {
							const ts = JSON.parse(value)?.ts;
							if (ts && (now - ts) <= memberTtlMs) liveCount++;
							else h.delete(field);
						} catch {
							h.delete(field);
						}
					}
					return liveCount;
				}
				// Group join script (atomic capacity check + insert)
				if (script.includes('cjson.decode') && script.includes('liveCount')) {
					return evalGroupJoin(numKeys, args);
				}
				// Whole-hash TTL stays inert, matching this mock's EXPIRE surface.
				if (script.includes('IDEM_INDEX')) {
					if (!hashes.has(args[0])) hashes.set(args[0], new Map());
					hashes.get(args[0]).set(args[1], '1');
					return 1;
				}
				// Idempotency acquire (SET NX EX, then GET, distinguish pending vs result)
				if (script.includes("'NX', 'EX', ARGV[2]") && script.includes("return {0, '', 1}")) {
					return evalIdempotencyAcquire(args);
				}
				// Idempotency commit (compare-and-set: SET result iff owner token matches).
				// Matched before the fence scripts: both compare a stored value, the
				// IDEM_COMMIT marker disambiguates.
				if (script.includes('IDEM_COMMIT')) {
					return evalIdempotencyCommit(args);
				}
				// Idempotency abort and session record erasure (compare-and-delete:
				// DEL iff the stored value matches). Their DEL would otherwise look
				// like the fence-release script; the markers keep them distinct and
				// are matched first.
				// Session compare-and-set scripts, modelled from their text: an
				// optional GET comparison guarding one SET, with or without PX.
				if (script.includes('SESSION_ADOPT_RECORD') || script.includes('SESSION_SETTLE_MARKER')) {
					const [key, expected, next, ttlMs] = args;
					const withTtl = script.includes("redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])");
					if (!withTtl && !script.includes("redis.call('SET', KEYS[1], ARGV[2])")) throw new Error('mock-redis: unmodelled session script');
					pruneExpiredString(key);
					if (script.includes("if redis.call('GET', KEYS[1]) == ARGV[1] then") && store.get(key) !== expected) return 0;
					if (withTtl) await r.set(key, next, 'PX', ttlMs);
					else await r.set(key, next);
					return 1;
				}
				if (script.includes('IDEM_ABORT') || script.includes('SESSION_ERASE_RECORD')) {
					return evalIdempotencyAbort(args);
				}
				// Fence heartbeat (refresh PEXPIRE iff value matches)
				if (script.includes("redis.call('PEXPIRE'") && script.includes('v == ARGV[1]')) {
					return evalFenceHeartbeat(args);
				}
				// Fence release (DEL iff value matches)
				if (script.includes("redis.call('DEL', KEYS[1])") && script.includes('v == ARGV[1]')) {
					return evalFenceRelease(args);
				}
				if (script.includes('REGISTRY_REFRESH')) return evalRegistryRefresh(args);
				// Registry compare-and-delete (HGET instanceId, UNLINK iff matches)
				if (script.includes("'hget'") && script.includes("'unlink'") && script.includes('current == ours')) {
					return evalRegistryCompareDelete(args);
				}
				if (hasLua) return runAtomic(() => luaServer().evaluate(script, args.slice(0, numKeys), args.slice(numKeys)));
				throw new Error('mock-redis: unrecognized eval script');
			},

			// Scan
			async scan(cursor, ...args) {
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
				r[name] = async (numKeys, ...args) => r.eval(lua, numKeys, ...args);
				// Record the eval shape so commandKeys slots a pipelined call of
				// this command correctly (numKeys leads, then the keys).
				evalShapedCommands.add(String(name).toLowerCase());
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
				try {
					started.push(Promise.resolve(r[m](...args)).then((result) => [null, result], (err) => [err, null]));
				} catch (err) {
					started.push([err, null]);
				}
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

		// Rate limit Lua script simulation
		// Published test helpers keep the built-in storage scripts available
		// when the development Lua interpreter is absent.
		function evalCursorErase([key, field, marker, subject, expected, retry, userId, local, ts, ttl, channel, message, nonce, activation]) {
			const value = commands.hget(key, field);
			const prior = commands.hget(key, marker);
			const receipt = prior && JSON.parse(prior);
			let entry;
			if (value !== null) {
				try { entry = JSON.parse(value); } catch { return -1; }
				if (!entry || typeof entry !== 'object') return -1;
			}
			const selected = value !== null && ((expected && expected === value) ||
				(local === '1' && activation && entry.activation === Number(activation)));
			if (retry && retry !== prior) {
				if (receipt && receipt.state !== 'done' && (selected || receipt.subject === subject)) return -1;
				if (!selected) return 0;
				retry = '';
			}
			if (retry) {
				if (activation && receipt.activation && Number(receipt.activation) > Number(activation)) return -1;
				if (receipt.state === 'deleted' && value !== null && !selected && !expected) { commands.hdel(key, marker); return 0; }
				if (!activation) activation = receipt.activation ?? '';
			} else if (receipt && receipt.state !== 'done') return -1;
			if (value !== null) {
				if (typeof entry.activation === 'number') {
					if (activation && entry.activation > Number(activation)) {
						if (retry) commands.hdel(key, marker);
						return 0;
					}
					activation ||= String(entry.activation);
				}
				if (expected && value !== expected) return -1;
				const user = entry.user;
				if (user !== userId && user?.id !== userId && user?.userId !== userId) {
					if (retry) commands.hdel(key, marker);
					return 0;
				}
			} else if (!retry && (local !== '1' || expected || (receipt?.subject === subject && (!activation || receipt.activation === activation)))) return 0;
			const save = state => commands.hset(key, marker, JSON.stringify({ subject, activation, nonce, state, ts }));
			save('prepared');
			if (commands.pttl(key) < 0) commands.pexpire(key, Number(ttl) * 1000);
			commands.hdel(key, field);
			save('deleted');
			commands.publish(channel, JSON.stringify({ ...JSON.parse(message), activation }));
			save('done');
			return [1, activation];
		}

		function evalRateLimit(args) {
			const key = args[0];
			let maxPoints = Number(args[1]);
			const interval = Number(args[2]);
			const cost = Number(args[3]);
			const blockDuration = Number(args[4]);
			// ARGV[5]: emergency scale factor (optional). Mirror the Lua:
			// effective budget max(1, floor(maxPoints * scale)) + a mid-window
			// clamp below.
			const scale = args.length > 5 ? Number(args[5]) : 1;
			if (Number.isFinite(scale) && scale > 0 && scale !== 1) {
				maxPoints = Math.max(1, Math.floor(maxPoints * scale));
			}
			// Mirror the real Lua: obtain the timestamp via the TIME command
			// (clock-skew-safe) rather than a raw wall read, so this matches
			// CONSUME_SCRIPT and follows the seam clock under a harness.
			const now = evalTimeNowMs();

			if (!hashes.has(key)) hashes.set(key, new Map());
			const h = hashes.get(key);

			let pts = h.has('points') ? Number(h.get('points')) : null;
			let resetAt = h.has('resetAt') ? Number(h.get('resetAt')) : null;
			let bannedUntil = h.has('bannedUntil') ? Number(h.get('bannedUntil')) : null;

			if (pts === null) {
				pts = maxPoints;
				resetAt = now + interval;
				bannedUntil = 0;
			}

			if (bannedUntil > now) {
				return [0, 0, bannedUntil - now];
			}

			if (resetAt <= now) {
				pts = maxPoints;
				resetAt = now + interval;
			}

			if (pts > maxPoints) {
				pts = maxPoints;
			}

			if (pts >= cost) {
				pts -= cost;
				h.set('points', String(pts));
				h.set('resetAt', String(resetAt));
				h.set('bannedUntil', String(bannedUntil));
				return [1, pts, resetAt - now];
			}

			if (blockDuration > 0) {
				bannedUntil = now + blockDuration;
				h.set('points', String(pts));
				h.set('resetAt', String(resetAt));
				h.set('bannedUntil', String(bannedUntil));
				return [0, 0, blockDuration];
			}

			h.set('points', String(pts));
			h.set('resetAt', String(resetAt));
			h.set('bannedUntil', String(bannedUntil));
			return [0, Math.max(0, pts), resetAt - now];
		}

		// Read-only fixed-window peek simulation (PEEK_SCRIPT). Reports the verdict
		// a consume would return WITHOUT writing or creating the hash and WITHOUT
		// moving any counter.
		function evalPeekRateLimit(args) {
			const key = args[0];
			let maxPoints = Number(args[1]);
			const interval = Number(args[2]);
			const cost = Number(args[3]);
			const blockDuration = Number(args[4]);
			const scale = args.length > 5 ? Number(args[5]) : 1;
			if (Number.isFinite(scale) && scale > 0 && scale !== 1) {
				maxPoints = Math.max(1, Math.floor(maxPoints * scale));
			}
			const now = evalTimeNowMs();
			const h = hashes.get(key); // read-only: never create the hash
			let points = h && h.has('points') ? Number(h.get('points')) : null;
			let resetAt = h && h.has('resetAt') ? Number(h.get('resetAt')) : null;
			let bannedUntil = h && h.has('bannedUntil') ? Number(h.get('bannedUntil')) : null;
			if (points === null) {
				points = maxPoints;
				resetAt = now + interval;
				bannedUntil = 0;
			}
			if (bannedUntil > now) return [0, 0, bannedUntil - now];
			if (resetAt <= now) { points = maxPoints; resetAt = now + interval; }
			if (points > maxPoints) points = maxPoints;
			if (points >= cost) return [1, points - cost, resetAt - now];
			if (blockDuration > 0) return [0, 0, blockDuration];
			return [0, Math.max(0, points), resetAt - now];
		}

		// Sliding-window-counter simulation (SLIDING_SCRIPT / SLIDING_PEEK_SCRIPT).
		// `peekOnly` suppresses every write (and never creates the hash), so a peek
		// is a pure read.
		function evalSlidingRateLimit(args, peekOnly) {
			const key = args[0];
			let maxPoints = Number(args[1]);
			const interval = Number(args[2]);
			const cost = Number(args[3]);
			const blockDuration = Number(args[4]);
			const scale = args.length > 5 ? Number(args[5]) : 1;
			if (Number.isFinite(scale) && scale > 0 && scale !== 1) {
				maxPoints = Math.max(1, Math.floor(maxPoints * scale));
			}
			const now = evalTimeNowMs();
			const winStartNow = now - (now % interval);
			const existing = hashes.get(key);
			let curr = existing && existing.has('curr') ? Number(existing.get('curr')) : null;
			let prev = existing && existing.has('prev') ? Number(existing.get('prev')) : null;
			let windowStart = existing && existing.has('windowStart') ? Number(existing.get('windowStart')) : null;
			let bannedUntil = existing && existing.has('bannedUntil') ? Number(existing.get('bannedUntil')) : null;
			if (bannedUntil === null) bannedUntil = 0;
			if (curr === null) { curr = 0; prev = 0; windowStart = winStartNow; }
			if (bannedUntil > now) return [0, 0, bannedUntil - now];
			const elapsed = winStartNow - windowStart;
			if (elapsed >= interval * 2) { prev = 0; curr = 0; windowStart = winStartNow; }
			else if (elapsed >= interval) { prev = curr; curr = 0; windowStart = winStartNow; }
			if (curr > maxPoints) curr = maxPoints;
			const into = now - windowStart;
			let prevWeight = (interval - into) / interval;
			if (prevWeight < 0) prevWeight = 0;
			if (prevWeight > 1) prevWeight = 1;
			const weighted = curr + prev * prevWeight;
			const resetMs = windowStart + interval - now;
			function persist() {
				if (peekOnly) return;
				if (!hashes.has(key)) hashes.set(key, new Map());
				const h = hashes.get(key);
				h.set('curr', String(curr));
				h.set('prev', String(prev));
				h.set('windowStart', String(windowStart));
				h.set('bannedUntil', String(bannedUntil));
			}
			if (weighted + cost <= maxPoints) {
				curr = curr + cost;
				persist();
				return [1, Math.floor(Math.max(0, maxPoints - weighted - cost)), resetMs];
			}
			if (blockDuration > 0) {
				bannedUntil = now + blockDuration;
				persist();
				return [0, 0, blockDuration];
			}
			persist();
			return [0, Math.floor(Math.max(0, maxPoints - weighted)), resetMs];
		}

		// GCRA / leaky-bucket simulation (GCRA_SCRIPT / GCRA_PEEK_SCRIPT). `peekOnly`
		// suppresses every write (and never creates the hash).
		function evalGcraRateLimit(args, peekOnly) {
			const key = args[0];
			let maxPoints = Number(args[1]);
			const interval = Number(args[2]);
			const cost = Number(args[3]);
			const blockDuration = Number(args[4]);
			const scale = args.length > 5 ? Number(args[5]) : 1;
			if (Number.isFinite(scale) && scale > 0 && scale !== 1) {
				maxPoints = Math.max(1, Math.floor(maxPoints * scale));
			}
			const now = evalTimeNowMs();
			const emission = interval / maxPoints;
			const burst = interval;
			const existing = hashes.get(key);
			const tat = existing && existing.has('tat') ? Number(existing.get('tat')) : null;
			let bannedUntil = existing && existing.has('bannedUntil') ? Number(existing.get('bannedUntil')) : null;
			if (bannedUntil === null) bannedUntil = 0;
			if (bannedUntil > now) return [0, 0, bannedUntil - now];
			const tatEff = (tat !== null && tat > now) ? tat : now;
			const newTat = tatEff + emission * cost;
			const allowAt = newTat - burst;
			function persist(tatVal) {
				if (peekOnly) return;
				if (!hashes.has(key)) hashes.set(key, new Map());
				const h = hashes.get(key);
				h.set('tat', String(tatVal));
				h.set('bannedUntil', String(bannedUntil));
			}
			if (now >= allowAt) {
				persist(newTat);
				return [1, Math.max(0, Math.floor((now - allowAt) / emission)), Math.floor(newTat - now)];
			}
			if (blockDuration > 0) {
				bannedUntil = now + blockDuration;
				persist(tatEff);
				return [0, 0, blockDuration];
			}
			return [0, Math.max(0, Math.floor((now - (tatEff - burst)) / emission)), Math.ceil(allowAt - now)];
		}

		// Composite multi-dimension rate limit simulation. Mirrors
		// COMPOSITE_CONSUME_SCRIPT: load/refill/clamp every dimension without
		// writing, deny on the first tripped dimension (writing only its
		// auto-ban), or consume from all of them. With `peekOnly` it mirrors
		// COMPOSITE_PEEK_SCRIPT instead: identical verdict math, zero writes (not
		// even the tripped ban), and on allow it reports pts[i]-cost as remaining.
		// args: [key_1..key_N, n, cost, scale, (maxPoints, interval, blockDuration) x N]
		function evalCompositeRateLimit(numKeys, args, peekOnly) {
			const keys = args.slice(0, numKeys);
			const argv = args.slice(numKeys);
			const n = Number(argv[0]);
			const cost = Number(argv[1]);
			let scale = Number(argv[2]);
			if (!Number.isFinite(scale) || scale <= 0) scale = 1;
			const now = evalTimeNowMs();

			const pts = [];
			const resetAt = [];
			const banned = [];
			const maxPts = [];
			const intervalOf = [];
			const blockOf = [];
			let tripped = 0;
			let retryMs = 0;

			for (let i = 0; i < n; i++) {
				let maxPoints = Number(argv[3 + i * 3]);
				const interval = Number(argv[4 + i * 3]);
				const blockDuration = Number(argv[5 + i * 3]);
				if (scale !== 1) {
					maxPoints = Math.max(1, Math.floor(maxPoints * scale));
				}
				maxPts[i] = maxPoints;
				intervalOf[i] = interval;
				blockOf[i] = blockDuration;

				const h = hashes.get(keys[i]);
				let p = h && h.has('points') ? Number(h.get('points')) : null;
				let r = h && h.has('resetAt') ? Number(h.get('resetAt')) : null;
				let b = h && h.has('bannedUntil') ? Number(h.get('bannedUntil')) : null;
				if (p === null) {
					p = maxPoints;
					r = now + interval;
					b = 0;
				}
				if (r <= now) {
					p = maxPoints;
					r = now + interval;
				}
				if (p > maxPoints) {
					p = maxPoints;
				}
				pts[i] = p;
				resetAt[i] = r;
				banned[i] = b;

				if (tripped === 0) {
					if (b > now) {
						tripped = i + 1;
						retryMs = b - now;
					} else if (p < cost) {
						tripped = i + 1;
						retryMs = blockDuration > 0 ? blockDuration : r - now;
					}
				}
			}

			if (tripped !== 0) {
				const t = tripped - 1;
				if (!peekOnly && blockOf[t] > 0 && banned[t] <= now) {
					if (!hashes.has(keys[t])) hashes.set(keys[t], new Map());
					const h = hashes.get(keys[t]);
					h.set('points', String(pts[t]));
					h.set('resetAt', String(resetAt[t]));
					h.set('bannedUntil', String(now + blockOf[t]));
				}
				const out = [0, tripped, retryMs];
				for (let i = 0; i < n; i++) {
					out.push(banned[i] > now ? 0 : Math.max(0, pts[i]));
				}
				return out;
			}

			let minReset = null;
			for (let i = 0; i < n; i++) {
				pts[i] -= cost;
				if (!peekOnly) {
					if (!hashes.has(keys[i])) hashes.set(keys[i], new Map());
					const h = hashes.get(keys[i]);
					h.set('points', String(pts[i]));
					h.set('resetAt', String(resetAt[i]));
					h.set('bannedUntil', String(banned[i]));
				}
				const untilReset = resetAt[i] - now;
				if (minReset === null || untilReset < minReset) minReset = untilReset;
			}
			const out = [1, 0, minReset];
			for (let i = 0; i < n; i++) out.push(pts[i]);
			return out;
		}

		// Ban Lua script simulation
		function evalBanScript(args) {
			const key = args[0];
			const duration = Number(args[1]);
			const points = Number(args[2]);
			const interval = Number(args[3]);
			const refill = args[4];
			// BAN_SCRIPT clocks itself with redis.call('TIME'); mirror that.
			const now = evalTimeNowMs();
			if (duration > Number.MAX_SAFE_INTEGER - now || Math.ceil(duration + 60000) > Number.MAX_SAFE_INTEGER) {
				return 0;
			}

			const previousTtl = commands.pttl(key);
			if (!hashes.has(key)) hashes.set(key, new Map());
			const h = hashes.get(key);

			let seeded;
			if (refill === 'sliding') {
				seeded = !h.has('curr');
				if (seeded) h.set('curr', String(points));
				if (!h.has('prev')) h.set('prev', '0');
				if (!h.has('windowStart')) h.set('windowStart', String(now - (now % interval)));
			} else if (refill === 'gcra') {
				seeded = !h.has('tat');
				if (seeded) h.set('tat', String(now + interval));
			} else {
				seeded = !h.has('points');
				if (seeded) h.set('points', '0');
				if (!h.has('resetAt')) h.set('resetAt', String(now + interval));
			}
			h.set('bannedUntil', String(now + duration));
			let ttl = Math.ceil(duration + 60000);
			if (seeded) {
				const window = refill === 'sliding' ? 2 * interval : interval;
				ttl = Math.max(ttl, Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(window + 60000)));
			}
			if ((previousTtl < 0 && seeded) || (previousTtl >= 0 && previousTtl < ttl)) {
				commands.pexpire(key, ttl);
			}
			return 1;
		}

		// Presence join Lua script simulation
		// HSET + EXPIRE, always returns 1.  Cross-instance dedup was removed
		// from the real Lua script (O(N) scan per join was the bottleneck).
		function evalPresenceJoin(args) {
			const key = args[0];
			const field = args[1];
			const value = args[2];
			// args[3] = ttlSec (for EXPIRE, no-op in mock)

			if (!hashes.has(key)) hashes.set(key, new Map());
			hashes.get(key).set(field, value);

			return 1;
		}

		// Presence JOIN (Design G) - per-user hash + per-topic hash + HPEXPIRE.
		// Mirrors the Lua semantics: HSET + HPEXPIRE on userHash; newer-ts
		// conditional HSET on topicHash; HPEXPIRE on topicHash; returns 1 iff
		// userHash was empty before (caller broadcasts a join).
		function evalPresenceJoinG(args, numKeys = 2) {
			const [userHashKey, topicHashKey] = args, pendingKey = numKeys === 3 ? args[2] : null;
			const [instanceId, user, raw, ts, ttl, token] = args.slice(numKeys);
			if (pendingKey) pruneExpiredFields(pendingKey);
			pruneExpiredFields(userHashKey); pruneExpiredFields(topicHashKey);
			const first = !hashes.get(userHashKey)?.size;
			setPresenceField(userHashKey, instanceId, String(token ?? ts), ttl);
			const existing = hashes.get(topicHashKey)?.get(user);
			const previous = parsePresenceEntry(existing);
			if (!token) {
				const wrote = !previous || Number(ts) >= (Number(previous.ts) || 0);
				if (wrote) {
					const incoming = JSON.parse(raw);
					if (previous?.fields && typeof previous.fields === 'object') incoming.fields = previous.fields;
					setPresenceField(topicHashKey, user, JSON.stringify(incoming), ttl);
					removePresenceField(pendingKey, user);
				} else if (existing) setPresenceField(topicHashKey, user, existing, ttl);
				return [first ? 1 : 0, existing || null, wrote ? 1 : 0, 0, '', 0];
			}
			let metadata = parsePresenceEntry(hashes.get(pendingKey)?.get(user));
			if (first || !metadata || !isDeepStrictEqual(metadata.data, previous?.data)) {
				metadata = { epoch: token, version: 0, committedVersion: 0, ts: previous?.ts || 0, data: previous?.data };
			}
			const reserved = Number(ts) >= Math.max(Number(metadata.ts) || 0, Number(previous?.ts) || 0);
			let version = 0;
			if (reserved) {
				version = (Number(metadata.version) || 0) + 1;
				metadata.version = version; metadata.ts = Number(ts); metadata.token = token;
			}
			setPresenceField(pendingKey, user, JSON.stringify(metadata), ttl);
			if (existing) setPresenceField(topicHashKey, user, existing, ttl);
			return [first ? 1 : 0, existing || null, reserved ? 1 : 0, version, metadata.epoch, previous ? 0 : 1];
		}

		function parsePresenceEntry(raw) {
			try { const value = JSON.parse(raw); return value && typeof value === 'object' ? value : null; }
			catch { return null; }
		}

		function removePresenceField(key, field) {
			if (!key) return;
			hashes.get(key)?.delete(field); clearFieldExpiry(key, [field]);
			if (hashes.get(key)?.size === 0) hashes.delete(key);
		}

		function setPresenceField(key, field, value, ttl) {
			if (!hashes.has(key)) hashes.set(key, new Map());
			hashes.get(key).set(field, value);
			let expiry = hashFieldExpiry.get(key);
			if (!expiry) { expiry = new Map(); hashFieldExpiry.set(key, expiry); }
			expiry.set(field, serverNowMs() + Number(ttl));
		}

		function evalPresenceFinalize(args, numKeys = 2) {
			const [userHashKey, topicHashKey] = args, pendingKey = numKeys === 3 ? args[2] : null;
			const [instanceId, user, token, epoch, versionArg, data, tsArg, ttl] = args.slice(numKeys);
			if (pendingKey) pruneExpiredFields(pendingKey);
			pruneExpiredFields(userHashKey); pruneExpiredFields(topicHashKey);
			if (!hashes.get(userHashKey)?.has(instanceId)) return null;
			let raw = hashes.get(topicHashKey)?.get(user);
			const previous = parsePresenceEntry(raw), metadata = parsePresenceEntry(hashes.get(pendingKey)?.get(user));
			if (!metadata) return null;
			const version = Number(versionArg), ts = Number(tsArg);
			if (metadata.epoch !== epoch || (Number(metadata.version) || 0) < version) return null;
			if (!isDeepStrictEqual(metadata.data, previous?.data)) return raw ? [raw, 0, ''] : null;
			if ((version === 0 && !previous) || version > (Number(metadata.committedVersion) || 0)) {
				const incoming = { data: JSON.parse(data), ts: Math.max(Number(previous?.ts) || 0, ts) };
				if (previous?.fields && typeof previous.fields === 'object') incoming.fields = previous.fields;
				if (!previous) metadata.createdToken = token;
				metadata.data = incoming.data; metadata.committedVersion = version; metadata.committedToken = token;
				raw = JSON.stringify(incoming);
				setPresenceField(topicHashKey, user, raw, ttl);
				setPresenceField(pendingKey, user, JSON.stringify(metadata), ttl);
			}
			return raw ? [raw, metadata.createdToken === token ? 1 : 0, metadata.committedToken || ''] : null;
		}

		// live.forget owner force-evict - removes the user's membership fields,
		// checks ownership in-script, and mirrors the realtime leave script's
		// succession (lowest join seq, lexicographic tie-break) or vacates the
		// emptied room. Returns [ownerOrEmpty, reason, touchedFieldCount] with
		// reason '' when ownership did not change. Whole-key EXPIRE refreshes
		// are not modeled (the double does not track hash-key TTLs).
		function evalOwnerForgetEvict(args) {
			const key = args[0];
			const k = String(args[1]);
			pruneExpiredFields(key);
			const h = hashes.get(key);
			if (!h) return ['', '', 0];
			let removed = 0;
			if (h.delete('j:' + k)) removed++;
			if (h.delete('n:' + k)) removed++;
			const o = h.get('o');
			if (o == null || o !== k) {
				if (h.size === 0) hashes.delete(key);
				return [o == null ? '' : o, '', removed];
			}
			let best = null;
			let bestSeq = null;
			for (const [f, v] of h) {
				if (!f.startsWith('j:')) continue;
				const cand = f.slice(2);
				const s = Number(v);
				if (bestSeq === null || s < bestSeq || (s === bestSeq && cand < best)) {
					best = cand;
					bestSeq = s;
				}
			}
			if (best !== null) {
				h.set('o', best);
				return [best, 'succeeded', removed + 1];
			}
			h.delete('o');
			h.delete('q');
			if (h.size === 0) hashes.delete(key);
			return ['', 'vacated', removed + 1];
		}

		function evalPresenceRestore(args, numKeys) {
			const [membershipKey, topicKey, pendingKey] = args;
			const [instance, user, expected, selected, ts, ttl, authority, token] = args.slice(numKeys);
			for (const key of [membershipKey, topicKey, pendingKey]) pruneExpiredFields(key);
			if (!hashes.get(membershipKey)?.has(instance)) return null;
			const value = parsePresenceEntry(hashes.get(topicKey)?.get(user));
			if (!value || !isDeepStrictEqual(value.data, JSON.parse(expected))) return null;
			const metadata = parsePresenceEntry(hashes.get(pendingKey)?.get(user));
			if (!metadata || !authority || metadata.committedToken !== authority) return null;
			if (!isDeepStrictEqual(metadata.data, value.data)) return null;
			value.data = JSON.parse(selected);
			value.ts = Math.max(Number(value.ts) || 0, Number(ts));
			const raw = JSON.stringify(value);
			setPresenceField(topicKey, user, raw, ttl);
			metadata.data = value.data; metadata.committedToken = token;
			setPresenceField(pendingKey, user, JSON.stringify(metadata), ttl);
			return [raw, token];
		}

		function evalPresenceRollback(args, numKeys = 2) {
			const [userHashKey, topicHashKey] = args, pendingKey = numKeys === 3 ? args[2] : null;
			const [instanceId, user, token, remove] = args.slice(numKeys);
			if (pendingKey) pruneExpiredFields(pendingKey);
			pruneExpiredFields(userHashKey); pruneExpiredFields(topicHashKey);
			const members = hashes.get(userHashKey);
			if (remove === '1' && members?.get(instanceId) === token) removePresenceField(userHashKey, instanceId);
			if (!members?.size) {
				const removed = hashes.get(topicHashKey)?.get(user);
				removePresenceField(pendingKey, user); removePresenceField(topicHashKey, user);
				return [removed || null, 0, removed ? 1 : 0];
			}
			const raw = hashes.get(topicHashKey)?.get(user);
			const metadata = parsePresenceEntry(hashes.get(pendingKey)?.get(user));
			return [raw || null, metadata?.committedToken === token ? 1 : 0, 0];
		}

		// Presence LEAVE (Design G) - HDEL my instanceId from per-user hash,
		// live-membership check, conditional HDEL from per-topic hash if none remain.
		function evalPresenceLeaveG(args, numKeys = 2) {
			const userHashKey = args[0];
			const topicHashKey = args[1];
			const pendingKey = numKeys === 3 ? args[2] : null;
			const instanceId = args[numKeys];
			const userKeyStr = args[numKeys + 1];

			pruneExpiredFields(userHashKey);
			const userHash = hashes.get(userHashKey);
			if (userHash) {
				userHash.delete(instanceId);
				clearFieldExpiry(userHashKey, [instanceId]);
				if (userHash.size === 0) hashes.delete(userHashKey);
			}

			const remaining = hashes.get(userHashKey);
			const isFullyGone = !remaining || remaining.size === 0;
			if (isFullyGone) {
				removePresenceField(pendingKey, userKeyStr);
				const topicHash = hashes.get(topicHashKey);
				const visible = topicHash?.has(userKeyStr);
				if (topicHash) {
					topicHash.delete(userKeyStr);
					clearFieldExpiry(topicHashKey, [userKeyStr]);
					if (topicHash.size === 0) hashes.delete(topicHashKey);
				}
				// The leave broadcast rides the script, as on a real server.
				const channel = args[numKeys + 2];
				const message = args[numKeys + 3];
				if (visible && message) r.publish(channel, message);
				return visible ? 1 : 0;
			}
			return 0;
		}

		// Presence UPDATE (field-level) Lua script simulation. Mirrors
		// UPDATE_SCRIPT: merge changed DURABLE fields into the per-topic hash
		// value's `fields`, bump ts, refresh the field TTL. Returns 1 if applied,
		// 0 if the user is not present on the topic.
		function evalPresenceUpdate(args) {
			const topicHashKey = args[0];
			const userKey = args[1];
			const durableJson = args[2];
			const newTs = Number(args[3]);
			const ttlMs = Number(args[4]);

			pruneExpiredFields(topicHashKey);
			const topicHash = hashes.get(topicHashKey);
			if (!topicHash || !topicHash.has(userKey)) return 0;
			let parsed;
			try { parsed = JSON.parse(topicHash.get(userKey)); } catch { return 0; }
			if (!parsed || typeof parsed !== 'object') return 0;
			let durable;
			try { durable = JSON.parse(durableJson); } catch { return 0; }
			if (!durable || typeof durable !== 'object') return 0;
			if (!parsed.fields || typeof parsed.fields !== 'object') parsed.fields = {};
			// Define rather than assign: '__proto__' must be stored as ordinary
			// data like real Redis + cjson, not routed through the setter.
			for (const k of Object.keys(durable)) {
				Object.defineProperty(parsed.fields, k, { value: durable[k], writable: true, enumerable: true, configurable: true });
			}
			parsed.ts = newTs;
			topicHash.set(userKey, JSON.stringify(parsed));
			clearFieldExpiry(topicHashKey, [userKey]);
			let tex = hashFieldExpiry.get(topicHashKey);
			if (!tex) { tex = new Map(); hashFieldExpiry.set(topicHashKey, tex); }
			tex.set(userKey, serverNowMs() + ttlMs);
			return 1;
		}

		// Presence leave Lua script simulation
		function evalPresenceLeave(args) {
			const key = args[0];
			const field = args[1];
			const suffix = args[2];
			const now = Number(args[3]);
			const ttlMs = Number(args[4]);

			// hdel
			const h = hashes.get(key);
			if (h) {
				h.delete(field);
				if (h.size === 0) hashes.delete(key);
			}

			// Check remaining fields for suffix match, ignoring stale entries
			const remaining = hashes.get(key);
			if (remaining) {
				for (const [f, v] of remaining) {
					if (f.length >= suffix.length && f.slice(-suffix.length) === suffix) {
						try {
							const parsed = JSON.parse(v);
							if (parsed.ts && (now - parsed.ts) <= ttlMs) {
								return 0; // User still present on another live instance
							}
						} catch { /* skip */ }
					}
				}
			}
			return 1; // User is gone
		}

		// Group join Lua script simulation (2 keys: members, closed)
		function evalGroupJoin(numKeys, args) {
			const key = args[0];
			const closedFlag = numKeys >= 2 ? args[1] : null;
			const argOffset = numKeys;
			const maxMembers = Number(args[argOffset]);
			const memberId = args[argOffset + 1];
			const memberData = args[argOffset + 2];
			const now = Number(args[argOffset + 3]);
			const memberTtlMs = Number(args[argOffset + 4]);

			if (closedFlag && store.get(closedFlag) === '1') {
				return [-1];
			}

			if (!hashes.has(key)) hashes.set(key, new Map());
			const h = hashes.get(key);

			let liveCount = 0;
			const toRemove = [];
			const live = [];
			for (const [f, v] of h) {
				try {
					const val = JSON.parse(v);
					if (val.ts && (now - val.ts) <= memberTtlMs) {
						liveCount++;
						live.push(v);
					} else {
						toRemove.push(f);
					}
				} catch {
					toRemove.push(f);
				}
			}
			for (const f of toRemove) h.delete(f);

			if (liveCount >= maxMembers) {
				return [0];
			}
			h.set(memberId, memberData);
			live.push(memberData);
			return [1, liveCount + 1, ...live];
		}

		// Replay per-topic fresh-space gate shared by the three publish scripts:
		// a missing seq key is a fresh seq space, which needs a reserved
		// drawn epoch (0 = none passed). Returns false when the script must
		// answer -1 without writing.
		function replayCallerFloor(key) {
			const state = store.get(key);
			return state?.startsWith('f:') ? state.slice(2) : undefined;
		}

		function replayVacantToken(key) {
			const state = store.get(key);
			return state && /^\d+$/.test(state) ? state : undefined;
		}

		function replayFreshSpace(seqKey, bufKey, epochKey, drawn, vacantKey = null) {
			pruneExpiredString(seqKey);
			if (store.has(seqKey)) return true;
			if (drawn === 0) return false;
			r.del(bufKey);
			// A new seq space adopts the topic's vacant generation (VACANT_EPOCH).
			if (vacantKey !== null) pruneExpiredString(vacantKey);
			const adopted = vacantKey === null ? undefined : replayVacantToken(vacantKey);
			if (adopted !== undefined) {
				r.del(vacantKey);
				store.set(epochKey, adopted);
			} else {
				store.set(epochKey, replayFreshEpoch(epochKey, drawn));
			}
			return true;
		}

		// The drawn epoch, unless it equals the epoch still stored for the
		// topic, then the next value within 1 .. 2^32 - 1 (as FRESH_EPOCH does).
		function replayFreshEpoch(epochKey, drawn) {
			pruneExpiredString(epochKey);
			return store.get(epochKey) === String(drawn) ? String((Number(drawn) % 4294967295) + 1) : String(drawn);
		}

		// The vacant token of a topic with no seq space (VACANT_EPOCH): read, or
		// drawn and stored with its TTL when `create` is set; false otherwise.
		function replayVacantEpoch(epochKey, vacantKey, drawn, ttlSeconds, create) {
			pruneExpiredString(vacantKey);
			const token = replayVacantToken(vacantKey);
			if (token !== undefined) {
				if (create) stringExpiry.set(vacantKey, serverNowMs() + Number(ttlSeconds) * 1000);
				return token;
			}
			if (!create) return false;
			const fresh = replayFreshEpoch(epochKey, drawn);
			store.set(vacantKey, fresh);
			stringExpiry.set(vacantKey, serverNowMs() + Number(ttlSeconds) * 1000);
			return fresh;
		}

		// The current generation of a topic (seq space epoch or vacant token),
		// shared by EPOCH_SCRIPT and the read scripts.
		function replayCurrent(seqKey, epochKey, vacantKey, drawn, ttlSeconds, create) {
			pruneExpiredString(seqKey);
			if (store.has(seqKey)) {
				pruneExpiredString(epochKey);
				return { live: true, seq: store.get(seqKey), current: store.get(epochKey) ?? '0' };
			}
			const token = replayVacantEpoch(epochKey, vacantKey, drawn, ttlSeconds, create);
			return { live: false, seq: '0', current: token === false ? '' : token };
		}

		// args layout: [seqKey, epochKey, vacantKey, drawn, ttl, create]
		function evalReplayEpoch(args) {
			return replayCurrent(args[0], args[1], args[2], args[3], args[4], String(args[5]) === '1').current;
		}

		// args layout: [seqKey, bufKey, epochKey, vacantKey, sinceSeq, presented, drawn, ttl, create]
		function evalReplayRead(args) {
			const [seqKey, bufKey, epochKey, vacantKey, sinceSeq, presented, drawn, ttl, create, callerCursor, firstOnly] = args;
			const { live, seq, current } = replayCurrent(seqKey, epochKey, vacantKey, drawn, ttl, String(create) === '1');
			const floor = live ? replayCallerFloor(vacantKey) ?? '' : '';
			if ((floor === '' || String(callerCursor) !== '1') && String(presented) !== '' && String(presented) !== current) return [seq, current, 1, floor, []];
			if (!live) return [seq, current, 0, floor, []];
			const from = Number(sinceSeq) + 1;
			const set = sortedSets.get(bufKey) || [];
			return [seq, current, 0, floor, set.filter((e) => e.score >= from).slice(0, String(firstOnly) === '1' ? 1 : undefined).map((e) => e.member)];
		}

		// args layout: [seqKey, streamKey, epochKey, vacantKey, sinceSeq, presented, drawn, ttl, create]
		function evalReplayStreamRead(args) {
			const [seqKey, streamKey, epochKey, vacantKey, sinceSeq, presented, drawn, ttl, create, callerCursor, firstOnly] = args;
			const { live, seq, current } = replayCurrent(seqKey, epochKey, vacantKey, drawn, ttl, String(create) === '1');
			const floor = live ? replayCallerFloor(vacantKey) ?? '' : '';
			if ((floor === '' || String(callerCursor) !== '1') && String(presented) !== '' && String(presented) !== current) return [seq, current, 1, floor, []];
			if (!live) return [seq, current, 0, floor, []];
			const after = Number(sinceSeq);
			const entries = (streams.get(streamKey) || []).filter((e) => Number(String(e.id).split('-')[0]) > after);
			return [seq, current, 0, floor, entries.slice(0, String(firstOnly) === '1' ? 1 : undefined).map((e) => [e.id, e.fields.flat()])];
		}

		// Sorted-set helpers for the replay registry: unique members, ordered by
		// score then member like a real ZSET.
		function zsetEntries(key) {
			let set = sortedSets.get(key);
			if (!set) { set = []; sortedSets.set(key, set); }
			return set;
		}
		function zsetSort(set) {
			set.sort((a, b) => a.score - b.score || (String(a.member) < String(b.member) ? -1 : String(a.member) > String(b.member) ? 1 : 0));
		}
		// The `count` lowest entries, leaving out `skip` (the topic being
		// created is never its own eviction candidate).
		function zsetLowest(key, count, skip) {
			const set = sortedSets.get(key) || [];
			const out = [];
			for (let i = 0; i < set.length && out.length < count * 2; i++) {
				if (String(set[i].member) !== skip) out.push(String(set[i].member), String(set[i].score));
			}
			return out;
		}

		// The seed state hash the replay scripts share (see redis/_replay-topics.js).
		function replayGenerationHash(key) {
			if (!hashes.has(key)) hashes.set(key, new Map());
			return hashes.get(key);
		}

		// args layout: [seedKey, registryKey, topic, maxTopics, batch]
		function evalReplayTopicReserve(args) {
			const [seedKey, registryKey, topic] = args;
			const maxTopics = Number(args[3]);
			const batch = Number(args[4]);
			const nowMs = evalTimeNowMs();
			const seeded = hashes.get(seedKey)?.get('seeded') === '1' ? 1 : 0;
			const set = zsetEntries(registryKey);
			const existing = set.find((e) => String(e.member) === topic);
			if (existing) existing.score = nowMs;
			else set.push({ score: nowMs, member: topic });
			zsetSort(set);
			const over = Math.min(set.length - maxTopics, batch);
			return over > 0 ? [seeded, ...zsetLowest(registryKey, over, topic)] : [seeded];
		}

		// args layout: [seqKey, usedKey]
		function evalReplayTopicTouch(args) {
			pruneExpiredString(args[0]);
			if (!store.has(args[0])) return 0;
			store.set(args[1], String(evalTimeNowMs()));
			return 1;
		}

		function replaySeedLeaseHeld(gen, token) {
			return gen.get('lease') === String(token);
		}

		// args layout: [seedKey, token, leaseMs]
		function evalReplaySeedLease(args) {
			const gen = replayGenerationHash(args[0]);
			if (gen.get('seeded') === '1') return 2;
			const nowMs = evalTimeNowMs();
			const owner = gen.get('lease');
			if (owner && owner !== String(args[1]) && Number(gen.get('leaseUntil')) > nowMs) return 0;
			gen.set('lease', String(args[1]));
			gen.set('leaseUntil', String(nowMs + Number(args[2])));
			return 1;
		}

		// args layout: [seedKey, registryKey, token, leaseMs, node, cursor, ...topics]
		function evalReplaySeedProgress(args) {
			const gen = replayGenerationHash(args[0]);
			if (!replaySeedLeaseHeld(gen, args[2])) return 0;
			const nowMs = evalTimeNowMs();
			const set = zsetEntries(args[1]);
			for (let i = 6; i + 1 < args.length; i += 2) {
				const topic = String(args[i]);
				const age = Number(args[i + 1]);
				const score = Number.isFinite(age) && age >= 0 ? Math.max(nowMs - age, 0) : 0;
				if (!set.some((e) => String(e.member) === topic)) set.push({ score, member: topic });
			}
			zsetSort(set);
			if (set.length === 0) sortedSets.delete(args[1]);
			gen.set('cursor:' + args[4], String(args[5]));
			gen.set('leaseUntil', String(nowMs + Number(args[3])));
			return 1;
		}

		// args layout: [seqKey, bufKey, streamKey, epochKey, usedKey]
		function evalReplaySeedProbe(args) {
			pruneExpiredString(args[0]);
			if (!store.has(args[0])) {
				r.del(args[1], args[2], args[3], args[4]);
				if (replayVacantToken(args[5]) === undefined) r.del(args[5]);
				return -2;
			}
			const expireAt = stringExpiry.get(args[0]);
			return expireAt === undefined ? -1 : Math.max(0, expireAt - serverNowMs());
		}

		// args layout: [seedKey, registryKey, token]
		function evalReplaySeedFinish(args) {
			const gen = replayGenerationHash(args[0]);
			if (!replaySeedLeaseHeld(gen, args[2])) return -1;
			gen.clear();
			gen.set('seeded', '1');
			return (sortedSets.get(args[1]) || []).length;
		}

		// args layout: [registryKey, maxTopics, batch, topic]
		function evalReplayTopicCandidates(args) {
			const set = sortedSets.get(args[0]) || [];
			const over = Math.min(set.length - Number(args[1]), Number(args[2]));
			return over > 0 ? zsetLowest(args[0], over, String(args[3])) : [];
		}

		// args layout: [seqKey, bufKey, streamKey, epochKey, usedKey, vacantKey, score]
		function evalReplayTopicEvict(args) {
			const keys = args.slice(0, args.length - 1);
			const seen = Number(args[args.length - 1]);
			pruneExpiredString(keys[4]);
			const used = Number(store.get(keys[4]) || '0') || 0;
			if (used > seen) return [1, used];
			let removed = 0;
			for (const key of keys) {
				pruneExpiredString(key);
				if (store.has(key) || sortedSets.has(key) || hashes.has(key) || streams.has(key)) removed++;
			}
			r.del(...keys);
			return [0, removed];
		}

		// args layout: [registryKey, (topic, scoreRead, newScore | '')...]
		function evalReplayTopicSettle(args) {
			const set = sortedSets.get(args[0]);
			let removed = 0;
			if (!set) return 0;
			for (let i = 1; i + 2 < args.length; i += 3) {
				const topic = String(args[i]);
				const at = set.findIndex((e) => String(e.member) === topic);
				if (at === -1 || set[at].score !== Number(args[i + 1])) continue;
				if (String(args[i + 2]) === '') {
					set.splice(at, 1);
					removed++;
				} else {
					set[at].score = Number(args[i + 2]);
				}
			}
			zsetSort(set);
			if (set.length === 0) sortedSets.delete(args[0]);
			return removed;
		}

		// args layout: [seqKey, bufKey, epochKey, usedKey, vacantKey, drawn epoch, ttl]
		function evalReplayClearTopic(args) {
			const [seqKey, bufKey, epochKey, usedKey, vacantKey, drawn] = args;
			const usedAt = evalTimeNowMs();
			pruneExpiredString(seqKey);
			pruneExpiredString(vacantKey);
			// A topic with no seq space takes its vacant token as the epoch.
			const adopted = store.get(seqKey) === '0' ? store.get(epochKey) : store.has(seqKey) ? undefined : replayVacantToken(vacantKey);
			const epoch = adopted !== undefined ? adopted : replayFreshEpoch(epochKey, drawn);
			r.del(bufKey);
			store.set(vacantKey, 'c');
			stringExpiry.delete(vacantKey);
			store.set(seqKey, '0');
			stringExpiry.delete(seqKey);
			store.set(epochKey, epoch);
			stringExpiry.delete(epochKey);
			store.set(usedKey, String(usedAt));
			stringExpiry.delete(usedKey);
			return Number(epoch);
		}

		// Streams idempotent replay publish Lua script simulation
		// args layout: [idmpKey, seqKey, bufKey, epochKey, usedKey, requestId, maxSize, ttl, idmpTtl, event, dataJson, hexpireSupported, drawn epoch]
		function evalIdmpStreamReplayPublish(numKeys, args) {
			const idmpKey = args[0];
			const seqKey = args[1];
			const bufKey = args[2];
			const epochKey = args[3];
			const usedKey = args[4];
			const vacantKey = numKeys > 5 ? args[5] : null;
			const argv = args.slice(numKeys);
			const requestId = argv[0];
			const maxSize = Number(argv[1]);
			const idmpTtl = Number(argv[3]);
			const event = argv[4];
			const dataJson = argv[5];
			const hexpire = String(argv[6]) === '1';
			const usedAt = evalTimeNowMs();
			const generation = Number(argv[7]);

			// Match the real server: a per-field-expired dedup entry is gone before
			// the HGET, so it reads as a fresh publish.
			pruneExpiredFields(idmpKey);
			if (!hashes.has(idmpKey)) hashes.set(idmpKey, new Map());
			const idmp = hashes.get(idmpKey);
			pruneExpiredString(seqKey);
			const live = store.has(seqKey);
			if (live && replayCallerFloor(vacantKey) !== undefined) return ['mode', store.get(seqKey)];
			let curEpoch = parseInt(store.get(epochKey) || '0', 10);

			if (live && idmp.has(requestId)) {
				const cached = idmp.get(requestId);
				const sep = cached.indexOf(':');
				if (sep === -1) {
					// Legacy bare-seq (pre-versioning): honorable only while no reset
					// has given the topic an epoch; see the Lua for the rationale.
					if (curEpoch === 0) {
						return [1, parseInt(cached, 10)];
					}
				} else {
					const cachedEpoch = parseInt(cached.slice(0, sep), 10);
					const cachedSeq = parseInt(cached.slice(sep + 1), 10);
					if (cachedEpoch === curEpoch) {
						return [1, cachedSeq];
					}
					// Stale generation: fall through and re-publish into the current one.
				}
			}

			if (!replayFreshSpace(seqKey, bufKey, epochKey, generation, vacantKey)) return [-1, 0];
			if (!live) curEpoch = Number(store.get(epochKey));
			store.set(vacantKey, 'c');

			const seq = parseInt(store.get(seqKey) || '0', 10) + 1;
			store.set(seqKey, String(seq));

			const id = `${seq}-0`;
			if (!streams.has(bufKey)) streams.set(bufKey, []);
			const stream = streams.get(bufKey);
			stream.push({
				id,
				fields: [['v', '1'], ['event', event], ['data', dataJson]]
			});
			// This script's XADD counts toward the same retained last-id an
			// ordinary `xadd` reads, or the two writers disagree about the top.
			streamLastIds.set(bufKey, id);
			if (stream.length > maxSize) {
				stream.splice(0, stream.length - maxSize);
			}

			idmp.set(requestId, curEpoch + ':' + seq);
			if (idmpTtl > 0 && hexpire) {
				// Per-field HPEXPIRE (readable via pruneExpiredFields). The fallback
				// path (whole-hash EXPIRE) is a no-op stub in this mock, like `expire`.
				let ex = hashFieldExpiry.get(idmpKey);
				if (!ex) { ex = new Map(); hashFieldExpiry.set(idmpKey, ex); }
				ex.set(requestId, serverNowMs() + idmpTtl * 1000);
			}
			store.set(usedKey, String(usedAt));

			return [0, seq];
		}

		// Streams replay publish Lua script simulation
		// args layout: [seqKey, bufKey, epochKey, usedKey, maxSize, ttl, event, dataJson, generation]
		function evalStreamReplayPublish(numKeys, args) {
			const seqKey = args[0];
			const bufKey = args[1];
			const epochKey = args[2];
			const usedKey = args[3];
			const vacantKey = numKeys > 4 ? args[4] : null;
			const argv = args.slice(numKeys);
			const maxSize = Number(argv[0]);
			const event = argv[2];
			const dataJson = argv[3];
			const usedAt = evalTimeNowMs();
			const generation = Number(argv[4]);

			const given = argv[5] === '' || argv[5] === undefined ? undefined : Number(argv[5]);
			const floorKey = vacantKey;
			pruneExpiredString(seqKey);
			const current = Number(store.get(seqKey) || 0);
			if (current && (replayCallerFloor(floorKey) !== undefined) !== (given !== undefined)) return ['mode', String(current)];
			if (current && given !== undefined && given <= current) return ['order', String(current)];
			if (!replayFreshSpace(seqKey, bufKey, epochKey, generation, vacantKey)) return -1;
			if (given === undefined) store.set(floorKey, 'c');
			else if (!current) store.set(floorKey, 'f:' + (given - 1));
			const seq = given ?? current + 1;
			store.set(seqKey, String(seq));

			const id = `${seq}-0`;
			if (!streams.has(bufKey)) streams.set(bufKey, []);
			const stream = streams.get(bufKey);
			stream.push({
				id,
				fields: [['v', '1'], ['event', event], ['data', dataJson]]
			});
			// This script's XADD counts toward the same retained last-id an
			// ordinary `xadd` reads, or the two writers disagree about the top.
			streamLastIds.set(bufKey, id);
			if (stream.length > maxSize) {
				const removed = stream.splice(0, stream.length - maxSize);
				if (given !== undefined) store.set(floorKey, 'f:' + Math.max(Number(replayCallerFloor(floorKey)), Number(removed.at(-1).id.split('-')[0])));
			}
			store.set(usedKey, String(usedAt));
			return seq;
		}

		// Replay publish Lua script simulation
		// args layout: [seqKey, bufKey, epochKey, usedKey, event, dataJson, maxSize, ttl, generation]
		function evalReplayPublish(numKeys, args) {
			const seqKey = args[0];
			const bufKey = args[1];
			const epochKey = args[2];
			const usedKey = args[3];
			const vacantKey = numKeys > 4 ? args[4] : null;
			const argv = args.slice(numKeys);
			const event = argv[0];
			const dataJson = argv[1];
			const maxSize = Number(argv[2]);
			const usedAt = evalTimeNowMs();
			const generation = Number(argv[4]);

			const given = argv[5] === '' || argv[5] === undefined ? undefined : Number(argv[5]);
			const floorKey = vacantKey;
			pruneExpiredString(seqKey);
			const current = Number(store.get(seqKey) || 0);
			if (current && (replayCallerFloor(floorKey) !== undefined) !== (given !== undefined)) return ['mode', String(current)];
			if (current && given !== undefined && given <= current) return ['order', String(current)];
			if (!replayFreshSpace(seqKey, bufKey, epochKey, generation, vacantKey)) return -1;
			if (given === undefined) store.set(floorKey, 'c');
			else if (!current) store.set(floorKey, 'f:' + (given - 1));
			const seq = given ?? current + 1;
			store.set(seqKey, String(seq));

			// zadd a versioned, topic-less envelope (topic lives in the key).
			const data = JSON.parse(dataJson);
			const payload = JSON.stringify({ v: 1, seq, event, data });
			if (!sortedSets.has(bufKey)) sortedSets.set(bufKey, []);
			const set = sortedSets.get(bufKey);
			set.push({ score: seq, member: payload });
			set.sort((a, b) => a.score - b.score);

			// Trim
			if (set.length > maxSize) {
				const removed = set.splice(0, set.length - maxSize);
				if (given !== undefined) store.set(floorKey, 'f:' + Math.max(Number(replayCallerFloor(floorKey)), removed.at(-1).score));
			}
			store.set(usedKey, String(usedAt));

			return seq;
		}

		// Count dedup Lua script simulation (presence: deduplicated by userKey)
		function evalCountDedupScript(args) {
			const key = args[0];
			const now = Number(args[1]);
			const ttlMs = Number(args[2]);
			const h = hashes.get(key);
			if (!h) return 0;
			const seen = new Set();
			for (const [field, v] of h) {
				try {
					const parsed = JSON.parse(v);
					if (parsed.ts && (now - parsed.ts) <= ttlMs) {
						const sep = field.indexOf('|');
						const userKey = sep !== -1 ? field.slice(sep + 1) : field;
						seen.add(userKey);
					}
				} catch { /* skip */ }
			}
			return seen.size;
		}

		// Count Lua script simulation
		function evalCountScript(args) {
			const key = args[0];
			const now = Number(args[1]);
			const ttlMs = Number(args[2]);
			const h = hashes.get(key);
			if (!h) return 0;
			let count = 0;
			for (const [, v] of h) {
				try {
					const parsed = JSON.parse(v);
					if (parsed.ts && (now - parsed.ts) <= ttlMs) count++;
				} catch { /* skip */ }
			}
			return count;
		}

		// List Lua script simulation (presence list with per-user dedup)
		function evalListScript(args) {
			const key = args[0];
			const now = Number(args[1]);
			const ttlMs = Number(args[2]);
			const h = hashes.get(key);
			if (!h) return [];
			const seen = new Map();
			for (const [field, v] of h) {
				try {
					const parsed = JSON.parse(v);
					if (parsed.ts && (now - parsed.ts) <= ttlMs) {
						const sep = field.indexOf('|');
						const userKey = sep !== -1 ? field.slice(sep + 1) : field;
						const existing = seen.get(userKey);
						if (!existing || parsed.ts > existing.ts) {
							seen.set(userKey, { ts: parsed.ts, json: v });
						}
					}
				} catch { /* skip */ }
			}
			const out = [];
			for (const [k, v] of seen) {
				out.push(k, v.json);
			}
			return out;
		}

		// Dead-letter capture and removal (DLQ_ADD / DLQ_DROP): the same steps as
		// the Lua over the record hash, the failedAt order set, the record ->
		// tenant scope hash, the `<scope>/<padded id>` index, the per-scope
		// counts and the scope ranks, the capture receipts both ways, the
		// payload byte lengths and the optional tombstone. Key TTLs stay inert,
		// like this double's PEXPIRE surface.
		function evalDeadLetter(numKeys, args, operation) {
			const [seqKey, recsKey, orderKey, tenantKey, tenantOrderKey, sizeKey, rankKey, captureKey, ownerKey, bytesKey, pageKey, topicPageKey, pageMemberKey, epochKey, tombstoneKey, generationKey] = args.slice(0, numKeys).map(String);
			const argv = args.slice(numKeys).map(String);
			const pad = (id) => id.padStart(20, '0');
			const entry = (scope, id) => scope + '/' + pad(id);
			const hash = (key) => { if (!hashes.has(key)) hashes.set(key, new Map()); return hashes.get(key); };
			const hdel = (key, field) => {
				const h = hashes.get(key);
				const removed = h?.delete(field) ? 1 : 0;
				if (h && h.size === 0) hashes.delete(key);
				return removed;
			};
			const members = (key) => (sortedSets.get(key) ?? []).map((e) => String(e.member));
			const zscore = (key, member) => sortedSets.get(key)?.find((e) => String(e.member) === member)?.score;
			const zadd = (key, score, member) => {
				if (!sortedSets.has(key)) sortedSets.set(key, []);
				const set = sortedSets.get(key);
				const existing = set.find((e) => String(e.member) === member);
				if (existing) existing.score = score;
				else set.push({ score, member });
				set.sort((a, b) => a.score - b.score);
				return score;
			};
			const zrem = (key, member) => {
				const set = sortedSets.get(key);
				if (!set) return;
				const index = set.findIndex((e) => String(e.member) === member);
				if (index !== -1) set.splice(index, 1);
				if (set.length === 0) sortedSets.delete(key);
			};
			const zincr = (key, member, delta) => zadd(key, (zscore(key, member) ?? 0) + delta, member);
			// ZRANGEBYLEX LIMIT 0 1 over score-0 members: the lowest member.
			const lowest = (key, prefix = '') => members(key).filter((m) => m.startsWith(prefix)).sort()[0];
			const rankOf = (scope) => {
				const count = zscore(sizeKey, scope);
				const first = lowest(tenantOrderKey, scope + '/');
				if (count === undefined || first === undefined) return undefined;
				return String(999999999999999 - count).padStart(15, '0') + '/' + first.slice(scope.length + 1) + '/' + scope;
			};
			const rerank = (scope, change) => {
				const before = rankOf(scope);
				const result = change();
				const after = rankOf(scope);
				if (before !== after) {
					if (before !== undefined) zrem(rankKey, before);
					if (after !== undefined) zadd(rankKey, 0, after);
				}
				return result;
			};
			const drop = (id) => {
				const scoped = hashes.get(pageMemberKey)?.get(id);
				if (scoped !== undefined) {
					zrem(pageKey, scoped.slice(-37));
					zrem(topicPageKey, scoped);
					hdel(pageMemberKey, id);
				}
				const identity = hashes.get(ownerKey)?.get(id);
				if (identity !== undefined) {
					if (hashes.get(captureKey)?.get(identity) === id) hdel(captureKey, identity);
					hdel(ownerKey, id);
				}
				hdel(bytesKey, id);
				const scope = hashes.get(tenantKey)?.get(id);
				if (scope === undefined) { zrem(orderKey, id); return hdel(recsKey, id); }
				return rerank(scope, () => {
					hdel(tenantKey, id);
					zrem(tenantOrderKey, entry(scope, id));
					if (zincr(sizeKey, scope, -1) <= 0) zrem(sizeKey, scope);
					zrem(orderKey, id);
					return hdel(recsKey, id);
				});
			};
			const scopeOf = (json) => {
				let rec;
				try { rec = JSON.parse(json); } catch { return ''; }
				return (rec && typeof rec === 'object' ? topicTenantScope(rec.topic) : null) ?? '';
			};
			const scoreKey = (at) => {
				const bytes = Buffer.alloc(8);
				bytes.writeDoubleBE(at === 0 ? 0 : at);
				const bits = bytes.readBigUInt64BE(), sign = 1n << 63n;
				return (bits & sign ? BigInt.asUintN(64, ~bits) : bits ^ sign).toString(16).padStart(16, '0');
			};
			const pageMember = (score, id) => score + '/' + pad(id);
			function indexPage(at, id, topic) {
				const member = pageMember(scoreKey(at), id), scoped = topic + ':' + member;
				zadd(pageKey, 0, member);
				if (topic !== '') zadd(topicPageKey, 0, scoped);
				hash(pageMemberKey).set(id, scoped);
			}
			if (operation === 'DROP') return argv.slice(1).reduce((removed, id) => removed + drop(id), 0);
			if (operation === 'PAGE_STATE') return [store.get(epochKey) ?? '', members(orderKey).length, members(pageKey).length];
			if (operation === 'PAGE_BACKFILL') {
				const [id, topic, epoch] = argv;
				const at = zscore(orderKey, id);
				if (at === undefined || hashes.get(pageMemberKey)?.has(id)) return 0;
				if (!store.has(epochKey)) store.set(epochKey, epoch);
				indexPage(at, id, topic);
				return 1;
			}
			if (operation === 'PAGE_PRUNE') {
				const [after, limit] = argv;
				const batch = members(pageKey).sort().filter(m => after === '' || m > after).slice(0, Number(limit));
				for (const member of batch) {
					const id = /\/0*(\d+)$/.exec(member)?.[1];
					if (id !== undefined && zscore(orderKey, id) !== undefined) continue;
					zrem(pageKey, member);
					const scoped = id === undefined ? undefined : hashes.get(pageMemberKey)?.get(id);
					if (scoped !== undefined) {
						zrem(topicPageKey, scoped);
						hdel(pageMemberKey, id);
					}
				}
				return batch.length < Number(limit) ? '' : batch[batch.length - 1];
			}
			if (operation === 'READ_PAGE') {
				const [epoch, topic, at, id, limit, maxBytes, ttl, mode] = argv;
				if ((store.get(epochKey) ?? '') !== epoch) return [-1];
				const prefix = topic === '-' ? '' : topic + ':';
				const boundary = id ? prefix + pageMember(at, id) : null;
				const cutoff = Number(ttl) ? scoreKey(serverNowMs() - Number(ttl)) : null;
				const candidates = members(prefix ? topicPageKey : pageKey).filter(m => m.startsWith(prefix)
					&& (!boundary || m < boundary) && (!cutoff || m.slice(-37, -21) > cutoff)).sort().reverse();
				if (mode === 'count') return [1, candidates.length];
				const records = [];
				let remaining = Number(maxBytes), last = '', more = candidates.length >= Number(limit);
				for (const member of candidates.slice(0, Number(limit))) {
					const candidate = BigInt(member.slice(-20)).toString();
					const size = Number(hashes.get(bytesKey)?.get(candidate) ?? Infinity);
					if (last && size > remaining) { more = true; break; }
					const json = hashes.get(recsKey)?.get(candidate);
					if (json !== undefined) records.push(candidate, json);
					last = member.slice(-37);
					if (size > remaining) { more = true; break; }
					remaining -= size;
				}
				return [1, records, more ? last : ''];
			}
			const [prefix, failedAtArg, scope, max, ttlMs, captureIdentity, serverStart, failed, bytes, observedGeneration, encodedTopic, proposedEpoch] = argv;
			const now = serverNowMs();
			if (tombstoneKey !== undefined) {
				pruneExpiredString(tombstoneKey);
				pruneExpiredString(generationKey);
				if (store.has(generationKey) && store.get(generationKey) !== observedGeneration) return ['', 0, 0];
				const tomb = store.get(tombstoneKey);
				if (tomb !== undefined && Number(tomb) >= Number(serverStart)) return ['', 0, 0];
			}
			const ttl = Number(ttlMs);
			const expire = () => {
				for (const e of [...(sortedSets.get(orderKey) ?? [])]) if (e.score <= now - ttl) drop(String(e.member));
			};
			if (ttl > 0 && captureIdentity !== '') expire();
			if (captureIdentity !== '') {
				const holder = hashes.get(captureKey)?.get(captureIdentity);
				if (holder !== undefined) {
					if (hashes.get(recsKey)?.has(holder)) return [holder, 0, 2];
					hdel(captureKey, captureIdentity);
					hdel(ownerKey, holder);
				}
			}
			if (failed === '1') return ['', 0, -1];
			if ((hashes.get(bytesKey)?.size ?? 0) > members(orderKey).length || (hashes.get(ownerKey)?.size ?? 0) > members(orderKey).length) {
				const live = new Set(members(orderKey));
				for (const key of [bytesKey, ownerKey]) for (const id of [...(hashes.get(key)?.keys() ?? [])]) if (!live.has(id)) drop(id);
			}
			if ((hashes.get(tenantKey)?.size ?? 0) !== members(orderKey).length || members(rankKey).length !== members(sizeKey).length) {
				for (const key of [tenantOrderKey, sizeKey, rankKey]) sortedSets.delete(key);
				const live = new Set(members(orderKey));
				for (const id of [...(hashes.get(tenantKey)?.keys() ?? [])]) if (!live.has(id)) hdel(tenantKey, id);
				for (const id of members(orderKey)) {
					let scope = hashes.get(tenantKey)?.get(id);
					if (scope === undefined) { scope = scopeOf(hashes.get(recsKey)?.get(id)); hash(tenantKey).set(id, scope); }
					zadd(tenantOrderKey, 0, entry(scope, id));
					zincr(sizeKey, scope, 1);
				}
				for (const scope of members(sizeKey)) {
					const rank = rankOf(scope);
					if (rank !== undefined) zadd(rankKey, 0, rank);
				}
			}
			const stamp = Number(failedAtArg);
			const failedAt = stamp > 0 && stamp <= now ? stamp : now;
			if (ttl > 0 && failedAt <= now - ttl) return ['', 0, 0];
			const json = prefix + (prefix === '{' ? '' : ',') + '"failedAt":' + String(failedAt) + '}';
			pruneExpiredString(seqKey);
			if (!store.has(seqKey) || !store.has(epochKey)) store.set(epochKey, proposedEpoch);
			const id = String(BigInt(store.get(seqKey) || '0') + 1n);
			store.set(seqKey, id);
			hash(recsKey).set(id, json);
			hash(bytesKey).set(id, bytes);
			if (captureIdentity !== '') {
				hash(captureKey).set(captureIdentity, id);
				hash(ownerKey).set(id, captureIdentity);
			}
			zadd(orderKey, failedAt, id);
			indexPage(failedAt, id, encodedTopic);
			rerank(scope, () => {
				hash(tenantKey).set(id, scope);
				zadd(tenantOrderKey, 0, entry(scope, id));
				zincr(sizeKey, scope, 1);
			});
			if (ttl > 0) expire();
			let evicted = 0;
			while (members(orderKey).length > Number(max)) {
				const top = lowest(rankKey);
				if (top === undefined) break;
				const topScope = top.slice(37);
				const oldest = lowest(tenantOrderKey, topScope + '/');
				const victim = oldest === undefined ? undefined : /^0*(\d+)$/.exec(oldest.slice(topScope.length + 1))?.[1];
				if (victim !== undefined) evicted += drop(victim);
				if (oldest !== undefined) zrem(tenantOrderKey, oldest);
				zrem(rankKey, top);
				const rank = rankOf(topScope);
				if (rank !== undefined) zadd(rankKey, 0, rank);
			}
			return [id, evicted, 1];
		}

		// Ownership scripts model pending/result string expiry and per-field TTL.
		// Whole-hash expiry remains native-only, like this double's EXPIRE surface.
		function evalIdempotencyOwnership([key, op, owner, primary, ttlMs, hex]) {
			pruneExpiredFields(key);
			let h = hashes.get(key);
			let unarmed = Number(h?.get('@unarmed') ?? 0);
			let expires = Number(h?.get('@expires') ?? 0);
			if ((h && (!h.has('@unarmed') || !h.has('@expires')))
				|| !Number.isSafeInteger(unarmed) || unarmed < 0
				|| !Number.isSafeInteger(expires) || expires < 0) throw new Error('invalid idempotency ownership metadata');
			const current = h?.get(owner);
			if (op === 'register') {
				if (current !== undefined) return current === 'u' + primary ? 1 : 0;
				if (unarmed === Number.MAX_SAFE_INTEGER) throw new Error('invalid idempotency ownership count');
				if (!h) { h = new Map(); hashes.set(key, h); }
				h.set(owner, 'u' + primary);
				h.set('@unarmed', String(unarmed + 1));
				h.set('@expires', String(expires));
				return 1;
			}
			if (op === 'arm') {
				if (current === 'a' + primary) return 1;
				if (current !== 'u' + primary) return 0;
				if (unarmed < 1) throw new Error('invalid idempotency ownership count');
				const ttl = Number(ttlMs);
				if (!Number.isFinite(ttl) || ttl < 1 || ttl > Number.MAX_SAFE_INTEGER - serverNowMs()) throw new Error('invalid idempotency ownership lifetime');
				expires = Math.max(expires, serverNowMs() + ttl);
				h.set(owner, 'a' + primary);
				h.set('@unarmed', String(unarmed - 1));
				h.set('@expires', String(expires));
				if (String(hex) === '1') {
					if (!hashFieldExpiry.has(key)) hashFieldExpiry.set(key, new Map());
					hashFieldExpiry.get(key).set(owner, serverNowMs() + ttl);
				}
				return 1;
			}
			if (op === 'drop') {
				if (current === undefined) return 0;
				if (current[0] === 'u' || current[0] === 'U') {
					if (unarmed < 1) throw new Error('invalid idempotency ownership count');
					unarmed--;
				}
				h.delete(owner);
				clearFieldExpiry(key, [owner]);
				h.set('@unarmed', String(unarmed));
				if (h.size <= 2) hashes.delete(key);
				return 1;
			}
			if (op === 'revoke') {
				const claims = [...(h ?? [])].filter(([field]) => field !== '@unarmed' && field !== '@expires');
				for (const [, value] of claims) if (!'uaUA'.includes(value[0])) throw new Error('invalid idempotency ownership record');
				for (const [field, value] of claims) {
					h.set(field, value[0].toUpperCase() + value.slice(1));
					clearFieldExpiry(key, [field]);
				}
				if (claims.length === 0) hashes.delete(key);
				return claims.flatMap(([field, value]) => [field, value.slice(1)]);
			}
			throw new Error('invalid idempotency ownership operation');
		}

		function evalIdempotencyErase([key, owner, prefix, pendingPrefix], legacy) {
			pruneExpiredString(key);
			const value = store.get(key);
			let matches = value === owner;
			if (legacy) matches = matches && !value.startsWith(prefix) && !value.startsWith(pendingPrefix);
			else if (typeof value === 'string' && value.startsWith(prefix)) {
				let envelope;
				try { envelope = JSON.parse(value.slice(prefix.length)); } catch { throw new Error('invalid idempotency result envelope'); }
				if (!Array.isArray(envelope) || typeof envelope[0] !== 'string') throw new Error('invalid idempotency result envelope');
				matches = envelope[0] === owner;
			}
			if (!matches) return 0;
			store.delete(key);
			stringExpiry.delete(key);
			return 1;
		}

		function evalIdempotencyAcquire(args) {
			const key = args[0];
			const ownerToken = args[1];
			const prefix = args[3];
			pruneExpiredString(key);
			const existing = store.get(key);
			if (existing === undefined) {
				store.set(key, ownerToken);
				stringExpiry.set(key, serverNowMs() + Number(args[2]) * 1000);
				return [1, '', 0];
			}
			if (typeof existing === 'string' && existing.startsWith(prefix)) {
				return [0, '', 1];
			}
			return [0, existing, 0];
		}

		// Idempotency commit compare-and-set simulation.
		// args layout: [key, ownerToken, value, ttlSec]
		// Writes the value only if the stored owner token still matches (the owner
		// still holds the slot); returns 1 on success, 0 if the lease was lost.
		function evalIdempotencyCommit(args) {
			const key = args[0];
			const ownerToken = args[1];
			const value = args[2];
			pruneExpiredString(key);
			if (store.get(key) === ownerToken) {
				store.set(key, value);
				stringExpiry.set(key, serverNowMs() + Number(args[3]) * 1000);
				return 1;
			}
			return 0;
		}

		// Idempotency abort compare-and-delete simulation.
		// args layout: [key, ownerToken]
		// Deletes the slot only if the stored owner token still matches; returns 1
		// if released, 0 if the lease was lost (no-op).
		function evalIdempotencyAbort(args) {
			const key = args[0];
			const ownerToken = args[1];
			pruneExpiredString(key);
			if (store.get(key) === ownerToken) {
				store.delete(key);
				stringExpiry.delete(key);
				return 1;
			}
			return 0;
		}

		// Fence heartbeat Lua script simulation
		// args layout: [key, expectedFence, ttlMs]
		// Returns 1 if value matches and the TTL is refreshed (no-op in mock), 0 otherwise.
		function evalFenceHeartbeat(args) {
			const key = args[0];
			const expected = args[1];
			const existing = store.get(key);
			if (existing === expected) {
				return 1;
			}
			return 0;
		}

		// Fence release Lua script simulation
		// args layout: [key, expectedFence]
		// Returns 1 if value matches and the key is deleted, 0 otherwise.
		function evalFenceRelease(args) {
			const key = args[0];
			const expected = args[1];
			const existing = store.get(key);
			if (existing === expected) {
				store.delete(key);
				return 1;
			}
			return 0;
		}

		// Smooth ownership scripts (redis/smooth-cluster.js), modelled from their
		// text. Leases expire on the server clock like real PX keys, and epochs
		// are minted from the TIME reply exactly as the Lua does.
		function smoothString(key) {
			pruneExpiredString(key);
			return store.has(key) ? store.get(key) : null;
		}
		function smoothSetPx(key, value, ms) {
			store.set(key, String(value));
			stringExpiry.set(key, serverNowMs() + Number(ms));
		}
		function smoothPexpire(key, ms) {
			if (smoothString(key) !== null) stringExpiry.set(key, serverNowMs() + Number(ms));
		}
		function evalSmooth(script, args) {
			const a = args.map(String);
			if (script.includes('-- SMOOTH_ACQUIRE_V1')) {
				const [lease, counter, instance, leaseMs, counterTtl, keep] = a;
				const held = smoothString(lease);
				let replaced = NaN;
				if (held !== null) {
					const sep = held.indexOf(' ');
					if (sep === -1 || held.slice(sep + 1) !== instance) return null;
					const current = held.slice(0, sep);
					if (current === keep) {
						const left = stringExpiry.has(lease) ? stringExpiry.get(lease) - serverNowMs() : -1;
						if (left > 0) return [current, left];
					}
					replaced = Number(current);
				}
				const t = timeReply();
				let epoch = Number(t[0]) * 1000000 + Number(t[1]);
				const stored = smoothString(counter);
				let last = stored === null || stored === '' ? NaN : Number(stored);
				if (Number.isFinite(replaced) && (!Number.isFinite(last) || replaced > last)) last = replaced;
				if (Number.isFinite(last) && last >= epoch) {
					if (last >= Number.MAX_SAFE_INTEGER) throw new Error('SMOOTH_EPOCH_EXHAUSTED the epoch counter is beyond the exact integer range');
					epoch = last + 1;
				}
				const minted = epoch.toFixed(0);
				smoothSetPx(counter, minted, counterTtl);
				smoothSetPx(lease, minted + ' ' + instance, leaseMs);
				return [minted, Number(leaseMs)];
			}
			if (script.includes('-- SMOOTH_RENEW_V1')) {
				const [lease, counter, expected, leaseMs, counterTtl, epoch] = a;
				if (smoothString(lease) !== expected) return 0;
				smoothPexpire(lease, leaseMs);
				if (smoothString(counter) === null) smoothSetPx(counter, epoch, counterTtl);
				else smoothPexpire(counter, counterTtl);
				return 1;
			}
			if (script.includes('-- SMOOTH_RELEASE_V1')) {
				const [lease, expected] = a;
				if (smoothString(lease) !== expected) return 0;
				store.delete(lease);
				stringExpiry.delete(lease);
				return 1;
			}
			if (script.includes('-- SMOOTH_PUBLISH_V1')) {
				const [lease, expected, channel, ...frames] = a;
				if (smoothString(lease) !== expected) return 0;
				// publish() delivers synchronously before its first await.
				for (const frame of frames) r.publish(channel, frame);
				return 1;
			}
			if (script.includes('-- SMOOTH_SNAPSHOT_V1')) {
				const [lease, snap, expected, value, ttlMs] = a;
				if (smoothString(lease) !== expected) return 0;
				smoothSetPx(snap, value, ttlMs);
				return 1;
			}
			throw new Error('mock-redis: unrecognized smooth script');
		}

		// Aggregate generation scripts (redis/aggregate-generations.js), modelled
		// from their text: decimal sequences compared by length, then characters.
		function evalAggregate(script, args) {
			const a = args.map(String);
			const less = (x, y) => (x.length !== y.length ? x.length < y.length : x < y);
			const canonical = (s, max) => s === '0' || (s.length <= max.length && /^[1-9][0-9]*$/.test(s) && !less(max, s));
			if (script.includes('-- AGGREGATE_ISSUE_V1')) {
				const [counter, max] = a;
				pruneExpiredString(counter);
				const current = store.has(counter) ? store.get(counter) : '0';
				if (!canonical(current, max)) throw new Error('AGGREGATE_CORRUPT the stored counter is not a canonical sequence');
				if (current === max) throw new Error('AGGREGATE_EXHAUSTED the erasure sequence reached 2^128-1');
				const next = (BigInt(current) + 1n).toString();
				store.set(counter, next);
				return next;
			}
			if (script.includes('-- AGGREGATE_ADVANCE_V1')) {
				const [counter, marks, max, topic, sequence, capacity, rewrite] = a;
				pruneExpiredString(counter);
				pruneExpiredFields(marks);
				const issued = store.has(counter) ? store.get(counter) : '0';
				if (!canonical(issued, max)) throw new Error('AGGREGATE_CORRUPT the stored counter is not a canonical sequence');
				if (sequence === '0' || less(issued, sequence)) {
					throw new Error('AGGREGATE_UNISSUED the erasure sequence was not issued in this namespace');
				}
				let h = hashes.get(marks);
				let mark = h ? h.get(topic) : undefined;
				if (mark !== undefined) {
					if (!canonical(mark, max)) throw new Error('AGGREGATE_CORRUPT the stored mark is not a canonical sequence');
				} else {
					if ((h ? h.size : 0) >= Number(capacity)) throw new Error('AGGREGATE_CAPACITY the namespace holds its maximum number of topics');
					mark = '0';
				}
				if (less(mark, sequence)) {
					if (!h) { h = new Map(); hashes.set(marks, h); }
					h.set(topic, sequence);
					return [sequence, 1];
				}
				if (rewrite === '1') {
					if (!h) { h = new Map(); hashes.set(marks, h); }
					h.set(topic, mark);
					return [mark, 1];
				}
				return [mark, 0];
			}
			if (script.includes('-- AGGREGATE_READ_V1')) {
				const [marks, max, topic, rewrite] = a;
				pruneExpiredFields(marks);
				const h = hashes.get(marks);
				const mark = h ? h.get(topic) : undefined;
				if (mark === undefined) return '0';
				if (!canonical(mark, max)) throw new Error('AGGREGATE_CORRUPT the stored mark is not a canonical sequence');
				if (rewrite === '1') h.set(topic, mark);
				return mark;
			}
			throw new Error('mock-redis: unrecognized aggregate script');
		}

		/** A stored `<tokens> <refilledAtMs>` value; NaN where Lua's tonumber answers nil. */
		function admissionBucket(raw) {
			const sep = raw === undefined ? -1 : raw.indexOf(' ');
			const read = (text) => (text.trim() === '' ? NaN : Number(text));
			return sep === -1 ? [NaN, NaN] : [read(raw.slice(0, sep)), read(raw.slice(sep + 1))];
		}
		function evalWebhookAdmission(script, args) {
			const a = args.map(String);
			if (script.includes('-- WEBHOOK_ADMISSION_TAKE_V1')) {
				const [tokensKey, fullKey, , , , ttl, destination] = a;
				const capacity = Number(a[2]);
				const refillPerSec = Number(a[3]);
				const maxKeys = Number(a[4]);
				const now = evalTimeNowMs();
				let h = hashes.get(tokensKey);
				let set = sortedSets.get(fullKey);
				const raw = h?.get(destination);
				let [tokens, ts] = admissionBucket(raw);
				if (Number.isNaN(tokens) || Number.isNaN(ts)) {
					if (raw === undefined && destination !== '' && (set ? set.length : 0) >= maxKeys) {
						const victim = set.filter((e) => e.score <= now).slice(0, 2).find((e) => e.member !== '');
						if (!victim) return 0;
						set.splice(set.indexOf(victim), 1);
						h?.delete(victim.member);
					}
					tokens = capacity;
					ts = now;
				} else if (now > ts) {
					tokens = tokens + (now - ts) / 1000 * refillPerSec;
					ts = now;
				}
				if (tokens > capacity) tokens = capacity;
				let allowed = 0;
				if (tokens >= 1) {
					tokens -= 1;
					allowed = 1;
				}
				if (!h) { h = new Map(); hashes.set(tokensKey, h); }
				h.set(destination, tokens + ' ' + ts);
				const score = tokens >= capacity ? ts : refillPerSec > 0 ? ts + (capacity - tokens) / refillPerSec * 1000 : Infinity;
				if (!set) { set = []; sortedSets.set(fullKey, set); }
				const entry = set.find((e) => e.member === destination);
				if (entry) entry.score = score;
				else set.push({ score, member: destination });
				// By score, then by member, as Redis orders a sorted set.
				set.sort((x, y) => (x.score < y.score ? -1 : x.score > y.score ? 1 : x.member < y.member ? -1 : x.member > y.member ? 1 : 0));
				for (const key of [tokensKey, fullKey]) {
					if (Number(ttl) > 0 && !h.has('')) collectionExpiry.set(key, serverNowMs() + Number(ttl));
					else collectionExpiry.delete(key);
				}
				return allowed;
			}
			if (script.includes('-- WEBHOOK_ADMISSION_TOKENS_V1')) {
				const [tokensKey, , , destination] = a;
				const capacity = Number(a[1]);
				let [tokens, ts] = admissionBucket(hashes.get(tokensKey)?.get(destination));
				if (Number.isNaN(tokens) || Number.isNaN(ts)) return String(capacity);
				const now = evalTimeNowMs();
				if (now > ts) tokens = tokens + (now - ts) / 1000 * Number(a[2]);
				if (tokens > capacity) tokens = capacity;
				return String(tokens);
			}
			if (script.includes('-- WEBHOOK_ADMISSION_RESET_V1')) {
				const [tokensKey, fullKey, all, destination, capacity] = a;
				const h = hashes.get(tokensKey);
				const set = sortedSets.get(fullKey);
				if (all !== '1' && destination === '') {
					if (h?.has('')) {
						h.set('', capacity + ' 0');
						const entries = set?.filter((e) => e.member !== '') ?? [];
						entries.unshift({ member: '', score: 0 });
						sortedSets.set(fullKey, entries);
					}
					return 1;
				}
				if (all !== '1') {
					h?.delete(destination);
					const at = set ? set.findIndex((e) => e.member === destination) : -1;
					if (at !== -1) set.splice(at, 1);
				}
				if (all === '1' || h?.size === 0) hashes.delete(tokensKey);
				if (all === '1' || set?.length === 0) sortedSets.delete(fullKey);
				return 1;
			}
			throw new Error('mock-redis: unrecognized webhook admission script');
		}

		function evalRegistryRefresh(args) {
			const [key, owner, sessionId, ts, attrs, , channel, userMember, announceRenewal] = args;
			const announce = () => {
				if (!channel) return;
				r.publish(String(channel), '{"type":"open",' + userMember + ',"instanceId":"' + owner +
					'","attrs":' + (attrs || '{}') + '}');
			};
			let h = hashes.get(key);
			const current = h?.get('instanceId');
			if (current === undefined) {
				if (!h) { h = new Map(); hashes.set(key, h); }
				h.set('instanceId', owner);
				h.set('sessionId', sessionId);
				h.set('ts', String(ts));
				if (attrs) h.set('attrs', attrs); else h.delete('attrs');
				// The script announces the restored open itself.
				announce();
				return 2;
			} else if (current !== owner || h.get('sessionId') !== sessionId) return 0;
			if (String(announceRenewal) === '1') announce();
			return 1;
		}

		// Registry compare-and-delete: only UNLINK if the stored
		// `instanceId` field matches `ours`.
		function evalRegistryCompareDelete(args) {
			const key = args[0];
			const ours = args[1];
			const h = hashes.get(key);
			if (!h) return 0;
			if (h.get('instanceId') === ours) {
				hashes.delete(key);
				return 1;
			}
			return 0;
		}

		// Stale field cleanup Lua script simulation
		function evalCleanupStale(args) {
			const key = args[0];
			const now = Number(args[1]);
			const ttlMs = Number(args[2]);

			const h = hashes.get(key);
			if (!h) return 0;

			const toRemove = [];
			for (const [f, v] of h) {
				try {
					const parsed = JSON.parse(v);
					if (!parsed.ts || (now - parsed.ts) > ttlMs) {
						toRemove.push(f);
					}
				} catch {
					toRemove.push(f);
				}
			}
			for (const f of toRemove) h.delete(f);
			if (h.size === 0) hashes.delete(key);
			return toRemove.length;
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
		_nodeOf(key) { return Math.floor(keySlot(String(key)) / Math.ceil(16384 / nodeCount)); }
	};
}
