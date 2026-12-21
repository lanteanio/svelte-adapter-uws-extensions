import { describe, it, expect } from 'vitest';
import { keySlot, isCluster, execMultiSlot, execMultiSlotNow, coalescedByOwner } from '../../src/shared/cluster.js';
import { MAX_REDIS_PIPELINE_COMMANDS, MAX_REDIS_INFLIGHT_BATCHES } from '../../src/shared/caps.js';

describe('keySlot', () => {
	it('matches the CRC-16/XMODEM conformance vector Redis uses', () => {
		// "123456789" is the standard CRC-16/XMODEM check value, 0x31C3 = 12739 -
		// the exact CRC Redis Cluster uses, and 12739 < 16384 so it is the slot.
		// This pins keySlot to CLUSTER KEYSLOT without needing a live server.
		expect(keySlot('123456789')).toBe(12739);
	});

	it('hashes only the hash-tag content when one is present', () => {
		// Co-location: anything sharing a {tag} maps to the same slot as the tag.
		expect(keySlot('{user1000}.following')).toBe(keySlot('user1000'));
		expect(keySlot('{user1000}.followers')).toBe(keySlot('user1000'));
		expect(keySlot('foo')).toBe(keySlot('{foo}'));
		expect(keySlot('uws:sharded:{room}:a')).toBe(keySlot('uws:sharded:{room}:b'));
	});

	it('follows the Redis hash-tag edge cases exactly', () => {
		// First '{' paired with the first '}' after it; inner braces are content.
		expect(keySlot('foo{{bar}}zap')).toBe(keySlot('{bar'));
		expect(keySlot('foo{bar}{zap}')).toBe(keySlot('bar'));
		// An empty first tag means the WHOLE key is hashed (no skip to the next
		// brace), so it must not collapse onto the inner tag's content.
		expect(keySlot('foo{}{bar}')).not.toBe(keySlot('bar'));
		// '{}' is hashed literally, not as an empty string.
		expect(keySlot('{}')).not.toBe(keySlot(''));
		expect(keySlot('')).toBe(0);
	});

	it('returns a valid slot in [0, 16383] for arbitrary keys', () => {
		// A multi-byte string (built from code points to keep this source ASCII)
		// exercises the UTF-8 byte hashing path.
		const multibyte = String.fromCodePoint(0xe9, 0xe8, 0x4f60, 0x597d);
		const keys = ['', 'a', 'uws:sharded:room-42', '{t}:x', multibyte, 'x'.repeat(2048)];
		for (const k of keys) {
			const slot = keySlot(k);
			expect(Number.isInteger(slot)).toBe(true);
			expect(slot).toBeGreaterThanOrEqual(0);
			expect(slot).toBeLessThan(16384);
		}
	});

	it('is deterministic', () => {
		expect(keySlot('uws:sharded:room1')).toBe(keySlot('uws:sharded:room1'));
	});
});

describe('isCluster', () => {
	it('is true only for an object exposing a nodes() method', () => {
		expect(isCluster({ nodes: () => [] })).toBe(true);
		expect(isCluster({})).toBe(false);
		expect(isCluster(null)).toBe(false);
		expect(isCluster(undefined)).toBe(false);
		expect(isCluster('redis')).toBe(false);
		expect(isCluster(42)).toBe(false);
	});
});

describe('execMultiSlot', () => {
	it('rechecks standalone commands when the slot opens and keeps replies aligned in one pipeline', async () => {
		let pipelines = 0, fail = false;
		const redis = { pipeline() {
			pipelines++;
			const sent = [];
			return { get(key) { sent.push(key); return this; }, exec: async () => { if (fail) throw fail; return sent.map(key => [null, key]); } };
		} };
		const commands = ['a', 'b', 'c', 'd'].map(key => ['get', key]);
		const seen = [];
		const only = (...keys) => (command, index) => { seen.push(index); return keys.includes(command[1]); };
		expect(await execMultiSlot(redis, commands, only('b', 'd'))).toEqual([null, [null, 'b'], null, [null, 'd']]);
		expect(seen).toEqual([0, 1, 2, 3]);
		expect(await execMultiSlot(redis, commands, only('a', 'b', 'c', 'd'))).toEqual(commands.map(([, key]) => [null, key]));
		expect(pipelines).toBe(2);
		expect(await execMultiSlot(redis, commands, only())).toEqual([null, null, null, null]);
		expect(pipelines).toBe(2);
		fail = new Error('gone');
		expect(await execMultiSlot(redis, commands, only('c'))).toEqual([null, null, [fail, undefined], null]);
	});

	it('returns [] for no commands without touching the client', async () => {
		let touched = false;
		const redis = { pipeline() { touched = true; return { exec: async () => [] }; } };
		expect(await execMultiSlot(redis, [])).toEqual([]);
		expect(touched).toBe(false);
	});

	it('batches into a single pipeline on a standalone client', async () => {
		const calls = [];
		let execCount = 0;
		const pipe = {
			set(...a) { calls.push(['set', ...a]); return this; },
			expire(...a) { calls.push(['expire', ...a]); return this; },
			async exec() { execCount++; return calls.map(() => [null, 'OK']); }
		};
		const redis = { pipeline: () => pipe }; // no nodes() => standalone
		const res = await execMultiSlot(redis, [['set', 'k', 'v'], ['expire', 'k', 10]]);
		expect(execCount).toBe(1);
		expect(calls).toEqual([['set', 'k', 'v'], ['expire', 'k', 10]]);
		expect(res).toEqual([[null, 'OK'], [null, 'OK']]);
	});

	it('issues each command individually on a cluster, index-aligned [err, value]', async () => {
		const redis = {
			nodes: () => [], // marks this as a Cluster
			async set(k) { return 'set:' + k; },
			async del() { throw new Error('boom'); }
		};
		const res = await execMultiSlot(redis, [['set', 'a'], ['del', 'b']]);
		expect(res[0]).toEqual([null, 'set:a']);
		expect(res[1][0]).toBeInstanceOf(Error);
		expect(res[1][1]).toBeUndefined();
	});
});


const flush = () => new Promise(resolve => setImmediate(resolve));
it.each([false, true])('bounds work across concurrent callers (cluster: %s)', async clustered => {
	const waiting = [];
	const sizes = [];
	let active = 0, peak = 0;
	const hold = values => { active++; peak = Math.max(peak, active); return new Promise(resolve => waiting.push(() => { active--; resolve(values); })); };
	const redis = clustered ? { nodes: () => [], get: key => hold(key) } : {
		pipeline() {
			const keys = [];
			return { get(key) { keys.push(key); return this; }, exec() { sizes.push(keys.length); return hold(keys.map(key => [null, key])); } };
		}
	};
	const count = clustered ? 100_000 : MAX_REDIS_PIPELINE_COMMANDS * 20;
	let complete = false;
	const commands = Array.from({ length: count }, (_, i) => ['get', String(i)]);
	const result = Promise.all([execMultiSlot(redis, commands), execMultiSlot(redis, commands)]).finally(() => { complete = true; });
	await flush();
	expect(peak).toBe(MAX_REDIS_INFLIGHT_BATCHES);
	while (!complete) { for (const release of waiting.splice(0)) release(); await flush(); }
	for (const replies of await result) expect(replies).toEqual(commands.map(([, key]) => [null, key]));
	expect(peak).toBe(MAX_REDIS_INFLIGHT_BATCHES);
	if (!clustered) expect(Math.max(...sizes)).toBe(MAX_REDIS_PIPELINE_COMMANDS);
});

it('groups cluster pipelines by current owner and retries only explicit routing refusals', async () => {
	const slots = [];
	for (const key of ['a', 'b', 'c']) slots[keySlot(key)] = [key === 'b' ? 'nodeB' : 'nodeA'];
	const pipelines = [], retried = [];
	const moved = new Error('MOVED ' + keySlot('c') + ' nodeC:6379');
	const redis = {
		nodes: () => [], slots,
		async get(key) { retried.push(key); return key; },
		pipeline() {
			const keys = [];
			return { get(key) { keys.push(key); return this; }, async exec() {
				pipelines.push(keys);
				return keys.map(key => key === 'c' ? [moved, undefined] : [null, key]);
			} };
		}
	};
	expect(await execMultiSlot(redis, [['get', 'a'], ['get', 'b'], ['get', 'c']])).toEqual([[null, 'a'], [null, 'b'], [null, 'c']]);
	expect(pipelines).toEqual([['a', 'c'], ['b']]);
	expect(retried).toEqual(['c']);
});

it('isolates a deferred driver MOVED for concurrent callers and restores the original error handler', async () => {
	const shared = ['old', 'replica'];
	const slots = [];
	slots[keySlot('a')] = slots[keySlot('b')] = shared;
	const pending = [];
	const handler = function (error, marker, handlers) {
		expect(this).toBe(redis);
		if (error.message.startsWith('MOVED ')) return handlers.moved.bind(null, keySlot('a'), marker);
		return handlers.ask(keySlot('a'), marker);
	};
	const redis = Object.assign(Object.create({ handleError: handler }), {
		nodes: () => [], slots, _groupsBySlot: [], refreshSlotsCache() {},
		pipeline() { return { get() {}, exec() { return new Promise(resolve => pending.push(resolve)); } }; }
	});
	const one = execMultiSlot(redis, [['get', 'a']]);
	const two = execMultiSlotNow(redis, [['get', 'b']]);
	const guarded = redis.handleError;
	expect(guarded).not.toBe(handler);

	const handlers = {
		moved(slot, owner) { expect(this).toBe(null); redis.slots[slot][0] = owner; return 'moved'; },
		ask() { expect(this).toBe(handlers); return 'ask'; }
	};
	const originalMoved = handlers.moved;
	const deferred = redis.handleError(new Error('MOVED 1 target'), 'new', handlers);
	expect(handlers.moved).toBe(originalMoved);
	expect(redis.handleError(new Error('ASK 1 target'), 'new', handlers)).toBe('ask');
	expect(slots[keySlot('a')]).toBe(shared);
	pending[0]([[null, 'a']]);
	await one;
	expect(redis.handleError).toBe(guarded);
	const refreshed = ['old', 'new replica'];
	slots[keySlot('a')] = slots[keySlot('b')] = refreshed;
	expect(deferred()).toBe('moved');
	expect(slots[keySlot('a')]).toEqual(['new', 'new replica']);
	expect(slots[keySlot('b')]).toBe(refreshed);
	expect(refreshed).toEqual(['old', 'new replica']);
	pending[1]([[null, 'b']]);
	await two;
	expect(redis.handleError).toBe(handler);
	expect(Object.hasOwn(redis, 'handleError')).toBe(false);

	const three = execMultiSlot(redis, [['get', 'a']]);
	const replacement = () => 'caller replacement';
	redis.handleError = replacement;
	const disconnected = new Error('Connection closed');
	pending[2]([[disconnected]]);
	expect(await three).toEqual([[disconnected]]);
	expect(pending).toHaveLength(3);
	expect(redis.handleError).toBe(replacement);
});

it('groups by the node list ioredis rewrites in place after a MOVED reply', async () => {
	// One node list shared by every slot of a range, as ioredis assigns them.
	const rangeA = ['nodeA:6379', 'replicaA:6379'], rangeB = ['nodeB:6379', 'replicaB:6379'];
	const slots = [];
	slots[keySlot('a')] = rangeA;
	slots[keySlot('b')] = rangeB;
	const pipelines = [];
	const redis = {
		nodes: () => [], slots,
		pipeline() {
			const keys = [];
			return { get(key) { keys.push(key); return this; }, async exec() { pipelines.push(keys); return keys.map(key => [null, key]); } };
		}
	};
	const commands = [['get', 'a'], ['get', 'b']];
	await execMultiSlot(redis, commands);
	expect(pipelines).toEqual([['a'], ['b']]);
	rangeA[0] = 'nodeB:6379';
	rangeA[1] = 'replicaB:6379';
	await execMultiSlot(redis, commands);
	expect(pipelines.slice(2)).toEqual([['a', 'b']]);
});

it.each([true, false])('only retries a pipeline rejected before writes (topology mismatch: %s)', async mismatch => {
	const slots = []; slots[keySlot('a')] = ['nodeA'];
	const calls = [];
	const error = new Error(mismatch ? 'All keys in the pipeline should belong to the same slots allocation group' : 'connection lost after write');
	const redis = { nodes: () => [], slots, async get(key) { calls.push(key); return 'value'; }, pipeline() { return { get() { return this; }, async exec() { throw error; } }; } };
	if (mismatch) expect(await execMultiSlot(redis, [['get', 'a']])).toEqual([[null, 'value']]);
	else expect(await execMultiSlot(redis, [['get', 'a']])).toEqual([[error, undefined]]);
	expect(calls).toEqual(mismatch ? ['a'] : []);
});


it('waits for already-started batches before reporting one batch failure', async () => {
	const failure = new Error('pipeline lost');
	let calls = 0, release;
	const redis = { pipeline() {
		const keys = [];
		return { get(key) { keys.push(key); return this; }, exec() {
			if (++calls === 1) return Promise.reject(failure);
			return new Promise(resolve => { release = () => resolve(keys.map(key => [null, key])); });
		} };
	} };
	let settled = false;
	const pending = execMultiSlot(redis, Array.from({ length: MAX_REDIS_PIPELINE_COMMANDS * 2 }, (_, i) => ['get', String(i)]))
		.then(result => { settled = true; return result; });
	await flush();
	expect(settled).toBe(false);
	release();
	const results = await pending;
	expect(results.slice(0, MAX_REDIS_PIPELINE_COMMANDS)).toEqual(Array.from({ length: MAX_REDIS_PIPELINE_COMMANDS }, () => [failure, undefined]));
	expect(results.slice(MAX_REDIS_PIPELINE_COMMANDS)).toEqual(Array.from({ length: MAX_REDIS_PIPELINE_COMMANDS }, (_, i) => [null, String(MAX_REDIS_PIPELINE_COMMANDS + i)]));
});


it('keeps healthy owners progressing through a large stalled owner and concurrent calls', async () => {
	const slots = [];
	slots[keySlot('{slow}:key')] = ['slow'];
	slots[keySlot('{fast}:key')] = ['fast'];
	const waiting = [];
	let slowActive = 0, peakSlow = 0, fastCompleted = 0;
	const redis = { nodes: () => [], slots, pipeline() {
		const keys = [];
		return { get(key) { keys.push(key); return this; }, exec() {
			const results = keys.map(key => [null, key]);
			if (keys[0].startsWith('{fast}')) { fastCompleted += keys.length; return Promise.resolve(results); }
			slowActive++; peakSlow = Math.max(peakSlow, slowActive);
			return new Promise(resolve => waiting.push(() => { slowActive--; resolve(results); }));
		} };
	} };
	const count = MAX_REDIS_PIPELINE_COMMANDS * 20;
	const slow = Array.from({ length: count }, () => ['get', '{slow}:key']);
	const fast = Array.from({ length: count }, () => ['get', '{fast}:key']);
	let done = false;
	const pending = execMultiSlot(redis, [...slow, ...fast]).finally(() => { done = true; });
	await flush();
	expect(fastCompleted).toBe(count);
	expect(peakSlow).toBeLessThan(MAX_REDIS_INFLIGHT_BATCHES);
	expect(await execMultiSlot(redis, [['get', '{fast}:key']])).toEqual([[null, '{fast}:key']]);
	while (!done) { waiting.splice(0).forEach(release => release()); await flush(); }
	expect(await pending).toHaveLength(count * 2);
});


it.each(['standalone', 'cluster', 'unmapped'])('rechecks queued refresh commands at dispatch and excludes skipped writes from completion (%s)', async mode => {
	const held = [];
	const writes = [];
	const redis = {
		async get(key) { return new Promise(resolve => held.push(() => resolve(key))); },
		pipeline() {
			const commands = [];
			return {
				get(key) { commands.push(['get', key]); return this; },
				set(key, value) { commands.push(['set', key, value]); return this; },
				exec() {
					if (commands[0][0] === 'get') return new Promise(resolve => held.push(() => resolve(commands.map(command => [null, command[1]]))));
					writes.push(...commands);
					return Promise.resolve(commands.map(() => [null, 'OK']));
				}
			};
		},
		async set(key, value) { writes.push(['set', key, value]); return 'OK'; }
	};
	if (mode !== 'standalone') {
		redis.nodes = () => [];
		redis.slots = [];
		if (mode === 'cluster') {
			for (let i = 0; i < 8; i++) redis.slots[keySlot('hold:' + i)] = ['owner:' + i];
			for (const key of ['gone', 'kept']) redis.slots[keySlot(key)] = ['target'];
		}
	}
	const busy = Array.from({ length: 8 }, (_, i) => execMultiSlot(redis, [['get', 'hold:' + i]]));
	await flush();
	expect(held).toHaveLength(8);
	const current = new Set(['gone', 'kept']);
	const complete = [];
	const results = [];
	const refresh = coalescedByOwner(redis, {
		key: command => command[1],
		currentCommand: command => current.has(command[1]),
		onSettled: (commands, replies) => results.push(replies),
		onComplete: cycle => complete.push(cycle)
	});
	refresh([['set', 'gone', 'stale'], ['set', 'kept', 'live']]);
	current.delete('gone');
	held.splice(0).forEach(release => release());
	await Promise.all(busy);
	await flush();
	expect(writes).toEqual([['set', 'kept', 'live']]);
	expect(complete).toMatchObject([{ total: 1, failed: 0, error: null }]);
	expect(results.flat()).toContain(null);
	current.clear();
	refresh([['set', 'gone', 'stale']]);
	await flush();
	expect(complete.at(-1)).toMatchObject({ total: 0, failed: 0, error: null });
	expect(writes).toHaveLength(1);
	refresh.stop();
});


it('does not replay a refused command after its ownership changes before a topology retry', async () => {
	const slots = []; slots[keySlot('user')] = ['owner'];
	let current = true, finish;
	const writes = [];
	const completed = [];
	const redis = {
		nodes: () => [], slots,
		async set(...args) { writes.push(args); return 'OK'; },
		pipeline() { return { set() { return this; }, exec() { return new Promise(resolve => { finish = () => resolve([[new Error('MOVED 1 owner:6379'), null]]); }); } }; }
	};
	const refresh = coalescedByOwner(redis, {
		key: command => command[1], currentCommand: () => current,
		onComplete: cycle => completed.push(cycle)
	});
	refresh([['set', 'user', 'stale']]);
	await flush();
	current = false;
	finish();
	await flush();
	expect(writes).toEqual([]);
	expect(completed).toMatchObject([{ total: 0, failed: 0, error: null }]);
	refresh.stop();
});

it.each([false, true])('execMultiSlotNow writes every pipeline before returning, past a full budget (cluster: %s)', async clustered => {
	const slots = [];
	for (const key of ['a', 'b']) slots[keySlot(key)] = [key === 'a' ? 'nodeA' : 'nodeB'];
	const waiting = [], written = [];
	const redis = {
		...(clustered ? { nodes: () => [], slots } : {}),
		pipeline() {
			const keys = [];
			return { get(key) { keys.push(key); return this; }, exec() {
				written.push(keys);
				return new Promise(resolve => waiting.push(() => resolve(keys.map(key => [null, key]))));
			} };
		}
	};
	const busy = Array.from({ length: MAX_REDIS_INFLIGHT_BATCHES }, (_, i) => execMultiSlot(redis, [['get', i % 2 ? 'a' : 'b']]));
	await flush();
	expect(written).toHaveLength(MAX_REDIS_INFLIGHT_BATCHES);
	written.length = 0;
	const many = Array.from({ length: MAX_REDIS_PIPELINE_COMMANDS + 1 }, () => ['get', 'a']);
	const now = execMultiSlotNow(redis, [...many, ['get', 'b']]);
	expect(written.map(keys => keys.length)).toEqual(clustered ? [MAX_REDIS_PIPELINE_COMMANDS, 1, 1] : [MAX_REDIS_PIPELINE_COMMANDS, 2]);
	for (const release of waiting.splice(0)) release();
	expect(await now).toEqual([...many.map(() => [null, 'a']), [null, 'b']]);
	await Promise.all(busy);
});
