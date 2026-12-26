import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { RESTORE_IDENTITY_SCRIPT, UPDATE_SCRIPT } from '../../src/redis/presence/lua.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { clientRoster, holdFrames } from '../helpers/park-frame.js';
import { onRelay, relayedEvents } from '../helpers/presence-relay.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

/** Lose the field changes and send everything else. */
const withoutFields = (_channel, raw, send) => JSON.parse(raw).event === 'fields' ? Promise.resolve(0) : send();

describe('presence relayed joins', () => {
	it('do not take back a field change that Redis ran after them, once its tab has left', async () => {
		const client = mockRedisClient(), options = { binary: false, topicThrottle: 0, select: u => ({ id: u.id, name: u.name }) };
		const { duplicate } = client, held = holdFrames(client, frame => frame.event !== 'leave');
		const a = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
		await a.sync(mockWs({}), 'room', pa);
		client.duplicate = duplicate;
		const b = createPresence(client, options);
		try {
			await b.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pb);
			held.releaseAll();
			const here = mockWs({ id: 'alice', name: 'Old' });
			await a.join(here, 'room', pa);
			await a.update(here, 'room', { step: 1 }, pa);
			held.frames.length = 0;
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			await a.update(here, 'room', { step: 2 }, pa);
			await a.leave(here, pa);
			expect(held.frames.map(({ frame }) => frame.event)).toEqual(['updated', 'fields']);
			held.releaseAll();
			a.flushDiffs();
			expect(await b.list('room')).toEqual([{ id: 'alice', name: 'New', step: 2 }]);
			expect(clientRoster(pa.published).alice).toEqual({ id: 'alice', name: 'New', step: 2 });
		} finally { a.destroy(); b.destroy(); }
	});

	it('keep a field change that overtook another one when its tab leaves before Redis answers', async () => {
		const client = mockRedisClient(), options = { binary: false, topicThrottle: 0, select: u => ({ id: u.id }) };
		const { duplicate } = client, held = holdFrames(client, frame => frame.event === 'fields');
		const a = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
		await a.sync(mockWs({}), 'room', pa);
		client.duplicate = duplicate;
		const b = createPresence(client, options), here = mockWs({ id: 'alice' }), there = mockWs({ id: 'alice' });
		const evaluate = client.redis.eval, stored = Promise.withResolvers(), answer = Promise.withResolvers();
		try {
			await a.join(here, 'room', pa);
			await b.join(there, 'room', pb);
			await b.update(there, 'room', { step: 1 }, pb);
			client.redis.eval = async function (script, ...args) {
				const reply = await evaluate.call(this, script, ...args);
				if (script !== UPDATE_SCRIPT) return reply;
				stored.resolve();
				await answer.promise;
				return reply;
			};
			const update = a.update(here, 'room', { step: 2 }, pa);
			await stored.promise;
			expect(held.frames.map(({ frame }) => frame.payload.durable.step)).toEqual([1, 2]);
			held.releaseAll();
			await a.leave(here, pa);
			answer.resolve();
			await update;
			a.flushDiffs();
			expect(await b.list('room')).toEqual([{ id: 'alice', step: 2 }]);
			expect(clientRoster(pa.published).alice).toEqual({ id: 'alice', step: 2 });
		} finally { client.redis.eval = evaluate; a.destroy(); b.destroy(); }
	});

	it('keep a field change of another worker that arrives before the row a closing tab restored', async () => {
		const client = mockRedisClient(), options = { binary: false, topicThrottle: 0, select: u => ({ id: u.id, name: u.name }) };
		const a = createPresence(client, options), b = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
		const there = mockWs({ id: 'alice', name: 'Old' }), first = mockWs({ id: 'alice', name: 'Old' }), second = mockWs({ id: 'alice', name: 'New' });
		const evaluate = client.redis.eval, stored = Promise.withResolvers(), answer = Promise.withResolvers();
		try {
			await a.sync(mockWs({}), 'room', pa);
			await b.join(there, 'room', pb);
			await a.join(first, 'room', pa);
			await a.join(second, 'room', pa);
			client.redis.eval = async function (script, ...args) {
				const reply = await evaluate.call(this, script, ...args);
				if (script !== RESTORE_IDENTITY_SCRIPT) return reply;
				stored.resolve();
				await answer.promise;
				return reply;
			};
			const leaving = a.leave(second, pa);
			await stored.promise;
			await b.update(there, 'room', { step: 1 }, pb);
			await a.leave(first, pa);
			answer.resolve();
			await leaving;
			a.flushDiffs();
			expect(await b.list('room')).toEqual([{ id: 'alice', name: 'Old', step: 1 }]);
			expect(clientRoster(pa.published).alice).toEqual({ id: 'alice', name: 'Old', step: 1 });
		} finally { client.redis.eval = evaluate; a.destroy(); b.destroy(); }
	});

	it('leave a member in grace in the heartbeat when its own field change arrives late', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient(), held = holdFrames(client, frame => frame.event === 'fields');
		const a = createPresence(client, { binary: false, grace: 5000, heartbeat: 100 }), pa = mockPlatform(), here = mockWs({ id: 'alice' });
		try {
			await a.sync(mockWs({}), 'room', pa);
			await a.join(here, 'room', pa);
			await a.update(here, 'room', { step: 1 }, pa);
			await a.hooks.close(here, { platform: pa, code: 1006 });
			expect(held.frames).toHaveLength(1);
			held.releaseAll();
			pa.reset();
			await vi.advanceTimersByTimeAsync(100);
			expect(pa.published.filter(frame => frame.event === 'heartbeat').map(frame => frame.data)).toEqual([{ alice: { id: 'alice', step: 1 } }]);
		} finally { a.destroy(); vi.useRealTimers(); }
	});

	it.each(['relayed', 'local'])('keep a field change whose tab closes before the diff goes out (%s join)', async from => {
		const client = mockRedisClient(), options = { binary: false, topicThrottle: 60000, select: u => ({ id: u.id, name: u.name }) };
		const a = createPresence(client, options), b = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
		const here = mockWs({ id: 'alice', name: 'Old' });
		try {
			await b.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pb);
			await a.join(here, 'room', pa);
			await a.sync(mockWs({}), 'room', pa);
			for (const tracker of [a, b]) tracker.flushDiffs();
			pa.reset();
			const tab = from === 'relayed' ? here : mockWs({ id: 'alice', name: 'New' });
			if (from === 'relayed') await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			else await a.join(tab, 'room', pa);
			await a.update(tab, 'room', { color: 'red' }, pa);
			await a.leave(tab, pa);
			await a.leave(here, pa);
			a.flushDiffs();
			const [row] = await b.list('room');
			expect(row).toMatchObject({ id: 'alice', color: 'red' });
			expect(pa.published.filter(frame => frame.event === 'diff').map(frame => frame.data)).toEqual([{ joins: { alice: row }, leaves: {} }]);
		} finally { a.destroy(); b.destroy(); }
	});

	it('ask Redis once about the member of a transient change that nothing was heard of', async () => {
		const client = mockRedisClient(), options = { binary: false, transient: ['typing'] };
		const a = createPresence(client, options), b = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
		const alice = mockWs({ id: 'alice' }), bob = mockWs({ id: 'bob' });
		const reads = vi.spyOn(client.redis, 'hget'), scripts = vi.spyOn(client.redis, 'eval');
		const pending = () => reads.mock.calls.filter(([key]) => key === client.key('presence:pending:{room}')).length;
		const typed = key => { b.flushDiffs(); return pb.published.filter(frame => frame.event === 'diff' && frame.data.updates?.[key]).map(frame => frame.data.updates[key].typing); };
		try {
			await a.join(alice, 'room', pa);
			await b.sync(mockWs({}), 'room', pb);
			await a.join(bob, 'room', pa);
			b.flushDiffs();
			scripts.mockClear();
			// Its join was heard.
			await a.update(bob, 'room', { typing: 1 }, pa);
			expect(pending()).toBe(0);
			// Several changes share the question.
			await Promise.all([1, 2].map(typing => a.update(alice, 'room', { typing }, pa)));
			await vi.waitFor(() => expect(typed('alice')).toEqual([2]));
			await a.update(alice, 'room', { typing: 3 }, pa);
			expect(typed('alice')).toEqual([2, 3]);
			expect(typed('bob')).toEqual([1]);
			expect(pending()).toBe(1);
			expect(scripts).not.toHaveBeenCalled();
		} finally { a.destroy(); b.destroy(); }
	});

	it.each([0, 5000])('and updates are announced by the script that stores them, as an event of their own would be (grace %s)', async grace => {
		vi.useFakeTimers();
		/** Every event peers get while users join, change their name, return after an erasure and leave. */
		async function events(prepare) {
			const client = mockRedisClient('p:'), platform = mockPlatform(), frames = [];
			const subscriber = client.duplicate();
			subscriber.on('message', (_channel, raw) => frames.push(raw));
			await subscriber.subscribe(client.key('presence:events:room-%d'));
			prepare?.(client);
			const publish = vi.spyOn(client.redis, 'publish');
			const tracker = createPresence(client, { binary: false, grace, transient: ['typing'], select: u => ({ id: u.id, name: u.name, tags: u.tags }) });
			const join = async (id, name, tags) => {
				const ws = mockWs({ id, name, tags });
				await tracker.join(ws, 'room-%d', platform);
				return ws;
			};
			try {
				await join('b"o\\b', 'Ue\u0308 \ud800 "x"', { deep: [1, null, { a: '%d' }] });
				const alice = await join('alice', 'Old');
				await join('alice', 'New');
				await tracker.update(alice, 'room-%d', { color: 'red' }, platform);
				// The identity of the tab that stays comes back.
				await tracker.leave(await join('alice', 'Newer'), platform);
				await tracker.update(alice, 'room-%d', { color: 'blue', typing: true }, platform);
				await tracker.purgeUser(null, 'alice');
				await tracker.leave(await join('alice', 'Back'), platform);
				const [{ instanceId }] = frames.map(raw => JSON.parse(raw));
				return { frames: frames.map(raw => JSON.parse(raw.replaceAll(instanceId, 'worker'))), alone: publish.mock.calls.length };
			} finally { tracker.destroy(); }
		}
		try {
			vi.setSystemTime(1_800_000_000_000);
			const { frames } = await events();
			vi.setSystemTime(1_800_000_000_000);
			const separate = [];
			const { frames: expected } = await events(client => onRelay(client, (_channel, raw, send) => { separate.push(JSON.parse(raw).event); return send(); }));
			expect(separate).toEqual(['join', 'join', 'updated', 'fields', 'updated', 'updated', 'fields', 'fields', 'join']);
			expect(frames.map(frame => frame.event)).toEqual(['join', 'join', 'updated', 'fields', 'updated', 'updated', 'fields', 'fields', 'leave', 'join', 'leave']);
			expect(frames).toEqual(expected);
			expect(frames[9].payload.erased).toBe(frames[8].payload.erased);
			const { joined, incarnation, revision } = frames[2].payload;
			expect(frames[3].payload).toEqual({ key: 'alice', durable: { color: 'red' }, transient: {}, joined, incarnation, revision: revision + 1 });
			expect(frames[4].payload).toMatchObject({ data: { id: 'alice', name: 'Newer', color: 'red' }, identity: { id: 'alice', name: 'Newer' }, fields: { color: 'red' } });
			expect(frames[5].payload.data).toEqual({ id: 'alice', name: 'New', color: 'red' });
			expect(frames.slice(6, 8).map(({ payload }) => [payload.durable, payload.transient])).toEqual([[{ color: 'blue' }, {}], [{}, { typing: true }]]);
		} finally { vi.useRealTimers(); }
	});

	it.each([false, true])('restores a surviving tab identity after its original TTL (closeAll=%s)', async closeAll => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const options = { binary: false, select: u => ({ id: u.id, name: u.name }), heartbeat: 100, ttlSeconds: 1 };
		const a = createPresence(client, options), b = createPresence(client, options);
		const pa = mockPlatform(), pb = mockPlatform();
		const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
		try {
			await b.join(mockWs({ id: 'bob' }), 'room', pb);
			await a.join(old, 'room', pa);
			await a.join(recent, 'room', pa);
			await vi.advanceTimersByTimeAsync(1500);
			await a.leave(recent, pa, closeAll ? undefined : 'room');
			a.flushDiffs(); b.flushDiffs();
			for (const tracker of [a, b]) expect(await tracker.list('room')).toContainEqual({ id: 'alice', name: 'Old' });
			for (const platform of [pa, pb]) expect(platform.published.findLast(frame => frame.event === 'diff' && frame.data.joins.alice)?.data.joins.alice).toEqual({ id: 'alice', name: 'Old' });
		} finally { a.destroy(); b.destroy(); vi.useRealTimers(); }
	});
	it('keeps transient fields out of same-turn join rosters on both instances', async () => {
		const client = mockRedisClient();
		const options = { binary: false, transient: ['typing'] };
		const a = createPresence(client, options);
		const b = createPresence(client, options);
		try {
			const pa = mockPlatform();
			const pb = mockPlatform();
			await b.join(mockWs({ id: 'bob' }), 'room', pb);
			b.flushDiffs();
			pb.reset();
			const alice = mockWs({ id: 'alice' });
			await a.join(alice, 'room', pa);
			await a.update(alice, 'room', { typing: true, color: 'blue' }, pa);
			a.flushDiffs();
			b.flushDiffs();
			for (const platform of [pa, pb]) {
				const join = platform.published.find((f) => f.event === 'diff' && f.data.joins.alice);
				expect(join.data.joins.alice).toEqual({ id: 'alice', color: 'blue' });
			}
			expect(await b.list('room')).toContainEqual({ id: 'alice', color: 'blue' });
		} finally { a.destroy(); b.destroy(); }
	});
	it('refreshes an existing identity and its durable fields on every instance', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const options = { binary: false, select: (u) => ({ id: u.id, name: u.name }), heartbeat: 100 };
		const a = createPresence(client, options);
		const b = createPresence(client, options);
		try {
			const pa = mockPlatform();
			const pb = mockPlatform();
			const alice = mockWs({ id: 'alice', name: 'Old' });
			await a.join(alice, 'room', pa);
			await a.update(alice, 'room', { color: 'blue' }, pa);
			a.flushDiffs();
			pa.reset();
			vi.setSystemTime(Date.now() + 10);
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			a.flushDiffs();
			b.flushDiffs();
			const expected = { id: 'alice', name: 'New', color: 'blue' };
			for (const platform of [pa, pb]) {
				expect(platform.published.find((f) => f.event === 'diff').data.joins.alice).toEqual(expected);
				platform.reset();
			}
			await vi.advanceTimersByTimeAsync(100);
			for (const platform of [pa, pb]) {
				expect(platform.published.find((f) => f.event === 'heartbeat').data.alice).toEqual(expected);
			}
			expect(await b.list('room')).toEqual([expected]);
		} finally { a.destroy(); b.destroy(); vi.useRealTimers(); }
	});

	it('a later join wins the identity when the cached clocks of two instances are out of phase', async () => {
		// Each instance's cached now() lags the exact clock by its own amount,
		// up to about a second; this one by 0 ms on A and 900 ms on B.
		const clock = { t: 1_000_000, lag: 0 };
		setRuntimeEnv({ clock: { now: () => clock.t - clock.lag, wallEpoch: () => clock.t, monotonic: () => clock.t } });
		const client = mockRedisClient();
		const options = { binary: false, select: (u) => ({ id: u.id, name: u.name }) };
		const a = createPresence(client, options);
		const b = createPresence(client, options);
		try {
			const pa = mockPlatform();
			const pb = mockPlatform();
			clock.lag = 0;
			await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pa);
			clock.t += 500;
			clock.lag = 900;
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			for (const tracker of [a, b]) expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'New' }]);
		} finally { a.destroy(); b.destroy(); resetRuntimeEnv(); }
	});

	describe('identity write stamps while the cached clock lags', () => {
		// The stored stamp is what later joins on every instance are fenced
		// against, so each write carries the exact time it was made, never the
		// older stamp a lagging cached clock would hand it.
		let clock;
		const stored = async (client) => JSON.parse(await client.redis.hget(client.key('presence:topic:{room}'), 'alice'));
		const options = { binary: false, select: (u) => ({ id: u.id, name: u.name }) };
		beforeEach(() => {
			clock = { t: 1_000_000, lag: 0 };
			setRuntimeEnv({ clock: { now: () => clock.t - clock.lag, wallEpoch: () => clock.t, monotonic: () => clock.t } });
		});
		afterEach(() => resetRuntimeEnv());

		it('commits a peer join with the time it finalized', async () => {
			const client = mockRedisClient();
			const a = createPresence(client, options);
			const b = createPresence(client, options);
			try {
				await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', mockPlatform());
				expect((await stored(client)).ts).toBe(1_000_000);
				clock.t += 500;
				clock.lag = 900;
				await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', mockPlatform());
				expect(await stored(client)).toMatchObject({ data: { name: 'New' }, ts: 1_000_500 });
			} finally { a.destroy(); b.destroy(); }
		});
		it('stamps a durable update with the time it was made', async () => {
			const client = mockRedisClient();
			const a = createPresence(client, options);
			try {
				const pa = mockPlatform();
				const ws = mockWs({ id: 'alice', name: 'Old' });
				await a.join(ws, 'room', pa);
				clock.t += 100;
				clock.lag = 900;
				await a.update(ws, 'room', { color: 'blue' }, pa);
				expect(await stored(client)).toMatchObject({ fields: { color: 'blue' }, ts: 1_000_100 });
			} finally { a.destroy(); }
		});
		it('stamps a restored tab identity with the time it was restored', async () => {
			const client = mockRedisClient();
			const a = createPresence(client, options);
			try {
				const pa = mockPlatform();
				const older = mockWs({ id: 'alice', name: 'Old' });
				const newer = mockWs({ id: 'alice', name: 'New' });
				await a.join(older, 'room', pa);
				clock.t += 100;
				await a.join(newer, 'room', pa);
				expect(await stored(client)).toMatchObject({ data: { name: 'New' }, ts: 1_000_100 });
				clock.t += 400;
				clock.lag = 900;
				await a.leave(newer, pa, 'room');
				expect(await stored(client)).toMatchObject({ data: { name: 'Old' }, ts: 1_000_500 });
			} finally { a.destroy(); }
		});
	});

	for (const closeAll of [false, true]) it('keeps the peer identity when an older local tab leaves, closeAll=' + closeAll, async () => {
		const client = mockRedisClient();
		const options = { binary: false, select: u => ({ id: u.id, name: u.name }) };
		const a = createPresence(client, options), b = createPresence(client, options);
		const pa = mockPlatform(), pb = mockPlatform();
		const old1 = mockWs({ id: 'alice', name: 'Old' }), old2 = mockWs({ id: 'alice', name: 'Old' });
		try {
			await a.join(old1, 'room', pa); await a.join(old2, 'room', pa);
			await a.update(old1, 'room', { color: 'blue' }, pa);
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			a.flushDiffs(); b.flushDiffs(); pa.reset(); pb.reset();
			const relayed = relayedEvents(client);
			await a.leave(old1, pa, closeAll ? undefined : 'room');
			a.flushDiffs(); b.flushDiffs();
			expect(await a.list('room')).toEqual([{ id: 'alice', name: 'New', color: 'blue' }]);
			expect(await b.list('room')).toEqual([{ id: 'alice', name: 'New', color: 'blue' }]);
			expect(relayed.filter(({ event }) => event === 'updated')).toHaveLength(0);
			expect(pa.published).toEqual([]); expect(pb.published).toEqual([]);
		} finally { a.destroy(); b.destroy(); }
	});

	for (const legacy of [false, true]) it('keeps selected identity separate from shadowing fields, legacy=' + legacy, async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const options = { binary: false, select: u => ({ id: u.id, name: u.name }), heartbeat: 100 };
		const a = createPresence(client, options), b = createPresence(client, options);
		const pa = mockPlatform(), pb = mockPlatform();
		const old1 = mockWs({ id: 'alice', name: 'Old' }), old2 = mockWs({ id: 'alice', name: 'Old' });
		const sent = [];
		onRelay(client, (_channel, raw, send) => {
			const payload = JSON.parse(raw);
			if (legacy && ['join', 'updated'].includes(payload.event)) {
				delete payload.payload.identity; delete payload.payload.fields;
			}
			sent.push(payload);
			return send(JSON.stringify(payload));
		});
		try {
			await a.join(old1, 'room', pa); await a.join(old2, 'room', pa);
			await a.update(old1, 'room', { name: 'Badge' }, pa);
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			if (!legacy) {
				const event = sent.findLast(entry => entry.event === 'updated');
				expect(event.payload.identity).toEqual({ id: 'alice', name: 'New' });
				expect(event.payload.fields).toEqual({ name: 'Badge' });
			}
			sent.length = 0;
			await a.leave(old1, pa, 'room');
			await a.join(mockWs({ id: 'alice', name: 'New' }), 'room', pa);
			expect(sent.filter(entry => entry.event === 'updated')).toEqual([]);
			expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Badge' }]);
			pa.reset(); pb.reset();
			await vi.advanceTimersByTimeAsync(100);
			for (const platform of [pa, pb]) expect(platform.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'Badge' });
			const stored = JSON.parse(await client.redis.hget(client.key('presence:topic:{room}'), 'alice'));
			expect(stored.data).toEqual({ id: 'alice', name: 'New' });
		} finally { a.destroy(); b.destroy(); vi.useRealTimers(); }
	});

	it('repairs durable fields missed before an identity relay', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const options = { binary: false, select: u => ({ id: u.id, name: u.name }), heartbeat: 100 };
		const a = createPresence(client, options), b = createPresence(client, options);
		const pa = mockPlatform(), pb = mockPlatform();
		const first = mockWs({ id: 'alice', name: 'Old' });
		try {
			await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pa);
			await b.join(first, 'room', pb);
			const restore = onRelay(client, withoutFields);
			await b.update(first, 'room', { name: 'Badge', color: 'blue' }, pb);
			restore();
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			pa.reset();
			await vi.advanceTimersByTimeAsync(100);
			expect(pa.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'Badge', color: 'blue' });
			const relayed = relayedEvents(client);
			await a.join(mockWs({ id: 'alice', name: 'New' }), 'room', pa);
			expect(relayed.filter(({ event }) => event === 'updated')).toEqual([]);
		} finally { a.destroy(); b.destroy(); vi.useRealTimers(); }
	});

	it('merges a durable snapshot without erasing locally cached values', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const a = createPresence(client, { binary: false, transient: ['typing'], heartbeat: 100 });
		const pa = mockPlatform();
		const ws = mockWs({ id: 'alice' });
		try {
			await a.join(ws, 'room', pa);
			await a.update(ws, 'room', { color: 'blue', typing: true }, pa);
			await client.redis.publish(client.key('presence:events:room'), JSON.stringify({
				instanceId: 'peer', topic: 'room', event: 'updated',
				payload: { key: 'alice', data: { id: 'alice' }, identity: true }
			}));
			a.flushDiffs(); pa.reset();
			const relayed = relayedEvents(client);
			await a.update(ws, 'room', { typing: true }, pa);
			await a.join(mockWs({ id: 'alice' }), 'room', pa);
			expect(relayed).toEqual([]);
			await vi.advanceTimersByTimeAsync(100);
			expect(pa.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', color: 'blue' });
		} finally { a.destroy(); vi.useRealTimers(); }
	});

	it('recounts durable field bytes after an identical local join reads missed fields', async () => {
		const client = mockRedisClient();
		const a = createPresence(client, { maxTotalFieldsBytes: 60 });
		const b = createPresence(client);
		const pa = mockPlatform(), pb = mockPlatform();
		const wa = mockWs({ id: 'alice' }), wb = mockWs({ id: 'alice' });
		try {
			await a.join(wa, 'room', pa);
			await b.join(wb, 'room', pb);
			await a.update(wa, 'room', { color: 'blue' }, pa);
			const restore = onRelay(client, withoutFields);
			await b.update(wb, 'room', { color: 'x'.repeat(40) }, pb);
			restore();
			await a.join(mockWs({ id: 'alice' }), 'room', pa);
			await a.update(wa, 'room', { shape: 'circle' }, pa);
			expect(await a.list('room')).toEqual([{ id: 'alice', color: 'x'.repeat(40) }]);
		} finally { a.destroy(); b.destroy(); }
	});

});

for (const closeAll of [false, true]) for (const sameInstance of [false, true]) it('preserves a pending join through a partial leave, closeAll=' + closeAll + ', sameInstance=' + sameInstance, async () => {
	vi.useFakeTimers();
	const client = mockRedisClient();
	const options = { binary: false, heartbeat: 100, select: u => ({ id: u.id, name: u.name }) };
	const a = createPresence(client, options), b = createPresence(client, options);
	const pa = mockPlatform(), pb = mockPlatform();
	const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
	const read = client.redis.hgetall.bind(client.redis);
	try {
		await a.join(old, 'room', pa); await a.join(recent, 'room', pa);
		await a.update(old, 'room', { color: 'blue' }, pa);
		let release, sawRead;
		const reading = new Promise(resolve => { sawRead = resolve; });
		let hold = true;
		client.redis.hgetall = key => {
			if (hold && key === client.key('presence:topic:{room}')) {
				hold = false; sawRead();
				return new Promise(resolve => { release = () => resolve(read(key)); });
			}
			return read(key);
		};
		const target = sameInstance ? a : b, targetPlatform = sameInstance ? pa : pb;
		const joining = target.join(mockWs({ id: 'alice', name: 'Newest' }), 'room', targetPlatform);
		await reading;
		await a.leave(recent, pa, closeAll ? undefined : 'room');
		release();
		await joining;
		expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Newest', color: 'blue' }]);
		pa.reset(); pb.reset();
		await vi.advanceTimersByTimeAsync(100);
		for (const p of sameInstance ? [pa] : [pa, pb]) expect(p.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'Newest', color: 'blue' });
	} finally { client.redis.hgetall = read; a.destroy(); b.destroy(); vi.useRealTimers(); }
});

for (const closeAll of [false, true]) for (const afterWrite of [false, true]) it('preserves a peer identity that commits during a partial leave, closeAll=' + closeAll + ', afterWrite=' + afterWrite, async () => {
	vi.useFakeTimers();
	const client = mockRedisClient();
	const options = { binary: false, heartbeat: 100, select: u => ({ id: u.id, name: u.name }) };
	const a = createPresence(client, options), b = createPresence(client, options);
	const pa = mockPlatform(), pb = mockPlatform();
	const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
	const evaluate = client.redis.eval.bind(client.redis);
	try {
		await a.join(old, 'room', pa); await a.join(recent, 'room', pa);
		let raced = false;
		client.redis.eval = async (script, ...args) => {
			if (!raced && (script.includes('PRESENCE_RESTORE') || script.includes('PRESENCE_JOIN'))) {
				raced = true;
				const result = afterWrite ? await evaluate(script, ...args) : undefined;
				await b.join(mockWs({ id: 'alice', name: 'Newest' }), 'room', pb);
				return afterWrite ? result : evaluate(script, ...args);
			}
			return evaluate(script, ...args);
		};
		await a.leave(recent, pa, closeAll ? undefined : 'room');
		expect(raced).toBe(true);
		expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Newest' }]);
		pa.reset(); pb.reset();
		await vi.advanceTimersByTimeAsync(100);
		for (const p of [pa, pb]) expect(p.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'Newest' });
	} finally { client.redis.eval = evaluate; a.destroy(); b.destroy(); vi.useRealTimers(); }
});

it('retains durable updates made while a peer identity relay is in flight', async () => {
	vi.useFakeTimers();
	const client = mockRedisClient();
	const options = { binary: false, heartbeat: 100, select: u => ({ id: u.id, name: u.name }) };
	const a = createPresence(client, options), b = createPresence(client, options);
	const pa = mockPlatform(), pb = mockPlatform();
	const first = mockWs({ id: 'alice', name: 'Old' });
	try {
		await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pa);
		await b.join(first, 'room', pb);
		await b.update(first, 'room', { color: 'blue' }, pb);
		let held;
		onRelay(client, (_channel, raw, send) => {
			if (JSON.parse(raw).event === 'updated') { held = send; return Promise.resolve(0); }
			return send();
		});
		await a.join(mockWs({ id: 'alice', name: 'New' }), 'room', pa);
		await b.update(first, 'room', { color: 'red' }, pb);
		await held();
		b.flushDiffs();
		expect(pb.published.findLast(frame => frame.event === 'diff').data.joins.alice).toEqual({ id: 'alice', name: 'New', color: 'red' });
		pa.reset(); pb.reset();
		await vi.advanceTimersByTimeAsync(100);
		for (const p of [pa, pb]) expect(p.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'New', color: 'red' });
		expect(await a.list('room')).toEqual([{ id: 'alice', name: 'New', color: 'red' }]);
	} finally { a.destroy(); b.destroy(); vi.useRealTimers(); }
});

it('keeps local durable updates newer than a partial-leave reply', async () => {
	vi.useFakeTimers();
	const client = mockRedisClient();
	const a = createPresence(client, { binary: false, heartbeat: 100, select: u => ({ id: u.id, name: u.name }) });
	const pa = mockPlatform(), old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
	const evaluate = client.redis.eval.bind(client.redis);
	try {
		await a.join(old, 'room', pa); await a.join(recent, 'room', pa);
		await a.update(old, 'room', { color: 'blue' }, pa);
		let raced = false;
		client.redis.eval = async (script, ...args) => {
			const result = await evaluate(script, ...args);
			if (!raced && script.includes('PRESENCE_RESTORE')) {
				raced = true;
				await a.update(old, 'room', { color: 'red', shape: 'circle' }, pa);
			}
			return result;
		};
		await a.leave(recent, pa, 'room');
		expect(raced).toBe(true);
		expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Old', color: 'red', shape: 'circle' }]);
		pa.reset();
		await vi.advanceTimersByTimeAsync(100);
		expect(pa.published.find(frame => frame.event === 'heartbeat').data.alice).toEqual({ id: 'alice', name: 'Old', color: 'red', shape: 'circle' });
	} finally { client.redis.eval = evaluate; a.destroy(); vi.useRealTimers(); }
});

it('does not restore over a newer peer generation with equal selected data', async () => {
	const client = mockRedisClient();
	const options = { binary: false, select: u => ({ id: u.id, name: u.name }) };
	const a = createPresence(client, options), b = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
	const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
	try {
		await a.join(old, 'room', pa); await a.join(recent, 'room', pa);
		onRelay(client, () => Promise.resolve(0));
		await b.join(mockWs({ id: 'alice', name: 'Recent' }), 'room', pb);
		await a.leave(recent, pa, 'room');
		expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Recent' }]);
	} finally { a.destroy(); b.destroy(); }
});

for (const scenario of ['repair', 'local-update', 'peer-update', 'leave', 'destroy', 'failure', 'coalesce']) it('reconciles conflicting identity fields against Redis: ' + scenario, async () => {
	vi.useFakeTimers();
	const client = mockRedisClient(), options = { binary: false, heartbeat: 100, select: u => ({ id: u.id, name: u.name }) };
	const a = createPresence(client, options), b = createPresence(client, options), pa = mockPlatform(), pb = mockPlatform();
	const wa = mockWs({ id: 'alice', name: 'Old' }), wb = mockWs({ id: 'alice', name: 'Old' });
	const read = client.redis.hget.bind(client.redis);
	let release, rawRead, calls = 0;
	try {
		await a.join(wa, 'room', pa); await b.join(wb, 'room', pb);
		await a.update(wa, 'room', { color: 'blue' }, pa);
		const restore = onRelay(client, withoutFields);
		await b.update(wb, 'room', { color: 'red' }, pb);
		restore();
		let sawRead;
		const reading = new Promise(resolve => { sawRead = resolve; });
		client.redis.hget = async (...args) => {
			if (args[0] === client.key('presence:topic:{room}') && ++calls === 1) {
				rawRead = await read(...args); sawRead();
				return new Promise((resolve, reject) => { release = () => scenario === 'failure' ? reject(new Error('read unavailable')) : resolve(rawRead); });
			}
			return read(...args);
		};
		let renamed;
		onRelay(client, (_channel, raw, send) => {
			if (JSON.parse(raw).event === 'updated') renamed = send;
			return send();
		});
		await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
		await reading;
		if (scenario === 'local-update' || scenario === 'peer-update') {
			const tracker = scenario === 'local-update' ? a : b, ws = scenario === 'local-update' ? wa : wb, platform = scenario === 'local-update' ? pa : pb;
			await tracker.update(ws, 'room', { color: 'green' }, platform);
			await tracker.update(ws, 'room', { color: 'blue' }, platform);
		}
		if (scenario === 'leave') await a.leave(wa, pa, 'room');
		if (scenario === 'destroy') a.destroy();
		if (scenario === 'coalesce') {
			for (let i = 0; i < 20; i++) await renamed();
			expect(calls).toBe(1);
		}
		a.flushDiffs(); pa.reset();
		release();
		await vi.advanceTimersByTimeAsync(100);
		if (scenario === 'leave' || scenario === 'destroy') expect(pa.published).toEqual([]);
		else expect(pa.published.findLast(frame => frame.event === 'heartbeat').data.alice.color).toBe(['repair', 'coalesce'].includes(scenario) ? 'red' : 'blue');
		if (scenario === 'coalesce') expect(calls).toBe(1);
	} finally { release?.(); client.redis.hget = read; a.destroy(); b.destroy(); vi.useRealTimers(); }
});
