import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { clientRoster } from '../helpers/park-frame.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';

vi.mock('../../src/shared/caps.js', async original => ({ ...await original(), MAX_PRESENCE_UNANSWERED_LEAVES: 3 }));

let client, down, sent;
const cleanup = [];
beforeEach(() => {
	vi.useFakeTimers();
	installFakeRuntimeClock();
	client = mockRedisClient();
	down = null;
	sent = [];
	// Every script goes through one of these two, alone or in a pipeline.
	const { redis } = client;
	const evaluate = redis.eval.bind(redis), pipeline = redis.pipeline.bind(redis);
	redis.eval = async (script, ...args) => {
		sent.push(script);
		if (down) throw down;
		return evaluate(script, ...args);
	};
	redis.pipeline = () => {
		const pipe = pipeline(), exec = pipe.exec.bind(pipe), run = pipe.eval.bind(pipe);
		pipe.eval = (script, ...args) => { sent.push(script); return run(script, ...args); };
		pipe.exec = async () => { if (down) throw down; return exec(); };
		return pipe;
	};
});
afterEach(() => {
	for (const run of cleanup.splice(0)) run();
	releaseRuntimeClock();
	vi.useRealTimers();
});

const lost = () => new Error('Command timed out');
const refused = message => Object.assign(new Error(message), { name: 'ReplyError' });
const leaves = () => sent.filter(script => script.includes('PRESENCE_LEAVE')).length;
const beat = () => vi.advanceTimersByTimeAsync(1000);

function server(options) {
	const tracker = createPresence(client, { binary: false, heartbeat: 1000, ttlSeconds: 90, select: ({ id, name }) => ({ id, name }), ...options });
	cleanup.push(() => tracker.destroy());
	const platform = mockPlatform();
	const leftBy = () => {
		tracker.flushDiffs();
		return platform.published.filter(f => f.event === 'diff').flatMap(f => Object.keys(f.data.leaves));
	};
	return {
		tracker, platform, leftBy,
		join: async (id, name = id) => { const ws = mockWs({ id, name }); await tracker.join(ws, 'room', platform); return ws; },
		leave: ws => tracker.leave(ws, platform, 'room'),
		close: (ws, code = 1001) => tracker.hooks.close(ws, { platform, code }),
		ids: async () => (await tracker.list('room')).map(user => user.id).sort()
	};
}

describe('a leave that Redis did not answer', () => {
	it.each(['leave', 'close'])('is sent again with the next heartbeat (%s)', async how => {
		const a = server(), b = server();
		await b.join('bob');
		await a.join('carol');
		const ws = await a.join('alice');
		down = lost();
		await a[how](ws);
		await beat();
		down = null;
		expect(await b.ids()).toEqual(['alice', 'bob', 'carol']);
		await beat();
		expect(await b.ids()).toEqual(['bob', 'carol']);
		expect(a.leftBy()).toEqual(['alice']);
		expect(b.leftBy()).toEqual(['alice']);
		const count = leaves();
		await beat();
		expect(leaves()).toBe(count);
	});

	it('is sent by a server that has nobody left', async () => {
		const a = server(), b = server();
		await b.join('bob');
		const ws = await a.join('alice');
		down = lost();
		await a.close(ws);
		down = null;
		await beat();
		expect(await b.ids()).toEqual(['bob']);
		expect(b.leftBy()).toEqual(['alice']);
	});

	it('is sent after an open circuit', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 500 });
		cleanup.push(() => breaker.destroy());
		const a = server({ breaker }), b = server();
		await b.join('bob');
		const first = await a.join('alice'), second = await a.join('carol');
		breaker.failure();
		await a.leave(first);
		await a.close(second);
		expect(leaves()).toBe(0);
		await beat();
		await beat();
		expect(breaker.state).toBe('healthy');
		expect(await b.ids()).toEqual(['bob']);
		expect(b.leftBy().sort()).toEqual(['alice', 'carol']);
	});

	it.each(['leave', 'close', 'end of the grace hold'])('is announced once on every server when Redis ran it and only the reply was lost (%s)', async how => {
		const grace = how === 'end of the grace hold' ? 500 : 0;
		const a = server({ grace }), b = server({ grace });
		await b.join('bob');
		await a.join('carol');
		const ws = await a.join('alice');
		if (grace) await a.close(ws, 1006);
		const { redis } = client, evaluate = redis.eval;
		redis.eval = async (script, ...args) => {
			await evaluate(script, ...args);
			throw lost();
		};
		if (how === 'close') {
			const { pipeline } = redis;
			redis.pipeline = () => {
				const pipe = pipeline(), { exec } = pipe;
				pipe.exec = async () => { await exec(); throw lost(); };
				return pipe;
			};
			await a.close(ws);
			redis.pipeline = pipeline;
		} else if (grace) await vi.advanceTimersByTimeAsync(600);
		else await a.leave(ws);
		redis.eval = evaluate;
		expect(b.leftBy()).toEqual(['alice']);
		expect(a.leftBy()).toEqual([]);
		await beat();
		await beat();
		expect(leaves()).toBe(grace ? 1 : 2);
		expect(b.leftBy()).toEqual(['alice']);
		expect(a.leftBy()).toEqual(['alice']);
	});

	it('announces a departure that the driver sent twice', async () => {
		const a = server(), b = server();
		await b.join('bob');
		await a.join('carol');
		const ws = await a.join('alice');
		const { redis } = client, evaluate = redis.eval;
		redis.eval = async (script, ...args) => {
			await evaluate(script, ...args);
			return evaluate(script, ...args);
		};
		await a.leave(ws);
		redis.eval = evaluate;
		expect(b.leftBy()).toEqual(['alice']);
		expect(a.leftBy()).toEqual(['alice']);
	});

	it('shows a user of another server again whose row Redis had lost', async () => {
		const a = server(), b = server({ heartbeat: 5000 });
		await a.join('carol');
		await b.join('alice');
		const ws = await a.join('alice');
		down = lost();
		await a.leave(ws);
		down = null;
		await client.redis.del(...(await client.redis.scan('0'))[1]);
		await beat();
		expect(a.leftBy()).toEqual(['alice']);
		a.platform.reset();
		await vi.advanceTimersByTimeAsync(5000);
		expect(await a.ids()).toEqual(['alice', 'carol']);
		a.tracker.flushDiffs();
		expect(Object.keys(clientRoster(a.platform.published)).sort()).toEqual(['alice', 'carol']);
	});

	it.each([0, 5000])('leaves a user present who came back, with a grace of %s ms', async grace => {
		const a = server({ grace }), b = server({ grace }), c = server({ grace });
		await c.join('bob');
		const [here, there] = [await a.join('alice'), await a.join('carol')];
		down = lost();
		await a.leave(here);
		await a.leave(there);
		down = null;
		const back = await a.join('alice');
		await b.join('carol');
		await beat();
		await beat();
		expect(await c.ids()).toEqual(['alice', 'bob', 'carol']);
		expect(c.leftBy()).toEqual([]);
		await a.leave(back);
		expect(await c.ids()).toEqual(['bob', 'carol']);
		expect(c.leftBy()).toEqual(['alice']);
	});

	it('removes the row of an earlier visit when the user could not come back', async () => {
		const a = server(), b = server();
		await b.join('bob');
		const ws = await a.join('alice');
		down = lost();
		await a.leave(ws);
		await expect(a.join('alice')).rejects.toThrow('timed out');
		down = null;
		await beat();
		expect(await b.ids()).toEqual(['bob']);
	});

	it('follows a join whose answers were lost after Redis had stored it', async () => {
		const a = server(), b = server();
		await b.join('bob');
		const { redis } = client, evaluate = redis.eval;
		redis.eval = async (script, ...args) => {
			if (script.includes('PRESENCE_JOIN')) return evaluate(script, ...args);
			if (script.includes('PRESENCE_FINALIZE')) await evaluate(script, ...args);
			throw lost();
		};
		await expect(a.join('alice')).rejects.toThrow('timed out');
		redis.eval = evaluate;
		expect(await b.ids()).toEqual(['alice', 'bob']);
		await beat();
		expect(await b.ids()).toEqual(['bob']);
	});

	it.each(['before', 'after'])('follows a grace hold that ended while Redis was away, which went %s the user', async when => {
		const a = server({ grace: 1500 }), b = server({ grace: 1500 });
		await b.join('bob');
		const ws = await a.join('alice');
		await a.join('carol');
		if (when === 'before') down = lost();
		await a.close(ws, 1006);
		down = lost();
		await beat();
		await beat();
		down = null;
		expect(b.leftBy()).toEqual([]);
		await beat();
		expect(await b.ids()).toEqual(['bob', 'carol']);
		expect(b.leftBy()).toEqual(['alice']);
		expect(a.leftBy()).toEqual(['alice']);
	});

	it('is not repeated when Redis refused it', async () => {
		const a = server();
		const first = await a.join('alice'), second = await a.join('bob');
		down = refused('NOPERM No permissions to access a key');
		await a.leave(first);
		down = null;
		await beat();
		expect(leaves()).toBe(1);
		down = refused('LOADING Redis is loading the dataset in memory');
		await a.leave(second);
		down = refused('NOPERM No permissions to access a key');
		await beat();
		expect(leaves()).toBe(3);
		await beat();
		down = null;
		await beat();
		expect(leaves()).toBeLessThanOrEqual(4);
	});

	it('is dropped once the row has expired', async () => {
		const a = server({ ttlSeconds: 3 });
		const ws = await a.join('alice');
		down = lost();
		await a.leave(ws);
		await vi.advanceTimersByTimeAsync(4000);
		const count = leaves();
		expect(count).toBeGreaterThan(1);
		down = null;
		await beat();
		expect(leaves()).toBe(count);
	});

	it('is kept for a bounded number of users', async () => {
		const a = server(), sockets = [];
		for (const id of ['1', '2', '3', '4', '5']) sockets.push(await a.join(id));
		down = lost();
		for (const ws of sockets) await a.leave(ws);
		down = null;
		sent.length = 0;
		await beat();
		expect(leaves()).toBe(3);
		expect(await a.ids()).toEqual(['1', '2']);
	});

	it.each(['destroy', 'clear', 'purgeUser'])('is dropped by %s', async how => {
		const a = server();
		await a.join('bob');
		const ws = await a.join('alice');
		down = lost();
		await a.leave(ws);
		down = null;
		if (how === 'purgeUser') await a.tracker.purgeUser(null, 'alice');
		else await a.tracker[how]();
		sent.length = 0;
		await beat();
		await beat();
		expect(leaves()).toBe(0);
	});
});
