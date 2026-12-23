import { afterEach, describe, expect, it } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { FINALIZE_JOIN_SCRIPT, JOIN_SCRIPT } from '../../src/redis/presence/lua.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const cleanup = [];
afterEach(() => { for (const run of cleanup.splice(0)) run(); });

function setup() {
	const client = mockRedisClient();
	const run = client.redis.eval.bind(client.redis);
	/** @type {{ script: string, arrived: () => void, resume: Promise<any>, after: boolean }[]} */
	const holds = [];
	const scripts = [];
	client.redis.eval = async (script, ...args) => {
		scripts.push(script);
		const at = holds.findIndex(hold => hold.script === script);
		if (at < 0) return run(script, ...args);
		const [hold] = holds.splice(at, 1);
		const reply = hold.after ? await run(script, ...args) : undefined;
		hold.arrived();
		await hold.resume;
		return hold.after ? reply : run(script, ...args);
	};
	/** Stop the next run of `script`, before Redis has it or before its reply is read. */
	function hold(script, after = false) {
		const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
		resume.promise.catch(() => {});
		holds.push({ script, arrived: arrived.resolve, resume: resume.promise, after });
		return { arrived: arrived.promise, resume: resume.resolve, fail: resume.reject };
	}
	function server() {
		const tracker = createPresence(client, { binary: false, select: ({ id, name }) => ({ id, name }) });
		const platform = mockPlatform();
		cleanup.push(() => tracker.destroy());
		return { tracker, platform, join: ws => tracker.join(ws, 'room', platform), leave: ws => tracker.leave(ws, platform, 'room') };
	}
	const members = () => client.redis.hlen(client.key('presence:user:{room}:alice'));
	return { client, scripts, hold, server, members };
}

const joinsOf = ({ tracker, platform }) => {
	tracker.flushDiffs();
	return platform.published.filter(f => f.event === 'diff' && f.data.joins?.alice).length;
};

describe('a second join while the first one is running', () => {
	it('fails with it and leaves no reservation', async () => {
		const { hold, server, members } = setup();
		const a = server(), ws = mockWs({ id: 'alice', name: 'Alice' });
		const write = hold(JOIN_SCRIPT);
		const both = Promise.allSettled([a.join(ws), a.join(ws)]);
		await write.arrived;
		const late = a.join(ws).catch(error => error);
		const down = new Error('Command timed out');
		write.fail(down);
		expect(await both).toEqual([{ status: 'rejected', reason: down }, { status: 'rejected', reason: down }]);
		expect(await late).toBe(down);
		expect(await members()).toBe(0);
		expect(a.tracker.metrics().totalOnline).toBe(0);

		await a.join(ws);
		expect(await a.tracker.list('room')).toEqual([{ id: 'alice', name: 'Alice' }]);
	});

	it('succeeds with it, as one membership and one announcement', async () => {
		const { hold, server, scripts, members } = setup();
		const a = server(), b = server(), ws = mockWs({ id: 'alice', name: 'Alice' });
		await b.join(mockWs({ id: 'bob', name: 'Bob' }));
		scripts.length = 0;
		const write = hold(JOIN_SCRIPT);
		const settled = [];
		const both = Promise.all([a.join(ws), a.join(ws).then(() => settled.push('second'))]);
		await write.arrived;
		expect(settled).toEqual([]);
		write.resume();
		await both;
		expect(scripts.filter(script => script === JOIN_SCRIPT)).toHaveLength(1);
		expect(await members()).toBe(1);
		expect(joinsOf(a)).toBe(1);
		expect(joinsOf(b)).toBe(1);
		await a.leave(ws);
		expect(await members()).toBe(0);
	});

	it('sends nothing to Redis once the first one is done', async () => {
		const { client, server } = setup();
		const a = server(), ws = mockWs({ id: 'alice', name: 'Alice' });
		await a.join(ws);
		const used = [];
		for (const name of ['eval', 'evalsha', 'hget', 'hgetall', 'pipeline', 'publish']) {
			const original = client.redis[name];
			client.redis[name] = (...args) => { used.push(name); return original.apply(client.redis, args); };
		}
		await a.join(ws);
		expect(used).toEqual([]);
		await a.join(mockWs({ id: 'bob', name: 'Bob' }));
		expect(used).toContain('eval');
	});

	it('starts on its own after a leave', async () => {
		const { hold, server, members } = setup();
		const a = server(), ws = mockWs({ id: 'alice', name: 'Alice' });
		const write = hold(JOIN_SCRIPT);
		const first = a.join(ws).catch(error => error), second = a.join(ws).catch(error => error);
		await write.arrived;
		await a.leave(ws);
		await a.join(ws);
		expect(await a.tracker.list('room')).toEqual([{ id: 'alice', name: 'Alice' }]);
		write.resume();
		expect(await first).toMatchObject({ code: 'WS_CLOSED' });
		expect(await second).toMatchObject({ code: 'WS_CLOSED' });
		expect(await members()).toBe(1);
		expect(await a.tracker.list('room')).toEqual([{ id: 'alice', name: 'Alice' }]);
	});

	it.each(['before the erasure', 'while the first one starts over'])('ends when an erasure makes the first one start over, called %s', async when => {
		const { client, hold, server, scripts, members } = setup();
		const a = server(), b = server(), ws = mockWs({ id: 'alice', name: 'Alice' });
		const settled = [];
		const join = name => a.join(ws).then(() => settled.push(name));
		const commit = hold(FINALIZE_JOIN_SCRIPT);
		const joins = [join('first')];
		if (when === 'before the erasure') joins.push(join('second'));
		await commit.arrived;
		await b.tracker.purgeUser(null, 'alice');
		if (joins.length === 1) {
			const evaluate = client.redis.eval;
			client.redis.eval = (script, ...args) => {
				if (script.includes('PRESENCE_ROLLBACK')) {
					client.redis.eval = evaluate;
					joins.push(join('second'));
				}
				return evaluate(script, ...args);
			};
		}
		const again = hold(FINALIZE_JOIN_SCRIPT);
		commit.resume();
		await again.arrived;
		await new Promise(setImmediate);
		expect(joins).toHaveLength(2);
		expect(settled).toEqual([]);
		again.resume();
		await Promise.all(joins);
		expect(scripts.filter(script => script === JOIN_SCRIPT)).toHaveLength(2);
		expect(await members()).toBe(1);
		expect(await b.tracker.list('room')).toEqual([{ id: 'alice', name: 'Alice' }]);
		await a.leave(ws);
		expect(await members()).toBe(0);
	});
});
