import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createGroup } from '../../src/redis/groups.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

let client, platform, group, breaker, removals;
beforeEach(() => {
	client = mockRedisClient('failed:');
	platform = mockPlatform();
	removals = [];
	const pipeline = client.redis.pipeline.bind(client.redis);
	client.redis.pipeline = () => new Proxy(pipeline(), {
		get(pipe, name) {
			if (name === 'hdel') return (key, ...ids) => { removals.push(...ids); return pipe.hdel(key, ...ids); };
			return pipe[name];
		}
	});
});
afterEach(() => { group.destroy(); breaker?.destroy(); breaker = undefined; });

const roster = async () => Object.keys(await client.redis.hgetall(client.key('group:{room}:members')));

/** Let the scripts whose text contains `marker` run, then report `error` in place of their reply. */
function loseReplyOf(marker, error, meanwhile = () => {}) {
	const define = client.redis.defineCommand.bind(client.redis);
	let lost = true;
	client.redis.defineCommand = (name, options) => {
		define(name, options);
		if (!options.lua.includes(marker)) return;
		const run = client.redis[name];
		client.redis[name] = async (...args) => {
			const reply = await run.apply(client.redis, args);
			if (lost) { meanwhile(); throw error; }
			return reply;
		};
	};
	return () => { lost = false; };
}
// The heartbeat of this memberTtl runs every 333 ms.
const open = (options) => { group = createGroup(client, 'room', { memberTtl: 1, maxMembers: 2, ...options }); return group; };

describe('the seat of a join that failed', () => {
	it('is free after the next heartbeat when the join script ran and its reply was lost', async () => {
		const answer = loseReplyOf('JOIN: maxMembers', new Error('timed out'));
		open();
		for (let i = 0; i < 2; i++) await expect(group.join(mockWs(), platform)).rejects.toThrow('timed out');
		answer();
		const seats = await roster();
		expect(seats).toHaveLength(2);
		expect(await group.join(mockWs(), platform)).toBe(false);
		await expect.poll(roster, { interval: 20 }).toEqual([]);
		// The heartbeat removed them, they did not expire.
		expect(removals).toEqual(seats);
		expect(await group.count()).toBe(0);
		expect(await group.join(mockWs(), platform)).toBe(true);
	});

	it('is left out of the member list of someone who joins before that', async () => {
		const answer = loseReplyOf('JOIN: maxMembers', new Error('timed out'));
		open();
		await expect(group.join(mockWs(), platform, 'admin')).rejects.toThrow('timed out');
		answer();
		await group.join(mockWs(), platform);
		expect(platform.sent.filter(({ event }) => event === 'members').map(({ data }) => data)).toEqual([[{ role: 'member' }]]);
	});

	it('is taken out of the lists other servers sent while Redis held it', async () => {
		const far = createGroup(client, 'room'), farPlatform = mockPlatform(), late = mockWs();
		const answer = loseReplyOf('JOIN: maxMembers', new Error('timed out'));
		open({ maxMembers: 5 });
		await expect(group.join(mockWs(), platform, 'admin')).rejects.toThrow('timed out');
		answer();
		await far.join(late, farPlatform);
		const lists = () => farPlatform.sent.filter(({ ws, event }) => ws === late && event === 'members').map(({ data }) => data.map(({ role }) => role).toSorted());
		expect(lists()).toEqual([['admin', 'member']]);
		await expect.poll(lists, { timeout: 3000 }).toEqual([['admin', 'member'], ['member']]);
		far.destroy();
	});

	it('is freed by the heartbeat when Redis runs the join later than memberTtl', async () => {
		const define = client.redis.defineCommand.bind(client.redis);
		let run;
		client.redis.defineCommand = (name, options) => {
			define(name, options);
			if (!options.lua.includes('JOIN: maxMembers')) return;
			const join = client.redis[name];
			client.redis[name] = async (...args) => { run = () => join.apply(client.redis, args); throw new Error('timed out'); };
		};
		open();
		await expect(group.join(mockWs(), platform)).rejects.toThrow('timed out');
		// A Redis that hangs answers neither the join nor the heartbeats.
		const pipeline = client.redis.pipeline;
		client.redis.pipeline = () => new Proxy(pipeline(), { get: (pipe, name) => name === 'exec' ? async () => { throw new Error('timed out'); } : pipe[name] });
		await new Promise(resolve => setTimeout(resolve, 1500));
		client.redis.pipeline = pipeline;
		removals = [];
		await run();
		const seats = await roster();
		expect(seats).toHaveLength(1);
		await expect.poll(roster, { interval: 20 }).toEqual([]);
		expect(removals).toEqual(seats);
	});

	it.each([
		['the socket cannot be subscribed', () => { const ws = mockWs(); ws.close(); return ws; }],
		['the roster cannot be read', () => {
			const hgetall = client.redis.hgetall;
			client.redis.hgetall = async () => { client.redis.hgetall = hgetall; throw new Error('roster read failed'); };
			return mockWs();
		}]
	])('is free after the next heartbeat when %s and Redis refuses the rollback', async (_label, socket) => {
		open();
		const hdel = client.redis.hdel;
		client.redis.hdel = async () => { client.redis.hdel = hdel; throw new Error('hdel failed'); };
		await expect(group.join(socket(), platform)).rejects.toThrow('join rollback failed');
		const seats = await roster();
		expect(seats).toHaveLength(1);
		await expect.poll(roster, { interval: 20 }).toEqual([]);
		expect(removals).toEqual(seats);
		expect(await group.count()).toBe(0);
	});

	it('is freed at once when the group was destroyed meanwhile', async () => {
		loseReplyOf('JOIN: maxMembers', new Error('timed out'), () => group.destroy());
		open();
		await expect(group.join(mockWs(), platform)).rejects.toThrow('timed out');
		expect(await roster()).toEqual([]);
	});

	it.each([
		['the group is full', async () => {
			open({ maxMembers: 1 });
			await group.join(mockWs(), platform);
			expect(await group.join(mockWs(), platform)).toBe(false);
		}],
		['the group is closed', async () => {
			await client.redis.set(client.key('group:{room}:closed'), '1');
			open();
			expect(await group.join(mockWs(), platform)).toBe(false);
		}],
		['the circuit breaker refuses the join script', async () => {
			breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			open({ breaker });
			await group.join(mockWs(), platform);
			breaker.failure(new Error('down'));
			await expect(group.join(mockWs(), platform)).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
			breaker.reset();
		}]
	])('is not looked for when %s', async (_label, refuse) => {
		await refuse();
		const beats = [];
		const pipeline = client.redis.pipeline;
		client.redis.pipeline = () => { beats.push(1); return pipeline(); };
		await expect.poll(() => beats.length, { timeout: 3000 }).toBeGreaterThan(1);
		expect(removals).toEqual([]);
	});
});
