import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { isCluster } from '../../../src/shared/cluster.js';
import { createAlarmStore } from '../../../src/redis/alarm-store.js';
import { alarmGenerationContract } from '../../helpers/alarm-generation-contract.js';
import { alarmExecutionContract } from '../../helpers/alarm-execution-contract.js';
import { realtimeAlarmContract } from '../../helpers/realtime-alarm-contract.js';

// The mirror config runs these same connection races against a real Cluster.
// Lua must bind the observed generation, metadata and due index atomically.
describe('redis ordered alarm generations (integration)', { retry: 0 }, () => {
	let clientA, clientB, storeA, storeB;
	const restarted = [];
	beforeAll(() => {
		clientA = createBackendClient({ keyPrefix: 'inttest-alarm:' });
		clientB = createBackendClient({ keyPrefix: 'inttest-alarm:' });
		storeA = createAlarmStore(clientA);
		storeB = createAlarmStore(clientB);
	});
	beforeEach(async () => { await resetBackendKeys(clientA); });
	afterAll(async () => {
		await clientA?.quit?.();
		await clientB?.quit?.();
		for (const client of restarted) await client.quit?.();
	});
	alarmGenerationContract(() => [storeA, storeB], () => clientA);
	alarmExecutionContract({
		stores: () => [storeA, storeB],
		restart: () => {
			const client = createBackendClient({ keyPrefix: 'inttest-alarm:' });
			restarted.push(client);
			return createAlarmStore(client);
		},
		fill: count => clientA.redis.eval(`local missing = tonumber(ARGV[1]) - redis.call('ZCARD', KEYS[2])
			for index = 1, missing do
				local topic = 'fill:' .. string.format('%06d', index)
				local id = topic .. '\\0\\0' .. '1'
				redis.call('HSET', KEYS[1], id, cjson.encode({topic=topic, generation='1', score='1', payload='', attempt='1', status='claimed', claimedAt='1'}))
				redis.call('ZADD', KEYS[2], 0, id)
			end
			return missing`, 2, clientA.key('alarm:{alarms}:executions'), clientA.key('alarm:{alarms}:execution-order'), count)
	});
	realtimeAlarmContract('redis', () => storeA);
	it('holds concurrent allocators until the bounded clear commits', async () => {
		const topic = 'during-clear';
		const previous = await storeA.nextGeneration(topic);
		await storeA.set(topic, 1, null, previous);
		const entered = Promise.withResolvers();
		const resume = Promise.withResolvers();
		const blocked = Promise.withResolvers();
		const originalA = clientA.redis.orderedAlarmGenerationV3;
		const originalB = clientB.redis.orderedAlarmGenerationV3;
		clientA.redis.orderedAlarmGenerationV3 = async function (...args) {
			if (args[args[0] + 1] === 'clear-page') {
				entered.resolve();
				await resume.promise;
			}
			return originalA.apply(this, args);
		};
		clientB.redis.orderedAlarmGenerationV3 = async function (...args) {
			const result = await originalB.apply(this, args);
			if (result?.[0] === '@alarm-clear-busy') blocked.resolve();
			return result;
		};
		try {
			const clearing = storeA.clear();
			await entered.promise;
			const reservation = storeB.nextGeneration(topic);
			await blocked.promise;
			expect(await clientB.redis.zcard(clientB.key('alarm:{alarms}:due'))).toBe(1);
			resume.resolve();
			await clearing;
			const next = await reservation;
			expect(BigInt(next)).toBeGreaterThan(BigInt(previous));
			expect(await storeB.set(topic, 2, null, next)).toBe(true);
		} finally {
			resume.resolve();
			clientA.redis.orderedAlarmGenerationV3 = originalA;
			clientB.redis.orderedAlarmGenerationV3 = originalB;
		}
	});
	it('preserves the live namespace when a late clear validation fails', async () => {
		const topic = 'valid-schedule';
		const generation = await storeA.nextGeneration(topic);
		await storeA.set(topic, 1, null, generation);
		const key = name => clientA.key('alarm:{alarms}:' + name);
		await clientA.redis.hset(key('current'), 'orphan', '7');
		await expect(storeA.clear()).rejects.toThrow(/inconsistent generation/);
		expect(await storeB.get(topic)).toMatchObject({ topic, generation });
		expect(await clientA.redis.exists(key('clear-lock'), key('clear-reserved'), key('clear-committed'))).toBe(0);
	});
	it('keeps live schedules and retryable executions when a required write permission is denied', async () => {
		const redis = clientA.redis;
		const nodes = isCluster(redis) ? redis.nodes('all') : [redis];
		const username = 'alarm-clear-acl-test', password = 'isolated-integration-only';
		const grants = (...args) => Promise.all(nodes.map(node => node.acl('SETUSER', username, ...args)));
		let restricted;
		try {
			const schedule = await storeA.nextGeneration('schedule');
			await storeA.set('schedule', 10, { id: 'keep' }, schedule);
			const retry = await storeA.nextGeneration('retry');
			await storeA.set('retry', 5, null, retry);
			await storeA.claim('retry', retry);
			await grants('reset', 'on', '>' + password, '~*', '+@all', '-hincrby');
			restricted = isCluster(redis)
				? redis.duplicate([], { lazyConnect: true, redisOptions: { ...redis.options.redisOptions, username, password } })
				: redis.duplicate({ lazyConnect: true, username, password });
			await restricted.connect();
			const store = createAlarmStore({ ...clientA, redis: restricted });
			await expect(store.nextGeneration('new')).rejects.toThrow();
			expect(await storeA.nextGeneration('new')).toBe('1');
			for (const denied of ['rename', 'persist']) {
				await grants('+@all', '-' + denied);
				await expect(store.clear()).rejects.toThrow();
				expect(await storeA.get('schedule')).toMatchObject({ generation: schedule, meta: { id: 'keep' } });
				expect(await storeA.getExecution('retry', retry)).toMatchObject({ generation: retry, attempt: 1 });
				const key = name => clientA.key('alarm:{alarms}:' + name);
				expect(await redis.exists(key('clear-reserved'), key('clear-committed'), key('clear-lock'))).toBe(0);
			}
			expect(await storeA.requeue('retry', retry, 1, { at: 20, allowAbandoned: true })).toBe(true);
		} finally {
			restricted?.disconnect();
			await Promise.all(nodes.map(node => node.acl('DELUSER', username)));
		}
	});

	it('orders execution ids by topic bytes even when topics contain NUL', async () => {
		const accented = 'a' + String.fromCharCode(0xe9);
		for (const topic of ['ab', 'a\0b', 'a', 'a\0', accented]) {
			const generation = await storeA.nextGeneration(topic);
			await storeA.set(topic, 1, null, generation);
			await storeA.claim(topic, generation);
		}
		const page = await storeB.executions({ limit: 2 });
		expect(page.items.map(item => item.topic)).toEqual(['a', 'a\0']);
		expect((await storeB.executions({ after: page.next })).items.map(item => item.topic)).toEqual(['a\0b', 'ab', accented]);
	});
	it('a requeued schedule keeps fractional deadlines and unusual metadata exactly', async () => {
		const meta = { alarmId: 'a/"b"\\c', path: 'x/y', tenantId: null, nested: [[], {}, { precise: 1.2345678901234567 }] };
		const generation = await storeA.nextGeneration('exact');
		await storeA.set('exact', 1.25, meta, generation);
		await storeA.claim('exact', generation);
		await storeA.fail('exact', generation, 1, { errorClass: 'handler', failedAt: 2 });
		expect(await storeB.getExecution('exact', generation)).toMatchObject({ at: 1.25, meta });
		expect(await storeB.requeue('exact', generation, 1, { at: 1760000000000.5 })).toBe(true);
		expect(await storeA.get('exact')).toEqual({ topic: 'exact', at: 1760000000000.5, meta, generation });
	});
	it('racing claims on independent connections retain exactly one attempt', async () => {
		for (let round = 0; round < 25; round++) {
			const topic = 'race:' + round;
			const generation = await storeA.nextGeneration(topic);
			await storeA.set(topic, 1, null, generation);
			const results = await Promise.all([storeA.claim(topic, generation), storeB.claim(topic, generation), storeA.claim(topic, generation)]);
			expect(results.filter(Boolean)).toEqual([{ attempt: 1 }]);
		}
	});
	it('bulk due reads retain order across chunks and validate every row before adoption', async () => {
		const bulk = createAlarmStore(clientA, { dueBatch: 600 });
		const dueKey = clientA.key('alarm:{alarms}:due');
		const reservedKey = clientA.key('alarm:{alarms}:reserved');
		const committedKey = clientA.key('alarm:{alarms}:committed');
		const currentKey = clientA.key('alarm:{alarms}:current');
		const entries = Array.from({ length: 600 }, (_, index) => [index, 'legacy:' + index]);
		await clientA.redis.zadd(dueKey, ...entries.flat());
		await clientA.redis.hset(reservedKey, 'legacy:599', 'bad authority');
		await expect(bulk.due(1000)).rejects.toThrow(/inconsistent generation/);
		expect(await clientA.redis.hlen(reservedKey)).toBe(1);
		expect(await clientA.redis.hlen(committedKey)).toBe(0);
		expect(await clientA.redis.hlen(currentKey)).toBe(0);
		await clientA.redis.hdel(reservedKey, 'legacy:599');
		const expected = entries.map(([at, topic]) => ({ topic, at, meta: null, generation: '1' }));
		expect(await bulk.due(1000)).toEqual(expected);
		expect(await bulk.due(1000)).toEqual(expected);
		expect(await clientA.redis.hlen(reservedKey)).toBe(600);
		expect(await clientA.redis.hlen(committedKey)).toBe(600);
		expect(await clientA.redis.hlen(currentKey)).toBe(600);
	});

	it('two independent connections conditionally delete exactly once in every race', async () => {
		for (let round = 0; round < 40; round++) {
			const topic = 'room:race-' + round;
			const generation = await storeA.nextGeneration(topic);
			await storeA.set(topic, 1000 + round, { path: 'rooms/x' }, generation);
			const results = await Promise.all([storeA.delete(topic, generation), storeB.delete(topic, generation)]);
			expect(results.filter(Boolean)).toHaveLength(1);
		}
		expect(await storeA.due(Number.MAX_SAFE_INTEGER)).toEqual([]);
		expect(await clientA.redis.hlen(clientA.key('alarm:{alarms}:meta'))).toBe(0);
	});
	it('concurrent reservations are unique and only the last can commit', async () => {
		const stores = Array.from({ length: 8 }, (_, index) => index % 2 ? storeA : storeB);
		const generations = await Promise.all(stores.map(store => store.nextGeneration('room')));
		expect(new Set(generations).size).toBe(8);
		const committed = await Promise.all(stores.map((store, index) => store.set('room', index, null, generations[index])));
		expect(committed.filter(Boolean)).toHaveLength(1);
		expect((await storeA.get('room')).generation).toBe('8');
		const claims = await Promise.all(stores.map(store => store.delete('room', '8')));
		expect(claims.filter(Boolean)).toHaveLength(1);
	});
	it('checks key types before writing rather than partially committing on WRONGTYPE', async () => {
		const generation = await storeA.nextGeneration('room');
		const metaKey = clientA.key('alarm:{alarms}:meta');
		await clientA.redis.set(metaKey, 'wrong type');
		await expect(storeA.set('room', 1, null, generation)).rejects.toThrow(/WRONGTYPE/);
		expect(await clientA.redis.zscore(clientA.key('alarm:{alarms}:due'), 'room')).toBeNull();
		expect(await clientA.redis.hget(clientA.key('alarm:{alarms}:committed'), 'room')).toBe('0');
		expect(await clientA.redis.get(metaKey)).toBe('wrong type');
	});
	it('reads metadata and generation from one snapshot during repeated replacements', async () => {
		const writer = async () => {
			for (let index = 0; index < 100; index++) {
				const generation = await storeA.nextGeneration('moving');
				await storeA.set('moving', Number(generation), { generation }, generation);
			}
		};
		const reader = async () => {
			let observed = 0;
			for (let index = 0; index < 100; index++) {
				const [row, due] = await Promise.all([storeB.get('moving'), storeB.due(1000)]);
				for (const snapshot of [row, ...due]) {
					if (!snapshot) continue;
					observed++;
					expect(snapshot.meta.generation).toBe(snapshot.generation);
					expect(snapshot.at).toBe(Number(snapshot.generation));
				}
			}
			expect(observed).toBeGreaterThan(0);
		};
		await Promise.all([writer(), reader()]);
	});
});
