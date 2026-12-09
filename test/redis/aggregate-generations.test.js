// Unit tests for redis/aggregate-generations.js against the in-process Redis
// double: issuance, the max-advance rule, every refusal, restart bootstrap and
// the replicated write path. The Lua scripts run on real Redis in
// test/integration/redis/aggregate-generations.test.js.

import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createAggregateGenerationStore } from '../../src/redis/aggregate-generations.js';
import { keySlot } from '../../src/shared/cluster.js';

const MAX = '340282366920938463463374607431768211455';
const plus = (sequence, n) => (BigInt(sequence) + BigInt(n)).toString();

describe('createAggregateGenerationStore', () => {
	let client;
	let store;
	const counterKey = () => client.key('aggregate-generation:{ns}:counter');
	const marksKey = () => client.key('aggregate-generation:{ns}:marks');

	beforeEach(() => {
		client = mockRedisClient('agg:');
		store = createAggregateGenerationStore(client, { namespace: 'ns' });
	});

	it('exposes its namespace', () => {
		expect(store.namespace).toBe('ns');
	});

	it('issues increasing sequences from 1, as decimal strings', async () => {
		expect(await store.issueErasure()).toEqual({ namespace: 'ns', sequence: '1' });
		expect(await store.issueErasure()).toEqual({ namespace: 'ns', sequence: '2' });
	});

	it('carries through every digit', async () => {
		await client.redis.set(counterKey(), '999');
		expect((await store.issueErasure()).sequence).toBe('1000');
		await client.redis.set(counterKey(), plus(MAX, -1));
		expect((await store.issueErasure()).sequence).toBe(MAX);
	});

	it('refuses to issue past 2^128-1 and leaves the counter', async () => {
		await client.redis.set(counterKey(), MAX);
		await expect(store.issueErasure()).rejects.toMatchObject({ code: 'EXHAUSTED' });
		expect(await client.redis.get(counterKey())).toBe(MAX);
	});

	it('refuses a corrupt counter or mark', async () => {
		for (const bad of ['007', '9'.repeat(39), 'x']) {
			await client.redis.set(counterKey(), bad);
			await expect(store.issueErasure()).rejects.toMatchObject({ code: 'CORRUPT' });
			await expect(store.advanceGeneration('output', { namespace: 'ns', sequence: '1' })).rejects.toMatchObject({ code: 'CORRUPT' });
		}
		await client.redis.set(counterKey(), '5');
		await client.redis.hset(marksKey(), 'output', '9'.repeat(39));
		await expect(store.readGeneration('output')).rejects.toMatchObject({ code: 'CORRUPT' });
		await expect(store.advanceGeneration('output', { namespace: 'ns', sequence: '5' })).rejects.toMatchObject({ code: 'CORRUPT' });
	});

	it('reads "0" for a topic never reset', async () => {
		expect(await store.readGeneration('output')).toEqual({ namespace: 'ns', sequence: '0' });
	});

	it('advances to the larger of the mark and the token, and answers the mark for older and duplicate tokens', async () => {
		const one = await store.issueErasure();
		const two = await store.issueErasure();
		const three = await store.issueErasure();
		expect(await store.advanceGeneration('output', two)).toEqual(two);
		expect(await store.advanceGeneration('output', one)).toEqual(two);
		expect(await store.advanceGeneration('output', two)).toEqual(two);
		expect(await store.advanceGeneration('output', three)).toEqual(three);
		expect(await store.readGeneration('output')).toEqual(three);
		expect(await store.readGeneration('other')).toEqual({ namespace: 'ns', sequence: '0' });
	});

	it('compares sequences numerically, not as text', async () => {
		await client.redis.set(counterKey(), '10');
		expect((await store.advanceGeneration('output', { namespace: 'ns', sequence: '10' })).sequence).toBe('10');
		expect((await store.advanceGeneration('output', { namespace: 'ns', sequence: '9' })).sequence).toBe('10');
	});

	it('answers each advance with a mark at or above its own token and ends at the largest', async () => {
		const tokens = [];
		for (let i = 0; i < 20; i++) tokens.push(await store.issueErasure());
		const other = createAggregateGenerationStore(client, { namespace: 'ns' });
		const results = await Promise.all(tokens.map((t, i) => (i % 2 ? store : other).advanceGeneration('output', t)));
		results.forEach((r, i) => expect(BigInt(r.sequence)).toBeGreaterThanOrEqual(BigInt(tokens[i].sequence)));
		expect(await store.readGeneration('output')).toEqual(tokens[19]);
	});

	it('refuses an unissued token and changes nothing', async () => {
		const issued = await store.issueErasure();
		await expect(store.advanceGeneration('output', { namespace: 'ns', sequence: plus(issued.sequence, 1) })).rejects.toMatchObject({ code: 'UNISSUED' });
		expect((await store.readGeneration('output')).sequence).toBe('0');
	});

	it('refuses tokens that are not canonical issued identities', async () => {
		await store.issueErasure();
		for (const sequence of ['0', '01', '-1', '1.0', ' 1', '1e3', '', plus(MAX, 1), '9'.repeat(40), 1]) {
			await expect(store.advanceGeneration('output', { namespace: 'ns', sequence })).rejects.toMatchObject({ code: 'INVALID' });
		}
		await expect(store.advanceGeneration('output', null)).rejects.toMatchObject({ code: 'INVALID' });
		expect((await store.readGeneration('output')).sequence).toBe('0');
	});

	it('refuses a token from another namespace', async () => {
		const token = await store.issueErasure();
		await expect(store.advanceGeneration('output', { ...token, namespace: 'other' })).rejects.toMatchObject({ code: 'NAMESPACE' });
	});

	it('keeps namespaces apart', async () => {
		const other = createAggregateGenerationStore(client, { namespace: 'other' });
		const own = await other.issueErasure();
		await client.redis.set(counterKey(), plus(own.sequence, 100));
		const mine = await store.issueErasure();
		await expect(other.advanceGeneration('output', { namespace: 'other', sequence: mine.sequence })).rejects.toMatchObject({ code: 'UNISSUED' });
	});

	it('refuses a new topic at capacity without evicting a mark', async () => {
		const small = createAggregateGenerationStore(client, { namespace: 'small', maxTopics: 2 });
		const t1 = await small.issueErasure();
		const t2 = await small.issueErasure();
		await small.advanceGeneration('a', t1);
		await small.advanceGeneration('b', t1);
		await expect(small.advanceGeneration('c', t1)).rejects.toMatchObject({ code: 'CAPACITY' });
		expect(await small.advanceGeneration('a', t2)).toEqual(t2);
		expect(await small.readGeneration('b')).toEqual(t1);
		expect((await small.readGeneration('c')).sequence).toBe('0');
	});

	it('restores marks and issuance in a new store after a restart', async () => {
		const token = await store.issueErasure();
		await store.advanceGeneration('output', token);
		const restarted = createAggregateGenerationStore(client, { namespace: 'ns' });
		expect(await restarted.readGeneration('output')).toEqual(token);
		expect(BigInt((await restarted.issueErasure()).sequence)).toBeGreaterThan(BigInt(token.sequence));
	});

	it('refuses invalid topics', async () => {
		const token = await store.issueErasure();
		for (const topic of ['', 1, null, 'x'.repeat(1025), '\ud800', '\udc00']) {
			await expect(store.readGeneration(topic)).rejects.toThrow(TypeError);
			await expect(store.advanceGeneration(topic, token)).rejects.toThrow(TypeError);
		}
	});

	it('returns frozen tokens', async () => {
		expect(Object.isFrozen(await store.issueErasure())).toBe(true);
	});

	it('requires a namespace', () => {
		expect(() => createAggregateGenerationStore(client)).toThrow(/namespace must be/);
		expect(() => createAggregateGenerationStore(client, {})).toThrow(/namespace must be/);
	});

	it('refuses on a cluster a key prefix that would split the namespace across slots', () => {
		for (const prefix of ['', 'app:', 'app{', '{app}:', 'a}b{c']) {
			expect(keySlot(prefix + 'aggregate-generation:{ns}:counter')).toBe(keySlot(prefix + 'aggregate-generation:{ns}:marks'));
		}
		for (const prefix of ['app{}', '{}x']) {
			const cluster = mockRedisClient(prefix);
			cluster.redis.nodes = () => [cluster.redis];
			expect(() => createAggregateGenerationStore(cluster, { namespace: 'ns' })).toThrow(/empty or unmatched hash tag/);
		}
	});

	describe('replicated durability on a cluster', () => {
		function clusterClient(nodeTimeout) {
			const cluster = mockRedisClient('aggc:');
			cluster.redis.nodes = () => [cluster.redis];
			cluster.redis.options = { ...(cluster.redis.options || {}), redisOptions: nodeTimeout === undefined ? {} : { commandTimeout: nodeTimeout } };
			return cluster;
		}

		it('returns local capacity before allocating an erasure sequence and resumes after WAIT', async () => {
			const cluster = clusterClient();
			const duplicate = cluster.redis.duplicate.bind(cluster.redis);
			const hold = Promise.withResolvers();
			const entered = Promise.withResolvers();
			cluster.redis.duplicate = () => {
				const conn = duplicate();
				conn.wait = () => { entered.resolve(); return hold.promise; };
				return conn;
			};
			const durable = createAggregateGenerationStore(cluster, { namespace: 'ns', durability: 'replicated' });
			const first = durable.issueErasure();
			await entered.promise;
			const admitted = Array.from({ length: 509 }, () => durable.issueErasure());
			const refused = durable.issueErasure().catch((err) => err);
			const err = await Promise.race([refused, new Promise((resolve) => setImmediate(() => resolve(null)))]);
			hold.resolve(1);
			await Promise.all([first, ...admitted, refused]);
			expect(err).toMatchObject({ name: 'RangeError', code: 'REDIS_REPLICATION_CAPACITY' });
			expect((await durable.issueErasure()).sequence).toBe('511');
		});

		it('opens a Cluster duplicate with node deadlines of its own, also over a short node commandTimeout', async () => {
			const cluster = clusterClient(1000);
			const calls = [];
			const duplicate = cluster.redis.duplicate.bind(cluster.redis);
			cluster.redis.duplicate = (...args) => { calls.push(args); return duplicate(); };
			const durable = createAggregateGenerationStore(cluster, { namespace: 'ns', durability: 'replicated', replicationTimeoutMs: 1000 });

			expect((await durable.issueErasure()).sequence).toBe('1');
			expect(calls).toHaveLength(1);
			expect(calls[0][1].redisOptions).toEqual({ commandTimeout: 6000, autoResendUnfulfilledCommands: false, reconnectOnError: null });
		});

		it('refreshes the slot map after a redirect and sends the script again with WAIT behind it', async () => {
			const cluster = clusterClient(5000);
			let conn;
			const duplicate = cluster.redis.duplicate.bind(cluster.redis);
			cluster.redis.duplicate = () => {
				conn = duplicate();
				conn.wait = async () => 1;
				conn.refreshSlotsCache = vi.fn((done) => done());
				const run = conn.eval.bind(conn);
				conn.eval = vi.fn().mockRejectedValueOnce(new Error('MOVED 1234 127.0.0.1:7001')).mockImplementation(run);
				return conn;
			};
			const durable = createAggregateGenerationStore(cluster, { namespace: 'ns', durability: 'replicated' });
			expect((await durable.issueErasure()).sequence).toBe('1');
			expect(conn.refreshSlotsCache).toHaveBeenCalledOnce();
			expect(conn.eval).toHaveBeenCalledTimes(2);
			expect(conn.eval.mock.calls[1][0]).toContain('-- AGGREGATE_ISSUE_V1');
		});

		it('keeps sending through more than one redirect in a row', async () => {
			const cluster = clusterClient(5000);
			let conn;
			const duplicate = cluster.redis.duplicate.bind(cluster.redis);
			cluster.redis.duplicate = () => {
				conn = duplicate();
				conn.wait = async () => 1;
				conn.refreshSlotsCache = vi.fn((done) => done());
				const run = conn.eval.bind(conn);
				conn.eval = vi.fn()
					.mockRejectedValueOnce(new Error('MOVED 1234 127.0.0.1:7001'))
					.mockRejectedValueOnce(new Error('MOVED 1234 127.0.0.1:7002'))
					.mockImplementation(run);
				return conn;
			};
			const durable = createAggregateGenerationStore(cluster, { namespace: 'ns', durability: 'replicated' });
			expect((await durable.issueErasure()).sequence).toBe('1');
			expect(conn.eval).toHaveBeenCalledTimes(3);
		});

		it('follows an ASK to the importing node, with WAIT on that node connection', async () => {
			// The source keeps answering ASK while the slot migrates; only the
			// node it names runs the script.
			const cluster = clusterClient(5000);
			const opened = [];
			let target, owner;
			const duplicate = cluster.redis.duplicate.bind(cluster.redis);
			cluster.redis.duplicate = () => {
				const conn = owner = duplicate();
				conn.disconnect = vi.fn();
				conn.wait = async () => 1;
				conn.eval = vi.fn().mockRejectedValue(new Error('ASK 1234 [2001:db8::9]:6379'));
				conn.nodes = () => [{
					duplicate: (options) => {
						opened.push(options);
						target = duplicate();
						target.disconnect = vi.fn();
						target.wait = vi.fn(async () => 1);
						return target;
					}
				}];
				return conn;
			};
			const durable = createAggregateGenerationStore(cluster, { namespace: 'ns', durability: 'replicated' });
			expect((await durable.issueErasure()).sequence).toBe('1');
			expect(opened).toEqual([{ host: '2001:db8::9', port: 6379, keyPrefix: '' }]);
			expect(target.wait).toHaveBeenCalledOnce();
			durable.destroy();
			durable.destroy();
			expect(target.disconnect).toHaveBeenCalledOnce();
			expect(owner.disconnect).toHaveBeenCalledOnce();
			await expect(durable.issueErasure()).rejects.toThrow('destroyed');
		});
	});

	describe('replicated durability', () => {
		let own;
		let waits;
		let acknowledge;
		let durable;

		beforeEach(() => {
			waits = [];
			acknowledge = 1;
			const duplicate = client.duplicate.bind(client);
			vi.spyOn(client, 'duplicate').mockImplementation((...args) => {
				own = duplicate(...args);
				own.wait = async (replicas, timeout) => { waits.push([replicas, timeout]); return acknowledge; };
				return own;
			});
			durable = createAggregateGenerationStore(client, { namespace: 'durable', durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 50 });
		});

		it('runs on a connection of its own and confirms every write', async () => {
			const token = await durable.issueErasure();
			expect(client.duplicate).toHaveBeenCalledOnce();
			expect(await durable.advanceGeneration('output', token)).toEqual(token);
			expect(waits).toEqual([[1, 50], [1, 50]]);
		});

		it('refuses an unconfirmed write; the issued sequence is a gap, never reused', async () => {
			acknowledge = 0;
			const lost = durable.issueErasure();
			await expect(lost).rejects.toMatchObject({ code: 'REPLICATION' });
			acknowledge = 1;
			const token = await durable.issueErasure();
			const stored = await client.redis.get(client.key('aggregate-generation:{durable}:counter'));
			expect(token.sequence).toBe(stored);
		});

		it('confirms a retried or duplicate advance again instead of answering from an unconfirmed write', async () => {
			const token = await durable.issueErasure();
			acknowledge = 0;
			await expect(durable.advanceGeneration('output', token)).rejects.toMatchObject({ code: 'REPLICATION' });
			acknowledge = 1;
			waits.length = 0;
			expect(await durable.advanceGeneration('output', token)).toEqual(token);
			expect(waits).toHaveLength(1);
		});

		it('settles each operation of one turn on its own and confirms them with one WAIT', async () => {
			await durable.issueErasure();
			waits.length = 0;
			const [refused, issued] = await Promise.allSettled([
				durable.advanceGeneration('output', { namespace: 'durable', sequence: '99' }),
				durable.issueErasure()
			]);
			expect(refused.status).toBe('rejected');
			expect(refused.reason.code).toBe('UNISSUED');
			expect(issued.value).toEqual({ namespace: 'durable', sequence: '2' });
			expect(waits).toHaveLength(1);
		});

		it('confirms the mark a bootstrap read answers', async () => {
			const token = await durable.issueErasure();
			await durable.advanceGeneration('output', token);
			expect(await durable.readGeneration('output')).toEqual(token);
			acknowledge = 0;
			await expect(durable.readGeneration('output')).rejects.toMatchObject({ code: 'REPLICATION' });
			// A topic never reset has no mark to confirm.
			expect(await durable.readGeneration('never')).toEqual({ namespace: 'durable', sequence: '0' });
		});
	});
});
