/**
 * Integration tests for redis/aggregate-generations.js on a real Redis: the
 * Lua issue/advance scripts (128-bit decimal arithmetic, the max rule, every
 * refusal), linearizable advances from many connections, restart bootstrap,
 * and WAIT-confirmed durability. Runs in both backend tiers (standalone and
 * cluster-mirror); on a cluster both keys of a namespace must share a slot or
 * the advance script fails with CROSSSLOT.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createAggregateGenerationStore } from '../../../src/redis/aggregate-generations.js';

const PREFIX = 'inttest-aggregate:';
const MAX = '340282366920938463463374607431768211455';
const plus = (sequence, n) => (BigInt(sequence) + BigInt(n)).toString();

describe('redis aggregate generation store (integration)', () => {
	let client;
	const extra = [];

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: PREFIX });
	});
	beforeEach(async () => {
		await resetBackendKeys(client);
	});
	afterEach(async () => {
		while (extra.length) await extra.pop().quit().catch(() => {});
	});
	afterAll(async () => {
		await client.quit().catch(() => {});
	});

	function connection() {
		const c = createBackendClient({ keyPrefix: PREFIX });
		extra.push(c);
		return c;
	}

	it('issues, advances to the maximum and reads back across connections', async () => {
		const a = createAggregateGenerationStore(client, { namespace: 'basic' });
		const b = createAggregateGenerationStore(connection(), { namespace: 'basic' });
		const one = await a.issueErasure();
		const two = await b.issueErasure();
		expect([one.sequence, two.sequence]).toEqual(['1', '2']);
		expect(await b.readGeneration('output')).toEqual({ namespace: 'basic', sequence: '0' });
		expect(await a.advanceGeneration('output', two)).toEqual(two);
		expect(await b.advanceGeneration('output', one)).toEqual(two);
		expect(await b.advanceGeneration('output', two)).toEqual(two);
		expect(await b.readGeneration('output')).toEqual(two);
	});

	it('ends every topic at its largest token under concurrent advances from many connections', async () => {
		const stores = Array.from({ length: 6 }, () => createAggregateGenerationStore(connection(), { namespace: 'race' }));
		const tokens = await Promise.all(Array.from({ length: 60 }, (_, i) => stores[i % stores.length].issueErasure()));
		const sequences = tokens.map((t) => BigInt(t.sequence));
		expect(new Set(sequences).size).toBe(60);
		const largest = sequences.reduce((x, y) => (x > y ? x : y)).toString();
		const topics = ['t1', 't2', 't3'];
		const results = await Promise.all(tokens.flatMap((t, i) => topics.map((topic, j) =>
			stores[(i + j) % stores.length].advanceGeneration(topic, t))));
		results.forEach((r, k) => expect(BigInt(r.sequence)).toBeGreaterThanOrEqual(BigInt(tokens[Math.floor(k / topics.length)].sequence)));
		for (const topic of topics) expect((await stores[0].readGeneration(topic)).sequence).toBe(largest);
	});

	it('does 128-bit arithmetic exactly and refuses past 2^128-1', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'big' });
		await client.redis.set(client.key('aggregate-generation:{big}:counter'), '340282366920938463463374607431768211453');
		const near = await store.issueErasure();
		const max = await store.issueErasure();
		expect([near.sequence, max.sequence]).toEqual(['340282366920938463463374607431768211454', MAX]);
		await expect(store.issueErasure()).rejects.toMatchObject({ code: 'EXHAUSTED' });
		expect(await store.advanceGeneration('output', near)).toEqual({ namespace: 'big', sequence: near.sequence });
		expect(await store.advanceGeneration('output', max)).toEqual({ namespace: 'big', sequence: MAX });
		await client.redis.set(client.key('aggregate-generation:{big}:counter'), '99999999999999999999');
		const carried = createAggregateGenerationStore(client, { namespace: 'big' });
		expect((await carried.issueErasure()).sequence).toBe('100000000000000000000');
	});

	it('refuses unissued, foreign and non-canonical tokens without writing', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'strict' });
		const issued = await store.issueErasure();
		await expect(store.advanceGeneration('output', { namespace: 'strict', sequence: plus(issued.sequence, 1) })).rejects.toMatchObject({ code: 'UNISSUED' });
		await expect(store.advanceGeneration('output', { namespace: 'other', sequence: '1' })).rejects.toMatchObject({ code: 'NAMESPACE' });
		await expect(store.advanceGeneration('output', { namespace: 'strict', sequence: '01' })).rejects.toMatchObject({ code: 'INVALID' });
		expect(await client.redis.hlen(client.key('aggregate-generation:{strict}:marks'))).toBe(0);
	});

	it('refuses a new topic at capacity and keeps every existing mark', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'cap', maxTopics: 2 });
		const t1 = await store.issueErasure();
		const t2 = await store.issueErasure();
		await store.advanceGeneration('a', t1);
		await store.advanceGeneration('b', t1);
		await expect(store.advanceGeneration('c', t2)).rejects.toMatchObject({ code: 'CAPACITY' });
		expect(await store.advanceGeneration('a', t2)).toEqual(t2);
		expect(await store.readGeneration('b')).toEqual(t1);
		expect(await client.redis.hlen(client.key('aggregate-generation:{cap}:marks'))).toBe(2);
	});

	it('restores the generation and the counter on a new connection, and nothing expires', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'restart' });
		const token = await store.issueErasure();
		await store.advanceGeneration('room:{1}', token);
		const restarted = createAggregateGenerationStore(connection(), { namespace: 'restart' });
		expect(await restarted.readGeneration('room:{1}')).toEqual(token);
		expect(BigInt((await restarted.issueErasure()).sequence)).toBeGreaterThan(BigInt(token.sequence));
		expect(await client.redis.pttl(client.key('aggregate-generation:{restart}:counter'))).toBe(-1);
		expect(await client.redis.pttl(client.key('aggregate-generation:{restart}:marks'))).toBe(-1);
	});

	it('keeps existing UTF-8 marks and refuses malformed topic strings', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'unicode' });
		const saved = await store.issueErasure(), later = await store.issueErasure();
		const marks = client.key('aggregate-generation:{unicode}:marks');
		await client.redis.hset(marks, '\ufffd', saved.sequence);
		await expect(store.readGeneration('\ud800')).rejects.toThrow('well-formed Unicode');
		await expect(store.advanceGeneration('\udc00', later)).rejects.toThrow('well-formed Unicode');
		expect(await store.readGeneration('\ufffd')).toEqual(saved);
		expect(await store.advanceGeneration('room-\u{1f642}\0data', later)).toEqual(later);
		expect(await client.redis.hgetall(marks)).toEqual({ '\ufffd': saved.sequence, 'room-\u{1f642}\0data': later.sequence });
	});

	it('accepts 510 concurrent bootstrap reads on an idle replicated writer', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'bootstrap', durability: 'replicated', replicationTimeoutMs: 100 });
		const outcomes = await Promise.allSettled(Array.from({ length: 511 }, (_, index) => store.readGeneration('room-' + index)));
		expect(outcomes.slice(0, 510).every(outcome => outcome.status === 'fulfilled' && outcome.value.sequence === '0')).toBe(true);
		expect(outcomes[510]).toMatchObject({ status: 'rejected', reason: { code: 'REDIS_REPLICATION_CAPACITY' } });
		expect(await store.readGeneration('room-510')).toEqual({ namespace: 'bootstrap', sequence: '0' });
	});

	it('confirms writes with WAIT on the namespace master under replicated durability', async () => {
		const store = createAggregateGenerationStore(client, { namespace: 'durable', durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 500 });
		if (isClusterBackend()) {
			// The cluster tier runs one replica per master.
			const token = await store.issueErasure();
			expect(await store.advanceGeneration('output', token)).toEqual(token);
			expect(await store.advanceGeneration('output', token)).toEqual(token); // a retry is confirmed again
			expect(await store.readGeneration('output')).toEqual(token);
		} else {
			// The standalone tier has no replica: every write lands and its confirmation fails.
			await expect(store.issueErasure()).rejects.toMatchObject({ code: 'REPLICATION' });
			expect(await client.redis.get(client.key('aggregate-generation:{durable}:counter'))).toBe('1');
			const token = { namespace: 'durable', sequence: '1' };
			await expect(store.advanceGeneration('output', token)).rejects.toMatchObject({ code: 'REPLICATION' });
			// A retry of the same token and a read of the mark write it again, so they are refused again
			// instead of answering from a write no replica confirmed.
			await expect(store.advanceGeneration('output', token)).rejects.toMatchObject({ code: 'REPLICATION' });
			await expect(store.readGeneration('output')).rejects.toMatchObject({ code: 'REPLICATION' });
			expect(await store.readGeneration('never')).toEqual({ namespace: 'durable', sequence: '0' });
		}
	});
});
