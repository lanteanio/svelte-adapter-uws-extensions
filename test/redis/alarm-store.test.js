import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createAlarmStore } from '../../src/redis/alarm-store.js';
import { alarmGenerationContract } from '../helpers/alarm-generation-contract.js';
import { alarmExecutionContract } from '../helpers/alarm-execution-contract.js';

describe.each([false, true])('redis ordered alarms (cluster=%s)', cluster => {
	let client, store, peer;
	beforeEach(() => {
		client = mockRedisClient('app:', { cluster });
		store = createAlarmStore(client);
		peer = createAlarmStore(client);
	});
	alarmGenerationContract(() => [store, peer], () => client);
	alarmExecutionContract({
		stores: () => [store, peer],
		restart: () => createAlarmStore(client),
		fill: count => {
			// Direct writes: the double's ZADD re-sorts on every member.
			const records = client._hashes.get(client.key('alarm:{alarms}:executions')) ?? new Map();
			const order = client._sortedSets.get(client.key('alarm:{alarms}:execution-order')) ?? [];
			for (let index = order.length; index < count; index++) {
				const topic = 'fill:' + String(index).padStart(6, '0'), id = topic + '\0\0' + '1';
				records.set(id, JSON.stringify({ topic, generation: '1', score: '1', payload: '', attempt: '1', status: 'claimed', claimedAt: '1' }));
				order.push({ member: id, score: 0 });
			}
			client._hashes.set(client.key('alarm:{alarms}:executions'), records);
			client._sortedSets.set(client.key('alarm:{alarms}:execution-order'), order);
		}
	});
	it('orders execution ids by topic bytes even when topics contain NUL', async () => {
		for (const topic of ['ab', 'a\0b', 'a', 'a\0']) {
			const generation = await store.nextGeneration(topic);
			await store.set(topic, 1, null, generation);
			await store.claim(topic, generation);
		}
		const page = await store.executions({ limit: 2 });
		expect(page.items.map(item => item.topic)).toEqual(['a', 'a\0']);
		expect((await store.executions({ after: page.next })).items.map(item => item.topic)).toEqual(['a\0b', 'ab']);
		expect(await store.getExecution('a\0b', '1')).toMatchObject({ topic: 'a\0b', status: 'claimed' });
	});
	it('claims a legacy bare row as generation 1 and retains its watermark', async () => {
		await client.redis.zadd(client.key('alarm:{alarms}:due'), 500, 'bare');
		expect(await store.claim('bare', '1')).toEqual({ attempt: 1 });
		expect(await store.getExecution('bare', '1')).toMatchObject({ at: 500, meta: null, attempt: 1 });
		expect(await store.nextGeneration('bare')).toBe('2');
		expect(await store.set('bare', 9, null, '1')).toBe(false);
	});
	it('keeps the claimed execution when the claim reply is lost', async () => {
		const generation = await store.nextGeneration('room');
		await store.set('room', 1, null, generation);
		const evaluate = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			await evaluate(...args);
			throw new Error('reply lost');
		});
		await expect(store.claim('room', generation)).rejects.toThrow('reply lost');
		expect(await peer.claim('room', generation)).toBeNull();
		expect(await peer.getExecution('room', generation)).toMatchObject({ attempt: 1, status: 'claimed' });
		expect(await peer.requeue('room', generation, 1, { at: 2 })).toBe(false);
		expect(await peer.requeue('room', generation, 1, { at: 2, allowAbandoned: true })).toBe(true);
		expect(await store.claim('room', generation)).toEqual({ attempt: 2 });
	});
	it('a failed outcome write leaves the claim available for inspection', async () => {
		const generation = await store.nextGeneration('room');
		await store.set('room', 1, null, generation);
		await store.claim('room', generation);
		vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('NOPERM'));
		await expect(store.fail('room', generation, 1, { errorClass: 'handler', failedAt: 2 })).rejects.toThrow('NOPERM');
		expect(await peer.getExecution('room', generation)).toMatchObject({ status: 'claimed', failedAt: null });
	});
	it('fails closed on a corrupt execution record without rewriting it', async () => {
		const generation = await store.nextGeneration('room');
		await store.set('room', 1, null, generation);
		await store.claim('room', generation);
		const key = client.key('alarm:{alarms}:executions'), id = 'room\0\0' + generation;
		await client.redis.hset(key, id, 'not json');
		await expect(store.complete('room', generation, 1)).rejects.toThrow(/inconsistent execution/);
		await expect(store.getExecution('room', generation)).rejects.toThrow(/inconsistent execution/);
		expect(await client.redis.hget(key, id)).toBe('not json');
	});
	it('clear removes schedules and requeued attempts but keeps retained executions', async () => {
		const kept = await store.nextGeneration('kept');
		await store.set('kept', 1, null, kept);
		await store.claim('kept', kept);
		const retried = await store.nextGeneration('retried');
		await store.set('retried', 1, null, retried);
		await store.claim('retried', retried);
		await store.fail('retried', retried, 1, { errorClass: 'handler', failedAt: 1 });
		await store.requeue('retried', retried, 1, { at: 5 });
		await store.clear();
		expect(await store.get('retried')).toBeNull();
		expect(await client.redis.hlen(client.key('alarm:{alarms}:attempt'))).toBe(0);
		expect(await store.getExecution('kept', kept)).toMatchObject({ status: 'claimed' });
	});

	it('returns only due rows within the configured batch', async () => {
		const bounded = createAlarmStore(client, { dueBatch: 2 });
		for (const [topic, at] of [['a', 1], ['b', 2], ['c', 3]]) {
			await bounded.set(topic, at, null, await bounded.nextGeneration(topic));
		}
		expect(await bounded.due(0)).toEqual([]);
		expect((await bounded.due(10)).map(row => row.topic)).toEqual(['a', 'b']);
	});
	it('paginates due() past > limit poison-pill alarms with equal timestamps via offset and after', async () => {
		const bounded = createAlarmStore(client, { dueBatch: 3 });
		// Five unresolved poison-pill rows sharing the exact same fire_at ms score
		// (5 > dueBatch 3) plus two later valid due alarms and one future alarm.
		for (const topic of ['pill:04', 'pill:01', 'pill:05', 'pill:02', 'pill:03']) {
			await bounded.set(topic, 1000, { alarmId: 'poison' }, await bounded.nextGeneration(topic));
		}
		await bounded.set('valid:b', 1001, { alarmId: 'valid' }, await bounded.nextGeneration('valid:b'));
		await bounded.set('valid:a', 1001, { alarmId: 'valid' }, await bounded.nextGeneration('valid:a'));
		await bounded.set('future:1', 5000, { alarmId: 'future' }, await bounded.nextGeneration('future:1'));

		// 1-arg due(nowMs) stays backwards compatible (offset 0, limit dueBatch).
		const page1 = await bounded.due(2000);
		expect(page1.map(r => [r.topic, r.at])).toEqual([
			['pill:01', 1000],
			['pill:02', 1000],
			['pill:03', 1000]
		]);

		// Offset pagination walks every remaining equal-timestamp row and reaches valid alarms.
		const off2 = await bounded.due(2000, { offset: 3 });
		expect(off2.map(r => [r.topic, r.at])).toEqual([
			['pill:04', 1000],
			['pill:05', 1000],
			['valid:a', 1001]
		]);
		const off3 = await bounded.due(2000, { offset: 6 });
		expect(off3.map(r => [r.topic, r.at])).toEqual([['valid:b', 1001]]);
		expect(await bounded.due(2000, { offset: 7 })).toEqual([]);

		// Keyset `after` pagination produces the exact same pages without skipping equal scores.
		const after2 = await bounded.due(2000, { after: { fireAt: page1[2].at, topic: page1[2].topic } });
		expect(after2.map(r => [r.topic, r.at])).toEqual(off2.map(r => [r.topic, r.at]));
		const after3 = await bounded.due(2000, { after: { fireAt: after2[2].at, topic: after2[2].topic } });
		expect(after3.map(r => [r.topic, r.at])).toEqual([['valid:b', 1001]]);
		expect(await bounded.due(2000, { after: { fireAt: after3[0].at, topic: after3[0].topic } })).toEqual([]);

		// Per-call limit override works with both offset and after.
		expect((await bounded.due(2000, { offset: 1, limit: 2 })).map(r => r.topic)).toEqual(['pill:02', 'pill:03']);
		expect((await bounded.due(2000, { after: { fireAt: 1000, topic: 'pill:01' }, limit: 2 })).map(r => r.topic)).toEqual(['pill:02', 'pill:03']);
	});
	it('paginates due() across > 256 equal-timestamp rows with after cursor', async () => {
		const bounded = createAlarmStore(client, { dueBatch: 100 });
		const dueKey = client.key('alarm:{alarms}:due');
		const entries = [];
		for (let i = 0; i < 270; i++) {
			entries.push(1000, 'same:' + String(i).padStart(3, '0'));
		}
		entries.push(1001, 'after:valid');
		await client.redis.zadd(dueKey, ...entries);

		const seen = [];
		let cursor = null;
		while (true) {
			const page = cursor
				? await bounded.due(2000, { after: cursor })
				: await bounded.due(2000);
			if (page.length === 0) break;
			seen.push(...page.map(r => r.topic));
			const last = page.at(-1);
			cursor = { fireAt: last.at, topic: last.topic };
		}
		expect(seen).toHaveLength(271);
		expect(seen[0]).toBe('same:000');
		expect(seen[269]).toBe('same:269');
		expect(seen[270]).toBe('after:valid');

		// Binary-search fallback: if the cursor topic was deleted or rescheduled
		// to another score between pages, pagination still resumes at the exact
		// next lexicographic member in the same-score bucket without scanning.
		await client.redis.zrem(dueKey, 'same:150');
		const afterDeleted = await bounded.due(2000, { after: { fireAt: 1000, topic: 'same:150' }, limit: 3 });
		expect(afterDeleted.map(r => r.topic)).toEqual(['same:151', 'same:152', 'same:153']);

		await client.redis.zadd(dueKey, 5000, 'same:160');
		const afterMoved = await bounded.due(2000, { after: { fireAt: 1000, topic: 'same:160' }, limit: 2 });
		expect(afterMoved.map(r => r.topic)).toEqual(['same:161', 'same:162']);

		// Non-existent score bucket resumes at the next higher score.
		const afterEmptyBucket = await bounded.due(2000, { after: { fireAt: 999, topic: 'zzz' }, limit: 2 });
		expect(afterEmptyBucket.map(r => r.topic)).toEqual(['same:000', 'same:001']);
	});
	it('clamps per-call due() limit to the maximum page bound', async () => {
		const bounded = createAlarmStore(client, { dueBatch: 100 });
		const dueKey = client.key('alarm:{alarms}:due');
		const entries = [];
		for (let i = 0; i < 1050; i++) {
			entries.push(1000, 'cap:' + String(i).padStart(4, '0'));
		}
		await client.redis.zadd(dueKey, ...entries);
		const page = await bounded.due(2000, { limit: 5000 });
		expect(page).toHaveLength(1000);
	});
	it('validates due() pagination options', async () => {
		for (const bad of [
			'bad',
			[],
			{ limit: 0 },
			{ limit: -1 },
			{ limit: 1.5 },
			{ limit: '2' },
			{ offset: -1 },
			{ offset: 1.5 },
			{ offset: '0' },
			{ offset: 100001 },
			{ offset: 0, after: { fireAt: 1, topic: 'a' } },
			{ after: 'bad' },
			{ after: [] },
			{ after: { fireAt: NaN, topic: 'a' } },
			{ after: { fireAt: Infinity, topic: 'a' } },
			{ after: { fireAt: 1, topic: '' } },
			{ after: { fireAt: 1 } },
			{ after: { topic: 'a' } }
		]) {
			await expect(store.due(1000, bad)).rejects.toThrow(TypeError);
		}
		expect(await store.due(1000, null)).toEqual([]);
		expect(await store.due(1000, { offset: 0 })).toEqual([]);
		expect(await store.due(1000, { after: null })).toEqual([]);
	});
	it('retains a legacy bare row with its indexed timestamp and generation', async () => {
		await client.redis.zadd(client.key('alarm:{alarms}:due'), 500, 'bare');
		expect(await store.due(1000)).toEqual([{ topic: 'bare', at: 500, meta: null, generation: '1' }]);
	});
	it('validates topics, times, options and canonical bounded generations', async () => {
		await expect(store.nextGeneration('')).rejects.toThrow(/non-empty/);
		await expect(store.get('')).rejects.toThrow(/non-empty/);
		await expect(store.set('room', NaN, null, '1')).rejects.toThrow(/finite/);
		await expect(store.due(Infinity)).rejects.toThrow(/finite/);
		for (const generation of [undefined, null, 1, '', '0', '01', '-1', '+1', '1.0', '9223372036854775808']) {
			await expect(store.set('room', 1, null, generation)).rejects.toThrow(/generation/);
			await expect(store.delete('room', generation)).rejects.toThrow(/generation/);
		}
		expect(() => createAlarmStore(client, { dueBatch: 0 })).toThrow(/positive integer/);
		expect(() => createAlarmStore(client, { keyPrefix: 5 })).toThrow(/keyPrefix/);
	});
	it.each(['due', 'meta', 'reserved', 'committed', 'current', 'attempt', 'executions', 'execution-order'])('checks the slot of the %s key', suffix => {
		client.key = name => name.endsWith(':' + suffix) ? '{other}:' + name : name;
		expect(() => createAlarmStore(client)).toThrow(/different cluster slots/);
	});
	it.each(['nextGeneration', 'get', 'set', 'delete', 'due', 'clear'])('%s propagates a rejected script without changing the row', async method => {
		const generation = await store.nextGeneration('room');
		await store.set('room', 1, { path: 'keep' }, generation);
		const before = await store.get('room');
		const args = { nextGeneration: ['room'], get: ['room'], set: ['room', 2, null, generation], delete: ['room', generation], due: [10], clear: [] };
		vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('NOPERM'));
		await expect(store[method](...args[method])).rejects.toThrow('NOPERM');
		expect(await store.get('room')).toEqual(before);
	});
	it('retains a committed generation when its reply is lost and refuses replay', async () => {
		const generation = await store.nextGeneration('room');
		const evaluate = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			await evaluate(...args);
			throw new Error('reply lost');
		});
		await expect(store.set('room', 1, null, generation)).rejects.toThrow('reply lost');
		expect(await peer.get('room')).toEqual({ topic: 'room', at: 1, meta: null, generation });
		expect(await peer.set('room', 2, null, generation)).toBe(false);
	});
});
