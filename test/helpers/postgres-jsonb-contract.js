import { expect, it } from 'vitest';
import { createAlarmStore } from '../../src/postgres/alarm-store.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createReplay } from '../../src/postgres/replay.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';

export const special = { ['a\0']: 'x\ud83d', ['b\udc00']: 'y\0', nested: ['\\\udfff', '\\\0'] };
export const lookalike = { 'svti:json': JSON.stringify(special) };
export const collision = { 'svti:json': 'v1:' + JSON.stringify(special) };
export const plain = { 'svti:json': '1', path: 'C:\\udo', escaped: ['\\u0000', '\\ud83d', '\\\\udfff'], pair: '\ud83d\ude00' };
export const samples = [special, '\0', '\ud83d', '\udfff', lookalike, collision, plain];
const bytes = Math.max(...samples.map(data => Buffer.byteLength(JSON.stringify(data))));
const tooLarge = '\0' + 'x'.repeat(bytes);
const quiet = { cleanupInterval: 0, dispatchInterval: 0, recoveryInterval: 0 };

export function postgresJsonbContract(connect) {
	it('returns original task inputs and results from list and await', async () => {
		const runner = createTaskRunner(connect(), { ...quiet, maxPayloadBytes: bytes });
		try {
			runner.register('echo', async ({ input }) => input);
			for (const [i, input] of samples.entries()) {
				await runner.run('echo', { input, requestId: String(i) });
				const row = (await runner.list()).find(r => r.requestId === String(i));
				expect(row.input).toEqual(input);
				expect(row.result).toEqual(input);
				expect(await runner.await(row.id)).toEqual(input);
			}
			await expect(runner.run('echo', { input: tooLarge })).rejects.toThrow('payload cap');
		} finally { runner.destroy(); }
	});

	it('commits a task and its cached result together and returns the original on a retry', async () => {
		const client = connect();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const runner = createTaskRunner(client, { ...quiet, idempotency });
		try {
			let calls = 0;
			runner.register('echo', async ({ input }) => { calls++; return input; });
			for (const [i, input] of samples.entries()) {
				const options = { input, idempotencyKey: String(i), requestId: String(i) };
				for (let run = 0; run < 2; run++) expect(await runner.run('echo', options)).toEqual(input);
				expect(await idempotency.acquire('task:echo:' + i)).toEqual({ acquired: false, result: input });
				expect((await runner.list()).filter(row => row.requestId === String(i))).toMatchObject([{ status: 'committed' }]);
			}
			expect(calls).toBe(samples.length);
		} finally { runner.destroy(); idempotency.destroy(); }
	});

	it('stores structured error fields and sanitizes display text after truncation', async () => {
		const runner = createTaskRunner(connect(), { ...quiet, serializeErrorCause: true });
		try {
			const error = Object.assign(new Error('message\0'), {
				name: 'n'.repeat(255) + '\ud83d\ude00', stack: 's\ud800', code: special,
				cause: { retryKey: 'x\0', ['a\ud800']: 1, ['a\0']: 2, ['a\ufffd']: 3 }
			});
			runner.register('reject', async () => { throw error; });
			await expect(runner.run('reject')).rejects.toBe(error);
			const [row] = await runner.list({ includeStack: true });
			const expected = { name: 'n'.repeat(255) + '\ufffd', message: 'message\ufffd', stack: 's\ufffd', code: special, cause: error.cause };
			expect(row.error).toMatchObject(expected);
			await expect(runner.await(row.id)).rejects.toMatchObject(expected);
		} finally { runner.destroy(); }
	});

	it('charges original pending bytes and compares exact receipt text for enqueueOnce', async () => {
		const input = special;
		const size = Buffer.byteLength(JSON.stringify(input));
		const runner = createTaskRunner(connect(), { ...quiet, maxPendingBytes: size * 2 });
		try {
			const options = { input, tenantId: null, idempotencyKey: 'same' };
			const receipt = await runner.enqueueOnce('once', options);
			expect(await runner.enqueueOnce('once', options)).toEqual(receipt);
			await expect(runner.enqueueOnce('once', { ...options, input: lookalike })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
			await runner.enqueue('again', { input });
			await expect(runner.enqueue('full', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingBytes' });
			expect((await runner.list({ status: 'pending' })).map(row => row.input)).toEqual([input, input]);
		} finally { runner.destroy(); }
	});

	it('reads single and grouped replay writes through both read paths', async () => {
		const store = createReplay(connect(), { cleanupInterval: 0, ttlSeconds: 60, maxDataBytes: bytes });
		const platform = mockPlatform();
		try {
			for (const data of samples) await store.publish(platform, 'chat', 'message', data);
			await store.publishBatch(platform, samples.map(data => ({ topic: 'chat', event: 'message', data })));
			const expected = [...samples, ...samples];
			expect((await store.since('chat', 0)).map(row => row.data)).toEqual(expected);
			expect((await store.read('chat', 0)).events.map(row => row.data)).toEqual(expected);
			await expect(store.publishBatch(platform, [{ topic: 'chat', event: 'message', data: tooLarge }])).rejects.toThrow('maxDataBytes');
		} finally { store.destroy(); }
	});

	it('claims job payloads under the original byte cap', async () => {
		const queue = createJobQueue(connect(), { maxPayloadBytes: bytes });
		try {
			for (const data of samples) {
				await queue.enqueue('send', data);
				expect((await queue.claim('send'))[0].payload).toEqual(data);
			}
			await expect(queue.enqueue('send', tooLarge)).rejects.toThrow('maxPayloadBytes');
		} finally { queue.destroy(); }
	});

	it('replays committed idempotency results under the original byte cap', async () => {
		const store = createIdempotencyStore(connect(), { cleanupInterval: 0, maxResultBytes: bytes });
		try {
			for (const [i, data] of samples.entries()) {
				const key = 'order-' + i;
				await (await store.acquire(key)).commit(data);
				expect(await store.acquire(key)).toEqual({ acquired: false, result: data });
			}
			const slot = await store.acquire('large');
			await expect(slot.commit(tooLarge)).rejects.toMatchObject({ code: 'IDEMPOTENCY_RESULT_TOO_LARGE' });
			expect((await store.acquire('large')).pending).toBe(true);
		} finally { store.destroy(); }
	});

	it('returns alarm metadata from get and due', async () => {
		const store = createAlarmStore(connect());
		for (const meta of samples) {
			const generation = await store.nextGeneration('wake');
			await store.set('wake', 1, meta, generation);
			expect((await store.get('wake')).meta).toEqual(meta);
			expect((await store.due(1))[0].meta).toEqual(meta);
		}
	});
}
