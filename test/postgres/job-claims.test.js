import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

describe('job claim ownership', () => {
	let clock, client, queue;
	beforeEach(() => {
		clock = 100000;
		setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock } });
		client = mockPgClient();
		queue = createJobQueue(client);
	});
	afterEach(() => { queue.destroy(); resetRuntimeEnv(); });

	it('returns a fresh opaque token for every row and replacement attempt', async () => {
		await queue.enqueue('work', 1);
		await queue.enqueue('work', 2);
		const first = await queue.claim('work', { batchSize: 2, visibilityTimeoutMs: 100 });
		expect(new Set(first.map(job => job.claimToken)).size).toBe(2);
		for (const job of first) expect(job.claimToken).toMatch(/^[0-9a-f-]{36}$/);
		clock += 101;
		const next = await queue.claim('work', { batchSize: 2 });
		expect(next.map(job => job.id)).toEqual(first.map(job => job.id));
		for (let i = 0; i < first.length; i++) expect(next[i].claimToken).not.toBe(first[i].claimToken);
	});

	it.each(['complete', 'fail', 'extend'])('refuses an expired-and-reclaimed %s without changing the current generation', async method => {
		await queue.enqueue('work', 1);
		const [old] = await queue.claim('work', { visibilityTimeoutMs: 100 });
		clock += 101;
		const [current] = await queue.claim('work');
		const before = { ...client._getJobRows().get(Number(current.id)) };
		expect(await queue[method](old, 1000)).toBe(0);
		expect(client._getJobRows().get(Number(current.id))).toEqual(before);
		expect(await queue[method](current, 1000)).toBe(1);
	});

	it('clears a released token and makes acknowledgement retries stale', async () => {
		await queue.enqueue('work', 1);
		const [old] = await queue.claim('work');
		expect(await queue.fail(old)).toBe(1);
		expect(await queue.fail(old)).toBe(0);
		const [current] = await queue.claim('work');
		expect(await queue.complete(old)).toBe(0);
		expect(await queue.complete(current)).toBe(1);
		expect(await queue.complete(current)).toBe(0);
	});

	it.each(['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape])))('keeps an expired but unreplaced generation valid for %s with %s input', async (method, shape) => {
		for (let i = 0; i < 2; i++) await queue.enqueue('work', i);
		const claims = await queue.claim('work', { batchSize: 2, visibilityTimeoutMs: 100 });
		clock += 101;
		expect(await queue[method](shape === 'bulk' ? claims : claims[0], 1000)).toBe(shape === 'bulk' ? 2 : 1);
		const row = client._getJobRows().get(Number(claims[0].id));
		if (method === 'complete') expect(row).toBeUndefined();
		else if (method === 'fail') expect(row).toMatchObject({ claim_token: null, claimed_at: null, claimed_until: null });
		else expect(row).toMatchObject({ claim_token: claims[0].claimToken, claimed_until: 101101 });
	});

	it('uses distinct prepared statement shapes with and without counter labels', async () => {
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const metrics = createMetrics();
		const measured = createJobQueue(client, { metrics });
		const queries = [];
		const query = client.query;
		client.query = (input, values) => {
			if (input && typeof input === 'object' && /^jobs_ack_/.test(input.name ?? '')) queries.push(input);
			return query(input, values);
		};
		try {
			for (const jobs of [queue, measured]) for (const method of ['complete', 'fail', 'extend']) for (const batchSize of [1, 2]) {
				await jobs.clear();
				for (let i = 0; i < batchSize; i++) await jobs.enqueue('work', i);
				const claims = await jobs.claim('work', { batchSize });
				expect(await jobs[method](batchSize === 1 ? claims[0] : claims, 1000)).toBe(batchSize);
			}
			// complete and fail return the queue label only when a counter reads it;
			// extend has no counter and one shape per arity.
			expect(new Set(queries.map(input => input.name)).size).toBe(10);
			expect(queries.slice(0, 6).every(input => !input.text.includes('RETURNING'))).toBe(true);
			expect(queries.slice(6).filter(input => !input.name.startsWith('jobs_ack_e')).every(input => input.text.includes('RETURNING j.queue'))).toBe(true);
			expect(queries.filter(input => input.name.startsWith('jobs_ack_e')).every(input => !input.text.includes('RETURNING'))).toBe(true);
			expect(metrics.serialize()).toMatch(/jobs_completed_total\{queue="work"\} 3/);
			expect(metrics.serialize()).toMatch(/jobs_failed_total\{queue="work"\} 3/);
		} finally { client.query = query; measured.destroy(); }
	});

	it('gives every statement shape a name no table name can share, within the 63 bytes Postgres keeps', async () => {
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const texts = new Map();
		const query = client.query;
		client.query = (input, values) => {
			if (input && typeof input === 'object' && input.name) {
				// node-postgres refuses one name with two texts on a connection.
				expect(texts.get(input.name) ?? input.text).toBe(input.text);
				texts.set(input.name, input.text);
			}
			return query(input, values);
		};
		const long = 'q'.repeat(42);
		const queues = [
			createJobQueue(client, { table: 'x', metrics: createMetrics() }),
			createJobQueue(client, { table: 'queue_x' }),
			createJobQueue(client, { table: long, metrics: createMetrics() }),
			createJobQueue(client, { table: long.slice(0, 41) + 'r' })
		];
		try {
			for (const jobs of queues) for (const method of ['complete', 'fail', 'extend']) for (const batchSize of [1, 2, 3]) {
				for (let i = 0; i < batchSize; i++) await jobs.enqueue('work', i);
				const claims = await jobs.claim('work', { batchSize });
				const input = batchSize === 3 ? [...claims, claims[0]] : claims;
				expect(await jobs[method](input, 1000)).toBe(batchSize);
			}
			for (const name of texts.keys()) expect(Buffer.byteLength(name), name).toBeLessThanOrEqual(63);
			expect([...texts.keys()].filter(name => name.startsWith('jobs_ack_')).length).toBe(36);
		} finally { client.query = query; for (const jobs of queues) jobs.destroy(); }
	});

	it('extends an expired, unreplaced claim from now, so a resolved 1 leaves the lease live', async () => {
		await queue.enqueue('work', 1);
		const [job] = await queue.claim('work', { visibilityTimeoutMs: 100 });
		clock += 5000;
		expect(await queue.extend(job, 1000)).toBe(1);
		expect(client._getJobRows().get(Number(job.id)).claimed_until).toBe(clock + 1000);
		expect(await queue.claim('work')).toEqual([]);
	});

	it('changes each matching claim once and skips stale handles', async () => {
		for (let i = 0; i < 3; i++) await queue.enqueue('work', i);
		const claims = await queue.claim('work', { batchSize: 3 });
		const crossed = { id: claims[1].id, claimToken: claims[0].claimToken };
		expect(await queue.complete([{ id: claims[0].id, claimToken: claims[1].claimToken }])).toBe(0);
		expect(await queue.fail([claims[0], claims[0], crossed])).toBe(1);
		expect(await queue.extend([claims[0], claims[1], claims[2]], 1000)).toBe(2);
		expect(await queue.complete(claims)).toBe(2);
		expect(await queue.pending('work')).toBe(1);
	});

	it.each(['complete', 'fail', 'extend'])('matches each bulk %s handle by both id and token', async method => {
		for (let i = 0; i < 3; i++) await queue.enqueue('work', i);
		const [a, b, c] = await queue.claim('work', { batchSize: 3 });
		const rows = client._getJobRows();
		const before = [a, b].map(job => ({ ...rows.get(Number(job.id)) }));
		const mismatches = [{ id: a.id, claimToken: b.claimToken }, { id: b.id, claimToken: a.claimToken }];
		expect(await queue[method](mismatches, 1000)).toBe(0);
		const valid = { id: '00' + c.id, claimToken: c.claimToken.toUpperCase() };
		const mixed = [...mismatches, { id: c.id, claimToken: a.claimToken }, valid, valid,
			{ id: c.id, claimToken: b.claimToken }];
		expect(await queue[method](mixed, 1000)).toBe(1);
		expect([a, b].map(job => rows.get(Number(job.id)))).toEqual(before);
		expect(await queue.complete([b, a])).toBe(2);
	});

	it.each(['complete', 'fail', 'extend'])('requires handles for %s and validates an entire bulk before writing', async method => {
		await queue.enqueue('work', 1);
		const [job] = await queue.claim('work');
		await expect(queue[method](job.id, 1000)).rejects.toThrow('claim handles');
		await expect(queue[method]([job, { id: job.id }], 1000)).rejects.toThrow('claim handles');
		await expect(queue[method]({ id: job.id, claimToken: 'invalid' }, 1000)).rejects.toThrow('requires the claimToken claim() returned');
		expect(await queue.complete(job)).toBe(1);
	});

	it('preserves empty bulk no-ops', async () => {
		expect(await queue.complete([])).toBe(0);
		expect(await queue.fail([])).toBe(0);
		expect(await queue.extend([], 1000)).toBe(0);
	});

	// Check the double against the predicates that remain when a condition
	// is removed from the acknowledgement SQL.
	function queueRewriting(single, bulk) {
		const unsafeClient = {
			...client,
			query(config, values) {
				if (config && typeof config === 'object' && /^jobs_ack_/.test(config.name ?? '')) {
					const [from, to] = config.name[10] === '1' ? single : bulk;
					expect(config.text).toContain(from);
					config = { ...config, text: config.text.replace(from, to) };
				}
				return client.query(config, values);
			}
		};
		return createJobQueue(unsafeClient, { autoMigrate: false });
	}
	const shapes = ['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape]));

	it.each(shapes)('the mock applies the remaining ownership predicates for %s with %s input', async (method, shape) => {
		await queue.enqueue('work', 1);
		await queue.enqueue('work', 2);
		const [current, other] = await queue.claim('work', { batchSize: 2 });
		const wrong = { id: other.id, claimToken: current.claimToken };
		const input = shape === 'bulk' ? [wrong, wrong] : wrong;
		const beforeOther = { ...client._getJobRows().get(Number(other.id)) };
		expect(await queue[method](input, 1000)).toBe(0);
		const unsafe = queueRewriting(
			['j.svti_jobs_id = $1::bigint AND ', ''],
			['j.svti_jobs_id = ANY($1::bigint[]) AND ', '']
		);
		try {
			// The repeated-id statement still checks membership in the pairs.
			expect(await unsafe[method](input, 1000)).toBe(shape === 'bulk' ? 0 : 1);
			expect(client._getJobRows().get(Number(other.id))).toEqual(beforeOther);
		} finally { unsafe.destroy(); }
	});

	it.each(shapes)('the mock exposes a missing SQL token predicate for %s with %s input', async (method, shape) => {
		await queue.enqueue('work', 1);
		const [current] = await queue.claim('work');
		const wrong = { id: current.id, claimToken: '00000000-0000-4000-8000-000000000001' };
		const input = shape === 'bulk' ? [wrong, wrong] : wrong;
		expect(await queue[method](input, 1000)).toBe(0);
		const unsafe = queueRewriting([' AND j.claim_token = $2::uuid', ''], [' AND ((j.svti_jobs_id, j.claim_token) IN (SELECT * FROM unnest($1::bigint[], $2::uuid[]))) IS TRUE', '']);
		try { expect(await unsafe[method](input, 1000)).toBe(1); }
		finally { unsafe.destroy(); }
	});
});
