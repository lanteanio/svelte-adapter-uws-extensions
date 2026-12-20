import { expect, it } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { postgresJsonbContract, special } from '../helpers/postgres-jsonb-contract.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

postgresJsonbContract(() => mockPgClient());

it('refuses invalid jsonb parameters before the mock stores anything', async () => {
	const client = mockPgClient();
	const insert = data => client.query('INSERT INTO svti_jobs (queue, payload, request_id) VALUES ($1, $2, $3) RETURNING svti_jobs_id AS id', ['send', data, null]);
	await expect(insert(JSON.stringify({ ['\0']: 1 }))).rejects.toMatchObject({ code: '22P05' });
	await expect(insert(JSON.stringify(['\udc00']))).rejects.toMatchObject({ code: '22P02' });
	await expect(insert(JSON.stringify('\\ud800'))).resolves.toMatchObject({ rowCount: 1 });
});

it('preserves worker error codes and structured causes for the retry predicate', async () => {
	const runner = createTaskRunner(mockPgClient(), { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	try {
		runner.register('save', null, {
			worker: new URL('../helpers/workers/throws-with-keys.js', import.meta.url),
			retry: {
				maxAttempts: 2, backoff: () => 0,
				on(error) {
					expect(error.code).toBe('X\0');
					expect(error.cause).toEqual({ retryKey: 'x\0', ['a\ud800']: 1, ['a\0']: 2, ['a\ufffd']: 3 });
					return error.cause.retryKey === 'x\0';
				}
			}
		});
		expect(await runner.run('save')).toBe('retried');
	} finally { runner.destroy(); }
});

it('reads the canonical result once when the local attempt loses its fence', async () => {
	const client = mockPgClient();
	const query = client.query;
	let reads = 0;
	client.query = (statement, values) => {
		if (statement.name?.startsWith('tasks_read_')) reads++;
		return query(statement, values);
	};
	const runner = createTaskRunner(client, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	try {
		runner.register('save', async () => {
			const [row] = client._getTaskRows().values();
			row.fence = 'new-owner';
			row.status = 'committed';
			row.result = { 'svti:json': 'v1:' + JSON.stringify(special) };
			return 'stale';
		});
		const cap = captureRegistered();
		try {
			expect(await runner.run('save')).toEqual(special);
			expect(cap.records).toEqual([]);
			expect(reads).toBe(1);
		} finally { cap.stop(); }
	} finally { runner.destroy(); }
});

it('reports only the task name and SQLSTATE once until another outcome for that name succeeds', async () => {
	const client = mockPgClient();
	const query = client.query;
	let refused = true;
	client.query = (statement, values) => {
		if (refused && /^tasks_(commit|fail)_/.test(statement.name)) {
			throw Object.assign(new Error('private value'), { code: '40001', detail: 'private value' });
		}
		return query(statement, values);
	};
	const runner = createTaskRunner(client, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	const cap = captureRegistered();
	try {
		runner.register('save', async ({ input }) => {
			if (input) throw new Error('private value');
			return 'private value';
		});
		runner.register('other', async () => 1);
		await expect(runner.run('save')).rejects.toMatchObject({ code: '40001' });
		refused = false;
		await runner.run('other');
		refused = true;
		await expect(runner.run('save', { input: true })).rejects.toMatchObject({ code: '40001' });
		refused = false;
		await runner.run('save');
		refused = true;
		await expect(runner.run('save', { input: true })).rejects.toMatchObject({ code: '40001' });
		expect(cap.records.map(r => r.attributes)).toEqual(Array(2).fill({ task: 'save', sqlState: '40001' }));
		expect(JSON.stringify(cap.records)).not.toContain('private value');
	} finally { cap.stop(); runner.destroy(); }
});

it('decodes the committed result recovered after a cache write failure', async () => {
	const client = mockPgClient();
	const idempotency = { async acquire() {
		return { acquired: true, async commit() { throw Object.assign(new Error('refused'), { code: 'CIRCUIT_BROKEN' }); }, async abort() {} };
	} };
	const runner = createTaskRunner(client, { idempotency, recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	const cap = captureRegistered();
	try {
		let calls = 0;
		runner.register('save', async () => { calls++; return special; });
		for (let i = 0; i < 2; i++) expect(await runner.run('save', { idempotencyKey: 'same' })).toEqual(special);
		expect(calls).toBe(1);
	} finally { cap.stop(); runner.destroy(); }
});
