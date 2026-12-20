import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient, migrate } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createAlarmStore } from '../../../src/postgres/alarm-store.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { waitPgMs } from '../helpers/backend-clock.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { postgresJsonbContract, samples, special, plain, lookalike } from '../../helpers/postgres-jsonb-contract.js';

let client;
beforeEach(async () => {
	client = createPgClient({
		connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false,
		options: { options: '-c search_path=jsonb_it' }
	});
	await client.query('CREATE SCHEMA jsonb_it');
});
afterEach(async () => {
	await client.end();
	const admin = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	try { await admin.query('DROP SCHEMA jsonb_it CASCADE'); }
	finally { await admin.end(); }
});

postgresJsonbContract(() => client);

it('agrees with the server on escape boundaries in keys and values', async () => {
	const { encodeJsonb, decodeJsonb } = await import('../../../src/postgres/_jsonb.js');
	const parts = ['\\', '\\\\', '\\u0000', 'udabc', '\ud800', '\udc00', '\0', '\ud83d\ude00', '\udfff', '\\ud800', '\\ude00', '\\uDABC', '"', '/', '\t', 'u0000', 'abc', '\ufffd'];
	const corpus = parts.flatMap(x => parts.flatMap(y => parts.map(z => JSON.stringify({ [x + y]: z + x + y }))));
	for (const text of ['\\uD800\\uDc00', '\\uD800', '\\uDBfA', '\\ud800\\\\udc00', '\\\\uD800\\uDfff', '\\\\\\u0000']) corpus.push('"' + text + '"');
	const stored = corpus.map(encodeJsonb);
	const { rows } = await client.query(
		"SELECT pg_input_is_valid(x, 'jsonb') AS ok, y::jsonb AS value FROM unnest($1::text[], $2::text[]) AS t(x,y)",
		[corpus, stored]
	);
	expect(rows).toHaveLength(corpus.length);
	for (const [i, { ok, value }] of rows.entries()) {
		expect(stored[i] === corpus[i], corpus[i]).toBe(ok);
		expect(decodeJsonb(value)).toEqual(JSON.parse(corpus[i]));
	}
});

it('stores plain jsonb for literal escapes, pairs and objects with extra fields', async () => {
	const queue = createJobQueue(client);
	try {
		const inputs = [plain, { ...plain, 'svti:json': 'v1:' + JSON.stringify(special) }, { path: '\\'.repeat(100000) + 'ud800' }];
		for (const input of inputs) {
			await queue.enqueue('paths', input);
			const { rows } = await client.query("SELECT payload FROM svti_jobs WHERE payload->>'path' = $1 AND payload = $2::jsonb", [input.path, JSON.stringify(input)]);
			expect(rows).toEqual([{ payload: input }]);
		}
		const legacy = [
			{ 'svti:json': 'v1: { "id" : "\\u0000" }' },
			{ 'svti:json': 'v1:{"id":1,"id":"\\u0000"}' },
			lookalike, { 'svti:json': 'v1:false' }, { 'svti:json': 'v1:{"svti:json":"v1:1"}' }, { 'svti:json': 'false' }, { 'svti:json': 'v1:not JSON' }, { 'svti:json': null }, { 'svti:json': 12 }];
		for (const data of legacy) {
			await client.query("INSERT INTO svti_jobs (queue, payload) VALUES ('old', $1::jsonb)", [JSON.stringify(data)]);
			expect((await queue.claim('old'))[0].payload).toEqual(data);
		}
	} finally { queue.destroy(); }
});

it('keeps task receipts byte-exact and charges the submitted JSON only', async () => {
	const runner = createTaskRunner(client, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	try {
		const input = { ['a\0']: '\ud800', second: 2 };
		const options = { input, tenantId: null, idempotencyKey: 'key' };
		const receipt = await runner.enqueueOnce('once', options);
		const { rows } = await client.query(
			'SELECT r.input, t.pending_input_bytes::int AS bytes FROM svti_tasks_receipts r JOIN svti_tasks t USING (svti_tasks_id) WHERE t.svti_tasks_id = $1',
			[receipt.taskId]
		);
		expect(rows).toEqual([{ input: JSON.stringify(input), bytes: Buffer.byteLength(JSON.stringify(input)) }]);
		if (JSON.rawJSON) {
			const raw = { ...options, idempotencyKey: 'raw', input: JSON.rawJSON('"\ud800"') };
			const first = await runner.enqueueOnce('once', raw);
			expect(await runner.enqueueOnce('once', raw)).toEqual(first);
			await expect(runner.enqueueOnce('once', { ...raw, input: '\ufffd' })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
			const [rawRow] = (await runner.list()).filter(row => row.id === first.taskId);
			expect(rawRow.input).toBe('\ud800');
		}
		await expect(runner.enqueueOnce('once', { ...options, input: { second: 2, ['a\0']: '\ud800' } })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	} finally { runner.destroy(); }
});

it('mirrors only representable tenant ids and retains the exact alarm metadata', async () => {
	const store = createAlarmStore(client);
	for (const [tenantId, mirror] of [['acme', 'acme'], ['a\0b', null], ['a\ud83d', null]]) {
		const meta = { path: 'a\0b', tenantId };
		await store.set('wake', 1, meta, await store.nextGeneration('wake'));
		expect((await store.get('wake')).meta).toEqual(meta);
		expect((await client.query('SELECT tenant FROM svti_alarms')).rows).toEqual([{ tenant: mirror }]);
	}
});

it('preserves metadata through an alarm claim and execution reads', async () => {
	const store = createAlarmStore(client);
	const generation = await store.nextGeneration('wake');
	await store.set('wake', 1, special, generation);
	await store.claim('wake', generation);
	expect((await store.getExecution('wake', generation)).meta).toEqual(special);
	expect((await store.executions()).items[0].meta).toEqual(special);
});

it('keeps keyed and unkeyed dead letters with readable error text and original data_bytes', async () => {
	const store = createDeadLetter(client, { cleanupInterval: 0, ttlMs: 60000 });
	try {
		for (const [i, data] of samples.entries()) {
			const key = i % 2 ? 'delivery-' + i : null;
			const record = { webhookId: 'hook', topic: 'chat', event: 'new', attempts: 1, data, key, error: 'cut\0\ud83d' };
			const id = await store.add(record);
			expect(await store.get(id)).toMatchObject({ data, key, error: 'cut\ufffd\ufffd' });
			const { rows } = await client.query('SELECT data_bytes::int AS n FROM svti_dead_letter WHERE svti_dead_letter_id = $1', [id]);
			expect(rows[0].n).toBe(Buffer.byteLength(JSON.stringify(data)));
			if (key) expect(await store.add(record)).toBe(id);
		}
		expect((await store.page({ topic: 'chat' })).records.map(row => row.data)).toEqual(samples.toReversed());
	} finally { store.destroy(); }
});

it('terminates each dispatched task once, even past fence expiry, and keeps error messages searchable', async () => {
	await migrate(client, { store: 'tasks' });
	const runner = createTaskRunner(client, { cleanupInterval: 0, fenceTtl: 1, dispatchInterval: 30, recoveryInterval: 100 });
	const calls = [];
	const cut = 'x'.repeat(2047) + '\ud83d\ude00';
	try {
		runner.register('preview', async ({ input }) => {
			calls.push(input);
			if (input === 1) return '\ud83d';
			if (input === 2) return '\0';
			if (input === 3) throw new Error('cut\0\ud83d');
			if (input === 4) throw new Error(cut);
			return input;
		});
		const inputs = [1, 2, 3, 4];
		const ids = await Promise.all(inputs.map(input => runner.enqueue('preview', { input })));
		await vi.waitFor(() => expect(calls).toHaveLength(inputs.length), { timeout: 5000 });
		await waitPgMs(client, 1500);
		expect(calls).toHaveLength(inputs.length);
		const rows = await runner.list();
		expect(ids.map(id => rows.find(row => row.id === id).status)).toEqual(['committed', 'committed', 'failed', 'failed']);
		expect(await runner.await(ids[0])).toBe('\ud83d');
		expect(await runner.await(ids[1])).toBe('\0');
		await expect(runner.await(ids[2])).rejects.toThrow('cut\ufffd\ufffd');
		const echo = await runner.enqueue('preview', { input: special });
		expect(await runner.await(echo, { timeout: 5000, pollInterval: 25 })).toEqual(special);
		expect(calls).toContainEqual(special);
		const messages = await client.query("SELECT error->>'message' AS message FROM svti_tasks WHERE status = 'failed' ORDER BY input");
		expect(messages.rows.map(r => r.message)).toEqual(['cut\ufffd\ufffd', cut.slice(0, 2048).toWellFormed()]);
	} finally { runner.destroy(); }
});

it('keeps the message searchable when the error has structured fields that need escaping', async () => {
	const runner = createTaskRunner(client, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0, serializeErrorCause: true });
	try {
		const error = Object.assign(new Error('human-readable'), { code: { detail: 'bad\0' }, cause: special });
		runner.register('save', async () => { throw error; });
		await expect(runner.run('save')).rejects.toBe(error);
		const { rows } = await client.query("SELECT svti_tasks_id AS id FROM svti_tasks WHERE error->>'message' = 'human-readable'");
		expect(rows).toHaveLength(1);
		await expect(runner.await(rows[0].id)).rejects.toMatchObject({ code: error.code, cause: special });
	} finally { runner.destroy(); }
});

it('reports suppressed writes under the same fence, including background failures', async () => {
	await migrate(client, { store: 'tasks' });
	await client.query("CREATE FUNCTION filter_preview() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " +
		"IF NEW.status IN ('committed','failed') AND NEW.result->>'preview' IS NULL THEN RETURN NULL; END IF; RETURN NEW; END $$");
	await client.query('CREATE TRIGGER filter_preview BEFORE UPDATE ON svti_tasks FOR EACH ROW EXECUTE FUNCTION filter_preview()');
	const runner = createTaskRunner(client, { dispatchInterval: 50, cleanupInterval: 0, recoveryInterval: 0, awaitTimeout: 250 });
	const cap = captureRegistered();
	try {
		runner.register('preview', async ({ input }) => ({ preview: input }));
		runner.register('reject', async () => { throw new Error('private value'); });
		for (const input of ['private\0', '\ud83d']) {
			await expect(runner.run('preview', { input })).rejects.toMatchObject({ code: 'TASK_OUTCOME_NOT_RECORDED' });
		}
		expect(await runner.run('preview', { input: 'ok' })).toEqual({ preview: 'ok' });
		await runner.enqueue('preview', { input: 'private\0' });
		await runner.enqueue('reject');
		await vi.waitFor(() => expect(cap.records).toHaveLength(3), { timeout: 5000 });
		expect(cap.records.map(r => r.attributes.task).sort()).toEqual(['preview', 'preview', 'reject']);
		for (const record of cap.records) expect(record.attributes).toMatchObject({ sqlState: null, suppressed: true });
		expect(JSON.stringify(cap.records)).not.toContain('private');
	} finally { cap.stop(); runner.destroy(); }
});

it('reports a rejected background outcome once and leaves the rows recoverable', async () => {
	await migrate(client, { store: 'tasks' });
	const runner = createTaskRunner(client, { dispatchInterval: 30, cleanupInterval: 0, recoveryInterval: 0 });
	const query = client.query;
	let refused = 0;
	client.query = async (stmt, ...args) => {
		try { return await query.call(client, stmt, ...args); }
		catch (error) {
			if (stmt.name?.startsWith('tasks_commit_')) refused++;
			throw error;
		}
	};
	const cap = captureRegistered();
	try {
		await runner.ready();
		await client.query("ALTER TABLE svti_tasks ADD CHECK (status <> 'committed')");
		runner.register('preview', async () => 'private result');
		await runner.enqueue('preview');
		await runner.enqueue('preview');
		await vi.waitFor(() => expect(refused).toBe(2), { timeout: 5000 });
		expect(cap.records.map(r => r.attributes)).toEqual([{ task: 'preview', sqlState: '23514' }]);
		expect(JSON.stringify(cap.records)).not.toContain('private result');
		expect((await runner.list()).map(r => r.status)).toEqual(['running', 'running']);
	} finally { cap.stop(); runner.destroy(); }
});
