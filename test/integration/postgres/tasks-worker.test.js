/**
 * Integration tests for postgres/tasks worker-thread mode against a real
 * Postgres 16 server.
 *
 * Pins the worker-pool path end-to-end: handler runs in a real
 * `worker_threads` Worker spawned by `_tasks-worker-pool.js`, the result
 * round-trips through the Postgres state machine (insert pending ->
 * running -> committed), and the row's `result` column reflects what the
 * worker returned. The mock-based suite at test/postgres/tasks-worker.test.js
 * covers the in-memory pool surface against a fake pg client; this file
 * covers the joint behavior with real DB transitions.
 */
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, sep } from 'node:path';
import { pathToFileURL } from 'node:url';
import { BroadcastChannel } from 'node:worker_threads';
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { docExample, loadDocExample } from '../../helpers/doc-example.js';
import { runTogether } from '../../helpers/workers/overlap.js';

const echoUrl = new URL('../../helpers/workers/echo.js', import.meta.url);
const slowUrl = new URL('../../helpers/workers/slow.js', import.meta.url);
const throwsUrl = new URL('../../helpers/workers/throws.js', import.meta.url);
const flakyUrl = new URL('../../helpers/workers/flaky.js', import.meta.url);

const TABLE = 'svti_tasks';

describe('postgres tasks worker-thread mode (integration)', () => {
	let client;
	let runner;

	beforeAll(() => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) {
			throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		}
		client = createPgClient({
			connectionString: url,
			autoShutdown: false
		});
	});

	beforeEach(async () => {
		// Ensure the table exists then wipe between tests so rows do not
		// leak. Mirrors the pattern in tasks.test.js.
		const seed = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		seed.register('noop', async () => null);
		await seed.run('noop', { input: null });
		seed.destroy();
		await client.query(`TRUNCATE ${TABLE}`);
	});

	afterEach(() => {
		if (runner) {
			runner.destroy();
			runner = undefined;
		}
	});

	afterAll(async () => {
		await client.end();
	});

	it('runs the documented resize worker on object keys through run() and enqueue()', async () => {
		const page = 'docs/extensions/tasks.md';
		const dir = mkdtempSync(join(tmpdir(), 'resize-example-'));
		const base = pathToFileURL(dir + sep);
		const write = (path, content) => {
			mkdirSync(new URL('.', new URL(path, base)), { recursive: true });
			writeFileSync(new URL(path, base), content);
		};
		write('package.json', '{"type":"module"}');
		write('workers/resize.js', docExample(page, 'export default async function resize'));
		write('workers/storage.js', `import { mkdir, readFile, writeFile } from 'node:fs/promises';
			const file = key => new URL('../objects/' + key, import.meta.url);
			export const readObject = key => readFile(file(key));
			export async function writeObject(key, bytes) {
				await mkdir(new URL('.', file(key)), { recursive: true });
				await writeFile(file(key), bytes);
			}`);
		// Like the real one it takes image bytes only. The result exceeds what a task row may hold as JSON.
		write('node_modules/sharp/package.json', '{"type":"module","exports":"./index.js"}');
		write('node_modules/sharp/index.js', `export default function sharp(image) {
			if (!Buffer.isBuffer(image)) throw new TypeError('Unsupported input');
			return { resize: (width, height) => ({ toBuffer: async () => Buffer.alloc(300_000, image + width + 'x' + height) }) };
		}`);
		runner = createTaskRunner(client, { recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 50, awaitPollInterval: 50 });
		const cwd = process.cwd();
		try {
			process.chdir(dir);
			const { createThumbnail } = await loadDocExample(page, 'function createThumbnail', {
				modules: { './tasks.js': { tasks: runner }, 'node:url': { pathToFileURL } }
			});
			write('objects/uploads/123.jpg', 'first');
			expect(await createThumbnail('uploads/123.jpg')).toEqual({ key: 'thumbs/uploads/123.jpg' });
			expect(readFileSync(new URL('objects/thumbs/uploads/123.jpg', base), 'utf8')).toMatch(/^first320x320first/);

			write('objects/uploads/456.jpg', 'second');
			const id = await runner.enqueue('resize-image', { input: { key: 'uploads/456.jpg', width: 16, height: 9 } });
			expect(await runner.await(id)).toEqual({ key: 'thumbs/uploads/456.jpg' });
			expect(readFileSync(new URL('objects/thumbs/uploads/456.jpg', base), 'utf8')).toMatch(/^second16x9second/);
			await expect(createThumbnail('uploads/missing.jpg')).rejects.toMatchObject({ code: 'ENOENT' });
		} finally {
			process.chdir(cwd);
			runner.destroy();
			rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
		}
	});

	it('runs a worker-thread handler and round-trips the result through Postgres', async () => {
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		runner.register('echo', null, { worker: echoUrl });

		const result = await runner.run('echo', {
			input: { greeting: 'hello-from-worker' }
		});
		expect(result.echoed).toEqual({ greeting: 'hello-from-worker' });
		expect(typeof result.fence).toBe('string');
		expect(result.attempt).toBe(1);

		const res = await client.query(`SELECT status, input, result FROM ${TABLE}`);
		expect(res.rows).toHaveLength(1);
		expect(res.rows[0].status).toBe('committed');
		expect(res.rows[0].input).toEqual({ greeting: 'hello-from-worker' });
		expect(res.rows[0].result.echoed).toEqual({ greeting: 'hello-from-worker' });
	});

	it('serializes two concurrent runs against a worker pool of size 1', async () => {
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		runner.register('slow', null, {
			worker: { path: slowUrl, pool: { size: 1, idleTimeout: 0 } }
		});

		const start = Date.now();
		const [a, b] = await Promise.all([
			runner.run('slow', { input: { delayMs: 200 } }),
			runner.run('slow', { input: { delayMs: 200 } })
		]);
		const elapsed = Date.now() - start;

		expect(a).toMatchObject({ ok: true });
		expect(b).toMatchObject({ ok: true });
		// Pool size 1 means the second run waits for the first; total
		// elapsed must be at least the sum of the two delays.
		expect(elapsed).toBeGreaterThanOrEqual(380);

		// Both rows in Postgres reached committed status.
		const res = await client.query(
			`SELECT status FROM ${TABLE} ORDER BY created_at ASC`
		);
		expect(res.rows).toHaveLength(2);
		expect(res.rows.every((r) => r.status === 'committed')).toBe(true);
	});

	it('overlaps two concurrent runs when the worker pool size is 2', async () => {
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		expect(new Set(await runTogether(runner, 2)).size).toBe(2);

		const res = await client.query(`SELECT status FROM ${TABLE}`);
		expect(res.rows).toHaveLength(2);
		expect(res.rows.every((r) => r.status === 'committed')).toBe(true);
	});

	it('records a Postgres failed row when a worker handler throws', async () => {
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		runner.register('boom', null, { worker: throwsUrl });

		await expect(
			runner.run('boom', { input: { reason: 'integration-test' } })
		).rejects.toThrow();

		const res = await client.query(
			`SELECT status, error FROM ${TABLE}`
		);
		expect(res.rows).toHaveLength(1);
		expect(res.rows[0].status).toBe('failed');
		// `error` is stored as jsonb with a serialised Error envelope; just
		// pin that something landed there rather than the exact shape.
		expect(res.rows[0].error).not.toBeNull();
	});

	it('retries a worker handler that throws on attempt 1 and commits on attempt 2', async () => {
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		runner.register('flaky', null, {
			worker: flakyUrl,
			retry: { maxAttempts: 3 }
		});

		const result = await runner.run('flaky', { input: { mode: 'throw' } });
		expect(result).toEqual({ recovered: true, attempt: 2 });

		const res = await client.query(`SELECT status, attempts, result FROM ${TABLE}`);
		expect(res.rows).toHaveLength(1);
		expect(res.rows[0].status).toBe('committed');
		expect(res.rows[0].attempts).toBe(2);
		expect(res.rows[0].result).toEqual({ recovered: true, attempt: 2 });
	});

	it.each([
		['import', false, false],
		['import', true, true],
		['handler', false, false],
		['handler', true, true]
	])('hands off a worker interrupted during %s (recovery %s, retries %s)', async (stage, recovery, retry) => {
		const channel = new BroadcastChannel(randomUUID());
		const path = new URL('../../helpers/workers/startup.js', import.meta.url);
		path.searchParams.set('channel', channel.name);
		if (stage === 'import') path.searchParams.set('holdImport', '1');
		const seen = [];
		channel.onmessage = ({ data }) => seen.push(data);
		const options = { recoveryInterval: 30, dispatchInterval: 30, cleanupInterval: 0, fenceTtl: 30 };
		runner = createTaskRunner(client, options);
		try {
			const id = await runner.enqueue('handoff');
			if (recovery) {
				await client.query(`UPDATE ${TABLE} SET status = 'running', attempts = 1,
					fence = gen_random_uuid(), fence_expires_at = 'epoch' WHERE svti_tasks_id = $1`, [id]);
			}
			const policies = retry ? { retry: { maxAttempts: 4 } } : {};
			runner.register('handoff', null, { worker: path, ...policies });
			await vi.waitFor(() => expect(seen).toEqual([stage]), { timeout: 10000 });
			runner.destroy();
			const initial = recovery ? 1 : 0;
			const started = stage === 'handler';
			const row = async () => (await client.query(
				`SELECT status, attempts, fence_expires_at < now() AS expired FROM ${TABLE} WHERE svti_tasks_id = $1`, [id]
			)).rows[0];
			if (started) {
				// Make the lease eligible without waiting for the real 30s TTL.
				await client.query(`UPDATE ${TABLE} SET fence_expires_at = 'epoch' WHERE svti_tasks_id = $1`, [id]);
			}
			await vi.waitFor(async () => expect(await row()).toMatchObject({
				status: started || recovery ? 'running' : 'pending',
				attempts: initial + Number(started), expired: true
			}), { timeout: 3000 });
			runner = createTaskRunner(client, options);
			runner.register('handoff', async ctx => ctx.attempt);
			await expect(runner.await(id, { timeout: 5000, pollInterval: 25 })).resolves.toBe(initial + Number(started) + 1);
		} finally {
			channel.close();
		}
	}, 20000);

	it('recovery sweep reclaims a row whose fence has elapsed and re-dispatches to the worker handler', async () => {
		// Simulates the "instance died" scenario: a row exists in 'running'
		// state with fence_expires_at < now() because the prior owner's
		// heartbeat stopped refreshing it. The surviving instance's
		// recovery sweep observes the elapsed fence, claims the row
		// (bumping attempts and rotating the fence), and dispatches the
		// handler - which here is a worker-thread handler.
		//
		// Plants the stuck row directly via SQL so the test does not
		// depend on simulating a worker crash (the pool's exit handler
		// does not reject in-flight slots on a clean process.exit, which
		// makes a true mid-flight crash hang rather than orphan a row).
		const taskId = randomUUID();
		const fence = randomUUID();
		await client.query(
			`INSERT INTO ${TABLE}
			   (svti_tasks_id, name, input, status, fence, fence_expires_at, attempts)
			 VALUES ($1, $2, $3::jsonb, 'running', $4, now() - interval '5 seconds', 1)`,
			[taskId, 'flaky', JSON.stringify({ mode: 'throw' }), fence]
		);

		runner = createTaskRunner(client, {
			fenceTtl: 5,
			recoveryInterval: 200,
			dispatchInterval: 0,
			cleanupInterval: 0
		});
		runner.register('flaky', null, {
			worker: flakyUrl,
			retry: { maxAttempts: 1 }
		});

		await expect(runner.await(taskId, { timeout: 10000, pollInterval: 50 }))
			.resolves.toMatchObject({ recovered: true, attempt: 2 });

		const res = await client.query(
			`SELECT status, attempts, result FROM ${TABLE} WHERE svti_tasks_id = $1`,
			[taskId]
		);
		expect(res.rows).toHaveLength(1);
		expect(res.rows[0].status).toBe('committed');
		expect(res.rows[0].attempts).toBeGreaterThanOrEqual(2);
		expect(res.rows[0].result).toMatchObject({ recovered: true });
	}, 15_000);
});
