// The worker loop and the claim extension printed in the docs, run on PostgreSQL.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { docExample, loadDocExample } from '../../helpers/doc-example.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_jobs_examples';
const page = 'docs/extensions/jobs.md';

describe('documented job queue examples', () => {
	let client, queue;
	beforeEach(async () => {
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		queue = createJobQueue(client, { table: TABLE, maxAttempts: 5 });
		await queue.ready();
	});
	afterEach(async () => {
		queue.destroy();
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`);
		await forgetFixtureMigrations(client, [TABLE]);
		await client.end();
	});

	const row = async id => (await client.query(
		`SELECT attempts, (extract(epoch FROM claimed_until - clock_timestamp()) * 1000)::float8 AS held FROM ${TABLE} WHERE svti_jobs_id = $1`, [id])).rows[0];

	/** Enqueue a job whose next claim is its fifth. */
	async function enqueueLastAttempt(payload) {
		const id = await queue.enqueue('email', payload);
		for (let i = 0; i < 4; i++) await queue.fail(await queue.claim('email'));
		return id;
	}

	/** Start the printed loop; `stop` parks it at its next claim. */
	async function start({ jobs = {}, send = () => {} } = {}) {
		const log = { sent: [], errors: [], events: [], deadlines: [] };
		let parked;
		const stopped = new Promise(resolve => { parked = resolve; });
		let running = true;
		const methods = { ...queue, ...jobs };
		const { workerLoop } = await loadDocExample(page, 'function workerLoop', { globals: {
			running: true,
			jobs: { ...methods, claim: (...args) => {
				if (!running) { parked(); return new Promise(() => {}); }
				log.events.push('claim');
				return methods.claim(...args);
			} },
			sendEmail: async (payload, options) => { await send(payload, options); log.sent.push([payload, options.idempotencyKey]); },
			console: { error: (_label, error) => log.errors.push(error.message) },
			// Record the deadline of each send and each pause, and keep them short.
			setTimeout: (done, ms) => {
				if (ms !== 20_000) { log.events.push(ms); return setTimeout(done, 20); }
				const timer = setTimeout(done, 200);
				log.deadlines.push(timer.hasRef() && ms);
				return timer;
			}
		} });
		workerLoop();
		return { ...log, stop: () => { running = false; return stopped; } };
	}

	it('keeps sending after PostgreSQL ends its connection', async () => {
		const id = await queue.enqueue('email', 'waiting');
		let dropped = false;
		const loop = await start({ jobs: { claim: (...args) => {
			if (dropped) return queue.claim(...args);
			dropped = true;
			return client.query('SELECT pg_terminate_backend(pg_backend_pid())');
		} } });
		await vi.waitFor(() => expect(loop.sent).toEqual([['waiting', String(id)]]));
		expect(loop.errors).toHaveLength(1);
		expect(loop.events.slice(0, 3)).toEqual(['claim', 1000, 'claim']);
		const later = await queue.enqueue('email', 'later');
		await vi.waitFor(() => expect(loop.sent[1]).toEqual(['later', String(later)]));
		await loop.stop();
		expect(await row(id)).toBeUndefined();
	});

	/** The jobs the printed query lists. */
	const exhausted = async () => (await client.query(docExample(page, 'attempts >= max_attempts', 'sql').replace('svti_jobs\n', TABLE + '\n'))).rows;

	it('keeps a job whose last attempt failed and lists it with the printed query', async () => {
		const id = await enqueueLastAttempt('bounces');
		const healthy = await queue.enqueue('email', 'healthy');
		const loop = await start({ send: payload => { if (payload === 'bounces') throw new Error('no such mailbox'); } });
		await vi.waitFor(() => expect(loop.sent).toEqual([['healthy', String(healthy)]]));
		expect(loop.errors).toEqual(['no such mailbox']);
		expect(await exhausted()).toEqual([]); // the claim is still running

		await client.query(`UPDATE ${TABLE} SET claimed_at = now() - interval '2 s', claimed_until = now() - interval '1 s'`);
		const claims = loop.events.length;
		await vi.waitFor(() => expect(loop.events.length).toBeGreaterThan(claims + 3));
		await loop.stop();
		expect(loop.errors).toHaveLength(1);
		expect(await exhausted()).toEqual([{ svti_jobs_id: id, payload: 'bounces', attempts: 5 }]);
	});

	it('goes on after a send that never settles', async () => {
		const hanging = await queue.enqueue('email', 'hangs');
		const healthy = await queue.enqueue('email', 'healthy');
		let aborted = false;
		const loop = await start({ send: (payload, { signal }) => payload === 'hangs' && new Promise(() => {
			signal.addEventListener('abort', () => { aborted = true; });
		}) });
		await vi.waitFor(() => expect(loop.sent).toEqual([['healthy', String(healthy)]]));
		await loop.stop();
		expect(aborted).toBe(true);
		expect(loop.deadlines).toEqual([20_000, 20_000]);
		expect((await row(hanging)).held).toBeGreaterThan(20_000);
	});

	it('waits before it retries', async () => {
		const sent = await enqueueLastAttempt('sent');
		let refused = false;
		const loop = await start({
			jobs: { complete: job => {
				if (refused) return queue.complete(job);
				refused = true;
				throw new Error('complete failed');
			} },
			send: payload => { if (payload === 'flaky') throw new Error('provider down'); }
		});
		await vi.waitFor(() => expect(loop.errors).toEqual(['complete failed']));
		const flaky = await queue.enqueue('email', 'flaky');
		await vi.waitFor(async () => expect((await row(flaky)).held).toBeGreaterThan(30_000));
		await loop.stop();
		expect((await row(flaky)).attempts).toBe(1);
		expect(loop.sent).toEqual([['sent', String(sent)]]);
	});

	it('extends a claim to one visibility timeout from now, however often it is called', async () => {
		const id = await queue.enqueue('email', 'long');
		const [job] = await queue.claim('email', { visibilityTimeoutMs: 5000 });
		const { extendClaim } = await loadDocExample(page, 'function extendClaim', { globals: { job, jobs: queue } });
		for (let i = 0; i < 5; i++) {
			await new Promise(resolve => setTimeout(resolve, 200));
			await extendClaim();
		}
		const { held } = await row(id);
		expect(held).toBeGreaterThan(4000);
		expect(held).toBeLessThanOrEqual(5000);
		await queue.complete(job);
		await expect(extendClaim()).rejects.toThrow('claim lost');
	});
});
