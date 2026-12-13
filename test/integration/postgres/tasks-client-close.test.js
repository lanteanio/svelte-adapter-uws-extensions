// Closing the client in the documented shutdown order, against real PostgreSQL.
// A second client reads the rows, so nothing here keeps the first one open.
import { randomUUID } from 'node:crypto';
import { connect, createServer } from 'node:net';
import { BroadcastChannel } from 'node:worker_threads';
import pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';

const TABLE = 'svti_tasks';
const url = process.env.INTEGRATION_POSTGRES_URL;
const sweeps = { recoveryInterval: 30, dispatchInterval: 30, cleanupInterval: 0, fenceTtl: 30 };
const deferred = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return { promise, resolve }; };

describe('closing the client of a postgres task runner (integration)', () => {
	let observer;
	let producer;
	const cleanups = [];

	beforeAll(async () => {
		observer = createPgClient({ connectionString: url, autoShutdown: false });
		producer = createTaskRunner(observer, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
		await producer.ready();
	});
	beforeEach(() => observer.query(`TRUNCATE ${TABLE}`));
	afterEach(async () => { while (cleanups.length) await cleanups.pop()(); });
	afterAll(async () => { producer.destroy(); await observer.end(); });

	function open(options = {}) {
		const client = createPgClient({ connectionString: url, autoShutdown: false, ...options });
		cleanups.push(() => client.end());
		return client;
	}
	function start(client, options = {}) {
		const runner = createTaskRunner(client, { ...sweeps, ...options });
		cleanups.push(() => runner.destroy());
		return runner;
	}
	// A worker that never gets past the named stage.
	function worker(stage) {
		const channel = new BroadcastChannel(randomUUID());
		cleanups.push(() => channel.close());
		const path = new URL('../../helpers/workers/startup.js', import.meta.url);
		path.searchParams.set('channel', channel.name);
		if (stage === 'import') path.searchParams.set('holdImport', '1');
		const reached = new Promise(resolve => { channel.onmessage = ({ data }) => { if (data === stage) resolve(); }; });
		return { path, reached };
	}
	async function abandoned(name) {
		const id = await producer.enqueue(name);
		await observer.query(`UPDATE ${TABLE} SET status = 'running', attempts = 1, fence = gen_random_uuid(), fence_expires_at = 'epoch' WHERE svti_tasks_id = $1`, [id]);
	}
	const rows = async () => (await observer.query(
		`SELECT status, attempts, fence_expires_at < now() AS claimable FROM ${TABLE} ORDER BY name`)).rows;
	// Hold the reply of the first matching statement until released.
	function holdReply(client, prefix) {
		const query = client.query;
		const arrived = deferred(), release = deferred();
		client.query = async (...args) => {
			const reply = await query(...args);
			if (String(args[0]?.name).startsWith(prefix) && reply.rows.length) { arrived.resolve(); await release.promise; }
			return reply;
		};
		return { arrived: arrived.promise, release: release.resolve };
	}
	const returned = { status: 'pending', attempts: 0 };

	it.each([
		['destroy() then end()', (client, runner) => { runner.destroy(); return client.end(); }],
		['end() alone', client => client.end()],
		['end() then destroy()', (client, runner) => { const ended = client.end(); runner.destroy(); return ended; }]
	])('%s returns claims whose worker is still loading', async (_, close) => {
		const client = open();
		const runner = start(client);
		await producer.enqueue('fresh');
		await abandoned('recovered');
		const fresh = worker('import'), recovered = worker('import');
		runner.register('fresh', null, { worker: fresh.path });
		runner.register('recovered', null, { worker: recovered.path });
		await Promise.all([fresh.reached, recovered.reached]);
		expect(await rows()).toMatchObject([{ status: 'running', attempts: 1 }, { status: 'running', attempts: 2 }]);

		await close(client, runner);
		expect(await rows()).toMatchObject([returned, { status: 'running', attempts: 1, claimable: true }]);
	});

	it.each([[false], [true]])('sveltekit:shutdown returns the claims (runner destroyed by a later listener: %s)', async destroys => {
		const client = open({ autoShutdown: true });
		const runner = start(client);
		const task = worker('import');
		runner.register('job', null, { worker: task.path });
		await producer.enqueue('job');
		await task.reached;
		const destroy = () => runner.destroy();
		if (destroys) process.once('sveltekit:shutdown', destroy);
		process.emit('sveltekit:shutdown');
		await client.end();
		expect(await rows()).toMatchObject([returned]);
	});

	it('returns the claims before the owner of a supplied pool closes it', async () => {
		const pool = new pg.Pool({ connectionString: url });
		const client = createPgClient({ pool });
		const live = start(client);
		live.register('other', async () => 'ran');
		const runner = start(client);
		const task = worker('import');
		runner.register('job', null, { worker: task.path });
		await producer.enqueue('job');
		await task.reached;

		runner.destroy();
		await client.end();
		expect(await rows()).toMatchObject([returned]);
		// end() neither closes a supplied pool nor stops a runner on it.
		const id = await producer.enqueue('other');
		await expect(producer.await(id, { timeout: 5000, pollInterval: 20 })).resolves.toBe('ran');
		live.destroy();
		await client.end();
		await pool.end();
	});

	it('waits for every runner of the client', async () => {
		const client = open();
		const runners = [];
		for (const name of ['a', 'b', 'c']) {
			const runner = start(client);
			const task = worker('import');
			runner.register(name, null, { worker: task.path });
			await producer.enqueue(name);
			await task.reached;
			runners.push(runner);
		}
		// One is destroyed by the application, the client stops the others.
		runners[0].destroy();
		await client.end();
		expect(await rows()).toMatchObject([returned, returned, returned]);
	});

	it.each([
		['dispatch', 'tasks_claim_reg_', returned],
		['recovery', 'tasks_reclaim_reg_', { status: 'running', attempts: 1, claimable: true }]
	])('returns %s claims whose reply arrives after end() was called', async (sweep, statement, expected) => {
		const client = open();
		const reply = holdReply(client, statement);
		const runner = start(client);
		const handler = vi.fn();
		runner.register('job', handler);
		await (sweep === 'dispatch' ? producer.enqueue('job') : abandoned('job'));
		await reply.arrived;
		runner.destroy();
		const ended = client.end();
		setTimeout(reply.release, 100);
		await ended;
		expect(await rows()).toMatchObject([expected]);
		expect(handler).not.toHaveBeenCalled();
	});

	it('returns a claim that is still waiting for its external fence', async () => {
		const client = open();
		const entered = deferred(), acquired = deferred();
		const fence = {
			acquire: vi.fn(async () => { entered.resolve(); await acquired.promise; }),
			heartbeat: async () => true,
			release: vi.fn(async () => {})
		};
		const runner = start(client, { fence });
		const handler = vi.fn();
		runner.register('job', handler);
		await producer.enqueue('job');
		await entered.promise;
		runner.destroy();
		const ended = client.end();
		setTimeout(acquired.resolve, 100);
		await ended;
		expect(await rows()).toMatchObject([returned]);
		expect(handler).not.toHaveBeenCalled();
		expect(fence.release).toHaveBeenCalledTimes(1);
	});

	it('does not wait for a running inline handler, but records one that finishes in time', async () => {
		const client = open();
		const runner = start(client);
		const started = deferred(), never = deferred();
		cleanups.push(() => never.resolve());
		runner.register('stuck', async () => { started.resolve(); await never.promise; });
		const finishing = deferred(), finish = deferred();
		runner.register('brief', async () => { finishing.resolve(); await finish.promise; return 'done'; });
		await producer.enqueue('brief');
		await producer.enqueue('stuck');
		await Promise.all([started.promise, finishing.promise]);
		runner.destroy();
		finish.resolve();
		await new Promise(resolve => setImmediate(resolve));
		const before = performance.now();
		await client.end();
		expect(performance.now() - before).toBeLessThan(3000);
		expect(await rows()).toMatchObject([{ status: 'committed', attempts: 1 }, { status: 'running', attempts: 1, claimable: false }]);
	});

	it('leaves a worker run() interrupted by end() to recovery', async () => {
		const client = open();
		const runner = start(client);
		const task = worker('handler');
		runner.register('job', null, { worker: task.path });
		const run = expect(runner.run('job', { input: {} })).rejects.toMatchObject({ code: 'TASK_RUNNER_DESTROYED' });
		await task.reached;
		const before = performance.now();
		await client.end();
		await run;
		expect(performance.now() - before).toBeLessThan(3000);
		expect(await rows()).toMatchObject([{ status: 'running', attempts: 1, claimable: false }]);
	});

	it('still closes when the database stops answering', async () => {
		const target = new URL(url);
		const sockets = new Set();
		let frozen = false;
		const proxy = createServer(inbound => {
			const outbound = connect(Number(target.port) || 5432, target.hostname);
			for (const [from, to] of [[inbound, outbound], [outbound, inbound]]) {
				sockets.add(from);
				from.on('data', chunk => { if (!frozen) to.write(chunk); });
				from.on('error', () => {});
				from.on('close', () => to.destroy());
			}
		});
		await new Promise(resolve => proxy.listen(0, '127.0.0.1', resolve));
		cleanups.push(() => { for (const socket of sockets) socket.destroy(); return new Promise(resolve => proxy.close(resolve)); });
		const through = new URL(url);
		through.hostname = '127.0.0.1';
		through.port = String(proxy.address().port);

		const client = createPgClient({ connectionString: through.href, autoShutdown: false });
		const runner = start(client);
		const task = worker('import');
		runner.register('job', null, { worker: task.path });
		await producer.enqueue('job');
		await task.reached;
		// Only the return itself meets the dead peer.
		const query = client.query;
		client.query = (...args) => {
			if (String(args[0]?.name).startsWith('tasks_release_claims_')) frozen = true;
			return query(...args);
		};
		const before = performance.now();
		runner.destroy();
		await client.end();
		const elapsed = performance.now() - before;
		expect(frozen).toBe(true);
		expect(elapsed).toBeGreaterThan(4000);
		expect(elapsed).toBeLessThan(12000);
		expect(await rows()).toMatchObject([{ status: 'running', attempts: 1, claimable: false }]);
	}, 30000);
});
