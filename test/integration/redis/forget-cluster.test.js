import { fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';

const server = process.env.SVELTE_REALTIME_DIR
	? pathToFileURL(resolve(process.env.SVELTE_REALTIME_DIR, 'src/server.js'))
	: new URL('../../../../svelte-realtime/src/server.js', import.meta.url);
const fixture = new URL('../../fixtures/forget-cluster-worker.mjs', import.meta.url);
const workers = ['origin', 'paused', 'crashed', 'late'];

async function launch(children, namespace, slot) {
	const child = fork(fixture, [server.href, namespace, JSON.stringify(workers), slot], {
		execArgv: [], windowsHide: true, stdio: ['ignore', 'ignore', 'inherit', 'ipc']
	});
	const gone = new AbortController();
	child.once('exit', (code, signal) => gone.abort(new Error(slot + ' exited: ' + (signal ?? code))));
	const receive = () => once(child, 'message', { signal: AbortSignal.any([gone.signal, AbortSignal.timeout(15000)]) });
	async function request(op, arg) {
		const response = receive();
		child.send({ op, arg });
		const [reply] = await response;
		if (reply.error) throw Object.assign(new Error(reply.error.message), reply.error);
		return reply.result;
	}
	async function stop(kill = false) {
		if (gone.signal.aborted) return;
		const exit = once(child, 'exit', { signal: AbortSignal.timeout(15000) });
		try {
			if (kill) {
				child.kill('SIGKILL');
				await exit;
			} else {
				const [[code]] = await Promise.all([exit, request('stop')]);
				expect(code).toBe(0);
			}
		} finally {
			if (!gone.signal.aborted) child.kill('SIGKILL');
		}
	}
	children.push(stop);
	const [ready] = await receive();
	expect(ready).toEqual({ ready: true });
	expect(await request('state')).toEqual({ target: slot, control: slot });
	return { request, stop };
}

const completed = (incarnation, durable = 0) => ({
	status: 'completed', incarnation, rowsAffected: 1 + durable, surfaces: { push: 1, ...(durable && { durable }) }
});

it.runIf(Boolean(process.env.SVELTE_REALTIME_DIR) || existsSync(server))(
	'confirms every fixed erasure slot after polling, pause, process death and late startup',
	async () => {
		const { createRedisForgetClusterStore } = await import(new URL('./server/forget-cluster-redis.js', server).href);
		const namespace = randomUUID();
		const client = createBackendClient({ keyPrefix: 'inttest-forget:' + namespace + ':' });
		const store = createRedisForgetClusterStore(client.redis, { namespace, workers });
		const prefix = 'svelte-realtime:{forget:' + namespace + '}:';
		const children = [];
		try {
			await client.redis.set(client.key('profile:target'), 'present');
			const origin = await launch(children, namespace, 'origin');
			const paused = await launch(children, namespace, 'paused');
			const crashed = await launch(children, namespace, 'crashed');
			const a = await origin.request('start');
			const b = await paused.request('start');
			const c = await crashed.request('start', { holdReceipt: true });
			expect([a.target, b.target, c.target]).toEqual(['origin', 'paused', 'crashed']);
			await paused.request('pause');
			expect(await store.owner('paused')).toBeNull();

			// No wake-up or drain goes to the crashed worker. Its periodic poll
			// must see the intent even though the other two slots are offline.
			const error = await origin.request('forget').catch(err => err);
			const pending = { status: 'pending' };
			expect(error).toMatchObject({ code: 'FORGET_INCOMPLETE', job: expect.any(String), workers: {
				origin: completed(a.incarnation, 1), paused: pending, crashed: pending, late: pending
			} });
			const job = error.job;
			expect(await origin.request('state')).toEqual({ target: null, control: 'origin' });
			expect(await paused.request('state')).toEqual({ target: 'paused', control: 'paused' });
			await expect.poll(() => crashed.request('state'), { timeout: 5000 }).toMatchObject({
				target: null, control: 'crashed', held: { job, slot: 'crashed', incarnation: c.incarnation,
					receipt: { status: 'completed', rowsAffected: 1, surfaces: { push: 1 } } }
			});
			await crashed.stop(true);

			// Death is neither a receipt nor permission for an implicit takeover.
			const previous = await store.owner('crashed');
			expect(previous).toBe(c.incarnation);
			await expect(store.join('crashed', randomUUID())).rejects.toThrow(/worker already owned/);
			const late = await launch(children, namespace, 'late');
			const d = await late.request('start');
			const resumed = await paused.request('start');
			expect(resumed.incarnation).not.toBe(b.incarnation);
			expect([d.target, resumed.target]).toEqual([null, null]);
			expect(await store.get(job)).toMatchObject({ id: job, origin: 'origin', workers: {
				origin: completed(a.incarnation, 1), paused: completed(resumed.incarnation),
				crashed: pending, late: completed(d.incarnation)
			} });
			expect(await client.redis.hexists(prefix + 'intents', job)).toBe(1);

			const replacement = await launch(children, namespace, 'crashed');
			const restarted = await replacement.request('start', { replace: previous });
			expect(restarted.incarnation).not.toBe(previous);
			expect(restarted.target).toBeNull();
			await expect(store.pending('crashed', previous, 1)).rejects.toThrow(/worker ownership lost/);
			const result = await origin.request('status', job);
			expect(result).toMatchObject({ id: job, origin: 'origin', workers: {
				origin: completed(a.incarnation, 1), paused: completed(resumed.incarnation),
				crashed: completed(restarted.incarnation), late: completed(d.incarnation)
			} });
			expect(await store.get(job)).toEqual(result);
			expect(await client.redis.hexists(prefix + 'intents', job)).toBe(0);
			expect(await client.redis.ttl(prefix + 'receipt:' + job)).toBeGreaterThan(0);
			expect(await client.redis.get(client.key('purges'))).toBe('1');
			expect(await client.redis.exists(client.key('profile:target'))).toBe(0);
			for (const [slot, active] of Object.entries({ origin, paused, crashed: replacement, late })) {
				expect(await active.request('state')).toEqual({ target: null, control: slot });
			}
		} finally {
			try {
				const exits = await Promise.allSettled(children.map(stop => stop()));
				for (const result of exits) if (result.status === 'rejected') throw result.reason;
			} finally {
				try {
					await resetBackendKeys(client, prefix + '*');
					await resetBackendKeys(client);
				} finally { await client.quit(); }
			}
		}
	}, 60000
);
