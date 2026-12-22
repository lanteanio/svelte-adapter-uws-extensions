/**
 * Erasure of a tenant's user from rooms all tenants share. Two svelte-realtime
 * servers on one Redis: the user joined through the first, the erasure runs on
 * the second, with the first still running or gone without a goodbye.
 */
import { fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { afterEach, expect } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { realtimeTest, server } from '../helpers/forget-cluster-workers.js';

const children = [];
afterEach(async () => {
	await Promise.all(children.splice(0).map(async child => {
		if (child.exitCode !== null || child.signalCode !== null) return;
		const exit = once(child, 'exit');
		child.kill('SIGKILL');
		await exit;
	}));
});

async function start(keyPrefix) {
	const child = fork(new URL('../../fixtures/shared-room-worker.mjs', import.meta.url), [server.href, keyPrefix], {
		execArgv: [], windowsHide: true, stdio: ['ignore', 'ignore', 'inherit', 'ipc']
	});
	children.push(child);
	const receive = () => once(child, 'message', { signal: AbortSignal.timeout(15000) });
	expect((await receive())[0]).toEqual({ ready: true });
	return {
		child,
		async request(op, arg) {
			const reply = receive();
			child.send({ op, arg });
			const [{ result, error }] = await reply;
			if (error) throw Object.assign(new Error(error.message), error);
			return result;
		}
	};
}

for (const crashed of [false, true]) {
	realtimeTest(`forgets a tenant's user in shared rooms joined through ${crashed ? 'a crashed' : 'another'} server`, async () => {
		const keyPrefix = 'inttest-forget-shared:' + randomUUID() + ':';
		const client = createBackendClient({ keyPrefix });
		const read = async topic => ({
			owner: await client.redis.hgetall(client.key('__live-room-owner:' + topic)),
			roster: await client.redis.hgetall(client.key('__live-presence:' + topic))
		});
		try {
			const first = await start(keyPrefix);
			const second = await start(keyPrefix);
			const ann = { id: 'ann', tenant: 'a' };
			for (const scope of ['shared', 'tenant']) {
				await first.request('join', { scope, ...ann });
				await second.request('join', { scope, id: 'bob', tenant: 'a' });
				await second.request('join', { scope, id: 'ann', tenant: 'b' });
				await second.request('join', { scope, id: 'ann', tenant: null });
			}
			const before = await read('@s/hall');
			expect(before.owner.o).toBe('@t/a/ann');
			expect(JSON.parse(before.roster['d:@t/a/ann'])).toMatchObject({ name: 'ann' });
			const others = [await read('@t/b/hall'), await read('hall')];
			await first.request('owners');
			await second.request('owners');
			if (crashed) {
				const exit = once(first.child, 'exit');
				first.child.kill('SIGKILL');
				await exit;
			}

			await second.request('forget', ann);

			const after = await read('@s/hall');
			for (const field of ['j:@t/a/ann', 'n:@t/a/ann']) delete before.owner[field];
			for (const field of ['c:@t/a/ann', 'd:@t/a/ann']) delete before.roster[field];
			expect(after).toEqual({ owner: { ...before.owner, o: '@t/a/bob' }, roster: before.roster });
			for (const id of ['@t/a/bob', '@t/b/ann', 'ann']) {
				expect(after.owner).toHaveProperty(['j:' + id]);
				expect(after.roster).toHaveProperty(['d:' + id]);
			}
			expect((await read('@t/a/hall')).owner.o).toBe('bob');
			expect([await read('@t/b/hall'), await read('hall')]).toEqual(others);

			const announced = [...await second.request('owners'), ...crashed ? [] : await first.request('owners')];
			expect(announced.sort()).toEqual([
				['@s/hall:owner', { key: '@t/a/bob', reason: 'succeeded' }],
				['@t/a/hall:owner', { key: 'bob', reason: 'succeeded' }]
			]);
		} finally {
			try { await resetBackendKeys(client); }
			finally { await client.quit(); }
		}
	}, 60000);
}
