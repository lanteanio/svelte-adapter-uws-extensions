import { expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockPlatform } from './mock-platform.js';
import { mockWs } from './mock-ws.js';

/** A registry with `count` people, each with an app session, whose heartbeat runs on `tick()`. */
export async function crowdedRegistry(client, count, options = {}) {
	const intervals = [];
	setRuntimeEnv({ timers: {
		setInterval(cb) { intervals.push(cb); return { unref() {} }; },
		clearInterval() {}
	} });
	const registry = createConnectionRegistry(client, {
		identify: (ws) => ws.getUserData().userId,
		sessionIdentify: (ws) => ws.getUserData().app,
		attributes: () => ({ team: 'a' }),
		...options
	});
	const sockets = Array.from({ length: count }, (_, i) => mockWs({ userId: 'u' + i, app: 'app-' + i, [WS_SESSION_ID]: 's' + i }));
	const platform = mockPlatform();
	await Promise.all(sockets.map((ws) => registry.hooks.open(ws, { platform })));
	return {
		registry, sockets,
		row: (i) => client.key('conns:u' + i),
		session: (i) => client.key('regsess:app-' + i),
		tick() { for (const run of intervals) run(); },
		async end() { await registry.destroy(); resetRuntimeEnv(); }
	};
}

/** What a heartbeat does to the rows, on the mock client, on Redis and on a Cluster. */
export function registryRenewalContract(getClient) {
	it('renews every row that is in place and gives each other one what it needs', async () => {
		const client = getClient(), { redis } = client, elsewhere = 'fedcba9876543210';
		const { registry, row, session, tick, end } = await crowdedRegistry(client, 150);
		const all = Array.from({ length: 150 }, (_, i) => [row(i), session(i)]).flat();
		try {
			await Promise.all(all.map((key) => redis.pexpire(key, 20_000)));
			await redis.hset(row(70), 'instanceId', elsewhere, 'sessionId', 'there');
			await redis.hset(row(71), 'sessionId', 'left behind');
			await redis.del(row(72));
			await redis.del(row(73));
			await redis.set(row(73), 'not a hash', 'PX', 20_000);
			await redis.hset(session(80), 'instanceId', elsewhere);
			await redis.del(session(81));
			tick();
			const others = new Set([row(70), row(73), session(80)]);
			await expect.poll(async () => {
				const left = await Promise.all(all.filter((key) => !others.has(key)).map((key) => redis.pttl(key)));
				return left.filter((ms) => ms < 60_000).length;
			}).toBe(0);
			expect(await redis.hgetall(row(70))).toMatchObject({ instanceId: elsewhere, sessionId: 'there' });
			expect(await redis.get(row(73))).toBe('not a hash');
			for (const key of others) expect(await redis.pttl(key)).toBeLessThanOrEqual(20_000);
			for (const i of [71, 72]) expect(await registry.lookup('u' + i)).toMatchObject({ instanceId: registry.instanceId, sessionId: 's' + i, attrs: { team: 'a' } });
			expect(await registry.lookupSession('app-81')).toMatchObject({ instanceId: registry.instanceId });
			expect(await registry.lookupSession('app-80')).toMatchObject({ instanceId: elsewhere });
		} finally { await end(); }
	});
}
