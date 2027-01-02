// A heartbeat renews the rows of a server together, not each one by itself.
import { afterEach, beforeEach, expect, it } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { crowdedRegistry, registryRenewalContract } from '../helpers/registry-renewal-contract.js';

const flush = async () => { for (let i = 0; i < 10; i++) await new Promise((resolve) => setImmediate(resolve)); };
let client, scripts, answer;
beforeEach(() => {
	client = mockRedisClient('renewal:');
	scripts = [];
	answer = (send) => send();
	const run = client.redis.eval.bind(client.redis);
	client.redis.eval = (script, count, ...args) => {
		const name = /REGISTRY_(RENEW|REFRESH)/.exec(script)?.[1];
		if (!name) return run(script, count, ...args);
		scripts.push([name, count]);
		return answer(() => run(script, count, ...args), name);
	};
});
let crowd;
afterEach(async () => { await crowd?.end(); crowd = undefined; });

registryRenewalContract(() => client);

it('asks for up to 64 rows with one command', async () => {
	crowd = await crowdedRegistry(client, 150);
	crowd.tick();
	await flush();
	expect(scripts).toEqual([64, 64, 64, 64, 44].map((count) => ['RENEW', count]));
});

it('does not bring back a row whose connection closed while the answer was on its way', async () => {
	crowd = await crowdedRegistry(client, 2);
	const { promise, resolve } = Promise.withResolvers();
	answer = async (send) => { const reply = await send(); await promise; return reply; };
	await client.redis.del(crowd.row(0), crowd.row(1));
	crowd.tick();
	await flush();
	expect(scripts).toEqual([['RENEW', 4]]);
	await crowd.registry.hooks.close(crowd.sockets[0]);
	resolve();
	await flush();
	// Only the row of the connection that is still open.
	expect(scripts.slice(1)).toEqual([['REFRESH', 1]]);
	expect(await client.redis.exists(crowd.row(0))).toBe(0);
	expect(await client.redis.exists(crowd.row(1))).toBe(1);
});

it.each([
	['CROSSSLOT Keys in request don\'t hash to the same slot', false],
	['READONLY You can\'t write against a read only script', true]
])('sends each row its own command when Redis answers %s', async (message, together) => {
	crowd = await crowdedRegistry(client, 50);
	answer = async (send, name) => {
		if (name === 'RENEW') throw Object.assign(new Error(message), { name: 'ReplyError' });
		return send();
	};
	await client.redis.pexpire(crowd.row(49), 5000);
	crowd.tick();
	await flush();
	expect(scripts.filter(([name]) => name === 'RENEW')).toHaveLength(2);
	expect(scripts.filter(([name]) => name === 'REFRESH')).toHaveLength(50);
	expect(await client.redis.pttl(crowd.row(49))).toBeGreaterThan(60_000);
	// Only a server that can never do it is not asked again.
	scripts.length = 0;
	crowd.tick();
	await flush();
	expect(scripts.some(([name]) => name === 'RENEW')).toBe(together);
});

it('reports a lost renewal to the breaker once and renews with the next heartbeat', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 5 });
	crowd = await crowdedRegistry(client, 100, { breaker });
	answer = async () => { throw new Error('Connection is closed.'); };
	crowd.tick();
	await flush();
	expect(breaker.failures).toBe(1);
	expect(scripts.map(([name]) => name)).toEqual(['RENEW', 'RENEW', 'RENEW', 'RENEW']);
	answer = (send) => send();
	await client.redis.pexpire(crowd.row(99), 5000);
	crowd.tick();
	await flush();
	expect(breaker.failures).toBe(0);
	expect(await client.redis.pttl(crowd.row(99))).toBeGreaterThan(60_000);
	breaker.destroy();
});
