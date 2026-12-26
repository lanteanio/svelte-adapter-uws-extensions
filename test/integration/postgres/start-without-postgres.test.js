// The server is there before PostgreSQL, as with `docker compose up`.
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createNotifyBridge } from '../../../src/postgres/notify.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

const target = new URL(process.env.INTEGRATION_POSTGRES_URL);
const channel = 'inttest_start';

/**
 * A database address where PostgreSQL appears only with `arrive()`. Until then
 * nobody listens, or with `closes` something takes each connection and ends it,
 * like the published port of a container that is still starting.
 */
async function early(options, password = target.password, closes = false) {
	const at = { host: target.hostname, port: Number(target.port) || 5432 };
	const reserved = await outageProxy(at);
	if (closes) reserved.cut();
	else await reserved.down();
	cleanup.push(() => reserved.down());
	const records = captureRegistered();
	cleanup.push(() => records.stop());
	const url = new URL(target);
	url.host = '127.0.0.1:' + reserved.port;
	url.password = password;
	const client = createPgClient({ connectionString: url.href, autoShutdown: false });
	cleanup.push(() => client.end());
	const bridge = createNotifyBridge(client, { channel, reconnectInterval: 200, ...options });
	cleanup.push(() => bridge.deactivate());
	return {
		bridge,
		seen: id => records.ids().filter(seen => seen === id).length,
		async arrive() {
			if (closes) return reserved.restore();
			const proxy = await outageProxy(at, reserved.port);
			cleanup.push(() => proxy.down());
		}
	};
}
const platform = (ready) => Object.create(mockPlatform(), { ready: { value: ready } });
const track = (promise) => {
	const seen = { state: 'pending' };
	promise.then(() => { seen.state = 'done'; }, (err) => { seen.state = err; });
	return seen;
};
const WAITING = 'EXTENSIONS-ERR-POSTGRES-NOTIFY-START-WAITING';
const modes = [['every server listens', {}], ['one server listens', { multiListener: 'advisory', lockId: 74021, gapTopics: ['t'] }]];

it.each(modes)('waits for PostgreSQL in init and then listens (%s)', async (_name, options) => {
	const { bridge, seen, arrive } = await early(options);
	const receiver = platform(false), start = track(bridge.activate(receiver));
	await delay(1000);
	expect(start.state).toBe('pending');
	await arrive();
	await expect.poll(() => start.state, { timeout: 5000 }).toBe('done');
	expect(seen(WAITING)).toBe(1);
	expect(seen('postgres.notify.connection.recovered')).toBe(1);
	const sender = createPgClient({ connectionString: target.href, autoShutdown: false });
	cleanup.push(() => sender.end());
	await sender.query('SELECT pg_notify($1, $2)', [channel, JSON.stringify({ topic: 'orders', event: 'created', data: 1 })]);
	await expect.poll(() => receiver.published.map(({ event }) => event)).toContain('created');
});

it.each(modes)('waits while the address ends every connection at once (%s)', async (_name, options) => {
	const { bridge, seen, arrive } = await early(options, undefined, true);
	const start = track(bridge.activate(platform(false)));
	await delay(1000);
	expect(start.state).toBe('pending');
	await arrive();
	await expect.poll(() => start.state, { timeout: 5000 }).toBe('done');
	expect(seen(WAITING)).toBe(1);
});

it.each(modes.flatMap(([name, options]) => [[name, options, false], [name, options, true]]))('ends the wait when PostgreSQL refuses the password (%s, %#)', async (_name, options, closes) => {
	const { bridge, arrive } = await early(options, 'wrong', closes);
	const start = track(bridge.activate(platform(false)));
	await delay(200);
	await arrive();
	await expect.poll(() => start.state, { timeout: 5000 }).toBeInstanceOf(Error);
	expect((start.state.cause ?? start.state).code).toBe('28P01');
});

it('reports the failure at once after init, and without autoReconnect', async () => {
	const { bridge, seen } = await early({});
	await expect(bridge.activate(platform(true))).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	const once = await early({ autoReconnect: false });
	await expect(once.bridge.activate(platform(false))).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	expect(seen(WAITING) + once.seen(WAITING)).toBe(0);
});

it('ends the wait with deactivate()', async () => {
	const { bridge } = await early({});
	const start = track(bridge.activate(platform(false)));
	await delay(200);
	await bridge.deactivate();
	await expect.poll(() => start.state).toBe('done');
});

it('ends the wait when the server is asked to stop', async () => {
	const adapter = () => {};
	process.on('SIGTERM', adapter);
	cleanup.push(() => process.removeListener('SIGTERM', adapter));
	const { bridge } = await early({});
	const start = track(bridge.activate(platform(false)));
	await delay(500);
	expect([start.state, process.listenerCount('SIGTERM')]).toEqual(['pending', 2]);
	process.emit('SIGTERM', 'SIGTERM');
	await expect.poll(() => start.state).toBe('done');
	expect(process.listenerCount('SIGTERM')).toBe(1);
});
