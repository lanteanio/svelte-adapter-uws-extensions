import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { slotRelease } from '../helpers/slot-release.js';

const options = { table: 'svti_slot_release', cleanupInterval: 0 };
let admin, reader, client, store, proxy;

beforeAll(async () => {
	admin = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	reader = createIdempotencyStore(admin, options);
	await reader.ready();
});
afterAll(async () => {
	reader.destroy();
	await admin.query('DROP TABLE IF EXISTS ' + options.table);
	await forgetFixtureMigrations(admin, [options.table]);
	await admin.end();
});
beforeEach(async () => {
	await reader.clear();
	const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
	proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
	url.hostname = proxy.host;
	url.port = String(proxy.port);
	client = createPgClient({ connectionString: url.href, autoShutdown: false });
	store = createIdempotencyStore(client, options);
	await store.ready();
});
afterEach(async () => {
	store.destroy();
	await client.end();
	await proxy.down();
});

slotRelease(() => ({ store, reader, proxy }));

it('repeats many releases without filling the client', async () => {
	const keys = Array.from({ length: 30 }, (_, i) => 'many-' + i);
	const slots = await Promise.all(keys.map(key => store.acquire(key)));
	proxy.cut();
	await Promise.all(slots.map(slot => expect(slot.abort()).rejects.toThrow()));
	proxy.restore();
	let running = 0, most = 0;
	const query = client.query;
	client.query = async (...args) => {
		most = Math.max(most, ++running);
		try { return await query(...args); } finally { running--; }
	};
	await vi.waitFor(async () => {
		const { rows } = await admin.query('SELECT count(*)::int AS left FROM ' + options.table);
		expect(rows[0].left).toBe(0);
	}, { interval: 50, timeout: 5000 });
	expect(most).toBe(1);
});
