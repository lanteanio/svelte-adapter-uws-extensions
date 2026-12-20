import { once } from 'node:events';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { connect } from 'svelte-adapter-uws/client';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createPgClient } from '../../../src/postgres/index.js';
import { createNotifyBridge } from '../../../src/postgres/notify.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const channel = 'inttest_orders_changed';
const url = process.env.INTEGRATION_POSTGRES_URL;
const wait = { timeout: 5000, interval: 20 };
const cleanup = [];
let db;

beforeEach(async () => {
	const diagnostics = captureRegistered();
	cleanup.push(() => diagnostics.stop());
	vi.stubGlobal('WebSocket', WebSocket);
	// The writer and snapshot reads share a temporary table. Each bridge
	// uses a separate database connection for LISTEN.
	db = createPgClient({ connectionString: url, autoShutdown: false, options: { max: 1 } });
	cleanup.push(() => db.end());
	await db.query(`CREATE TEMP TABLE orders (id serial PRIMARY KEY, customer text);
		CREATE FUNCTION pg_temp.order_created() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_notify('${channel}', json_build_object(
				'topic', 'orders:' || NEW.customer, 'event', 'created', 'data', NEW.id)::text);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER order_created AFTER INSERT ON orders
			FOR EACH ROW EXECUTE FUNCTION pg_temp.order_created()`);
});

afterEach(async () => {
	try { while (cleanup.length) await cleanup.pop()(); }
	finally { vi.unstubAllGlobals(); }
});

async function worker(connectionString = url, reconnectInterval = 500) {
	const server = await createTestServer({ handler: {} });
	cleanup.push(() => server.close());
	const client = createPgClient({ connectionString, autoShutdown: false });
	cleanup.push(() => client.end());
	const listeners = vi.spyOn(client, 'createClient');
	const bridge = createNotifyBridge(client, {
		channel, reconnectInterval, platformContract: TEST_PLATFORM_CONTRACT
	});
	return {
		server, activate: () => bridge.activate(server.platform),
		listener: () => listeners.mock.results.at(-1).value,
		publish: vi.spyOn(server.platform, 'publish')
	};
}

async function openPage(server, customer) {
	const topic = 'orders:' + customer;
	const client = connect({ url: server.wsUrl });
	cleanup.push(() => client.close());
	const page = { ids: [], gaps: [], loads: [] };
	async function reload() {
		const { rows } = await db.query('SELECT id FROM orders WHERE customer = $1 ORDER BY id', [customer]);
		page.ids = rows.map(row => row.id);
	}
	cleanup.push(client.on(topic).subscribe(event => {
		if (event?.sourceGap) {
			page.gaps.push(event);
			page.loads.push(reload());
		} else if (event?.event === 'created') page.ids.push(event.data);
	}));
	await expect.poll(() => server.platform.subscribers(topic), wait).toBe(1);
	await reload();
	return page;
}

it('reloads a first order missed by one listener while another worker receives it live', async () => {
	const a = await worker(), b = await worker();
	await Promise.all([a.activate(), b.activate()]);
	const warm = await openPage(a.server, 'a');
	const cold = await openPage(a.server, 'b');
	const peer = new WebSocket(b.server.wsUrl);
	cleanup.push(() => peer.terminate());
	const events = [];
	peer.on('message', raw => events.push(JSON.parse(raw)));
	await once(peer, 'open');
	peer.send(JSON.stringify({ type: 'subscribe', topic: 'orders:b', ref: 1 }));
	await expect.poll(() => events.find(e => e.ref === 1), wait).toMatchObject({ type: 'subscribed' });
	await db.query("INSERT INTO orders(customer) VALUES ('a')");
	await expect.poll(() => warm.ids, wait).toEqual([1]);
	expect(cold.ids).toEqual([]);
	expect(warm.gaps).toHaveLength(0);

	const old = a.listener();
	const result = await db.query('SELECT pg_terminate_backend($1, 5000) AS ended', [old.processID]);
	expect(result.rows[0].ended).toBe(true);
	await db.query("INSERT INTO orders(customer) VALUES ('a'), ('b')");
	expect(a.listener()).toBe(old);
	await expect.poll(() => events.find(e => e.event === 'created'), wait).toMatchObject({ data: 3 });
	await expect.poll(() => warm.gaps.length, wait).toBe(1);
	expect(a.listener().processID).not.toBe(old.processID);
	await expect.poll(() => cold.gaps.length, wait).toBe(1);
	await Promise.all([...warm.loads, ...cold.loads]);
	expect(warm.ids).toEqual([1, 2]);
	expect(cold.ids).toEqual([3]);
	expect(cold.gaps[0]).toMatchObject({
		topic: 'orders:b', event: '__realtime.gap', j: 1000,
		data: { source: 'postgres-notify', reason: 'reconnect' }
	});
	await db.query("INSERT INTO orders(customer) VALUES ('b')");
	await expect.poll(() => cold.ids, wait).toEqual([3, 4]);
	await expect.poll(() => events.filter(e => e.event === 'created').map(e => e.data), wait).toEqual([3, 4]);
	expect(events.filter(e => e.event === '__realtime.gap')).toEqual([]);
	const notices = worker => worker.publish.mock.calls.filter(call => call[1] === '__realtime.gap');
	expect(notices(b)).toEqual([]);
	expect(notices(a).map(call => call[0]).sort()).toEqual(['orders:a', 'orders:b']);
	for (const call of notices(a)) expect(call[3]).toEqual({ relay: false, seq: false, jitterMs: 1000 });
});

it('merges repeated LISTEN losses and reloads the order committed during the last one', async () => {
	const a = await worker(url, 200);
	await a.activate();
	const page = await openPage(a.server, 'repeat');
	await db.query("INSERT INTO orders(customer) VALUES ('repeat')");
	await expect.poll(() => page.ids, wait).toEqual([1]);
	const started = performance.now();
	for (let i = 0; i < 5; i++) {
		const old = a.listener();
		await old.end();
		if (i === 4) await db.query("INSERT INTO orders(customer) VALUES ('repeat')");
		// Wait for the replacement to finish LISTEN before dropping it again.
		await expect.poll(async () => {
			const current = a.listener();
			if (old === current || !current.processID) return false;
			const { rows } = await db.query("SELECT query FROM pg_stat_activity WHERE pid = $1 AND state = 'idle'", [current.processID]);
			return rows[0]?.query;
		}, wait).toBe('LISTEN "' + channel + '"');
		if (i === 0) await expect.poll(() => page.gaps.length, wait).toBe(1);
	}
	expect(performance.now() - started).toBeLessThan(10000);
	expect(page.gaps).toHaveLength(1);
	expect(page.ids).toEqual([1]);
	await expect.poll(() => page.gaps.length, { timeout: 12000 }).toBe(2);
	await Promise.all(page.loads);
	expect(page.ids).toEqual([1, 2]);
});

it('reloads an open page on the first successful LISTEN after activation failed', async () => {
	const target = new URL(url);
	const proxy = await outageProxy({ host: target.hostname, port: Number(target.port) });
	cleanup.push(() => proxy.down());
	target.port = String(proxy.port);
	proxy.loseRepliesTo('LISTEN "' + channel + '"');
	const a = await worker(target.href);
	await expect(a.activate()).rejects.toThrow();
	expect(proxy.lost).toBe(1);
	const page = await openPage(a.server, 'new');
	await db.query("INSERT INTO orders(customer) VALUES ('new')");
	expect(page.ids).toEqual([]);
	proxy.loseRepliesTo(null);
	await expect.poll(() => page.gaps.length, wait).toBe(1);
	await Promise.all(page.loads);
	expect(page.gaps[0].data).toEqual({ source: 'postgres-notify', reason: 'reconnect' });
	expect(page.ids).toEqual([1]);
});
