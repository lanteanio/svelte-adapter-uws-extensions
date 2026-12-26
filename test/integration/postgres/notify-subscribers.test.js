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
import { nativeTestServer } from '../helpers/capabilities.js';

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

async function worker(connectionString = url, reconnectInterval = 500, options = {}, serverOptions = {}) {
	const server = await createTestServer({ handler: {}, ...serverOptions });
	cleanup.push(() => server.close());
	const client = createPgClient({ connectionString, autoShutdown: false });
	cleanup.push(() => client.end());
	const listeners = vi.spyOn(client, 'createClient');
	const bridge = createNotifyBridge(client, {
		channel, reconnectInterval, platformContract: TEST_PLATFORM_CONTRACT, ...options
	});
	return {
		server, activate: (platform = server.platform) => bridge.activate(platform),
		listener: () => listeners.mock.results.at(-1).value,
		receive: vi.spyOn(server.platform, 'deliverReceived')
	};
}

async function waitForListen(worker, old) {
	await expect.poll(async () => {
		const current = worker.listener();
		if (old === current || !current.processID) return false;
		const { rows } = await db.query("SELECT query FROM pg_stat_activity WHERE pid = $1 AND state = 'idle'", [current.processID]);
		return rows[0]?.query;
	}, wait).toBe('LISTEN "' + channel + '"');
}

async function subscribe(server, ...topics) {
	const peer = new WebSocket(server.wsUrl);
	cleanup.push(() => peer.terminate());
	const events = [];
	peer.on('message', raw => events.push(JSON.parse(raw)));
	await once(peer, 'open');
	for (const [i, topic] of topics.entries()) {
		peer.send(JSON.stringify({ type: 'subscribe', topic, ref: i + 1 }));
		await expect.poll(() => events.find(e => e.ref === i + 1), wait).toMatchObject({ type: 'subscribed' });
	}
	return events;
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

it.runIf(nativeTestServer)('reloads a first order missed by one listener while another worker receives it live', async () => {
	const a = await worker(), b = await worker();
	await Promise.all([a.activate(), b.activate()]);
	const warm = await openPage(a.server, 'a');
	const cold = await openPage(a.server, 'b');
	const events = await subscribe(b.server, 'orders:b');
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
	const notices = worker => worker.receive.mock.calls.filter(call => call[1] === '__realtime.gap');
	expect(notices(b)).toEqual([]);
	expect(notices(a).map(call => call[0]).sort()).toEqual(['orders:a', 'orders:b']);
	for (const call of notices(a)) expect(call[3]).toEqual({ relay: false, seq: false, jitterMs: 1000 });
});

it.runIf(nativeTestServer)('merges repeated LISTEN losses and reloads the order committed during the last one', async () => {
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
		await waitForListen(a, old);
		if (i === 0) await expect.poll(() => page.gaps.length, wait).toBe(1);
	}
	expect(performance.now() - started).toBeLessThan(10000);
	expect(page.gaps).toHaveLength(1);
	expect(page.ids).toEqual([1]);
	const listening = a.listener();
	await a.activate(new Proxy(a.server.platform, {}));
	expect(a.listener()).toBe(listening);
	await expect.poll(() => page.gaps.length, { timeout: 12000 }).toBe(2);
	await Promise.all(page.loads);
	expect(page.ids).toEqual([1, 2]);
});

it.runIf(nativeTestServer)('sends one notice on a common topic when five channels recover together', async () => {
	const server = await createTestServer({ handler: {} });
	cleanup.push(() => server.close());
	const receive = vi.spyOn(server.platform, 'deliverReceived');
	const scan = vi.spyOn(server.platform, 'sendTo');
	const listeners = vi.spyOn(db, 'createClient');
	const bridges = Array.from({ length: 5 }, (_, i) => createNotifyBridge(db, {
		channel: 'inttest_orders_' + i, reconnectInterval: 100, platformContract: TEST_PLATFORM_CONTRACT
	}));
	cleanup.push(() => Promise.all(bridges.map(b => b.deactivate())));
	await Promise.all(bridges.map(b => b.activate(server.platform)));
	const events = await subscribe(server, 'orders:shared');
	const pids = listeners.mock.results.map(result => result.value.processID);
	expect(pids).toHaveLength(5);
	const { rows } = await db.query('SELECT pg_terminate_backend(pid, 5000) AS ended FROM unnest($1::int[]) AS pid', [pids]);
	expect(rows.every(row => row.ended)).toBe(true);
	await expect.poll(() => scan.mock.calls.length, wait).toBe(5);
	await expect.poll(() => events.filter(e => e.event === '__realtime.gap').length, wait).toBe(1);
	expect(receive.mock.calls.map(call => call[0])).toEqual(['orders:shared']);
});

it.runIf(nativeTestServer)('keeps a native subscription in a delayed round through a full turnover of observed topics', async () => {
	const a = await worker(url, 250, {}, { handler: { open(ws) { ws.subscribe('orders:native'); } } });
	await a.activate();
	const events = await subscribe(a.server, 'marker');
	const gaps = () => events.filter(e => e.topic === 'orders:native' && e.event === '__realtime.gap');
	const live = () => events.filter(e => e.event === 'created').map(e => e.data);
	const insert = () => db.query("INSERT INTO orders(customer) VALUES ('native')");
	await insert();
	await expect.poll(live, wait).toEqual([1]);
	await db.query('SELECT pg_terminate_backend($1, 5000)', [a.listener().processID]);
	await expect.poll(() => gaps().length, wait).toBe(1);
	const old = a.listener();
	await db.query('SELECT pg_terminate_backend($1, 5000)', [old.processID]);
	await insert();
	expect(a.listener()).toBe(old);
	await waitForListen(a, old);
	await db.query(`SELECT pg_notify($1, json_build_object(
		'topic', 'other:' || n, 'event', 'tick')::text) FROM generate_series(1, 8192) n`, [channel]);
	await db.query('SELECT pg_notify($1, $2)', [channel, '{"topic":"marker","event":"end"}']);
	await expect.poll(() => events.some(e => e.event === 'end'), wait).toBe(true);
	expect(a.receive.mock.calls.filter(call => call[1] === 'tick')).toHaveLength(8192);
	await expect.poll(() => gaps().length, { timeout: 12000 }).toBe(2);
	await insert();
	await expect.poll(live, wait).toEqual([1, 3]);
	expect((await db.query('SELECT id FROM orders ORDER BY id')).rows.map(row => row.id)).toEqual([1, 2, 3]);
});

it.runIf(nativeTestServer)('passes native and tracked topics once each to an identity filter', async () => {
	const gapTopics = vi.fn(topics => topics);
	const a = await worker(url, 50, { gapTopics }, { handler: { open(ws) { ws.subscribe('orders:native'); } } });
	await a.activate();
	const events = await subscribe(a.server, 'orders:held');
	await db.query("INSERT INTO orders(customer) VALUES ('held'), ('native')");
	await expect.poll(() => events.filter(e => e.event === 'created').length, wait).toBe(2);
	await db.query('SELECT pg_terminate_backend($1, 5000)', [a.listener().processID]);
	await expect.poll(() => gapTopics.mock.calls.length, wait).toBe(1);
	const expected = ['orders:held', 'orders:native'];
	expect(gapTopics.mock.calls[0][0].slice().sort()).toEqual(expected);
	await expect.poll(() => events.filter(e => e.event === '__realtime.gap').map(e => e.topic).sort(), wait).toEqual(expected);
});

it.runIf(nativeTestServer)('delivers local gaps under publish limits and checks recipient authorization', async () => {
	const relay = vi.fn();
	const a = await worker(url, 50, {}, {
		egress: { windowMs: 30000, topic: { messages: 1 } }, __onPublish: relay
	});
	const { platform } = a.server;
	const authorize = vi.fn((ws, frame) => frame.topic !== 'denied');
	platform.authorizeDelivery(authorize);
	await a.activate();
	const events = await subscribe(a.server, 'prices:local', 'full');
	// Refusing delivery closes that socket, so give it a separate connection.
	const denied = await subscribe(a.server, 'denied');
	expect(platform.publish('full', 'before', 1, { relay: false })).toBe(true);
	await db.query('SELECT pg_terminate_backend($1, 5000)', [a.listener().processID]);
	await expect.poll(() => events.some(e => e.event === '__realtime.gap' && e.topic === 'prices:local'), wait).toBe(true);
	expect(platform.subscribers('prices:local')).toBe(1);
	expect(platform.publish('prices:local', 'price', 2, { relay: false })).toBe(true);
	expect(platform.publish('prices:local', 'price', 3, { relay: false })).toBe(false);
	await expect.poll(() => events.filter(e => e.event === 'price').map(e => e.data), wait).toEqual([2]);
	const gaps = events.filter(e => e.event === '__realtime.gap');
	expect(gaps.map(e => e.topic).sort()).toEqual(['full', 'prices:local']);
	for (const gap of gaps) {
		expect(gap).toMatchObject({ j: 1000, data: { source: 'postgres-notify', reason: 'reconnect' } });
		expect(gap).not.toHaveProperty('seq');
	}
	expect(authorize.mock.calls.some(([, frame]) => frame.topic === 'denied' && frame.event === '__realtime.gap')).toBe(true);
	await expect.poll(() => platform.subscribers('denied'), wait).toBe(0);
	expect(denied.some(e => e.event === '__realtime.gap')).toBe(false);
	expect(relay).not.toHaveBeenCalled();
});

it.runIf(nativeTestServer)('reloads an open page on the first successful LISTEN after activation failed', async () => {
	const target = new URL(url);
	const proxy = await outageProxy({ host: target.hostname, port: Number(target.port) });
	cleanup.push(() => proxy.down());
	target.port = String(proxy.port);
	proxy.loseRepliesTo('LISTEN "' + channel + '"');
	const a = await worker(target.href);
	// Rejects, or waits when the adapter has no platform.ready.
	const started = a.activate().catch(() => {});
	await expect.poll(() => proxy.lost, wait).toBe(1);
	const page = await openPage(a.server, 'new');
	await db.query("INSERT INTO orders(customer) VALUES ('new')");
	expect(page.ids).toEqual([]);
	proxy.loseRepliesTo(null);
	await expect.poll(() => page.gaps.length, wait).toBe(1);
	await Promise.all(page.loads);
	expect(page.gaps[0].data).toEqual({ source: 'postgres-notify', reason: 'reconnect' });
	expect(page.ids).toEqual([1]);
	await started;
});

it.runIf(nativeTestServer)('reloads a page that subscribed before the first LISTEN, but none that comes later', async () => {
	const a = await worker();
	const early = await openPage(a.server, 'early');
	await db.query("INSERT INTO orders(customer) VALUES ('early')");
	expect(early.ids).toEqual([]);
	await a.activate();
	const late = await openPage(a.server, 'late');
	await expect.poll(() => early.gaps.length, wait).toBe(1);
	await Promise.all(early.loads);
	expect(early.ids).toEqual([1]);
	await db.query("INSERT INTO orders(customer) VALUES ('early'), ('late')");
	await expect.poll(() => [early.ids, late.ids], wait).toEqual([[1, 2], [3]]);
	const topics = a.receive.mock.calls.filter(call => call[1] === '__realtime.gap').map(call => call[0]);
	expect(topics).toEqual(['orders:early']);
	expect(late.gaps).toEqual([]);
});
