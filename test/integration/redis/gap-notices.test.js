/**
 * Gap notices after a real subscriber reconnect, against a real Redis server
 * and, with INTEGRATION_BACKEND=cluster, a real Redis Cluster, for the pub/sub
 * bus and the sharded bus.
 *
 * A bus delivers to the adapter's test server, where a real WebSocket client
 * holds a topic. Killing the bus's subscriber connection on the server loses
 * whatever peers publish until the bus has subscribed again; the client must
 * then receive the adapter's `__realtime.gap` event on its topic, and
 * delivery must work again afterwards. A client that holds its topic before
 * the pub/sub bus is activated has missed what peers published until then.
 */
import { afterEach, expect, it as test } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { nativeTestServer, supportedBus } from '../helpers/capabilities.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { mockPlatform } from '../../helpers/mock-platform.js';

const it = test.runIf(nativeTestServer);
const cleanups = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) {
		try { await cleanup(); } catch { /* the rest still has to close */ }
	}
});

for (const [name, factory, source] of [
	['pub/sub', createPubSubBus, 'redis-pubsub'],
	['sharded', createShardedBus, 'redis-sharded-pubsub']
].filter(supportedBus)) {
	it(`${name} bus delivers numbered events named like a gap notice`, async () => {
		const channel = 'inttest-numbered-gap:' + name.replace('/', '') + ':' + Date.now();
		const options = {
			platformContract: TEST_PLATFORM_CONTRACT,
			...(name === 'sharded' ? { channelPrefix: channel + ':' } : { channel })
		};
		async function instance() {
			const client = createBackendClient();
			cleanups.push(() => client.quit());
			await client.redis.ping();
			const bus = factory(client, options);
			const server = await createTestServer({
				handler: name === 'sharded'
					? { subscribe: bus.hooks.subscribe, unsubscribe: bus.hooks.unsubscribe, close: bus.hooks.close }
					: {}
			});
			cleanups.push(() => server.close());
			await bus.activate(server.platform);
			cleanups.push(() => bus.deactivate());
			return { server, wrapped: bus.wrap(server.platform) };
		}
		const { server } = await instance();
		const { wrapped: peer } = await instance();
		const ws = new WebSocket(server.wsUrl);
		cleanups.push(() => ws.terminate());
		const frames = [];
		ws.on('message', (raw) => {
			const frame = JSON.parse(raw.toString());
			frames.push(...(frame.type === 'batch' ? frame.events : [frame]));
		});
		await new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		});
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders', ref: 1 }));
		await expect.poll(() => frames.find((m) => m.ref === 1), { timeout: 10000 }).toMatchObject({ type: 'subscribed' });

		const topic = 'orders';
		const event = '__realtime.gap';
		const entry = (seq) => ({ topic, event, data: { source, amt: seq }, options: { seq } });
		for (const seq of [42, 43]) peer.publish(topic, event, { source, amt: seq }, { seq });
		peer.publishBatched([entry(44), entry(45)]);
		peer.publish(topic, 'created', 46, { seq: 46 });
		const events = () => frames.filter((m) => m.topic === topic && m.event);
		await expect.poll(() => events().at(-1)?.seq, { timeout: 10000 }).toBe(46);
		expect(events()).toMatchObject([
			...[42, 43, 44, 45].map((seq) => ({ topic, event, data: { source, amt: seq }, seq })),
			{ topic, event: 'created', data: 46, seq: 46 }
		]);

		// The first notice of a round shows that none of the above owed one.
		peer.publish(topic, event, { source }, { seq: false });
		await expect.poll(() => events().length, { timeout: 10000 }).toBe(6);
		expect(events()[5]).toEqual({ topic, event, data: { source, reason: 'relay-dropped' }, j: 1 });
	}, 30000);

	it(`${name} bus gives a subscribed client the gap notice after its subscriber connection was killed`, async () => {
		const admin = createBackendClient();
		cleanups.push(() => admin.quit());
		await admin.redis.ping();
		const servers = () => (isClusterBackend() ? admin.redis.nodes('all') : [admin.redis]);
		/** The connections in subscriber mode on every server, keyed per server. */
		const subscriberConnections = async () => {
			const found = [];
			const nodes = servers();
			for (let n = 0; n < nodes.length; n++) {
				const rows = String(await nodes[n].call('CLIENT', 'LIST', 'TYPE', 'pubsub')).trim().split('\n');
				for (const row of rows) {
					const id = /^id=(\d+)/.exec(row);
					if (id) found.push({ server: nodes[n], id: id[1], key: n + ':' + id[1] });
				}
			}
			return found;
		};

		const channel = 'inttest-gap:' + name.replace('/', '') + ':' + Date.now();
		const options = name === 'sharded'
			? { channelPrefix: channel + ':', platformContract: TEST_PLATFORM_CONTRACT }
			: { channel, platformContract: TEST_PLATFORM_CONTRACT };
		const client = createBackendClient();
		cleanups.push(() => client.quit());
		const bus = factory(client, options);
		// The sharded bus follows what a client subscribes to through its hooks.
		const handler = name === 'sharded'
			? {
				subscribe: (ws, topic, ctx) => bus.hooks.subscribe(ws, topic, ctx),
				unsubscribe: bus.hooks.unsubscribe,
				close: bus.hooks.close
			}
			: {};
		const before = new Set((await subscriberConnections()).map((c) => c.key));
		const server = await createTestServer({ handler });
		cleanups.push(() => server.close());
		await bus.activate(server.platform);
		cleanups.push(() => bus.deactivate());

		const ws = new WebSocket(server.wsUrl);
		const frames = [];
		ws.on('message', (raw, isBinary) => {
			if (isBinary) return;
			try { frames.push(JSON.parse(raw.toString())); } catch { /* not JSON */ }
		});
		await new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		});
		cleanups.push(() => ws.terminate());
		ws.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 }));
		await expect.poll(() => frames.find((m) => m.ref === 1), { timeout: 10000 }).toMatchObject({ type: 'subscribed' });

		// A peer on its own connection, publishing only.
		const peerClient = createBackendClient();
		cleanups.push(() => peerClient.quit());
		// Establish a ready publisher before testing the receiving subscription.
		// The global Cluster relay deliberately drops a send with no ready master.
		await peerClient.redis.ping();
		const peer = factory(peerClient, options).wrap(mockPlatform());
		peer.publish('room', 'event', 'before');
		await expect.poll(() => frames.some((m) => m.topic === 'room' && m.data === 'before'), { timeout: 10000 }).toBe(true);
		expect(frames.filter((m) => m.event === '__realtime.gap')).toHaveLength(0);

		// Kill the bus's subscriber connection on the server.
		const mine = (await subscriberConnections()).filter((c) => !before.has(c.key));
		expect(mine.length).toBeGreaterThan(0);
		for (const { server: node, id } of mine) await node.call('CLIENT', 'KILL', 'ID', id);

		await expect.poll(() => frames.find((m) => m.topic === 'room' && m.event === '__realtime.gap'), { timeout: 30000, interval: 100 }).toBeDefined();
		const notice = frames.find((m) => m.event === '__realtime.gap');
		expect(notice).toEqual({ topic: 'room', event: '__realtime.gap', data: { source, reason: 'reconnected' }, j: 1 });

		// Delivery is back: the notice went out after the channel was restored.
		peer.publish('room', 'event', 'after');
		await expect.poll(() => frames.some((m) => m.topic === 'room' && m.data === 'after'), { timeout: 10000 }).toBe(true);
	}, 90000);
}

it('gives the clients that subscribed before the first activation the notice, and no one else', async () => {
	const rows = [];
	const channel = 'inttest-late:' + Date.now();
	const peerClient = createBackendClient();
	cleanups.push(() => peerClient.quit());
	await peerClient.redis.ping();
	const peer = createPubSubBus(peerClient, { channel, platformContract: TEST_PLATFORM_CONTRACT }).wrap(mockPlatform());
	const write = setInterval(() => {
		if (rows.length === 2000) return;
		rows.push(rows.length);
		peer.publish('rows', 'created', rows.length - 1);
		peer.publish('other', 'created', rows.length - 1);
	}, 1);
	cleanups.push(() => clearInterval(write));

	const client = createBackendClient();
	cleanups.push(() => client.quit());
	const bus = createPubSubBus(client, { channel, platformContract: TEST_PLATFORM_CONTRACT });
	const server = await createTestServer({ handler: {} });
	cleanups.push(() => server.close());

	/** Loads the rows once subscribed, and again on a notice. */
	async function page(topic) {
		const ws = new WebSocket(server.wsUrl);
		cleanups.push(() => ws.terminate());
		const state = { seen: new Set(), notices: [] };
		const load = () => { for (const row of rows) state.seen.add(row); };
		ws.on('message', (raw, isBinary) => {
			if (isBinary) return;
			const frame = JSON.parse(raw.toString());
			if (frame.type === 'subscribed') { state.ready = true; load(); }
			else if (frame.event === '__realtime.gap') { state.notices.push(frame); load(); }
			else if (frame.topic === topic) state.seen.add(frame.data);
		});
		await new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
		ws.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
		await expect.poll(() => state.ready, { timeout: 10000 }).toBe(true);
		return state;
	}

	const early = await Promise.all(Array.from({ length: 20 }, () => page('rows')));
	const loaded = rows.length;
	await expect.poll(() => rows.length, { timeout: 10000 }).toBeGreaterThan(loaded + 20);
	await bus.activate(server.platform);
	cleanups.push(() => bus.deactivate());
	// What was written before the activation is missing, whatever arrives now.
	expect(early.every((state) => state.seen.size < rows.length)).toBe(true);
	const later = await page('other');

	await expect.poll(() => early.every((state) => state.notices.length === 1), { timeout: 10000 }).toBe(true);
	clearInterval(write);
	for (const state of [...early, later]) await expect.poll(() => state.seen.size, { timeout: 10000 }).toBe(rows.length);
	expect(early[0].notices).toEqual([{ topic: 'rows', event: '__realtime.gap', data: { source: 'redis-pubsub', reason: 'reconnected' }, j: expect.any(Number) }]);
	expect(later.notices).toEqual([]);
}, 60000);
