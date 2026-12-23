// The presence setup printed in the guide, on two servers with the adapter's
// client: a proxy cuts everybody off at once and they reconnect.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { Worker } from 'node:worker_threads';
import { expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createPresence } from '../../../src/redis/presence.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const PAGE = 'docs/extensions/presence.md';
const ROOM = 'room:lobby';
const PEOPLE = Array.from({ length: 20 }, (_, i) => 'person-' + String(i).padStart(2, '0'));

it.runIf(nativeTestServer && hashFieldTtl).each([
	['with the grace of the guide only the one who stays away leaves', {}, ['zoe']],
	['with grace: 0 everybody leaves', { grace: 0 }, [...PEOPLE, 'zoe']]
])('%s', async (_name, override, expectedLeaves) => {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const redis = createBackendClient({ keyPrefix: 'inttest-grace:' + randomUUID() + ':' });
	onTestFinished(async () => {
		try { await resetBackendKeys(redis); } finally { await redis.quit(); }
	});

	async function serve() {
		const setup = await loadDocExample(PAGE, 'heartbeat: 30000', { modules: {
			'./redis.js': { redis },
			'svelte-adapter-uws-extensions/redis/presence': {
				createPresence: (client, options) => {
					expect(options.grace).toBe(5000);
					return createPresence(client, { ...options, ...override });
				}
			}
		} });
		onTestFinished(() => setup.presence.destroy());
		const hooks = await loadDocExample(PAGE, 'The topics clients may join', { modules: { '#lib/server/presence.js': setup } });
		const upgrade = ({ headers }) => ({ id: headers['x-id'], name: headers['x-id'] });
		const server = await createTestServer({ handler: { upgrade, ...hooks } });
		onTestFinished(() => server.close());
		return { server, presence: setup.presence };
	}
	const here = await serve(), there = await serve();

	// Somebody on the other server watches the room.
	const frames = [];
	const watcher = there.server.track(new WebSocket(there.server.wsUrl, { headers: { 'x-id': 'watcher' } }));
	const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
	watcher.on('message', data => receive(JSON.parse(data.toString())));
	await new Promise((resolve, reject) => { watcher.once('open', resolve); watcher.once('error', reject); });
	watcher.send(JSON.stringify({ type: 'subscribe', topic: ROOM, ref: 1 }));
	const changes = kind => frames.filter(frame => frame.topic === '__presence:' + ROOM && frame.data?.[kind])
		.flatMap(frame => Object.keys(frame.data[kind])).sort();

	const target = new URL(here.server.wsUrl);
	const proxy = await outageProxy({ host: target.hostname, port: Number(target.port) });
	onTestFinished(() => proxy.down());
	const url = `ws://${proxy.host}:${proxy.port}${target.pathname}`;
	function visit(id) {
		const worker = new Worker(new URL('../fixtures/presence-visitor.mjs', import.meta.url), {
			workerData: { url, room: ROOM, id, reconnectInterval: 1000 }
		});
		onTestFinished(() => worker.terminate());
		return worker;
	}
	for (const id of PEOPLE) visit(id);
	const zoe = visit('zoe');
	const everybody = [...PEOPLE, 'zoe'];
	await vi.waitFor(() => expect(changes('joins')).toEqual(expect.arrayContaining(everybody)), 20_000);
	expect(await there.presence.count(ROOM)).toBe(everybody.length + 1);
	frames.length = 0;

	proxy.cut();
	await vi.waitFor(() => expect(here.server.wsConnections.size).toBe(0), 5000);
	zoe.postMessage('close');
	await once(zoe, 'message');
	proxy.restore();
	await vi.waitFor(() => expect(here.presence.metrics().totalOnline).toBe(PEOPLE.length), { timeout: 5000, interval: 20 });

	// The leave of zoe comes at the end of the grace, after any other.
	await vi.waitFor(() => expect(changes('leaves')).toContain('zoe'), { timeout: 10_000, interval: 50 });
	expect(changes('leaves')).toEqual(expectedLeaves);
	// Whoever had left joins again, on this server after their own.
	await vi.waitFor(() => expect(changes('joins')).toEqual(expectedLeaves.filter(id => id !== 'zoe')), 5000);
	expect(await there.presence.count(ROOM)).toBe(PEOPLE.length + 1);
	expect(here.presence.selfPreservation()).toMatchObject({ enabled: true, active: false, held: 0 });
}, 60_000);
