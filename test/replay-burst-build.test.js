// The built server groups the frames of one replay into one socket write. The
// stores read first, so uWebSockets.js no longer groups them by itself.
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createKitApp, EXTENSIONS } from './helpers/kit-app.js';

const SLOT = 'adapter-uws.platform.send-burst';
let grouped = false;
try {
	const manifest = import.meta.resolve('svelte-adapter-uws/package.json');
	grouped = readFileSync(new URL('src/runtime/utils/ws-symbols.js', manifest), 'utf8').includes(SLOT);
} catch { /* an adapter without the file has no such slot */ }

describe.runIf(grouped && !process.versions.bun)('replay on the built server', () => {
	let kit;
	beforeAll(() => {
		kit = createKitApp('replay-burst-app', {}, true);
		kit.write('src/hooks.ws.js', `export const upgrade = () => ({});
			export function open(ws) { (globalThis.__sockets ??= []).push(ws); }`);
		kit.write('src/routes/replay/+server.js', `import { createReplay as redisReplay } from '${EXTENSIONS}/redis/replay';
			import { createReplay as postgres } from '${EXTENSIONS}/postgres/replay';
			import { createPubSubBus } from '${EXTENSIONS}/redis/pubsub';
			import { createShardedBus } from '${EXTENSIONS}/redis/sharded-pubsub';
			import { mockPgClient, mockRedisClient } from '${EXTENSIONS}/testing';
			const stores = {
				sorted: redisReplay(mockRedisClient('sorted:'), { size: 60 }), stream: redisReplay(mockRedisClient('stream:'), { storage: 'stream', size: 60 }),
				postgres: postgres(mockPgClient(), { size: 60, cleanupInterval: 0 })
			};
			const buses = { none: { wrap: platform => platform }, pubsub: createPubSubBus(mockRedisClient('a:')), sharded: createShardedBus(mockRedisClient('b:')) };
			export async function GET({ url, platform }) {
				const { store, bus, topic, count, since } = Object.fromEntries(url.searchParams);
				const replay = stores[store], wrapped = buses[bus].wrap(platform), ws = globalThis.__sockets.at(-1);
				for (let i = 1; i <= count; i++) await replay.publish(wrapped, topic, 'said', i);
				platform.subscribe(ws, topic);
				let corks = 0;
				const cork = ws.cork;
				ws.cork = run => { corks++; return Reflect.apply(cork, ws, [run]); };
				try { await replay.replay(ws, topic, Number(since), wrapped, 'r'); } finally { delete ws.cork; }
				platform.send(ws, topic, 'last', null);
				return Response.json({ corks });
			}`);
		const { status, output } = kit.build();
		expect(status, output).toBe(0);
	}, 90_000);
	afterAll(() => kit?.remove());

	it('writes the messages and the end marker together, in order', async () => {
		await kit.serve(['build'], async address => {
			const socket = new WebSocket(address.replace('http', 'ws') + '/ws');
			const frames = [];
			socket.on('message', raw => frames.push(JSON.parse(raw)));
			await once(socket, 'open');
			const numbers = (from, to) => Array.from({ length: to - from + 1 }, (_, i) => ['msg', from + i]);
			for (const store of ['sorted', 'stream', 'postgres']) for (const bus of ['none', 'pubsub', 'sharded']) {
				const topic = store + '-' + bus;
				async function replay(count, since) {
					frames.length = 0;
					const response = await fetch(`${address}/replay?${new URLSearchParams({ store, bus, topic, count, since })}`);
					const { corks } = await response.json();
					await expect.poll(() => frames.some(({ topic: t, event }) => t === topic && event === 'last')).toBe(true);
					return { corks, got: frames.filter(frame => frame.topic === '__replay:' + topic).map(({ event, data }) => [event, data?.data ?? data?.truncated]) };
				}
				expect(await replay(50, 0), topic).toEqual({ corks: 1, got: [...numbers(1, 50), ['end', undefined]] });
				expect(await replay(0, 50), topic + ', a single frame needs none').toEqual({ corks: 0, got: [['end', undefined]] });
				expect(await replay(20, 0), topic + ', older messages gone').toEqual({
					corks: 1, got: [['truncated', undefined], ...numbers(11, 70).map(([event, n]) => [event, n > 50 ? n - 50 : n]), ['end', true]]
				});
			}
			socket.close();
		});
	}, 60_000);
});
