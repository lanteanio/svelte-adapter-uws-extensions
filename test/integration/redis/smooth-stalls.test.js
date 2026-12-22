// Commands and shots held back by a stall reach a server that does not own the
// room all at once. Real sockets, a real server and Redis: the owner must get
// every one. Each player fires with every command, 60 shots a second.
import { once } from 'node:events';
import { Worker } from 'node:worker_threads';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createSmoothCluster } from '../../../src/redis/smooth-cluster.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';

const PLAYERS = 20;
const received = new Map();
const shots = new Map();
const blockMs = new Map();
const workers = [];
let client;
let owner;
let edge;
let server;

beforeAll(async () => {
	if (!nativeTestServer) return;
	client = createBackendClient({ keyPrefix: 'inttest-smooth-stalls:' });
	await resetBackendKeys(client);
	owner = createSmoothCluster(client);
	edge = createSmoothCluster(client);
	let relayed = false;
	owner.onMessage({
		onSync() { relayed = true; },
		onCommand(room, player, _origin, batch) {
			const key = room + ' ' + player;
			if (!received.has(key)) received.set(key, []);
			received.get(key).push(...batch);
		},
		onShoot(room, player, _origin, { cmd }) {
			const key = room + ' ' + player;
			if (!shots.has(key)) shots.set(key, []);
			shots.get(key).push(cmd);
		}
	});
	edge.onMessage({});
	await vi.waitFor(() => {
		edge.requestSync('__smooth:warmup', 'w', edge.instanceId, 'w');
		expect(relayed).toBe(true);
	}, 5000);
	server = await createTestServer({
		handler: {
			message(_ws, { data }) {
				const { room, player, batch } = JSON.parse(Buffer.from(data).toString());
				const ms = blockMs.get(room);
				blockMs.delete(room);
				if (ms) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
				edge.relayCommand(room, player, edge.instanceId, batch);
				edge.relayShoot(room, player, edge.instanceId, { cmd: batch[0].id, reach: 0, rewindAge: 0 });
			}
		}
	});
});

afterAll(async () => {
	await Promise.all(workers.map(worker => worker.terminate()));
	await server?.close();
	edge?.destroy();
	owner?.destroy();
	await client?.quit();
});

async function play(stalled, stallMs) {
	const room = `__smooth:${stalled}-${stallMs}`;
	// The last command, a stop, is sent 100 ms before the stall ends.
	const batches = Math.floor((stallMs - 100) * 60 / 1000);
	if (stalled === 'server') blockMs.set(room, stallMs);
	const worker = new Worker(new URL('../fixtures/smooth-players.mjs', import.meta.url), {
		workerData: { url: server.wsUrl, room, players: PLAYERS, batches, holdNetworkMs: stalled === 'network' ? stallMs : 0 }
	});
	workers.push(worker);
	await once(worker, 'message');
	worker.postMessage('play');
	const commands = Array.from({ length: PLAYERS }, (_, player) => room + ' p' + player);
	const counts = () => commands.map(key => Math.min(received.get(key)?.length ?? 0, shots.get(key)?.length ?? 0));
	await expect.poll(counts, { timeout: stallMs + 5000 }).toEqual(commands.map(() => batches));
	for (const key of commands) {
		expect(received.get(key).map(({ id }) => id)).toEqual(Array.from({ length: batches }, (_, i) => i + 1));
		expect(received.get(key).at(-1).cmd).toBe('stop');
		expect(shots.get(key)).toEqual(received.get(key).map(({ id }) => id));
	}
}

it.runIf(nativeTestServer)('keeps the commands and shots of players whose network stalls for one and two seconds', async () => {
	await Promise.all([play('network', 1000), play('network', 2000)]);
});

it.runIf(nativeTestServer)('keeps the commands and shots of players while the server is blocked for one and two seconds', async () => {
	await play('server', 1000);
	await play('server', 2000);
});
