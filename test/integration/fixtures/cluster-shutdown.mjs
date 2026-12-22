import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { createRedisClusterClient } from 'svelte-adapter-uws-extensions/redis';
import { clusterClient } from '../helpers/cluster-client.js';

// A timer leak must keep this process alive even after every socket has
// closed. Leave the event loop to exit on its own.
const mode = process.argv[2];
const holdsRefresh = mode === 'backoff' || mode === 'disconnect';
const options = {
	lazyConnect: true, slotsRefreshInterval: 100, enableReadyCheck: !holdsRefresh,
	clusterRetryStrategy: () => mode === 'backoff' ? 60000 : null
};
let client = mode === 'adoption' ? null : createRedisClusterClient(clusterClient({ lazyConnect: true }));
const copy = client ? client.duplicate(options) : clusterClient(options);
await copy.connect();
await Promise.all(copy.nodes().map(node => node.ping()));
if (holdsRefresh) {
	// Hold the reply of a periodic slot refresh beyond quit().
	const admin = clusterClient();
	await admin.ping();
	const nodes = admin.nodes();
	try {
		await Promise.all(nodes.map(node => node.call('CLIENT', 'PAUSE', 2000, 'ALL')));
		// A refresh the nodes answered just before the pause ends first.
		await delay(100);
		while (!copy.isRefreshing) await delay(5);
		if (mode === 'backoff') {
			const closed = once(copy, 'reconnecting');
			for (const node of copy.nodes()) node.stream.destroy();
			await closed;
		} else copy.disconnect();
		await client.quit();
		assert.equal(copy.isRefreshing, true);
	} finally {
		await Promise.all(nodes.map(node => node.call('CLIENT', 'UNPAUSE')));
		await admin.quit();
	}
} else {
	const ended = once(copy, 'end');
	if (mode === 'shutdown') {
		// ioredis emits refresh before the callback that schedules the next tick.
		copy.once('refresh', () => process.emit('sveltekit:shutdown', 'SIGTERM'));
	} else {
		for (const node of copy.nodes()) node.disconnect();
	}
	await ended;
}
client ??= createRedisClusterClient(copy);
await client.quit();
assert.equal(copy.status, 'end');
assert.equal(copy.nodes().length, 0);
await assert.rejects(copy.ping());
console.log('closed');
