// INTEGRATION_REDIS_URL=redis://127.0.0.1:26379 node bench/redis-registry-open.mjs [baseline directory]
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createRedisClient } from '../src/redis/index.js';
import { createConnectionRegistry } from '../src/redis/registry.js';
import { mockPlatform } from '../test/helpers/mock-platform.js';
import { mockWs } from '../test/helpers/mock-ws.js';

const url = process.env.INTEGRATION_REDIS_URL;
assert(url, 'Set INTEGRATION_REDIS_URL to an isolated local Redis');
const variants = [['current', createConnectionRegistry]];
if (process.argv[2]) {
	const path = pathToFileURL(resolve(process.argv[2], 'src/redis/registry.js'));
	variants.push(['baseline', (await import(path)).createConnectionRegistry]);
}

for (const attributes of [undefined, () => ({ group: 'readers' })]) {
	const runs = variants.map(([name, create]) => {
		const client = createRedisClient({ url, keyPrefix: randomUUID() + ':', autoShutdown: false });
		const registry = create(client, { identify: ws => ws.getUserData().id, attributes, heartbeat: 60000 });
		return { name, registry, client, samples: [], platform: mockPlatform() };
	});
	try {
		for (const { registry, platform } of runs) await registry.hooks.open(mockWs({}), { platform });
		for (let i = 0; i < 34; i++) {
			for (const { registry, platform, samples } of runs.reverse()) {
				const users = Array.from({ length: 512 }, (_, n) => mockWs({ id: 'm' + n, [WS_SESSION_ID]: 's' + n }));
				const start = performance.now();
				await Promise.all(users.map(ws => registry.hooks.open(ws, { platform })));
				const elapsed = performance.now() - start;
				if (i >= 3) samples.push(elapsed);
				assert.equal(registry.size(), users.length);
				assert.equal((await registry.lookup('m510')).sessionId, 's510');
				await Promise.all(users.map(ws => registry.hooks.close(ws)));
			}
		}
		for (const { name, samples } of runs) {
			samples.sort((a, b) => a - b);
			console.log(name, attributes ? 'with attributes' : 'without attributes', '512 opens, ms (min, median, max):',
				...[samples[0], samples[15], samples.at(-1)].map(n => n.toFixed(2)));
		}
	} finally {
		for (const { registry, client } of runs) {
			await registry.destroy();
			await client.quit();
		}
	}
}
