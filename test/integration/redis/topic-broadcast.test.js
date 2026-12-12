import { expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

it('keeps both broadcasters live when their wall clocks differ by more than the presence TTL', async () => {
	const options = { keyPrefix: 'int-topic-broadcast:' };
	const first = createBackendClient(options), second = createBackendClient(options);
	const key = first.key('{topic-broadcast}:instances');
	const peer = createTopicBroadcast(first, { heartbeat: 60000, presenceTtlMs: 30000 });
	const origin = createTopicBroadcast(second, { heartbeat: 60000, presenceTtlMs: 30000 });
	try {
		await resetBackendKeys(first);
		// Stamp each replica under its own clock before either heartbeat repeats.
		setRuntimeEnv({ clock: { wallEpoch: () => Date.now() - 600000 } });
		peer.onRequest(async () => {
			// A known peer gets the full budget, beyond the 50 ms discovery window.
			await new Promise(resolve => setTimeout(resolve, 100));
			return ['peer'];
		});
		await expect.poll(() => first.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		setRuntimeEnv({ clock: { wallEpoch: () => Date.now() + 600000 } });
		origin.onRequest(async () => ['local']);
		await expect.poll(() => second.redis.zrange(key, 0, -1)).toContain(origin.instanceId);
		expect(await second.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		expect(await origin.broadcast('room', 'ping')).toEqual(['local', 'peer']);
	} finally {
		resetRuntimeEnv();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});
