import { expect, it } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { createPresence } from '../../src/redis/presence.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

it.each([
	['presence', createPresence, 'presence-snapshot', 'state'],
	['cursor', createCursor, 'cursor-snapshot', 'catalog']
])('a refused %s snapshot request does not hold back the next one, a served one does', async (_name, create, type, answer) => {
	const tracker = create(mockRedisClient('refused:'), { snapshotRateLimit: { cooldownMs: 60_000 } });
	const platform = mockPlatform(), ws = mockWs({ id: 'ann' });
	let verdict = 'FORBIDDEN', asked = 0;
	platform.checkSubscribe = async () => { asked++; return verdict; };
	const ask = () => tracker.hooks.message(ws, { msg: { type, topic: 'room' }, platform });
	const answers = () => platform.sent.filter(({ event }) => event === answer).length;
	try {
		ask();
		await expect.poll(() => asked).toBe(1);
		await new Promise(resolve => setTimeout(resolve, 20));
		expect(answers()).toBe(0);
		verdict = null;
		ask();
		await expect.poll(answers).toBe(1);
		ask();
		await new Promise(resolve => setTimeout(resolve, 100));
		expect(answers()).toBe(1);
	} finally { await tracker.destroy(); }
});
