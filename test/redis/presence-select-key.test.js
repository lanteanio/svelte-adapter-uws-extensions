import { afterEach, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

afterEach(() => { vi.restoreAllMocks(); vi.unstubAllEnvs(); });

async function twoTabs(options, user = { id: 'ann', name: 'Ann' }) {
	const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
	const presence = createPresence(mockRedisClient('select-key:'), options);
	const platform = mockPlatform();
	for (let tab = 0; tab < 2; tab++) await presence.join(mockWs(user), 'room', platform);
	const count = await presence.count('room');
	await presence.destroy();
	return { count, lines: warning.mock.calls.map(([line]) => String(line)).filter(line => line.includes('select()')) };
}
const nameOnly = ({ name }) => ({ name });

it('says once which field a select has to return', async () => {
	const { count, lines } = await twoTabs({ key: 'id', select: nameOnly });
	expect(count).toBe(2);
	expect(lines).toEqual([expect.stringContaining("the key field 'id'")]);
	expect(lines[0]).toContain('id: user.id');
	expect(lines[0]).not.toContain('ann');
});

it('says nothing when the key is there, when the user has none, and in production', async () => {
	expect(await twoTabs({ key: 'id', select: ({ id, name }) => ({ id, name }) })).toEqual({ count: 1, lines: [] });
	expect(await twoTabs({ key: 'id', select: nameOnly }, { name: 'guest' })).toEqual({ count: 2, lines: [] });
	expect((await twoTabs({ key: 'id' })).lines).toEqual([]);
	vi.stubEnv('NODE_ENV', 'production');
	expect((await twoTabs({ key: 'id', select: nameOnly })).lines).toEqual([]);
});
