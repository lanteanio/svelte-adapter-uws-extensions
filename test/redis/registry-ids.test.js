// Which values identify and sessionIdentify may return, and what is stored for them.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

let client, platform, registry, events, lines;

beforeEach(async () => {
	client = mockRedisClient('app:');
	platform = mockPlatform();
	events = [];
	const observer = client.duplicate();
	observer.on('message', (_channel, raw) => events.push(JSON.parse(raw)));
	await observer.subscribe(client.key('__registry-events'));
	lines = [];
	for (const method of ['warn', 'error', 'info']) vi.spyOn(console, method).mockImplementation(line => { lines.push(line); });
	registry = createRegistry();
});
afterEach(async () => {
	await registry.destroy();
	vi.restoreAllMocks();
});

function createRegistry() {
	return createConnectionRegistry(client, {
		identify: ws => ws.getUserData().user, sessionIdentify: ws => ws.getUserData().sid,
		attributes: () => ({ plan: 'pro' }), heartbeat: 60000
	});
}
let opened = 0;
async function open(user, sid, target = registry) {
	const ws = mockWs({ user, sid });
	ws.getUserData()[WS_SESSION_ID] = 'transport-' + ++opened;
	await target.hooks.open(ws, { platform });
	return ws;
}
const rows = () => [...client._hashes.keys()].sort();

describe('connection registry ids', () => {
	it.each([[42, '42'], [42n, '42'], [0, '0'], [-0, '0'], [0n, '0'], [1.5, '1.5'], ['042', '042'], ['false', 'false']])(
		'registers %s under its text', async (id, text) => {
			const ws = await open(id, id);
			expect(rows()).toEqual(['app:conns:' + text, 'app:regsess:' + text]);
			expect(registry.size()).toBe(1);
			await registry.hooks.close(ws, { platform });
			expect(events.map(({ type, userId }) => [type, userId])).toEqual([['open', text], ['close', text]]);
			expect(rows()).toEqual([]);
			expect(registry.size()).toBe(0);
			expect(lines).toEqual([]);
		}
	);

	it('gives the newest socket the user whatever form of the id it brought', async () => {
		const first = await open(42);
		await open('42');
		expect(registry.size()).toBe(1);
		await registry.hooks.close(first, { platform });
		expect(await registry.lookup('42')).toMatchObject({ instanceId: registry.instanceId });
		expect(await registry.sendTo({ plan: 'pro' }, 'news', 'changed', {})).toBe(1);
	});

	it.each([[null], [undefined], [''], [false]])('skips %s without a word', async (id) => {
		await registry.hooks.close(await open(id, id), { platform });
		expect(rows()).toEqual([]);
		expect(events).toEqual([]);
		expect(lines).toEqual([]);
	});

	it.each([
		[{ secret: 'alice' }, 'an object'], [['alice'], 'an array'], [true, 'a boolean'], [NaN, 'a non-finite number'],
		[-Infinity, 'a non-finite number'], [Symbol('alice'), 'a symbol'], [() => 'alice', 'a function'],
		[{ toString: () => 'alice' }, 'an object']
	])('registers nothing for case %# and reports each option once per registry', async (id, returned) => {
		for (let i = 0; i < 3; i++) await registry.hooks.close(await open(id, id), { platform });
		expect(rows()).toEqual([]);
		expect(events).toEqual([]);
		expect(registry.size()).toBe(0);
		expect(lines.map(line => registeredRecord(line, EXTENSIONS_ERROR_IDS.REGISTRY_ID_INVALID).attributes)).toEqual([
			{ option: 'sessionIdentify', returned }, { option: 'identify', returned }
		]);
		expect(lines.join('\n')).toContain('Return a string.');
		expect(lines.join('\n')).not.toContain('alice');

		const second = createRegistry();
		await open(id, undefined, second);
		await second.destroy();
		expect(lines).toHaveLength(3);

		// A usable id still registers afterwards.
		await open('bob');
		expect(await registry.lookup('bob')).toMatchObject({ instanceId: registry.instanceId });
	});
});
