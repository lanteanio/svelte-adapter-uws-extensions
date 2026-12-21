import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const flush = async (turns = 6) => {
	for (let i = 0; i < turns; i++) await new Promise(resolve => setImmediate(resolve));
};

describe('redis presence subscriber reconnect and keyspace keyPrefix handling', () => {
	let client;
	let trackers;

	beforeEach(() => {
		client = mockRedisClient('app:');
		trackers = [];
	});

	afterEach(() => {
		for (const t of trackers.splice(0)) t.destroy();
		vi.restoreAllMocks();
	});

	function createTracked(source, options = {}) {
		const tracker = createPresence(source, {
			key: 'id',
			select: ud => ({ id: ud.id, name: ud.name }),
			heartbeat: 60_000,
			ttlSeconds: 180,
			...options
		});
		trackers.push(tracker);
		return tracker;
	}

	it('reconciles active topics via readRoster on SUBSCRIBER_RESTORED and strips transient and disallowed fields', async () => {
		const subs = [];
		const viewerClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				subs.push(dup);
				return dup;
			}
		};
		const viewerPlatform = mockPlatform();
		const peerPlatform = mockPlatform();
		const viewer = createTracked(viewerClient, {
			transient: ['typing'],
			clientUpdateFields: ['status', 'typing']
		});
		const peer = createTracked(client, {
			transient: ['typing'],
			clientUpdateFields: ['status', 'typing']
		});

		const wsLocal = mockWs({ id: 'local', name: 'Local' });
		const wsRemote = mockWs({ id: 'remote', name: 'Remote' });
		const wsKeep = mockWs({ id: 'keep', name: 'Keep' });
		await viewer.join(wsLocal, 'room', viewerPlatform);
		await peer.join(wsRemote, 'room', peerPlatform);
		await peer.join(wsKeep, 'room', peerPlatform);
		await peer.update(wsKeep, 'room', { status: 'active', typing: true }, peerPlatform);
		viewer.flushDiffs();
		viewerPlatform.reset();

		// Disconnect viewer subscriber so it misses remote's leave and an erasure.
		const sub = subs[subs.length - 1];
		sub._subscribedChannels.clear();
		await peer.leave(wsRemote, peerPlatform, 'room');

		// Inject a disallowed field directly into Redis to prove parseEntries + fieldNames.fromServer runs.
		const topicKey = client.key('presence:topic:{room}');
		const keepRaw = JSON.parse(await client.redis.hget(topicKey, 'keep'));
		keepRaw.fields = { ...(keepRaw.fields || {}), status: 'active', secret: 'leaked', __proto__: { polluted: true } };
		await client.redis.hset(topicKey, 'keep', JSON.stringify(keepRaw));

		// Restore subscriber channels and emit SUBSCRIBER_RESTORED.
		sub._subscribedChannels.add(client.key('presence:events:room'));
		sub._listeners.get(SUBSCRIBER_RESTORED)();
		await flush();

		const states = viewerPlatform.published.filter(f => f.topic === '__presence:room' && f.event === 'state');
		expect(states).toHaveLength(1);
		expect(states[0].options).toEqual({ relay: false, compress: true, seq: false });
		// Departed remote user is gone; live users carry normalized durable fields only.
		expect(states[0].data.remote).toBeUndefined();
		expect(states[0].data.local).toEqual({ id: 'local', name: 'Local' });
		expect(states[0].data.keep).toEqual({ id: 'keep', name: 'Keep', status: 'active' });
		expect(states[0].data.keep.typing).toBeUndefined();
		expect(states[0].data.keep.secret).toBeUndefined();
	});

	it('skips topics with no local recipients on SUBSCRIBER_RESTORED', async () => {
		const subs = [];
		const wrappedClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				subs.push(dup);
				return dup;
			}
		};
		const platform = mockPlatform();
		const tracker = createTracked(wrappedClient, { grace: 60_000 });

		const wsActive = mockWs({ id: 'active', name: 'Active' });
		const wsGrace = mockWs({ id: 'grace', name: 'Grace' });
		await tracker.join(wsActive, 'active-room', platform);
		await tracker.join(wsGrace, 'grace-only-room', platform);
		// Close wsGrace with a grace-eligible code: channel stays subscribed for grace hold, but hasRecipients is false.
		await tracker.hooks.close(wsGrace, { platform, code: 1006 });
		platform.reset();

		const hgetallKeys = [];
		const origHgetall = client.redis.hgetall.bind(client.redis);
		vi.spyOn(client.redis, 'hgetall').mockImplementation(async (key) => {
			hgetallKeys.push(key);
			return origHgetall(key);
		});

		const sub = subs[subs.length - 1];
		sub._listeners.get(SUBSCRIBER_RESTORED)();
		await flush();

		expect(hgetallKeys).toEqual([client.key('presence:topic:{active-room}')]);
		expect(platform.published.filter(f => f.topic === '__presence:active-room' && f.event === 'state')).toHaveLength(1);
		expect(platform.published.filter(f => f.topic === '__presence:grace-only-room' && f.event === 'state')).toHaveLength(0);
	});

	it('bounds concurrent roster reads when reconciling many topics on SUBSCRIBER_RESTORED', async () => {
		const subs = [];
		const wrappedClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				subs.push(dup);
				return dup;
			}
		};
		const platform = mockPlatform();
		const tracker = createTracked(wrappedClient);

		const ws = mockWs({ id: 'u1', name: 'U1' });
		const topicCount = 24;
		for (let i = 0; i < topicCount; i++) {
			await tracker.join(ws, 'room-' + i, platform);
		}
		platform.reset();

		let inFlight = 0;
		let peak = 0;
		const origHgetall = client.redis.hgetall.bind(client.redis);
		vi.spyOn(client.redis, 'hgetall').mockImplementation(async (key) => {
			inFlight++;
			if (inFlight > peak) peak = inFlight;
			await new Promise(resolve => setImmediate(resolve));
			const res = await origHgetall(key);
			inFlight--;
			return res;
		});

		const sub = subs[subs.length - 1];
		sub._listeners.get(SUBSCRIBER_RESTORED)();
		await expect.poll(() => platform.published.filter(f => f.event === 'state').length).toBe(topicCount);

		expect(peak).toBeGreaterThan(1);
		expect(peak).toBeLessThanOrEqual(8);
	});

	it('matches keyspace del with driver keyPrefix + app keyPrefix and strips driverPrefix before exists()', async () => {
		// Simulate ioredis with driver-level options.keyPrefix='drv:' stacked with client.keyPrefix='app:'.
		const raw = mockRedisClient('');
		const driverPrefix = 'drv:';
		const existsCalls = [];
		const subs = [];
		const redis = Object.assign(Object.create(raw.redis), {
			options: { keyPrefix: driverPrefix },
			exists: async (key) => {
				existsCalls.push(key);
				// ioredis prepends driverPrefix on the wire when executing commands.
				return raw.redis.exists(driverPrefix + key);
			},
			hset: (key, ...args) => raw.redis.hset(driverPrefix + key, ...args),
			hget: (key, field) => raw.redis.hget(driverPrefix + key, field),
			hgetall: (key) => raw.redis.hgetall(driverPrefix + key),
			del: (...keys) => raw.redis.del(...keys.map(k => driverPrefix + k)),
			eval: (script, numKeys, ...args) => {
				const prefixedKeys = args.slice(0, numKeys).map(k => driverPrefix + k);
				return raw.redis.eval(script, numKeys, ...prefixedKeys, ...args.slice(numKeys));
			},
			defineCommand(name, def) {
				raw.redis.defineCommand('ks_' + name, def);
				redis[name] = (numKeys, ...args) => {
					const prefixedKeys = args.slice(0, numKeys).map(k => driverPrefix + k);
					return raw.redis['ks_' + name](numKeys, ...prefixedKeys, ...args.slice(numKeys));
				};
			},
			duplicate(overrides) {
				const dup = raw.redis.duplicate(overrides);
				dup.removeAllListeners ||= () => { dup._listeners?.clear(); };
				dup.disconnect ||= () => {};
				subs.push(dup);
				return dup;
			}
		});
		const prefixedClient = {
			redis,
			keyPrefix: 'app:',
			key: (k) => 'app:' + k,
			duplicate: (o) => redis.duplicate(o)
		};

		const platform = mockPlatform();
		const tracker = createTracked(prefixedClient, { keyspaceNotifications: true });
		await tracker.join(mockWs({ id: 'u1', name: 'U1' }), 'room', platform);
		platform.reset();

		const sub = subs[subs.length - 1];
		const pmessage = sub._listeners.get('pmessage');
		expect(typeof pmessage).toBe('function');

		// 1. Key still exists (concurrent join raced the del): must strip driverPrefix before exists()
		// so exists() finds the live key and does NOT emit a false empty state.
		const fullPhysicalKey = 'drv:app:presence:topic:{room}';
		pmessage('__keyevent@*__:del', '__keyevent@0__:del', fullPhysicalKey);
		await flush();

		expect(existsCalls).toEqual(['app:presence:topic:{room}']);
		expect(platform.published.filter(f => f.event === 'state')).toEqual([]);

		// 2. Delete the physical key and deliver the keyevent: emits empty state on __presence:room.
		await raw.redis.del(fullPhysicalKey);
		pmessage('__keyevent@*__:del', '__keyevent@0__:del', fullPhysicalKey);
		await flush();

		expect(existsCalls).toEqual(['app:presence:topic:{room}', 'app:presence:topic:{room}']);
		const empties = platform.published.filter(f => f.topic === '__presence:room' && f.event === 'state');
		expect(empties).toHaveLength(1);
		expect(empties[0].data).toEqual({});

		// 3. Unrelated key without closing brace or wrong prefix is ignored.
		pmessage('__keyevent@*__:del', '__keyevent@0__:del', 'drv:app:presence:topic:{room}:extra');
		pmessage('__keyevent@*__:del', '__keyevent@0__:del', 'other:app:presence:topic:{room}');
		await flush();
		expect(existsCalls).toHaveLength(2);
	});

	it('respects cluster hash-tag validation for keyspace del events', async () => {
		const raw = mockRedisClient('');
		const subs = [];
		const existsCalls = [];
		const node = Object.assign(Object.create(raw.redis), {
			options: { host: '127.0.0.1', port: 6379 },
			cluster: async () => 'master-1',
			duplicate(overrides) {
				const dup = raw.redis.duplicate(overrides);
				dup.removeAllListeners ||= () => { dup._listeners?.clear(); };
				dup.disconnect ||= () => {};
				subs.push(dup);
				return dup;
			}
		});
		const clusterRedis = Object.assign(Object.create(raw.redis), {
			options: { keyPrefix: '{tenant}:' },
			nodes: () => [node],
			exists: async (key) => {
				existsCalls.push(key);
				return raw.redis.exists('{tenant}:' + key);
			},
			hset: (key, ...args) => raw.redis.hset('{tenant}:' + key, ...args),
			hgetall: (key) => raw.redis.hgetall('{tenant}:' + key),
			eval: (script, numKeys, ...args) => {
				const prefixedKeys = args.slice(0, numKeys).map(k => '{tenant}:' + k);
				return raw.redis.eval(script, numKeys, ...prefixedKeys, ...args.slice(numKeys));
			},
			defineCommand(name, def) {
				raw.redis.defineCommand('cl_' + name, def);
				clusterRedis[name] = (numKeys, ...args) => {
					const prefixedKeys = args.slice(0, numKeys).map(k => '{tenant}:' + k);
					return raw.redis['cl_' + name](numKeys, ...prefixedKeys, ...args.slice(numKeys));
				};
			},
			duplicate(overrides) {
				const dup = raw.redis.duplicate(overrides);
				return dup;
			}
		});
		const clusterClient = {
			redis: clusterRedis,
			keyPrefix: 'app:',
			key: (k) => 'app:' + k,
			duplicate: (o) => clusterRedis.duplicate(o)
		};

		const platform = mockPlatform();
		const tracker = createTracked(clusterClient, { keyspaceNotifications: true });
		// Because '{tenant}:' supplies the outer hash tag, '}room' is valid on this Cluster.
		await tracker.join(mockWs({ id: 'u1', name: 'U1' }), '}room', platform);
		await flush();
		platform.reset();

		const keyspaceSub = subs[subs.length - 1];
		const pmessage = keyspaceSub._listeners.get('pmessage');
		expect(typeof pmessage).toBe('function');

		const physicalKey = '{tenant}:app:presence:topic:{}room}';
		await raw.redis.del(physicalKey);
		pmessage('__keyevent@*__:del', '__keyevent@0__:del', physicalKey);
		await flush();

		expect(existsCalls).toEqual(['app:presence:topic:{}room}']);
		const empties = platform.published.filter(f => f.topic === '__presence:}room' && f.event === 'state');
		expect(empties).toHaveLength(1);
		expect(empties[0].data).toEqual({});
	});
});
