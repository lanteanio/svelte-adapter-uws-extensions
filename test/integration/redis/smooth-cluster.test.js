/**
 * Integration tests for the smooth cluster coordinator (redis/smooth-cluster.js)
 * against a real Redis server. Two coordinators on separate connections share
 * one Redis, modeling two server instances. The scenarios the in-memory mock
 * cannot prove: the Lua lease scripts (epoch minting from the server clock,
 * conditional renew and release), fencing of an owner's output at the actual
 * write, including a write that waited in the client's offline queue through a
 * takeover, the order of a fenced burst on the wire, and real PX expiry.
 *
 * Runs in both backend tiers (standalone + cluster-mirror) via the shared
 * backend helper; on a cluster the lease, epoch counter and snapshot keys of a
 * topic must share a slot, or the scripts fail with CROSSSLOT. The mock suite at
 * test/redis/smooth-cluster.test.js stays the exhaustive behavior surface.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { shardedPubsub } from '../helpers/capabilities.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createSmoothCluster } from '../../../src/redis/smooth-cluster.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { registeredRecord } from '../../helpers/diagnostic-line.js';

const PREFIX = 'inttest-smooth:';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 2000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(10);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

/** Epoch order: compare length, then characters (never as numbers). */
const epochOrder = (a, b) => a.length !== b.length ? a.length - b.length : a === b ? 0 : a < b ? -1 : 1;

describe('redis smooth cluster coordinator (integration)', () => {
	let client;
	const coordinators = [];
	const clients = [];

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: PREFIX });
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterEach(async () => {
		while (coordinators.length > 0) {
			const c = coordinators.pop();
			try { c.destroy(); } catch { /* ignore */ }
		}
		while (clients.length > 0) await clients.pop().quit().catch(() => {});
	});

	afterAll(async () => {
		if (client && typeof client.quit === 'function') await client.quit().catch(() => {});
	});

	function track(c) {
		coordinators.push(c);
		return c;
	}

	// Redis deadlines live on the backend clock, which can lag the host under
	// VM contention. Observe the actual key on its owning node; never renew it.
	async function waitForExpiry(key) {
		let ttl;
		await waitFor(async () => {
			ttl = await client.redis.pttl(client.key(key));
			if (ttl === -1) throw new Error('Expected an expiring smooth key: ' + key);
			return ttl === -2;
		}, 10_000).catch(error => {
			throw new Error('Smooth key did not expire: ' + key + ', last PTTL=' + ttl, { cause: error });
		});
	}

	function recorder(c, observeBroadcast) {
		const commands = [];
		const syncs = [];
		const warmups = new Set();
		const syncReplies = [];
		const broadcasts = [];
		const acks = [];
		const leaves = [];
		const shoots = [];
		c.onMessage({
			onCommand: (wireTopic, identity, originInstance, batch) => commands.push({ wireTopic, identity, originInstance, batch }),
			onShoot: (wireTopic, identity, originInstance, payload) => shoots.push({ wireTopic, identity, originInstance, payload }),
			onSync: (wireTopic, identity, originInstance, corr) => {
				if (wireTopic === '__smooth:warmup') warmups.add(originInstance);
				else syncs.push({ wireTopic, identity, originInstance, corr });
			},
			onSyncReply: (wireTopic, corr, payload, epoch) => syncReplies.push({ wireTopic, corr, payload, epoch }),
			onBroadcast: (wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch) => {
				const frame = { wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch };
				broadcasts.push(frame);
				observeBroadcast?.(frame);
			},
			onAck: (wireTopic, identity, payload, epoch) => acks.push({ wireTopic, identity, payload, epoch }),
			onLeave: (wireTopic, identity, originInstance) => leaves.push({ wireTopic, identity, originInstance })
		});
		return { commands, syncs, syncReplies, broadcasts, acks, leaves, shoots, warmups };
	}

	/** Force both subscribers to attach before the first asserted publish. */
	async function warmup(a, b, ra, rb) {
		await waitFor(() => {
			if (ra.warmups.has(b.instanceId) && rb.warmups.has(a.instanceId)) return true;
			a.requestSync('__smooth:warmup', 'w', a.instanceId, 'w');
			b.requestSync('__smooth:warmup', 'w', b.instanceId, 'w');
			return false;
		});
	}

	it.runIf(!shardedPubsub)('refuses ownership when the server cannot subscribe to a sharded room', async () => {
		const room = '__smooth:unsupported-shard';
		for (const shardedRooms of ['receive', 'publish']) {
			const coordinator = track(createSmoothCluster(client, { roomTopics: [room], shardedRooms }));
			coordinator.onMessage({});
			await expect(coordinator.acquireOwner(room)).rejects.toThrow(/unknown command .*ssubscribe/i);
			expect(await coordinator.currentOwner(room)).toBeNull();
		}
	});

	it.each(shardedPubsub ? [undefined, 'publish'] : [undefined])('bounds the commands and shots of a flooding player and no other traffic with shard mode %s', async (shardedRooms) => {
		const room = '__smooth:flood';
		const options = { roomTopics: [room], shardedRooms };
		const owner = track(createSmoothCluster(client, options));
		const edge = track(createSmoothCluster(client, options));
		const seen = recorder(owner);
		recorder(edge);
		await waitFor(() => {
			if (seen.syncs.length > 0) return true;
			edge.requestSync(room, 'p1', edge.instanceId, 'start');
			return false;
		});
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			for (let id = 1; id <= 1500; id++) edge.relayCommand(room, 'flooder', edge.instanceId, [{ id }]);
			for (let id = 1; id <= 10; id++) edge.relayCommand(room, 'player', edge.instanceId, [{ id }]);
			for (let id = 1; id <= 2000; id++) edge.relayShoot(room, 'flooder', edge.instanceId, { cmd: id, reach: 0, rewindAge: 0 });
			for (let id = 1; id <= 10; id++) edge.relayShoot(room, 'player', edge.instanceId, { cmd: id, reach: 0, rewindAge: 0 });
			edge.relayLeave(room, 'flooder', edge.instanceId);
			await waitFor(() => seen.leaves.length === 1);
			const shots = (player) => seen.shoots.filter((frame) => frame.identity === player).map((frame) => frame.payload.cmd);
			const ids = (player) => seen.commands.filter((frame) => frame.identity === player).map((frame) => frame.batch[0].id);
			const flooded = ids('flooder');
			// On a slow machine the burst can reach into the next window.
			expect(flooded.length).toBeLessThan(1500);
			expect(flooded.slice(0, 256)).toEqual(Array.from({ length: 256 }, (_, i) => i + 1));
			expect(flooded).toEqual(flooded.toSorted((x, y) => x - y));
			expect(ids('player')).toEqual(Array.from({ length: 10 }, (_, i) => i + 1));
			expect(shots('flooder').length).toBeLessThan(2000);
			expect(shots('flooder').slice(0, 256)).toEqual(Array.from({ length: 256 }, (_, i) => i + 1));
			expect(shots('player')).toEqual(Array.from({ length: 10 }, (_, i) => i + 1));
			registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_COMMANDS_DROPPED);
			registeredRecord(warn.mock.calls[1][0], EXTENSIONS_ERROR_IDS.SMOOTH_SHOTS_DROPPED);
		} finally {
			warn.mockRestore();
		}
	});

	it.each(shardedPubsub ? [undefined, 'publish'] : [undefined])('routes room and inbox frames in fence order with shard mode %s', async (shardedRooms) => {
		const room = '__smooth:routed';
		const a = track(createSmoothCluster(client, { roomTopics: [room], shardedRooms }));
		const b = track(createSmoothCluster(client, { roomTopics: [room], shardedRooms: shardedRooms && 'receive' }));
		const rawFrames = [];
		const observingClient = {
			...client,
			duplicate(options) {
				const sub = client.duplicate(options);
				for (const event of ['message', 'smessage']) sub.on(event, (_ch, raw) => rawFrames.push(JSON.parse(raw)));
				return sub;
			}
		};
		const other = track(createSmoothCluster(observingClient, { roomTopics: ['__smooth:other'], shardedRooms }));
		const passive = track(createSmoothCluster(client));
		const frames = [];
		const unrelated = recorder(other);
		const passiveEvents = recorder(passive);
		const owner = recorder(a);
		b.onMessage({
			onSync: () => frames.push('ready'),
			onBroadcast: (_topic, _event, _data, _exclude, seq) => frames.push(seq),
			onAck: () => frames.push('ack')
		});
		await waitFor(() => {
			a.requestSync(room, 'first', a.instanceId, 'open');
			b.requestSync(room, 'second', b.instanceId, 'open');
			return owner.syncs.length && frames.length;
		}, 6000);
		expect(await other.acquireOwner(room)).toBeNull();
		const { epoch } = await a.acquireOwner(room);
		a.relayBroadcast(room, 'update', {}, undefined, 1, epoch);
		a.relayAck(room, 'second', b.instanceId, {}, epoch);
		a.relayBroadcast('__smoothcell:routed#0,0', 'update', {}, undefined, 2, epoch);
		await waitFor(() => frames.includes(2));
		expect(frames.filter(frame => frame !== 'ready')).toEqual([1, 'ack', 2]);
		await waitFor(() => {
			a.requestSync('__smooth:other', 'marker', a.instanceId, 'after');
			return unrelated.syncs.length;
		});
		expect(rawFrames.some(frame => frame.t === room || frame.t === '__smoothcell:routed#0,0')).toBe(false);
		expect(unrelated.broadcasts).toEqual([]);
		expect(unrelated.acks).toEqual([]);
		expect(passiveEvents.acks).toEqual([]);
		if (!shardedRooms) {
			await waitFor(() => passiveEvents.broadcasts.length === 2);
			// A pre-upgrade requester still knows only the global channel.
			const legacy = client.duplicate({ enableReadyCheck: false });
			try {
				const legacyFrames = [];
				legacy.on('message', (_channel, raw) => legacyFrames.push(JSON.parse(raw)));
				await legacy.subscribe(client.key('smooth:events'));
				a.relayAck(room, 'old', '0123456789abcdef', {}, epoch);
				await waitFor(() => legacyFrames.some(frame => frame.to === '0123456789abcdef'));
			} finally { await legacy.quit(); }
		}
	});

	it('forwards a command batch across connections, echo-suppressing the sender', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);

		b.relayCommand('__smooth:room:1', 'player-2', b.instanceId, [{ id: 1 }, { id: 2 }]);
		await waitFor(() => ra.commands.length > 0);
		expect(ra.commands[0]).toEqual({
			wireTopic: '__smooth:room:1', identity: 'player-2', originInstance: b.instanceId, batch: [{ id: 1 }, { id: 2 }]
		});
		expect(rb.commands).toEqual([]); // sender echo-suppressed
	});

	it('round-trips a correlated sync request and a targeted reply carrying the owner epoch', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);
		const { epoch } = await a.acquireOwner('__smooth:room:9');

		// B cold-joins room:9.
		b.requestSync('__smooth:room:9', 'player-2', b.instanceId, 'corr-9');
		await waitFor(() => ra.syncs.length > 0);
		expect(ra.syncs[0]).toMatchObject({ wireTopic: '__smooth:room:9', identity: 'player-2', originInstance: b.instanceId, corr: 'corr-9' });

		// A answers, targeted at B and correlated by corr-9.
		a.sendSyncReply('__smooth:room:9', 'corr-9', b.instanceId, { ack: 3, states: [{ key: 'k', data: { x: 1 } }] }, epoch);
		await waitFor(() => rb.syncReplies.length > 0);
		expect(rb.syncReplies[0]).toEqual({ wireTopic: '__smooth:room:9', corr: 'corr-9', payload: { ack: 3, states: [{ key: 'k', data: { x: 1 } }] }, epoch });
		expect(ra.syncReplies).toEqual([]); // not addressed to A
	});

	it('fans out a broadcast and targets an ack across connections', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);
		const { epoch } = await a.acquireOwner('__smooth:room:1');

		a.relayBroadcast('__smooth:room:1', 'update', { key: 'k', data: { hp: 50 } }, 'player-1', 7, epoch);
		await waitFor(() => rb.broadcasts.length > 0);
		expect(rb.broadcasts[0]).toEqual({ wireTopic: '__smooth:room:1', event: 'update', data: { key: 'k', data: { hp: 50 } }, excludeIdentity: 'player-1', seq: 7, ownerInstance: a.instanceId, epoch });

		a.relayAck('__smooth:room:1', 'player-2', b.instanceId, { ack: 7 }, epoch);
		await waitFor(() => rb.acks.length > 0);
		expect(rb.acks[0]).toEqual({ wireTopic: '__smooth:room:1', identity: 'player-2', payload: { ack: 7 }, epoch });
		expect(ra.acks).toEqual([]); // not addressed to A
	});

	it('grants the per-topic ownership lease to exactly one instance and keeps the holder\'s epoch', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		// Compare absolute deadlines on the owning primary. A separate PTTL
		// read can arrive well over 100 ms after the renewal on a busy host.
		const sample = async () => {
			const [now, lease, epoch] = await client.redis.eval(`
				local t = redis.call('TIME')
				return {t[1] * 1000 + math.floor(t[2] / 1000), redis.call('PTTL', KEYS[1]), redis.call('PTTL', KEYS[2])}
			`, 2, client.key('smooth:lease:{__smooth:room:lease}'), client.key('smooth:epoch:{__smooth:room:lease}'));
			expect(lease).toBeGreaterThan(0);
			// Both expiry commands run in the same script. Network latency
			// subtracts the same time from the two TTLs.
			expect(Math.abs(epoch - lease - (86400000 - 10000))).toBeLessThanOrEqual(1);
			return { now, expires: now + lease };
		};
		const grant = await a.acquireOwner('__smooth:room:lease');
		expect(grant).toEqual({ epoch: expect.stringMatching(/^[1-9][0-9]*$/), leaseMs: 9800 });
		const initial = await sample();
		expect(await b.acquireOwner('__smooth:room:lease')).toBeNull();           // a owns it
		await wait(50);
		const again = await a.acquireOwner('__smooth:room:lease');                // the holder keeps its tenure
		expect(again.epoch).toBe(grant.epoch);
		expect(again.leaseMs).toBeLessThan(grant.leaseMs);                       // and the lease was not extended
		const before = await sample();
		expect(Math.abs(before.expires - initial.expires)).toBeLessThanOrEqual(1);
		expect(await a.renewOwner('__smooth:room:lease', grant.epoch)).toEqual(grant);
		const after = await sample();
		expect(after.expires).toBeGreaterThanOrEqual(before.now + 10000 - 1);
		expect(after.expires).toBeLessThanOrEqual(after.now + 10000 + 1);
		expect(await b.renewOwner('__smooth:room:lease', grant.epoch)).toBeNull(); // contender cannot
		expect(await b.currentOwner('__smooth:room:lease')).toBe(a.instanceId);
		const ttl = await client.redis.pttl(client.key('smooth:epoch:{__smooth:room:lease}'));
		expect(ttl).toBeGreaterThan(23 * 60 * 60 * 1000);
		expect(ttl).toBeLessThanOrEqual(24 * 60 * 60 * 1000);
	});

	it('lets a sibling take over after release with a greater epoch, and ignores a late release', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const first = await a.acquireOwner('__smooth:room:rel');
		expect(await a.releaseOwner('__smooth:room:rel', first.epoch)).toBe(true);
		const second = await b.acquireOwner('__smooth:room:rel'); // free immediately after release
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(await a.releaseOwner('__smooth:room:rel', first.epoch)).toBe(false);
		expect(await b.currentOwner('__smooth:room:rel')).toBe(b.instanceId);
	});

	it('lets a different instance acquire with a greater epoch after the owner goes quiet and the lease expires', async () => {
		const a = track(createSmoothCluster(client, { leaseMs: 300 }));
		const b = track(createSmoothCluster(client, { leaseMs: 300 }));
		const first = await a.acquireOwner('__smooth:room:ttl');
		expect(await b.acquireOwner('__smooth:room:ttl')).toBeNull();
		// Let A's lease lapse without renewal; B can then take over with a fresh authority.
		await waitForExpiry('smooth:lease:{__smooth:room:ttl}');
		expect(await a.renewOwner('__smooth:room:ttl', first.epoch)).toBeNull(); // an expired lease is not recreated
		const second = await b.acquireOwner('__smooth:room:ttl');
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
	});

	it('mints a greater epoch from the server clock after the lease and counter are lost', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const T = '__smooth:room:restart';
		const first = await a.acquireOwner(T);
		// A restart without persistence (or a failover that drops recent writes)
		// loses both keys while A's tenure is nominally live.
		await client.redis.del(client.key('smooth:lease:{' + T + '}'));
		await client.redis.del(client.key('smooth:epoch:{' + T + '}'));
		await wait(2);
		const second = await b.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
	});

	it('drops a replaced owner\'s late broadcast, ack and sync reply, and delivers its successor\'s', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);
		const T = '__smooth:room:fence';
		const first = await a.acquireOwner(T);
		await a.releaseOwner(T, first.epoch);
		const second = await b.acquireOwner(T);

		a.relayBroadcast(T, 'update', { key: 'k', data: 'stale' }, undefined, 5, first.epoch);
		a.relayAck(T, 'p', b.instanceId, { id: 1 }, first.epoch);
		a.sendSyncReply(T, 'corr', b.instanceId, { ack: 0, states: [] }, first.epoch);
		b.relayBroadcast(T, 'update', { key: 'k', data: 'fresh' }, undefined, 0, second.epoch);
		await waitFor(() => ra.broadcasts.length > 0);
		// A marker from A's live connection after the stale frames proves they had their chance.
		a.relayCommand(T, 'marker', a.instanceId, [{ id: 1 }]);
		await waitFor(() => rb.commands.length > 0);
		expect(rb.broadcasts).toEqual([]);
		expect(rb.acks).toEqual([]);
		expect(rb.syncReplies).toEqual([]);
		expect(ra.broadcasts.map((f) => [f.data.data, f.epoch])).toEqual([['fresh', second.epoch]]);
	});

	it('drops a fenced write that waited in the offline queue while another instance took over', async () => {
		// createRedisClient turns offline buffering off after the first ready; a
		// raw ioredis client (every Cluster client) keeps it on. Model that.
		const offline = createBackendClient({ keyPrefix: PREFIX, options: { retryStrategy: () => 800, clusterRetryStrategy: () => 800 } });
		clients.push(offline);
		await offline.redis.ping();
		offline.redis.options.enableOfflineQueue = true;
		// Record the reply of every fenced publish script A sends for T: 1
		// published, 0 refused by the lease check. ioredis sends EVAL the first
		// time and EVALSHA after; the publish script is the one carrying the
		// relay channel.
		const T = '__smooth:room:offline';
		const leaseKey = offline.key('smooth:lease:{' + T + '}');
		const relayChannel = offline.key('smooth:events');
		// A command resent after a reconnect passes through again (renamed to
		// EVAL), so each command object is recorded once.
		const fencedReplies = [];
		const seen = new WeakSet();
		const sendCommand = offline.redis.sendCommand.bind(offline.redis);
		offline.redis.sendCommand = (command, ...rest) => {
			const sent = sendCommand(command, ...rest);
			const args = command.args.map(String);
			if (!seen.has(command) && (command.name === 'eval' || command.name === 'evalsha') && args.includes(leaseKey) && args.includes(relayChannel)) {
				seen.add(command);
				command.promise.then((reply) => fencedReplies.push(reply), (error) => fencedReplies.push(error));
			}
			return sent;
		};
		const a = track(createSmoothCluster(offline, { leaseMs: 10_000 }));
		const b = track(createSmoothCluster(client, { leaseMs: 10_000 }));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);
		const first = await a.acquireOwner(T);

		// Control: while the tenure is live a fenced frame is published.
		a.relayBroadcast(T, 'update', { key: 'k', data: 'live' }, undefined, 0, first.epoch);
		await waitFor(() => rb.broadcasts.length === 1 && fencedReplies.length === 1);
		expect(fencedReplies).toEqual([1]);

		// A loses its command connection while its tenure is live and queues output.
		const reconnect = Promise.withResolvers();
		const connect = offline.redis.connect.bind(offline.redis);
		offline.redis.connect = async (...args) => { await reconnect.promise; return connect(...args); };
		try {
			offline.redis.disconnect(true);
			a.relayBroadcast(T, 'update', { key: 'k', data: 'queued' }, undefined, 1, first.epoch);
			await waitFor(() => offline.redis.offlineQueue.length > 0);

			// Expire the original lease on its server after the write is queued.
			expect(await client.redis.pexpire(leaseKey, 1)).toBe(1);
			await waitForExpiry('smooth:lease:{' + T + '}');
			const second = await b.acquireOwner(T);
			expect(second).not.toBeNull();
			expect(second.epoch).not.toBe(first.epoch);
		} finally {
			offline.redis.connect = connect;
			reconnect.resolve();
		}

		// A reconnects and its queued script runs: Redis refuses it at execution.
		await waitFor(() => fencedReplies.length === 2, 10_000);
		expect(fencedReplies[1]).toBe(0);
		await wait(100);
		expect(rb.broadcasts.map((f) => f.data.data)).toEqual(['live']);
	});

	it('continues a named live tenure and fences it after the same instance starts a new one', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const ra = recorder(a);
		const rb = recorder(b);
		await warmup(a, b, ra, rb);
		const T = '__smooth:room:self';
		const first = await a.acquireOwner(T, null);
		const continued = await a.acquireOwner(T, first.epoch);
		expect(continued.epoch).toBe(first.epoch);
		expect(continued.leaseMs).toBeLessThanOrEqual(first.leaseMs);
		expect(await b.acquireOwner(T, first.epoch)).toBeNull();
		const second = await a.acquireOwner(T, null);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
		expect(await a.releaseOwner(T, first.epoch)).toBe(false);
		a.relayBroadcast(T, 'update', { key: 'k', data: 'old' }, undefined, 9, first.epoch);
		a.relayBroadcast(T, 'update', { key: 'k', data: 'new' }, undefined, 0, second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'new' }], second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'old' }], first.epoch);
		await waitFor(() => rb.broadcasts.length > 0);
		await wait(100);
		expect(rb.broadcasts.map((f) => f.data.data)).toEqual(['new']);
		expect(await b.readSnapshot(T)).toEqual([{ key: 'p', state: 'new' }]);
	});

	it('fences cell frames on the base lease and keeps a large burst in order on the wire', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const base = '__smooth:arena';
		const started = Promise.withResolvers(), finished = Promise.withResolvers();
		const ra = recorder(a);
		const rb = recorder(b, frame => {
			if (frame.wireTopic !== base || frame.ownerInstance !== a.instanceId) return;
			if (frame.event === 'start') started.resolve();
			if (frame.event === 'finish') finished.resolve();
		});
		await warmup(a, b, ra, rb);
		const { epoch } = await a.acquireOwner(base);
		// Global sync requests and the lease-keyed publish can run on different
		// masters. Observe this tenure on B before submitting its ordered burst.
		a.relayBroadcast(base, 'start', null, undefined, 0, epoch);
		await started.promise;
		const expected = [];
		for (let seq = 0; seq < 400; seq++) {
			const topic = seq % 3 === 0 ? base : '__smoothcell:arena#' + (seq % 5) + ',' + (seq % 7);
			expected.push({ wireTopic: topic, event: 'update', seq: seq + 1, data: { seq } });
			a.relayBroadcast(topic, 'update', { seq }, undefined, seq + 1, epoch);
		}
		a.relayBroadcast(base, 'finish', null, undefined, 401, epoch);
		await finished.promise;
		expect(rb.broadcasts.every(frame => frame.ownerInstance === a.instanceId && frame.epoch === epoch)).toBe(true);
		expect(rb.broadcasts.map(frame => frame.seq)).toEqual(Array.from({ length: 402 }, (_, i) => i));
		expect(rb.broadcasts.slice(1, -1)).toMatchObject(expected);
		expect(await b.acquireOwner('__smoothcell:arena#1,1')).toBeNull();
	});

	/**
	 * A minimal model of a realtime smooth instance around a coordinator: it owns
	 * a set of topics under the epoch it was granted, applies forwarded commands
	 * to a tiny authority with the same drop-stale guard the realtime layer uses,
	 * relays the resulting update + event + ack, and on the receive side keeps one
	 * watermark per topic: a lower epoch is dropped, a higher one resets the seq.
	 * Enough to prove the end-to-end correctness invariants (apply-once,
	 * drop-stale, fire-once, clean handoff) over a REAL Redis - without importing
	 * the realtime singleton (which cannot run two instances in one process).
	 */
	function instance(topic, opts) {
		const sm = track(createSmoothCluster(client, opts));
		const owned = new Map();     // topic -> epoch
		const authority = new Map(); // topic -> Map(identity -> { state, lastAckedId })
		const seqByTopic = new Map();
		const seen = new Map();      // topic -> { epoch, seq } receive watermark
		const firedEvents = [];      // { topic, key } events actually delivered here
		const appliedUpdates = [];   // { topic, key, state } updates applied here
		const syncReplies = new Set();
		const auth = (t) => { let m = authority.get(t); if (!m) { m = new Map(); authority.set(t, m); } return m; };
		const nextSeq = (t) => { const s = seqByTopic.get(t) || 0; seqByTopic.set(t, s + 1); return s; };
		sm.onMessage({
			onCommand: (t, identity, origin, batch) => {
				const epoch = owned.get(t);
				if (epoch === undefined) return;       // only the owner applies
				const m = auth(t);
				let e = m.get(identity);
				if (!e) { e = { state: 0, lastAckedId: 0 }; m.set(identity, e); }
				const fresh = batch.filter((c) => c.id > e.lastAckedId);
				if (fresh.length === 0) return;        // drop-stale: nothing fresh, no relay
				for (const c of fresh) { e.state += c.delta; e.lastAckedId = c.id; }
				sm.relayBroadcast(t, 'update', { key: identity, data: e.state }, undefined, nextSeq(t), epoch);
				sm.relayBroadcast(t, 'event', { type: 'tick', key: identity + ':' + e.lastAckedId }, undefined, nextSeq(t), epoch);
				sm.relayAck(t, identity, origin, { id: e.lastAckedId, state: e.state }, epoch);
			},
			onSync: (t, identity, origin, corr) => {
				const epoch = owned.get(t);
				if (epoch === undefined) return;
				const m = auth(t);
				if (!m.has(identity)) m.set(identity, { state: 0, lastAckedId: 0 });
				sm.sendSyncReply(t, corr, origin, { ack: m.get(identity).lastAckedId, states: [...m].map(([k, v]) => ({ key: k, state: v.state })) }, epoch);
			},
			onSyncReply: (t, corr) => { if (t === topic) syncReplies.add(corr); },
			onBroadcast: (t, event, data, _exclude, seq, _owner, epoch) => {
				if (t !== topic) return;
				let w = seen.get(t);
				const order = w ? epochOrder(epoch, w.epoch) : 1;
				if (order < 0) return;                 // a replaced tenure
				if (order > 0) { w = { epoch, seq: -1 }; seen.set(t, w); }
				if (seq <= w.seq) return;              // repeated or regressing within the tenure
				w.seq = seq;
				if (event === 'event') firedEvents.push({ topic: t, key: data.key });
				else if (event === 'update') appliedUpdates.push({ topic: t, key: data.key, state: data.data });
			},
			onAck: () => {},
			onLeave: () => {}
		});
		return {
			sm, firedEvents, appliedUpdates, syncReplies,
			async acquire(t) {
				const grant = await sm.acquireOwner(t);
				if (grant === null) return false;
				if (owned.get(t) !== grant.epoch) { authority.delete(t); seqByTopic.delete(t); }
				owned.set(t, grant.epoch);
				return true;
			},
			async release(t) { const epoch = owned.get(t); owned.delete(t); return sm.releaseOwner(t, epoch); },
			forward(t, identity, batch) { sm.relayCommand(t, identity, sm.instanceId, batch); },
			authState: (t, identity) => { const m = authority.get(t); const e = m && m.get(identity); return e ? e.state : undefined; }
		};
	}

	it('end-to-end: forwarded commands apply once, broadcasts dedup, and ownership hands off cleanly', async () => {
		const T = '__smooth:e2e:1';
		const a = instance(T);
		const b = instance(T);

		// A owns T; B is a non-owner holding a local client 'p'.
		expect(await a.acquire(T)).toBe(true);
		expect(await b.acquire(T)).toBe(false);

		// A correlated sync proves both subscribers are attached and the owner
		// can send on this topic's fenced relay. Retries produce only sync
		// replies, so a late reply cannot reach the update or event assertions.
		const corr = 'ready';
		await waitFor(() => {
			if (b.syncReplies.has(corr)) return true;
			b.sm.requestSync(T, 'p', b.sm.instanceId, corr);
			return false;
		});

		// B forwards two commands for 'p' -> A (owner) applies each once and relays
		// the authoritative update + event back; B receives them deduped.
		b.forward(T, 'p', [{ id: 1, delta: 5 }]);
		b.forward(T, 'p', [{ id: 2, delta: 3 }]);
		// Two round-trips (each forward -> A applies -> broadcast -> B); a slightly
		// higher ceiling than the default absorbs a rare cluster delivery spike under
		// full-suite connection load.
		await waitFor(() => b.appliedUpdates.length >= 2 && b.firedEvents.length >= 2, 4000);
		expect(a.authState(T, 'p')).toBe(8);
		expect(b.appliedUpdates).toEqual([
			{ topic: T, key: 'p', state: 5 },
			{ topic: T, key: 'p', state: 8 }
		]);

		// Redelivery of an already-acked command is dropped (drop-stale): no extra
		// update reaches B and the authoritative state is unchanged.
		const updatesBefore = b.appliedUpdates.length;
		b.forward(T, 'p', [{ id: 1, delta: 999 }]);
		await wait(200);
		expect(b.appliedUpdates.length).toBe(updatesBefore);
		expect(a.authState(T, 'p')).toBe(8);

		// Every one-shot event fired exactly once (no double-fire): keys are unique.
		const keys = b.firedEvents.map((e) => e.key);
		expect(new Set(keys).size).toBe(keys.length);
		expect(keys).toEqual(['p:1', 'p:2']);

		// Handoff: A releases ownership; B acquires a fresh authority under a
		// greater epoch and becomes the owner. A (now a non-owner) forwards a
		// command for a NEW client 'q', which B applies once in its fresh authority
		// - the old 'p' entity is not carried over (reset-on-handoff) and nothing
		// double-applies across the transition.
		await a.release(T);
		expect(await b.acquire(T)).toBe(true);
		a.forward(T, 'q', [{ id: 1, delta: 4 }]);
		await waitFor(() => a.appliedUpdates.some((u) => u.key === 'q'));
		expect(b.authState(T, 'q')).toBe(4);
		expect(a.appliedUpdates.filter((u) => u.key === 'q').map((u) => u.state)).toEqual([4]);
	});

	it('persists a topic snapshot one connection can read after the live owner wrote it', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const T = '__smooth:snap:1';
		const catalog = [
			{ key: 'p1', state: { x: 3, y: 7 } },
			{ key: 'p2', state: { x: -1, y: 0 } }
		];
		const { epoch } = await a.acquireOwner(T);
		await a.writeSnapshot(T, catalog, epoch);
		expect(await b.readSnapshot(T)).toEqual(catalog); // a different connection reads it
		expect(await b.readSnapshot('__smooth:snap:absent')).toBeNull();
	});

	it('keeps a replaced owner from overwriting its successor\'s snapshot', async () => {
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(client));
		const T = '__smooth:snap:fence';
		const first = await a.acquireOwner(T);
		await a.releaseOwner(T, first.epoch);
		const second = await b.acquireOwner(T);
		await b.writeSnapshot(T, [{ key: 'p', state: 'fresh' }], second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'stale' }], first.epoch);
		expect(await a.readSnapshot(T)).toEqual([{ key: 'p', state: 'fresh' }]);
	});

	it('expires a snapshot after snapshotTtlMs (real PX, not testable on the mock)', async () => {
		const a = track(createSmoothCluster(client, { snapshotTtlMs: 300 }));
		const T = '__smooth:snap:ttl';
		const { epoch } = await a.acquireOwner(T);
		await a.writeSnapshot(T, [{ key: 'p', state: { v: 1 } }], epoch);
		expect(await a.readSnapshot(T)).toEqual([{ key: 'p', state: { v: 1 } }]); // present now
		await waitForExpiry('smooth:snap:{' + T + '}');
		expect(await a.readSnapshot(T)).toBeNull(); // self-expired
	});

	it('warm handoff: a fresh owner recovers the previous owner snapshot across a TTL lapse', async () => {
		const a = track(createSmoothCluster(client, { leaseMs: 300, snapshotTtlMs: 60_000 }));
		const b = track(createSmoothCluster(client, { leaseMs: 300, snapshotTtlMs: 60_000 }));
		const T = '__smooth:snap:handoff';
		const catalog = [{ key: 'p1', state: { x: 9 } }, { key: 'p2', state: { x: 4 } }];

		// Snapshot expiry has its own test. Keep this snapshot alive throughout
		// the bounded ownership poll, including host stalls or backend clock catch-up.
		// A owns the topic and persists its catalog without renewing the lease.
		const { epoch } = await a.acquireOwner(T);
		await a.writeSnapshot(T, catalog, epoch);

		// A goes quiet; its lease lapses and B takes over with a fresh authority.
		await waitForExpiry('smooth:lease:{' + T + '}');
		expect(await b.acquireOwner(T)).not.toBeNull();

		// The fresh owner recovers the previous owner's state instead of starting empty.
		expect(await b.readSnapshot(T)).toEqual(catalog);
	});

	it('logs EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED within 1 s on both servers when visitors join a board outside roomTopics', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const clientB = createBackendClient({ keyPrefix: PREFIX });
			clients.push(clientB);
			const listed = '__smooth:shape:r1';
			const unlisted = '__smooth:shape:r2';
			const a = track(createSmoothCluster(client, { roomTopics: [listed] }));
			const b = track(createSmoothCluster(clientB, { roomTopics: [listed] }));
			const ra = recorder(a);
			const rb = recorder(b);

			// Listed board r1 works across both servers without emitting the unlisted warning.
			await waitFor(() => {
				a.requestSync(listed, 'v1', a.instanceId, 'r1-open');
				b.requestSync(listed, 'v2', b.instanceId, 'r1-open');
				return ra.syncs.length > 0 && rb.syncs.length > 0;
			}, 6000);
			const { epoch } = await a.acquireOwner(listed);
			a.relayBroadcast(listed, 'update', { n: 30 }, undefined, 1, epoch);
			await waitFor(() => rb.broadcasts.some((f) => f.wireTopic === listed && f.seq === 1));
			expect(warn.mock.calls.filter(([line]) => typeof line === 'string' && line.includes('redis.smooth.room.unlisted'))).toHaveLength(0);

			// Visitors join unlisted board r2 on both servers: acquireOwner returns null silently,
			// and each server's requestSync logs the warning within 1 s without the topic name.
			const started = Date.now();
			expect(await a.acquireOwner(unlisted)).toBeNull();
			expect(await b.acquireOwner(unlisted)).toBeNull();
			expect(warn.mock.calls.filter(([line]) => typeof line === 'string' && line.includes('redis.smooth.room.unlisted'))).toHaveLength(0);

			a.requestSync(unlisted, 'visitor-a', a.instanceId, 'r2-join-a');
			b.requestSync(unlisted, 'visitor-b', b.instanceId, 'r2-join-b');
			const elapsedMs = Date.now() - started;
			expect(elapsedMs).toBeLessThan(1000);

			const unlistedLines = warn.mock.calls
				.map(([line]) => line)
				.filter((line) => typeof line === 'string' && line.includes('redis.smooth.room.unlisted'));
			expect(unlistedLines).toHaveLength(2);
			for (const line of unlistedLines) {
				expect(line).not.toContain('shape:r2');
				const record = registeredRecord(line, EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED);
				expect(record.attributes).toEqual({ requests: 1 });
			}
		} finally {
			warn.mockRestore();
		}
	});

	async function killSubscribers(adminClient, predicate) {
		const nodes = typeof adminClient.redis.nodes === 'function'
			? adminClient.redis.nodes('all')
			: [adminClient.redis];
		// All lists come first: a killed connection moves to another node, where
		// it must not be killed a second time.
		const lists = await Promise.all(nodes.map((node) => node.client('LIST')));
		const kills = lists.flatMap((list, i) => String(list).split('\n').flatMap((line) => {
			const count = (name) => Number(new RegExp('\\b' + name + '=(\\d+)').exec(line)?.[1] ?? 0);
			const id = count('id');
			return id && predicate({ sub: count('sub'), psub: count('psub'), ssub: count('ssub') })
				? [nodes[i].client('KILL', 'ID', id)]
				: [];
		}));
		const results = await Promise.allSettled(kills);
		return results.filter((result) => result.status === 'fulfilled').length;
	}

	it('invokes onRelayGap when a subscriber connection is killed and restored, never on initial subscribe', async () => {
		const clientB = createBackendClient({ keyPrefix: PREFIX });
		clients.push(clientB);
		const a = track(createSmoothCluster(client));
		const b = track(createSmoothCluster(clientB));
		let bGaps = 0;
		const ra = recorder(a);
		const bBroadcasts = [];
		b.onMessage({
			onBroadcast: (wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch) => {
				bBroadcasts.push({ wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch });
			},
			onRelayGap: () => { bGaps++; }
		});
		const T = '__smooth:gap:kill';
		await waitFor(() => {
			b.requestSync(T, 'p1', b.instanceId, 'warm');
			return ra.syncs.length > 0;
		}, 6000);
		const { epoch } = await a.acquireOwner(T);
		a.relayBroadcast(T, 'update', { x: 20 }, undefined, 1, epoch);
		await waitFor(() => bBroadcasts.some((f) => f.seq === 1), 6000);
		expect(bGaps).toBe(0);

		const killed = await killSubscribers(client, ({ sub, psub }) => sub > 0 || psub > 0);
		expect(killed).toBeGreaterThan(0);

		await waitFor(() => bGaps > 0, 8000);
		// Live delivery resumes after the subscriber restores.
		a.relayBroadcast(T, 'update', { x: 35 }, undefined, 2, epoch);
		await waitFor(() => bBroadcasts.some((f) => f.seq === 2), 6000);
		expect(bGaps).toBe(1);
	});

	it('invokes onRelayGap once when a subscriber reopens after a failed subscribe', async () => {
		const clientB = createBackendClient({ keyPrefix: PREFIX });
		clients.push(clientB);
		let failFirst = true;
		const origDuplicate = clientB.duplicate.bind(clientB);
		clientB.duplicate = (...args) => {
			const dup = origDuplicate(...args);
			if (failFirst) {
				failFirst = false;
				queueMicrotask(() => dup.disconnect());
			}
			return dup;
		};
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			const a = track(createSmoothCluster(client));
			const b = track(createSmoothCluster(clientB));
			const ra = recorder(a);
			const bBroadcasts = [];
			let bGaps = 0;
			const T = '__smooth:gap:reopen';
			b.onMessage({
				onBroadcast: (_t, _e, data, _x, seq) => bBroadcasts.push({ data, seq }),
				onRelayGap: () => { bGaps++; }
			});
			await waitFor(() => errSpy.mock.calls.length > 0, 4000);
			expect(bGaps).toBe(0);

			// Next relay reopens the subscriber cleanly and fires onRelayGap once.
			await waitFor(() => {
				b.requestSync(T, 'p1', b.instanceId, 'reopen');
				return bGaps === 1 && ra.syncs.length > 0;
			}, 6000);
			const { epoch } = await a.acquireOwner(T);
			a.relayBroadcast(T, 'update', { x: 42 }, undefined, 1, epoch);
			await waitFor(() => bBroadcasts.some((f) => f.seq === 1), 6000);
			expect(bGaps).toBe(1);
		} finally {
			errSpy.mockRestore();
		}
	});

	it.skipIf(!shardedPubsub)('invokes onRelayGap when a shardedRooms publish subscriber connection is killed and restored', async () => {
		const clientB = createBackendClient({ keyPrefix: PREFIX });
		clients.push(clientB);
		const T = '__smooth:gap:sharded';
		const a = track(createSmoothCluster(client, { roomTopics: [T], shardedRooms: 'publish' }));
		const b = track(createSmoothCluster(clientB, { roomTopics: [T], shardedRooms: 'publish' }));
		let bGaps = 0;
		const ra = recorder(a);
		const bBroadcasts = [];
		b.onMessage({
			onBroadcast: (wireTopic, _e, data, _x, seq) => bBroadcasts.push({ wireTopic, data, seq }),
			onRelayGap: () => { bGaps++; }
		});
		await waitFor(() => {
			b.requestSync(T, 'p1', b.instanceId, 'shard-warm');
			return ra.syncs.length > 0;
		}, 6000);
		const { epoch } = await a.acquireOwner(T);
		a.relayBroadcast(T, 'update', { x: 10 }, undefined, 1, epoch);
		await waitFor(() => bBroadcasts.some((f) => f.seq === 1), 6000);
		expect(bGaps).toBe(0);

		// On Redis Cluster the shard subscriptions have connections of their own.
		const killed = await killSubscribers(client, ({ ssub }) => ssub > 0);
		expect(killed).toBeGreaterThan(0);

		await waitFor(() => bGaps > 0, 10000);
		a.relayBroadcast(T, 'update', { x: 99 }, undefined, 2, epoch);
		await waitFor(() => bBroadcasts.some((f) => f.seq === 2), 8000);
		expect(bGaps).toBe(1);
	});
});
