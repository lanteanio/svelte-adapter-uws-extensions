// Runs one module with application callbacks that are async and reject. Under
// --unhandled-rejections=strict the process dies on the first rejection the
// module leaves unhandled. Prints the callbacks that ran.
import { setTimeout as delay } from 'node:timers/promises';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { commitForms } from '../helpers/commit-forms.js';
import { walkPlatform } from '../helpers/walk-platform.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { TEST_PLATFORM_CONTRACT as platformContract } from 'svelte-adapter-uws/platform-contract';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';

const ran = new Set();
const reported = new Set();
setOperationalEventSink((record) => reported.add(record.event));

// The type of a `=> void` option accepts an async function.
const rejecting = (name) => async () => {
	ran.add(name);
	throw new Error(name + ' failed');
};
const all = (...names) => Object.fromEntries(names.map((name) => [name, rejecting(name)]));
const refused = (promise) => promise.then(() => { throw new Error('expected a refusal'); }, () => {});

async function until(condition) {
	for (const end = Date.now() + 5000; !condition();) {
		if (Date.now() > end) throw new Error('timed out, ran: ' + [...ran]);
		await delay(5);
	}
}

/** A client whose Redis clock is `skew.ms` behind this process, or fails. */
function skewedClient(skew) {
	const client = mockRedisClient('skew:');
	client.redis.time = async () => {
		if (skew.ms === null) throw new Error('TIME failed');
		const at = Date.now() - skew.ms;
		return [String(Math.floor(at / 1000)), String((at % 1000) * 1000)];
	};
	return client;
}

const cases = {
	async clock() {
		const { createClusterClock } = await import('../../src/redis/clock.js');
		const skew = { ms: 200 };
		const clock = createClusterClock(skewedClient(skew), {
			immediate: false, warnMs: 100, tripMs: 500, driftThresholdMs: 100,
			leader: all('isLeader'),
			ntp: { read: async () => { throw new Error('no reply'); } },
			...all('onSample', 'onWarn', 'onTrip', 'onDrift', 'onError')
		});
		await clock.sample();
		skew.ms = 1000;
		await clock.sample();
		clock.stamp();
		await clock.stop();
	},
	async 'clock-skew'() {
		const { createClockSkewSampler } = await import('../../src/redis/clock-skew.js');
		const skew = { ms: 200 };
		const sampler = createClockSkewSampler(skewedClient(skew), {
			immediate: false, warnMs: 100, tripMs: 500, fence: { tripSamples: 1 },
			...all('onSkew', 'onWarn', 'onTrip', 'onFence', 'onError')
		});
		for (skew.ms of [200, 1000, null]) await sampler.sample();
		await sampler.stop();
	},
	async leader() {
		const { createLeader } = await import('../../src/redis/leader.js');
		const client = mockRedisClient('leader:');
		client.redis.get = async () => { throw new Error('GET failed'); };
		client.redis.eval = client.redis.evalsha = async () => { throw new Error('EVAL failed'); };
		let errors = 0;
		const onError = rejecting('onError');
		const leader = createLeader(client, { mapKey: rejecting('mapKey'), onError: () => { errors++; return onError(); } });
		await until(() => errors === 1);
		await leader.currentLeader();
		await until(() => errors === 2);
		await leader.stop();
	},
	async 'topic-broadcast'() {
		const { createTopicBroadcast } = await import('../../src/redis/topic-broadcast.js');
		const serving = createTopicBroadcast(mockRedisClient('serving:'));
		serving.onRequest(rejecting('request handler'));
		await serving.broadcast('room', 'ping', {}, { timeoutMs: 1000 });
		await serving.destroy();
		const client = mockRedisClient('topics:');
		const duplicate = client.duplicate.bind(client);
		client.duplicate = (options) => {
			const connection = duplicate(options);
			connection.subscribe = () => Promise.reject(new Error('NOPERM'));
			return connection;
		};
		const topics = createTopicBroadcast(client, all('onError'));
		topics.onRequest(() => []);
		await until(() => ran.has('onError'));
		await topics.destroy();
	},
	async breaker() {
		const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
		const breaker = createCircuitBreaker({ failureThreshold: 1, ...all('onStateChange') });
		breaker.subscribe(rejecting('subscribe'));
		breaker.failure(new Error('down'));
		breaker.destroy();
		// An observer without guard() is called by the stores directly.
		const { createLeader } = await import('../../src/redis/leader.js');
		const client = mockRedisClient('observed:');
		const leader = createLeader(client, { breaker: { success: rejecting('observer success'), failure: rejecting('observer failure') } });
		await until(() => ran.has('observer success'));
		client.redis.get = async () => { throw new Error('GET failed'); };
		await leader.currentLeader();
		await leader.stop();
	},
	async 'custom breaker'() {
		const { createCircuitBreaker, withBreaker } = await import('../../src/shared/breaker.js');
		// The usual wrapper: forward to a shared breaker, then tell a service.
		const wrap = (name) => {
			const shared = createCircuitBreaker();
			return {
				__proto__: shared,
				guard: (key) => shared.guard(key),
				success: async (key) => { shared.success(key); await rejecting(name)(); },
				failure: async (error, key) => { shared.failure(error, key); await rejecting(name)(); }
			};
		};
		const client = mockRedisClient('breakers:');
		const platform = mockPlatform();
		const load = async (path, factory) => (await import('../../src/' + path + '.js'))[factory];
		const bus = async (path, factory, name) => {
			const created = (await load(path, factory))(client, { platformContract, breaker: wrap(name) });
			await created.activate(platform);
			return created;
		};
		await withBreaker(wrap('withBreaker'), async () => 1);
		await withBreaker({ __proto__: createCircuitBreaker(), guard: rejecting('guard') }, async () => 1);
		(await bus('redis/pubsub', 'createPubSubBus', 'pubsub')).wrap(platform).publish('room', 'ping', {});
		await (await bus('redis/sharded-pubsub', 'createShardedBus', 'sharded')).follow('room');
		(await load('redis/topic-broadcast', 'createTopicBroadcast'))(client, { breaker: wrap('topic-broadcast') }).onRequest(() => []);
		await (await load('redis/presence', 'createPresence'))(client, { key: 'id', breaker: wrap('presence') }).join(mockWs({ id: 'u1' }), 'room', platform);
		await (await load('redis/replay', 'createReplay'))(client, { breaker: wrap('replay') }).publish(platform, 'room', 'ping', {});
		await (await load('postgres/replay', 'createReplay'))(mockPgClient(), { breaker: wrap('pg replay') }).publish(platform, 'room', 'ping', {});
		await (await load('redis/groups', 'createGroup'))(client, 'group', { breaker: wrap('groups') }).join(mockWs({}), platform);
		await (await load('redis/registry', 'createConnectionRegistry'))(client, { identify: () => 'u1', breaker: wrap('registry') }).lookup('u1');
		(await load('redis/cursor', 'createCursor'))(client, { throttle: 0, breaker: wrap('cursor') })
			.update(mockWs({ id: 'u1' }), 'board', { x: 1, y: 1 }, platform);
		await (await load('redis/ratelimit', 'createRateLimit'))(client, { points: 5, interval: 1000, keyBy: () => 'k', breaker: wrap('ratelimit') })
			.consume(mockWs({}));
		await (await load('redis/dead-letter', 'createDeadLetter'))(client, { breaker: wrap('dead-letter') })
			.add({ topic: 'room', event: 'ping', data: {}, error: 'failed', attempts: 1, failedAt: 1 });
		await (await load('redis/lock', 'createDistributedLock'))(client, { breaker: wrap('lock') }).withLock('job', () => {});
		await (await load('redis/idempotency', 'createIdempotencyStore'))(client, { breaker: wrap('idempotency') }).acquire('k');
		await until(() => ran.size === 15 && reported.has('breaker.callback.failed'));
	},
	async pubsub() {
		const { createPubSubBus } = await import('../../src/redis/pubsub.js');
		const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
		const { createDegradationPolicy } = await import('../../src/shared/degradation.js');
		const transitions = async (degradationPolicy) => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const bus = createPubSubBus(mockRedisClient('bus:'), { platformContract, breaker, degradationPolicy, ...all('onDegraded', 'onRecovered') });
			await bus.activate(mockPlatform());
			breaker.failure(new Error('down'));
			breaker.reset();
			await delay(1100);
			await bus.deactivate();
			breaker.destroy();
		};
		await Promise.all([
			transitions(createDegradationPolicy(all('mitigation', 'recovery'))),
			transitions({ onDegraded: rejecting('policy.onDegraded'), onRecovered: rejecting('policy.onRecovered') })
		]);
	},
	async 'sharded-pubsub'() {
		const { createShardedBus } = await import('../../src/redis/sharded-pubsub.js');
		const bus = createShardedBus(mockRedisClient('shards:'), { platformContract, subscribersAggregator: all('subscribersOf'), ...all('shardKey') });
		const platform = mockPlatform();
		await bus.activate(platform);
		bus.wrap(platform).publish('room', 'ping', {});
		bus.subscribers('room');
		await delay(20);
		await bus.deactivate();
	},
	async 'commit receipts'() {
		const { createPubSubBus } = await import('../../src/redis/pubsub.js');
		const { createShardedBus } = await import('../../src/redis/sharded-pubsub.js');
		for (const [bus, create] of [['pubsub', createPubSubBus], ['sharded', createShardedBus]]) {
			const relay = create(mockRedisClient(bus + ':'), { platformContract });
			const platform = mockPlatform();
			await relay.activate(platform);
			for (const publish of Object.values(commitForms(relay.wrap(platform), (form) => ({ onCommit: rejecting(bus + ' ' + form) })))) publish();
			await delay(20);
			await relay.deactivate();
		}
	},
	async presence() {
		const { createPresence } = await import('../../src/redis/presence.js');
		const platform = mockPlatform();
		const refusing = createPresence(mockRedisClient('refusing:'), { key: 'id', ...all('select') });
		await refusing.join(mockWs({ id: 'u1' }), 'room', platform).catch(() => {});
		await refusing.destroy();
		const presence = createPresence(mockRedisClient('presence:'), {
			key: 'id', heartbeat: 10, selfPreservation: { minPopulation: 2, holdMaxMs: 20, onChange: rejecting('onChange') }
		});
		const sockets = [mockWs({ id: 'u1' }), mockWs({ id: 'u2' })];
		for (const ws of sockets) await presence.join(ws, 'room', platform);
		for (const ws of sockets) ws.getBufferedAmount = () => { throw new Error('closed'); };
		await until(() => ran.has('onChange'));
		await until(() => !presence.selfPreservation().active);
		await presence.destroy();
	},
	async cursor() {
		const { createCursor } = await import('../../src/redis/cursor.js');
		const platform = mockPlatform();
		const cursor = createCursor(mockRedisClient('cursor:'), { throttle: 0, topicThrottle: 0, minMove: 1, ...all('select', 'position') });
		cursor.update(mockWs({ id: 'u1' }), 'board', { x: 1, y: 1 }, platform);
		await until(() => ran.size === 2);
		await cursor.destroy();
		const culled = createCursor(mockRedisClient('culled:'), {
			throttle: 0, topicThrottle: 0, viewport: { enabled: true }, position: rejecting('viewport position')
		});
		const viewers = walkPlatform(), viewer = mockWs({ id: 'u2' });
		viewers.addSubscriber(viewer, '__cursor:board');
		culled.viewport(viewer, 'board', { x: 0, y: 0, w: 1, h: 1, zoom: 1 });
		culled.update(mockWs({ id: 'u1' }), 'board', { x: 1, y: 1 }, viewers);
		await until(() => ran.size === 3);
		await culled.destroy();
	},
	async 'publish-rate'() {
		const { createPublishRateAggregator } = await import('../../src/redis/publish-rate.js');
		const rates = createPublishRateAggregator(mockRedisClient('rates:'), { platformContract, topicPublishRatePerSec: 80, ...all('subjects') });
		const platform = mockPlatform();
		platform.pressure = { topPublishers: [{ topic: 'hot', messagesPerSec: 100, bytesPerSec: 1 }] };
		await rates.activate(platform);
		rates.onPublishRate(rejecting('onPublishRate'));
		rates._evaluateCrossingsNow();
		rates.subscribersOf('hot');
		await until(() => reported.has('redis.publish-rate.listener.failed'));
		await rates.deactivate();
	},
	async groups() {
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const { createGroup } = await import('../../src/redis/groups.js');
		const platform = mockPlatform();
		const client = mockRedisClient('groups:');
		const unused = createGroup(client, 'unused', { metrics: createMetrics(all('mapTopic')) });
		const refusing = createGroup(client, 'refusing', all('onJoin'));
		await refused(refusing.join(mockWs({}), platform));
		const group = createGroup(client, 'room', { maxMembers: 1, ...all('onLeave', 'onFull', 'onClose') });
		const member = mockWs({});
		await group.join(member, platform);
		if (await group.join(mockWs({}), platform)) throw new Error('a full group admitted a member');
		await group.leave(member, platform);
		await group.close(platform);
		await delay(5);
		group.destroy();
		refusing.destroy();
		unused.destroy();
	},
	async ratelimit() {
		const { createRateLimit, createCompositeRateLimit } = await import('../../src/redis/ratelimit.js');
		const client = mockRedisClient('limits:');
		const limit = { points: 5, interval: 1000 };
		await refused(createRateLimit(client, { ...limit, ...all('keyBy') }).consume(mockWs({})));
		await refused(createRateLimit(client, { ...limit, ...all('tenant') }).consume(mockWs({})));
		const dimension = (keyBy) => ({ dimensions: { ip: { ...limit, keyBy: 'ip' }, user: { ...limit, keyBy } } });
		await refused(createCompositeRateLimit(client, dimension(rejecting('dimension keyBy'))).consume(mockWs({})));
		await refused(createCompositeRateLimit(client, { ...dimension('ip'), tenant: rejecting('composite tenant') }).consume(mockWs({})));
	},
	async lock() {
		const { createDistributedLock } = await import('../../src/redis/lock.js');
		await createDistributedLock(mockRedisClient('lock:'), all('mapKey')).withLock('job', () => {});
	},
	async registry() {
		const { createConnectionRegistry } = await import('../../src/redis/registry.js');
		const ctx = { platform: mockPlatform() };
		for (const options of [
			all('identify'),
			all('identifyIdentity'),
			{ identify: () => 'u1', ...all('attributes') },
			{ identify: () => 'u1', ...all('sessionIdentify') }
		]) {
			const registry = createConnectionRegistry(mockRedisClient('registry:'), options);
			const ws = mockWs({ id: 'u1' });
			ws.getUserData()[WS_SESSION_ID] = 's1';
			await registry.hooks.open(ws, ctx).catch(() => {});
			await registry.hooks.close(ws, ctx).catch(() => {});
			await registry.destroy();
		}
	},
	async revocation() {
		const { createRevocation } = await import('../../src/redis/revocation.js');
		const { REVOCATION_REASONS } = await import('svelte-adapter-uws/connection');
		const client = mockRedisClient('revocation:');
		// One command of another worker for an identity without a local socket.
		const record = ['1-0', ['at', String(Date.now()), 'identity', 'x'.repeat(43), 'reason', REVOCATION_REASONS[0], 'origin', 'other']];
		client.redis.evalsha = client.redis.eval = async (_script, count, ...args) => {
			if (args[count] === 'observe') return ['ok', '', ''];
			if (args[count] === 'register') return ['ok', 0];
			return args[count] === 'read' ? ['ok', 0, 1, Date.now(), [record]] : ['ok'];
		};
		const revocation = createRevocation(client, { secret: new Uint8Array(32), workerId: 'w1', ...all('key', 'heldIdentities', 'releaseHeld') });
		await until(() => ran.has('heldIdentities'));
		try { revocation.hooks.open(mockWs({ id: 'u1' })); } catch { /* refused */ }
		await revocation.destroy().catch(() => {});
	},
	async session() {
		const { createDistributedSession } = await import('../../src/redis/session.js');
		const client = mockRedisClient('session:');
		await createDistributedSession(client, all('identify')).withHooks().upgrade({});
		await refused(createDistributedSession(client, all('forgetUserId')).set('token', { id: 'u1' }));
		await refused(createDistributedSession(client, all('forgetIdentity')).set('token', { id: 'u1' }));
	},
	async 'redis stores'() {
		const { createReplay } = await import('../../src/redis/replay.js');
		const { createDeadLetter } = await import('../../src/redis/dead-letter.js');
		await erasable([
			createReplay(mockRedisClient('replay:'), { forgetUserId: rejecting('replay') }),
			createReplay(mockRedisClient('stream:'), { storage: 'stream', forgetUserId: rejecting('stream replay') })
		], createDeadLetter(mockRedisClient('letters:'), { forgetUserId: rejecting('dead letters') }));
		refuseShared((options) => createDeadLetter(mockRedisClient('shared:'), options));
	},
	async 'postgres stores'() {
		const { createReplay } = await import('../../src/postgres/replay.js');
		const { createDeadLetter } = await import('../../src/postgres/dead-letter.js');
		await erasable([createReplay(mockPgClient(), { forgetUserId: rejecting('replay') })],
			createDeadLetter(mockPgClient(), { forgetUserId: rejecting('dead letters') }));
		refuseShared((options) => createDeadLetter(mockPgClient(), options));
	},
	async tasks() {
		const { createTaskRunner } = await import('../../src/postgres/tasks.js');
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const runner = createTaskRunner(mockPgClient(), { metrics: createMetrics(), ...all('forgetUserId', 'onStateChange', 'mapTask') });
		runner.register('retry', async () => { throw new Error('handler failed'); }, { retry: { maxAttempts: 2, ...all('on', 'backoff') } });
		await refused(runner.run('retry', {}));
		await runner.destroy();
		const qualified = createTaskRunner(mockPgClient(), all('forgetIdentity'));
		qualified.register('plain', async () => {});
		await refused(qualified.run('plain', {}));
		await qualified.destroy();
	},
	async jobs() {
		const { createJobQueue } = await import('../../src/postgres/jobs.js');
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const jobs = createJobQueue(mockPgClient(), { metrics: createMetrics(), ...all('mapQueue') });
		await jobs.enqueue('mail', {});
	},
	async notify() {
		const { createNotifyBridge } = await import('../../src/postgres/notify.js');
		const listeners = [];
		const session = {
			on: (event, listener) => { if (event === 'notification') listeners.push(listener); },
			removeListener() {},
			connect: async () => {},
			query: async () => ({ rows: [], rowCount: 0 }),
			end: async () => {}
		};
		const emit = (channel, payload) => { for (const listener of listeners) listener({ channel, payload }); };
		const client = {
			pool: {},
			createClient: () => session,
			// The bridge confirms its session with a notification to itself.
			query: async (_text, values) => { if (values) queueMicrotask(() => emit(...values)); return { rows: [], rowCount: 0 }; },
			end: async () => {}
		};
		const bridge = createNotifyBridge(client, { channel: 'changes', platformContract, ...all('parse') });
		await bridge.activate(mockPlatform());
		emit('changes', '{}');
		await bridge.deactivate();
	},
	async sim() {
		const { runRedisSimSwarm } = await import('../../src/sim.js');
		await refused(runRedisSimSwarm({ runs: 1, seeds: [1], ...all('onResult') }));
	},
	async crdt() {
		const { createCrdtCluster } = await import('../../src/redis/crdt.js');
		const client = mockRedisClient('crdt:');
		const author = createCrdtCluster(client);
		const peer = createCrdtCluster(client);
		author.onMessage({ onSyncRequest: (decl, topic, _sv, to) => author.sendSyncReply(decl, topic, new Uint8Array([1]), to) });
		peer.onMessage(all('hasTopic', 'onUpdate', 'onSyncRequest', 'onSyncReply'));
		await peer.relayUpdate('decl', 'doc', new Uint8Array([1]));
		await author.relayUpdate('decl', 'doc', new Uint8Array([2]));
		await author.requestSync('decl', 'doc', new Uint8Array([0]));
		await peer.requestSync('decl', 'doc', new Uint8Array([0]));
		await author.acquirePersist('doc');
		await until(() => ran.size === 4);
		await author.destroy();
		await peer.destroy();
	},
	async admission() {
		const { createAdmissionControl } = await import('../../src/shared/admission.js');
		const admission = createAdmissionControl({
			classes: { bulk: rejecting('class rule'), timed: { clockTripped: true }, topic: { clusterTopPublisher: { threshold: 1 } } },
			clock: all('tripped'), aggregator: all('rateOf')
		});
		const platform = { pressure: { reason: 'NONE' } };
		for (const name of ['bulk', 'timed', 'topic']) admission.shouldAccept(name, platform, { topic: 'room' });
	},
	async prometheus() {
		const { createMetrics, wirePublishRateMetrics, wireClusterPublishRateMetrics } = await import('../../src/prometheus/index.js');
		const topPublishers = [{ topic: 'hot', messagesPerSec: 1, bytesPerSec: 1 }];
		const metrics = createMetrics(all('mapTopic'));
		metrics.counter('app_total', 'Items', ['topic']).inc({ topic: metrics.mapTopic('room') });
		metrics.gauge('app_items', 'Items').collect(rejecting('collect'));
		wirePublishRateMetrics({ pressure: { topPublishers } }, metrics, { mapTopic: rejecting('wired mapTopic') });
		metrics.serialize();
		const cluster = createMetrics();
		wireClusterPublishRateMetrics({ topPublishers }, cluster, { mapTopic: rejecting('cluster mapTopic') });
		cluster.serialize();
	},
	async diagnostics() {
		const { emitOperationalEvent } = await import('../../src/shared/diagnostic.js');
		console.info = () => {};
		const off = setOperationalEventSink(rejecting('sink'));
		emitOperationalEvent({ source: 'app', component: 'app.test', event: 'app.test.event', severity: 'info', message: 'Test' });
		await delay(5);
		off();
	}
};

async function erasable(replays, letters) {
	for (const replay of replays) {
		await replay.publish(mockPlatform(), 'room', 'ping', { id: 'u1' });
		await replay.purgeUser(null, 'u1').catch(() => {});
	}
	await letters.add({ topic: 'room', event: 'ping', data: { id: 'u1' }, error: 'failed', attempts: 1, failedAt: 1 });
	await letters.purgeUser(null, 'u1').catch(() => {});
}

/** Only a delivery on a shared topic asks for the tenant. */
function refuseShared(create) {
	const letter = { webhookId: 'w1', topic: '@s/orders', event: 'ping', data: {}, error: 'failed', attempts: 1, failedAt: 1 };
	for (const options of [
		{ forgetUserId: rejecting('shared user'), forgetTenantId: () => null },
		{ forgetUserId: () => 'u1', forgetTenantId: rejecting('shared tenant') }
	]) {
		let added = false;
		try { create(options).add(letter); added = true; } catch { /* refused */ }
		if (added) throw new Error('expected a refusal');
	}
}

const name = process.argv[2];
if (name === undefined) console.log(JSON.stringify(Object.keys(cases)));
else {
	// The timers of the modules do not keep the process alive.
	setInterval(() => {}, 1000);
	await cases[name]();
	// Rejections surface once the microtasks of this turn have run.
	await delay(5);
	console.log(JSON.stringify([...ran].sort()));
	process.exit(0);
}
