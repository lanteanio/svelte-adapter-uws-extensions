import { EventEmitter } from 'node:events';
import { createServer } from 'node:net';
import { Cluster } from 'ioredis';
import { describe, it, expect, afterEach } from 'vitest';
import { parseDiagnostic } from 'svelte-adapter-uws/observability';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import {
	setOperationalEventSink,
	formatAwayDuration,
	formatDiagnostic
} from '../../src/shared/diagnostic.js';
import { reportRedisErrors } from '../../src/shared/redis-connection.js';
import {
	guardSubscriber,
	openSubscriber,
	createSubscriberRecovery,
	SUBSCRIBER_FAILED,
	SUBSCRIBER_RESTORING,
	SUBSCRIBER_RESTORED
} from '../../src/shared/redis-subscriber.js';
import { createRedisClusterClient } from '../../src/redis/index.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createPgClient } from '../../src/postgres/index.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

function fakeSubscriber(extra = {}) {
	const sub = new EventEmitter();
	sub.options = { autoResubscribe: true };
	sub.status = 'ready';
	sub.subscribe = async () => 1;
	sub.unsubscribe = async () => 0;
	sub.psubscribe = async () => 1;
	sub.punsubscribe = async () => 0;
	sub.ssubscribe = async () => 1;
	sub.sunsubscribe = async () => 0;
	sub.ping = async () => 'PONG';
	sub.disconnect = () => {
		sub.status = 'end';
		sub.emit('end');
	};
	sub.quit = async () => {
		sub.status = 'end';
		sub.emit('end');
	};
	return Object.assign(sub, extra);
}

function fakeClusterSubscriber() {
	const nodeConns = [];
	const node = {
		options: { host: '127.0.0.1', port: 7001 },
		duplicate() {
			const conn = fakeSubscriber();
			nodeConns.push(conn);
			return conn;
		}
	};
	const cluster = new EventEmitter();
	cluster.isCluster = true;
	cluster.status = 'ready';
	cluster.options = { maxRedirections: 16 };
	cluster.nodes = () => [node];
	cluster.subscribe = async () => 1;
	cluster.unsubscribe = async () => 0;
	cluster.psubscribe = async () => 1;
	cluster.punsubscribe = async () => 0;
	cluster.disconnect = () => {
		cluster.status = 'end';
		cluster.emit('end');
	};
	cluster.quit = async () => {
		cluster.status = 'end';
		cluster.emit('end');
	};
	return { cluster, nodeConns };
}

describe('connection recovery info logs', () => {
	let clockMs = 10_000;
	/** @type {any[]} */
	let records = [];
	/** @type {Array<() => Promise<void> | void>} */
	let cleanups = [];

	function installHarness() {
		clockMs = 10_000;
		records = [];
		setRuntimeEnv({ clock: { monotonic: () => clockMs } });
		setOperationalEventSink((record) => records.push(record));
	}

	afterEach(async () => {
		while (cleanups.length) {
			const fn = cleanups.pop();
			await fn();
		}
		setOperationalEventSink(null);
		resetRuntimeEnv();
	});

	it('formats outage durations clearly', () => {
		expect(formatAwayDuration(0)).toBe('0 ms');
		expect(formatAwayDuration(450)).toBe('450 ms');
		expect(formatAwayDuration(1000)).toBe('1.0 s');
		expect(formatAwayDuration(20_000)).toBe('20.0 s');
		expect(formatAwayDuration(60_000)).toBe('1m');
		expect(formatAwayDuration(65_000)).toBe('1m 5s');
		expect(formatAwayDuration(3_720_000)).toBe('62m');
	});

	it('logs one info recovery line for a Redis client after errors and ready', () => {
		installHarness();
		const redis = new EventEmitter();
		reportRedisErrors(redis);

		// A healthy initial ready logs nothing.
		redis.emit('ready');
		expect(records).toHaveLength(0);

		// Repeated errors during one outage anchor downtime at the first error.
		redis.emit('error', new Error('ECONNREFUSED'));
		clockMs += 5000;
		redis.emit('error', new Error('ECONNREFUSED'));
		clockMs += 15_000;
		redis.emit('ready');

		const info = records.filter((r) => r.event === 'redis.client.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.redis.client',
			attributes: { awayMs: 20_000 }
		});
		expect(info[0].message).toContain('20.0 s');

		const formatted = formatDiagnostic(info[0]);
		const parsed = parseDiagnostic(formatted);
		expect(parsed?.format).toBe('canonical');
		expect(parsed?.record).toMatchObject({
			source: 'svelte-adapter-uws-extensions',
			component: 'runtime.redis.client',
			event: 'redis.client.recovered',
			severity: 'info',
			attributes: { awayMs: 20_000 }
		});

		// Subsequent ready without a new error logs nothing.
		clockMs += 1000;
		redis.emit('ready');
		expect(records.filter((r) => r.event === 'redis.client.recovered')).toHaveLength(1);

		// Closing clears an in-progress outage so end does not leak state.
		redis.emit('error', new Error('ECONNRESET'));
		redis.emit('end');
		redis.emit('ready');
		expect(records.filter((r) => r.event === 'redis.client.recovered')).toHaveLength(1);
	});

	it('logs why no node of a Cluster gave a slot map', async () => {
		installHarness();
		const server = createServer((socket) => {
			socket.on('error', () => {});
			socket.on('data', () => socket.write('-WRONGPASS invalid username-password pair\r\n'));
		});
		await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
		cleanups.push(() => new Promise((resolve) => server.close(resolve)));
		const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
		const client = createRedisClusterClient(new Cluster([{ host: '127.0.0.1', port }], {
			clusterRetryStrategy: () => null, redisOptions: { password: 'hunter2' }
		}), { autoShutdown: false });
		cleanups.push(() => client.quit());
		await expect(client.redis.get('key')).rejects.toThrow();
		expect(records).toHaveLength(1);
		expect(records[0]).toMatchObject({ event: 'redis.client.failed', attributes: { error: { message: 'WRONGPASS invalid username-password pair' } } });
		expect(JSON.stringify(records)).not.toContain('hunter2');
	});

	it('logs one info recovery line for standalone and Cluster Redis subscribers and skips bus owners', async () => {
		installHarness();
		const sub = guardSubscriber(fakeSubscriber(), 'presence');
		cleanups.push(() => sub.disconnect());
		sub.emit('ready');

		await sub.subscribe('presence:room');
		sub.emit('error', new Error('ECONNRESET'));
		clockMs += 12_000;
		sub.emit('ready');
		await new Promise((r) => setTimeout(r, 15));

		let info = records.filter((r) => r.event === 'redis.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.redis.subscriber',
			attributes: { owner: 'presence', awayMs: 12_000 }
		});
		expect(info[0].message).toContain('presence');
		expect(info[0].message).toContain('12.0 s');

		// Cluster subscriber logs one info recovery line after node replacement.
		const { cluster, nodeConns } = fakeClusterSubscriber();
		guardSubscriber(cluster, 'cursor');
		cleanups.push(() => cluster.disconnect());
		await cluster.subscribe('cursor:room');
		cluster.emit('error', new Error('ClusterAllFailedError'));
		clockMs += 7000;
		nodeConns[0].disconnect();
		await new Promise((r) => setTimeout(r, 15));

		info = records.filter((r) => r.event === 'redis.subscriber.recovered');
		expect(info).toHaveLength(2);
		expect(info[1]).toMatchObject({
			severity: 'info',
			component: 'runtime.redis.subscriber',
			attributes: { owner: 'cursor', awayMs: 7000 }
		});
		expect(info[1].message).toContain('cursor');
		expect(info[1].message).toContain('7.0 s');

		// pubsub and sharded-pubsub own their own recovery messages.
		const pubSub = guardSubscriber(fakeSubscriber(), 'pubsub');
		const shardedSub = guardSubscriber(fakeSubscriber(), 'sharded-pubsub');
		cleanups.push(() => pubSub.disconnect(), () => shardedSub.disconnect());
		pubSub.emit('ready');
		shardedSub.emit('ready');
		await pubSub.subscribe('uws:pubsub');
		await shardedSub.ssubscribe('uws:sharded:a');
		pubSub.emit('error', new Error('ECONNRESET'));
		shardedSub.emit('error', new Error('ECONNRESET'));
		clockMs += 3000;
		pubSub.emit('ready');
		shardedSub.emit('ready');
		await new Promise((r) => setTimeout(r, 15));
		expect(records.filter((r) => r.event === 'redis.subscriber.recovered')).toHaveLength(2);
	});

	it('logs pub/sub bus recovery with reload notice on reconnect and post-failure activation', async () => {
		installHarness();
		const subs = [];
		const base = mockRedisClient('app:');
		base.duplicate = () => {
			const sub = fakeSubscriber();
			subs.push(sub);
			return sub;
		};

		const bus = createPubSubBus(base);
		cleanups.push(() => bus.deactivate());
		const platform = mockPlatform();
		await bus.activate(platform);
		expect(records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered')).toHaveLength(0);

		// Active subscriber loses connection and restores its channel.
		subs[0].emit('error', new Error('ECONNRESET'));
		clockMs += 20_000;
		subs[0].emit(SUBSCRIBER_RESTORING);
		subs[0].emit(SUBSCRIBER_RESTORED);

		let info = records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.redis.pubsub',
			attributes: { awayMs: 20_000, clientsReloaded: true }
		});
		expect(info[0].message).toContain('20.0 s');
		expect(info[0].message).toContain('clients were asked to reload');

		// Subscriber ends for good, then a replacement activation succeeds.
		clockMs += 5000;
		subs[0].disconnect();
		clockMs += 8000;
		await bus.activate(platform);

		info = records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered');
		expect(info).toHaveLength(2);
		expect(info[1]).toMatchObject({
			severity: 'info',
			attributes: { awayMs: 8000, clientsReloaded: true }
		});
		expect(info[1].message).toContain('8.0 s');
		expect(info[1].message).toContain('clients were asked to reload');
	});

	it('logs pub/sub bus recovery without reload text when initial connect recovers before activation fails', async () => {
		installHarness();
		const base = mockRedisClient('app:');
		base.duplicate = () => {
			const sub = fakeSubscriber();
			sub.subscribe = async () => {
				sub.emit('error', new Error('ECONNREFUSED'));
				clockMs += 2500;
				return 1;
			};
			return sub;
		};

		const bus = createPubSubBus(base);
		cleanups.push(() => bus.deactivate());
		await bus.activate(mockPlatform());

		const info = records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			attributes: { awayMs: 2500, clientsReloaded: false }
		});
		expect(info[0].message).toContain('2.5 s');
		expect(info[0].message).not.toContain('reload');
	});

	it('logs sharded pub/sub bus recovery with reload notice on reconnect', async () => {
		installHarness();
		const subs = [];
		const base = mockRedisClient('app:');
		base.redis.info = async () => '# Server\r\nredis_version:7.4.0\r\n';
		base.duplicate = () => {
			const sub = fakeSubscriber();
			subs.push(sub);
			return sub;
		};

		const bus = createShardedBus(base);
		cleanups.push(() => bus.deactivate());
		const platform = mockPlatform();
		await bus.activate(platform);
		await bus.follow('room:1');

		subs[0].emit('error', new Error('ECONNRESET'));
		clockMs += 15_000;
		subs[0].emit(SUBSCRIBER_RESTORING);
		subs[0].emit(SUBSCRIBER_RESTORED);

		const info = records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.redis.sharded-pubsub',
			attributes: { awayMs: 15_000, clientsReloaded: true }
		});
		expect(info[0].message).toContain('15.0 s');
		expect(info[0].message).toContain('clients were asked to reload');
	});

	it('logs one info recovery line for a Postgres pool after idle client errors', async () => {
		installHarness();
		const pg = createPgClient({
			connectionString: 'postgres://user:pass@127.0.0.1:5432/app',
			autoShutdown: false
		});
		cleanups.push(() => pg.end());

		// Healthy connect before any error logs nothing.
		pg.pool.emit('connect');
		expect(records).toHaveLength(0);

		// Idle pool errors followed by pool reconnect log one info line.
		pg.pool.emit('error', new Error('terminating connection due to administrator command'));
		clockMs += 4000;
		pg.pool.emit('error', new Error('Connection terminated unexpectedly'));
		clockMs += 16_000;
		pg.pool.emit('connect');

		let info = records.filter((r) => r.event === 'postgres.pool.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.postgres',
			attributes: { awayMs: 20_000 }
		});
		expect(info[0].message).toContain('20.0 s');

		// Repeated connect after recovery logs nothing.
		pg.pool.emit('connect');
		expect(records.filter((r) => r.event === 'postgres.pool.recovered')).toHaveLength(1);

		// A successful query also reports recovery when an existing connection answers.
		pg.pool.query = async () => ({ rows: [{ server_version_num: '160000' }] });
		pg.pool.emit('error', new Error('Connection terminated unexpectedly'));
		clockMs += 6000;
		await pg.query('SELECT 1');

		info = records.filter((r) => r.event === 'postgres.pool.recovered');
		expect(info).toHaveLength(2);
		expect(info[1]).toMatchObject({
			severity: 'info',
			attributes: { awayMs: 6000 }
		});
		expect(info[1].message).toContain('6.0 s');

		// A successful check() reports recovery too.
		pg.pool.emit('error', new Error('Connection terminated unexpectedly'));
		clockMs += 3000;
		await pg.check();

		info = records.filter((r) => r.event === 'postgres.pool.recovered');
		expect(info).toHaveLength(3);
		expect(info[2]).toMatchObject({
			severity: 'info',
			attributes: { awayMs: 3000 }
		});
	});

	it('logs one info recovery line for a Postgres NOTIFY bridge after reconnect', async () => {
		installHarness();
		const listeners = [];
		const pgClient = {
			query: async (sql, params) => {
				if (typeof sql === 'string' && sql.includes('pg_notify') && Array.isArray(params)) {
					const latest = listeners.at(-1);
					if (latest) {
						latest.client.emit('notification', { channel: params[0], payload: params[1] });
					}
				}
				return { rows: [] };
			},
			createClient() {
				const client = new EventEmitter();
				client.connect = async () => {};
				client.query = async () => ({ rows: [] });
				client.end = async () => {};
				const entry = { client };
				listeners.push(entry);
				return client;
			}
		};

		const bridge = createNotifyBridge(pgClient, {
			channel: 'events',
			autoReconnect: true,
			reconnectInterval: 10
		});
		cleanups.push(() => bridge.deactivate());

		await bridge.activate(mockPlatform());
		expect(records.filter((r) => r.event === 'postgres.notify.connection.recovered')).toHaveLength(0);

		// Simulate connection drop and wait for automatic reconnect.
		listeners[0].client.emit('error', new Error('Connection terminated unexpectedly'));
		clockMs += 9000;
		await new Promise((r) => setTimeout(r, 80));

		const info = records.filter((r) => r.event === 'postgres.notify.connection.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			component: 'runtime.postgres.notify',
			attributes: { channel: 'events', awayMs: 9000 }
		});
		expect(info[0].message).toContain('9.0 s');
	});

	it('logs nothing on clean pub/sub reconnect without an error and preserves real downtime from liveness failure', async () => {
		installHarness();
		const subs = [];
		const base = mockRedisClient('app:');
		base.duplicate = () => {
			const sub = fakeSubscriber();
			subs.push(sub);
			return sub;
		};

		const bus = createPubSubBus(base);
		cleanups.push(() => bus.deactivate());
		await bus.activate(mockPlatform());

		// Clean reconnect without any reported error must NOT emit a spurious recovery log.
		subs[0].emit(SUBSCRIBER_RESTORING);
		subs[0].emit(SUBSCRIBER_RESTORED);
		expect(records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered')).toHaveLength(0);

		// Liveness failure followed by restore 14s later logs the true 14.0 s outage duration.
		subs[0].emit(SUBSCRIBER_FAILED);
		clockMs += 14_000;
		subs[0].emit(SUBSCRIBER_RESTORING);
		subs[0].emit(SUBSCRIBER_RESTORED);

		const info = records.filter((r) => r.event === 'redis.pubsub.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0].attributes).toEqual({ awayMs: 14_000, clientsReloaded: true });
		expect(info[0].message).toContain('14.0 s');
	});

	it('preserves per-instance recovery downtime across teardown/retry and isolates sibling instances and NOPERM', async () => {
		installHarness();
		let attempt = 0;
		const source = {
			duplicate() {
				attempt++;
				const sub = fakeSubscriber();
				if (attempt === 1) {
					sub.subscribe = async () => {
						sub.emit('error', new Error('ECONNRESET'));
						throw new Error('ECONNRESET');
					};
				}
				return sub;
			}
		};

		// Per-channel NOPERM on a healthy connection must NOT log a connection recovery.
		const healthy = openSubscriber({
			duplicate() {
				const sub = fakeSubscriber();
				let calls = 0;
				sub.subscribe = async () => {
					if (++calls === 1) throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' });
					return 1;
				};
				return sub;
			}
		}, 'presence');
		cleanups.push(() => healthy.disconnect());
		await expect(healthy.subscribe('forbidden')).rejects.toThrow('NOPERM');
		clockMs += 5000;
		await healthy.subscribe('allowed');
		expect(records.filter((r) => r.event === 'redis.subscriber.recovered')).toHaveLength(0);

		// Per-instance recovery survives teardown/retry, waits for subscribe (not early ready),
		// and does not leak to a second instance or across destroy/reset.
		const recoveryA = createSubscriberRecovery();
		const recoveryB = createSubscriberRecovery();
		const first = openSubscriber(source, 'crdt', recoveryA);
		await expect(first.subscribe('crdt:events')).rejects.toThrow('ECONNRESET');
		first.disconnect();
		clockMs += 2000;
		// Sibling instance B subscribing while A is down must not clear A or emit a recovery.
		const siblingB = openSubscriber(source, 'crdt', recoveryB);
		cleanups.push(() => siblingB.disconnect());
		await siblingB.subscribe('crdt:events');
		expect(records.filter((r) => r.event === 'redis.subscriber.recovered')).toHaveLength(0);

		clockMs += 4500;
		const second = openSubscriber(source, 'crdt', recoveryA);
		cleanups.push(() => second.disconnect());
		// Early 'ready' before subscribe() must not log recovery yet.
		second.emit('ready');
		expect(records.filter((r) => r.event === 'redis.subscriber.recovered')).toHaveLength(0);
		await second.subscribe('crdt:events');

		const info = records.filter((r) => r.event === 'redis.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0]).toMatchObject({
			severity: 'info',
			attributes: { owner: 'crdt', awayMs: 6500 }
		});
		expect(info[0].message).toContain('6.5 s');

		// Resetting on destroy clears an in-progress outage and a late error on the
		// torn-down subscriber must not poison the live shared recovery tracker.
		const doomed = openSubscriber(source, 'crdt', recoveryA);
		doomed.emit('error', new Error('ECONNRESET'));
		recoveryA.reset();
		doomed.quit();
		doomed.emit('error', new Error('late teardown error'));
		clockMs += 30_000;
		const fresh = openSubscriber(source, 'crdt', recoveryA);
		cleanups.push(() => fresh.disconnect());
		await fresh.subscribe('crdt:events');
		expect(records.filter((r) => r.event === 'redis.subscriber.recovered')).toHaveLength(1);
	});

	it('waits for standalone sharded-pubsub replacement socket ready when no channels are subscribed and ignores stale socket errors', async () => {
		installHarness();
		const subs = [];
		const base = mockRedisClient('sharded-idle:');
		base.duplicate = () => {
			const sub = fakeSubscriber({ status: subs.length === 0 ? 'ready' : 'connecting' });
			subs.push(sub);
			return sub;
		};

		const bus = createShardedBus(base);
		cleanups.push(() => bus.deactivate());
		await bus.activate(mockPlatform());

		// End standalone subscriber with 0 subscribed channels; replacement starts connecting.
		subs[0].disconnect();
		clockMs += 1100;
		await expect.poll(() => subs.length, { timeout: 3000 }).toBeGreaterThanOrEqual(2);
		// Replacement is still connecting, so recovery must NOT have been logged yet.
		expect(records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.recovered')).toHaveLength(0);

		clockMs += 4000;
		subs[1].status = 'ready';
		subs[1].emit('ready');
		const info = records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.recovered');
		expect(info).toHaveLength(1);
		expect(info[0].attributes.clientsReloaded).toBe(false);
		expect(info[0].attributes.awayMs).toBeGreaterThanOrEqual(5000);

		// A late error on the replaced socket must not emit failure or poison recovery.
		const failuresBefore = records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.failed').length;
		subs[0].emit('error', new Error('late stale socket error'));
		expect(records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.failed')).toHaveLength(failuresBefore);
		await bus.deactivate();
		subs[1].emit('error', new Error('late deactivated socket error'));
		await bus.activate(mockPlatform());
		subs[2].emit('ready');
		expect(records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.recovered')).toHaveLength(1);
	});
});
