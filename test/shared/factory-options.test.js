// Every public factory runs its options through the shared validator: an
// unknown key warns (once, with a did-you-mean), a known key with a value the
// factory cannot honor throws naming what it accepts, and null stays absent.
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { inspect } from 'node:util';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as acorn from 'acorn';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { MAX_TIMER_INTERVAL_MS } from '../../src/shared/options.js';
import { createRedisClient } from '../../src/redis/index.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay, migrateReplayToStream } from '../../src/redis/replay.js';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { createCompositeRateLimit } from '../../src/redis/composite-ratelimit.js';
import { createGroup } from '../../src/redis/groups.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createLeader } from '../../src/redis/leader.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createNtpSource } from '../../src/redis/ntp-source.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createAlarmStore as createRedisAlarmStore } from '../../src/redis/alarm-store.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createRedisFence } from '../../src/redis/fence.js';
import { createFunctionLibrary } from '../../src/redis/functions.js';
import { createIdempotencyStore as createRedisIdempotency } from '../../src/redis/idempotency.js';
import { createUpgradeBucket, createLocalUpgradeBucket } from '../../src/redis/upgrade-bucket.js';
import { createRetryBudget, createWebhookAdmission, createWebhookBreaker } from '../../src/redis/webhook-controls.js';
import { createDeadLetter as createRedisDeadLetter } from '../../src/redis/dead-letter.js';
import { createForgetJobStore as createRedisForgetJobStore } from '../../src/redis/forget-jobs.js';
import { createPgClient } from '../../src/postgres/index.js';
import { createAlarmStore as createPgAlarmStore } from '../../src/postgres/alarm-store.js';
import { createIdempotencyStore as createPgIdempotency } from '../../src/postgres/idempotency.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createDeadLetter as createPgDeadLetter } from '../../src/postgres/dead-letter.js';
import { createAggregateGenerationStore as createPgAggregateGenerationStore } from '../../src/postgres/aggregate-generations.js';
import { createForgetJobStore as createPgForgetJobStore } from '../../src/postgres/forget-jobs.js';
import { postgresMigrations, migrate, validateSchema } from '../../src/postgres/migrations.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createDegradationPolicy } from '../../src/shared/degradation.js';
import { createAdmissionControl } from '../../src/shared/admission.js';
import { createBusValidator } from '../../src/shared/bus-validate.js';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { createAggregateGenerationStore } from '../../src/redis/aggregate-generations.js';
import { capabilityCookie } from '../../src/capability-cookie.js';
import { createMetrics, wirePublishRateMetrics, wireClusterPublishRateMetrics } from '../../src/prometheus/index.js';

const MAX = MAX_TIMER_INTERVAL_MS;
const dimensions = {
	ip: { points: 2, interval: 1000, keyBy: 'ip' },
	connection: { points: 2, interval: 1000, keyBy: 'connection' }
};
const pool = () => ({ query: async () => ({ rows: [] }), on() {}, end: async () => {} });
const overflow = (surface) => new RegExp(`^${surface} must be no greater than \\d+ (milliseconds|seconds), because Node stores a timer delay`);
const whole = (surface) => new RegExp(`^${surface} must be a whole number of `);

let warn;
let created;
let redis;
let pg;
let metrics;
beforeEach(() => {
	warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	created = [];
	redis = mockRedisClient();
	pg = mockPgClient();
	metrics = createMetrics();
});
afterEach(async () => {
	for (const value of created.reverse()) {
		try {
			if (typeof value?.destroy === 'function') await value.destroy();
			else if (typeof value?.stop === 'function') await value.stop();
			else if (typeof value?.deactivate === 'function') await value.deactivate();
			else if (typeof value?.quit === 'function') await value.quit();
		} catch { /* construction cleanup is best-effort */ }
	}
	warn.mockRestore();
});

function keep(value) {
	if (value && typeof value.then !== 'function') created.push(value);
	return value;
}
function unknownWarnings() {
	return warn.mock.calls.map(([message]) => String(message)).filter((m) => m.startsWith('[extensions] unknown '));
}

/**
 * name, build(options), a near-miss key and the key it should suggest,
 * values that must throw (with the message they must carry), and values
 * that must keep working - null for every option that accepted it before.
 */
const cases = [
	['capabilityCookie', (o) => capabilityCookie({ secret: '0123456789abcdef', ...o }), ['cookiename', 'cookieName'],
		[[{ secure: 'false' }, 'capability-cookie: secure must be true or false - got a string of 5 UTF-16 code units.']],
		[{ secure: false }, { secure: true }, { metrics: null }]],
	['createRedisClient', (o) => createRedisClient({ autoShutdown: false, options: { lazyConnect: true }, ...o }), ['keyprefix', 'keyPrefix'],
		[[{ autoShutdown: 'false' }, 'redis client: autoShutdown must be true or false'], [{ keyPrefix: 5 }, 'redis client: keyPrefix must be a string'], [{ url: 6379 }, 'redis client: url must be a string']],
		[{ url: null }, { keyPrefix: null }, { autoShutdown: null }, { options: null }]],
	['createPubSubBus', (o) => createPubSubBus(redis, o), ['chanel', 'channel'],
		[[{ channel: 5 }, 'pubsub bus: channel must be a string'], [{ allowSystemTopics: 'yes' }, 'pubsub bus: allowSystemTopics must be true or false'], [{ breaker: 'on' }, 'pubsub bus: breaker must be an object (or omitted)']],
		[{ breaker: null }, { metrics: null }, { breaker: false }, { channel: null }, { allowSystemTopics: false }]],
	['createShardedBus', (o) => createShardedBus(redis, o), ['channelPrefx', 'channelPrefix'],
		[[{ allowSystemTopics: 1 }, 'sharded bus: allowSystemTopics must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createReplay', (o) => createReplay(redis, o), ['sise', 'size'],
		[[{ metrics: 'on' }, 'redis replay: metrics must be an object (or omitted)'], [{ storage: 'list' }, "redis replay: storage must be 'sortedset' or 'stream'"]],
		[{ breaker: null }, { metrics: null }, { storage: 'stream' }, { storage: 'sortedset' }]],
	['createPresence', (o) => createPresence(redis, o), ['hearbeat', 'heartbeat'],
		[
			[{ ttlSeconds: 1.0001 }, whole('redis presence: ttlSeconds')],
			[{ keyspaceNotifications: 'yes' }, 'redis presence: keyspaceNotifications must be true or false'],
			[{ consistencyAuditIntervalMs: '1000' }, 'redis presence: consistencyAuditIntervalMs must be a number >= 0 (milliseconds)'],
			[{ consistencyAuditIntervalMs: -1 }, 'redis presence: consistencyAuditIntervalMs must be a number >= 0 (milliseconds)'],
			// Refused by the adapter's presence wire codec, as by its in-memory plugin.
			[{ binary: 'false' }, 'presence: binary must be true or false'],
			// Refused with the in-memory plugin's messages, which ours contain.
			[{ select: false }, 'presence: select must be a function'],
			[{ select: 'identity' }, 'presence: select must be a function'],
			[{ transient: 'typing' }, 'presence: transient must be an array of field names - got a string of 6 UTF-16 code units.'],
			[{ transient: ['typing', 5] }, 'presence: transient entries must be field-name strings - got an integer.'],
			[{ clientUpdateFields: 'role' }, 'presence: clientUpdateFields must be an array of field names - got a string of 4 UTF-16 code units.'],
			[{ clientUpdateFields: ['role', 1] }, 'presence: clientUpdateFields entries must be field-name strings - got an integer.'],
			[{ heartbeat: MAX + 1 }, overflow('redis presence: heartbeat')],
			[{ topicThrottle: MAX + 1 }, overflow('redis presence: topicThrottle')]
		],
		[
			{ select: null }, { breaker: null }, { metrics: null }, { ttlSeconds: 1.5 }, { transient: [] }, { binary: false }, { consistencyAuditIntervalMs: 0 }, { heartbeat: MAX },
			{ topicThrottle: MAX }, { transient: null }, { clientUpdateFields: null }, { clientUpdateFields: [] },
			// Values the adapter's in-memory presence plugin accepts.
			{ key: 0 }
		]],
	['createCursor', (o) => createCursor(redis, o), ['throtle', 'throttle'],
		[
			[{ snapshotIntervalMs: Math.floor(MAX / 2) + 1 }, overflow('redis cursor: snapshotIntervalMs')],
			[{ ttlSeconds: 1.5 }, whole('redis cursor: ttlSeconds')],
			[{ ttlSeconds: Math.floor(MAX / 1000) + 1 }, overflow('redis cursor: ttlSeconds')],
			// Refused by the adapter's cursor wire codec, as by its in-memory plugin.
			[{ binary: 0 }, 'cursor: binary must be true or false'],
			[{ dictionary: 'no' }, 'cursor: dictionary must be true or false'],
			// Refused with the in-memory plugin's messages, which ours contain.
			[{ throttle: MAX + 1 }, overflow('redis cursor: throttle')],
			[{ topicThrottle: MAX + 1 }, overflow('redis cursor: topicThrottle')],
			[{ viewport: { enabled: 'true' } }, 'cursor: viewport.enabled must be true or false - got a string of 4 UTF-16 code units. Only false turns it off'],
			[{ backpressure: { enabled: 1, maxBufferedBytes: 5 } }, 'cursor: backpressure.enabled must be true or false - got an integer.'],
			[{ backpressure: { enabled: null, maxBufferedBytes: 5 } }, 'cursor: backpressure.maxBufferedBytes is set but backpressure.enabled is not']
		],
		[
			{ select: null }, { breaker: null }, { metrics: null }, { binary: false }, { dictionary: false }, { ttlSeconds: 30 },
			{ throttle: MAX }, { topicThrottle: MAX },
			// A nested null is not set, as at the top level.
			{ viewport: { enabled: true, padding: null, cell: null } }, { backpressure: { enabled: true, maxBufferedBytes: null } },
			{ viewport: { enabled: null } }, { backpressure: { enabled: false } }
		]],
	// Fractional intervals and blocks are accepted, as the in-memory limiter
	// accepts them; their Redis expiries are rounded up.
	['createRateLimit', (o) => createRateLimit(redis, { points: 2, interval: 1000, ...o }), ['blockduration', 'blockDuration'],
		[],
		[
			{ breaker: null }, { metrics: null }, { blockDuration: 0 }, { refill: null },
			{ interval: 1000.5 }, { interval: 1000.25, refill: 'sliding' }, { interval: 1000.7, refill: 'gcra' }, { blockDuration: 0.5 }, { blockDuration: 1.5, refill: 'gcra' }
		]],
	['createCompositeRateLimit', (o) => createCompositeRateLimit(redis, { dimensions, ...o }), ['tennant', 'tenant'],
		[],
		[
			{ breaker: null }, { metrics: null },
			{ dimensions: { ...dimensions, ip: { ...dimensions.ip, interval: 999.5, blockDuration: 0.5 } } }
		]],
	['createGroup', (o) => createGroup(redis, 'room', o), ['maxMember', 'maxMembers'],
		[
			[{ memberTtl: 1.0001 }, whole('redis group: memberTtl')],
			[{ memberTtl: Math.floor(MAX / 1000) + 1 }, overflow('redis group: memberTtl')],
			// Refused with the in-memory plugin's message, which ours contains.
			[{ meta: 'vip' }, 'group: meta must be a plain object - got a string of 3 UTF-16 code units'],
			[{ meta: ['a'] }, 'group: meta must be a plain object'],
			[{ meta: new Map() }, 'group: meta must be a plain object'],
			[{ meta: false }, 'group: meta must be a plain object']
		],
		[{ meta: null }, { onJoin: null }, { breaker: null }, { metrics: null }, { memberTtl: 1.5 }, { meta: {} }, { meta: Object.create(null) }]],
	['createDistributedSession', (o) => createDistributedSession(redis, o), ['ttlms', 'ttlMs'],
		[
			[{ ttlMs: 1500.5 }, whole('session: ttlMs')],
			[{ refreshOnGet: 'no' }, 'session: refreshOnGet must be true or false'],
			[{ keyPrefix: 5 }, 'session: keyPrefix must be a string - got an integer.'],
			[{ keyPrefix: { ns: 'app' } }, 'session: keyPrefix must be a string - got a value of type object.']
		],
		[{ breaker: null }, { metrics: null }, { refreshOnGet: false }, { onLoadError: null }, { keyPrefix: null }, { keyPrefix: 'app-sess:' }]],
	['createConnectionRegistry', (o) => createConnectionRegistry(redis, { identify: () => null, ...o }), ['heartbaet', 'heartbeat'],
		[
			[{ ttlSeconds: 1.5 }, whole('registry: ttlSeconds')],
			[{ heartbeat: MAX + 1 }, overflow('registry: heartbeat')],
			[{ requestTimeoutMs: MAX + 1 }, overflow('registry: requestTimeoutMs')],
			[{ keyPrefix: 5 }, 'registry: keyPrefix must be a string - got an integer.'],
			[{ keyPrefix: ['app:'] }, 'registry: keyPrefix must be a string - got a value of type object.']
		],
		[{ breaker: null }, { metrics: null }, { keyPrefix: null }, { keyPrefix: 'app:' }]],
	['createLeader', (o) => createLeader(redis, o), ['leasems', 'leaseMs'],
		[
			[{ leaseMs: 30000.5 }, whole('leader: leaseMs')],
			[{ leaseMs: 3 * MAX + 3 }, overflow('leader: leaseMs')],
			[{ leaseMs: MAX + 10, renewMs: MAX + 1 }, overflow('leader: renewMs')]
		],
		[{ breaker: null }, { metrics: null }, { leaseMs: 3 * MAX + 3, renewMs: 1000 }]],
	['createDistributedLock', (o) => createDistributedLock(redis, o), ['maxWait', 'maxWaitMs'],
		[
			[{ defaultTtlMs: 1500.5 }, whole('lock: defaultTtlMs')],
			[{ retryDelayMs: Math.floor(MAX / 1.25) + 1 }, overflow('lock: retryDelayMs')],
			[{ heartbeatMs: MAX + 1 }, overflow('lock: heartbeatMs')],
			[{ defaultTtlMs: 3 * MAX + 3 }, overflow('lock: defaultTtlMs')],
			[{ keyPrefix: 5 }, 'lock: keyPrefix must be a string - got an integer.'],
			[{ keyPrefix: { ns: 'app' } }, 'lock: keyPrefix must be a string - got a value of type object.']
		],
		[{ breaker: null }, { metrics: null }, { defaultTtlMs: 3 * MAX + 3, heartbeatMs: 1000 }, { keyPrefix: 'app-lock:' }]],
	['createClockSkewSampler', (o) => createClockSkewSampler(redis, { immediate: false, ...o }), ['interval', 'intervalMs'],
		[[{ intervalMs: MAX + 1 }, overflow('clock-skew: intervalMs')], [{ immediate: 'no' }, 'clock-skew: immediate must be true or false']],
		[{ breaker: null }, { metrics: null }, { intervalMs: MAX }]],
	['createClusterClock', (o) => createClusterClock(redis, { immediate: false, ...o }), ['samples_', 'samples'],
		[[{ intervalMs: MAX + 1 }, overflow('cluster clock: intervalMs')], [{ immediate: 0 }, 'cluster clock: immediate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createNtpSource', (o) => createNtpSource({ host: 'localhost', ...o }), ['timeoutms', 'timeoutMs'],
		[[{ timeoutMs: MAX + 1 }, overflow('ntp: timeoutMs')]],
		[{ transport: null }, { port: null }]],
	['createPublishRateAggregator', (o) => createPublishRateAggregator(redis, o), ['publishIntervall', 'publishInterval'],
		[[{ channel: 5 }, 'publish-rate: channel must be a string'], [{ publishInterval: MAX + 1 }, overflow('publish-rate: publishInterval')]],
		[{ breaker: null }, { metrics: null }, { topicPublishRatePerSec: null }]],
	['createAlarmStore', (o) => createRedisAlarmStore(redis, o), ['duebatch', 'dueBatch'],
		[[{ breaker: 'on' }, 'redis alarm store: breaker must be an object (or omitted)']],
		[{ breaker: null }, { metrics: null }]],
	['createCrdtCluster', (o) => createCrdtCluster(redis, o), ['persistLease', 'persistLeaseMs'],
		[
			[{ persistLeaseMs: 0 }, 'crdt cluster: persistLeaseMs must be an integer >= 1 - got an integer.'],
			[{ persistLeaseMs: '6000' }, 'crdt cluster: persistLeaseMs must be an integer >= 1'],
			[{ persistLeaseMs: 1500.5 }, 'crdt cluster: persistLeaseMs must be an integer >= 1'],
			[{ persistLeaseMs: 3 * MAX + 1 }, overflow('crdt cluster: persistLeaseMs')],
			[{ onError: 'log' }, 'crdt cluster: onError must be a function']
		],
		[{ persistLeaseMs: 6000 }, { persistLeaseMs: null }, { breaker: null }, { onError: null }]],
	['createAggregateGenerationStore', (o) => createAggregateGenerationStore(redis, { namespace: 'agg', ...o }), ['maxTopic', 'maxTopics'],
		[
			[{ maxTopics: 0 }, 'aggregate generation store: maxTopics must be an integer >= 1'],
			[{ minReplicas: 1.5 }, 'aggregate generation store: minReplicas must be an integer >= 1'],
			[{ durability: 'sync' }, `aggregate generation store: durability must be 'replicated' or undefined, got a string of 4 UTF-16 code units`],
			[{ namespace: 'has space' }, 'aggregate generation store: namespace must be 1-128 ASCII letters, digits, underscores or hyphens'],
			[{ namespace: 'x'.repeat(129) }, 'aggregate generation store: namespace must be 1-128'],
			[{ replicationTimeoutMs: 0 }, 'aggregate generation store: replicationTimeoutMs must be an integer >= 1']
		],
		[{ maxTopics: 5 }, { maxTopics: null }, { durability: 'replicated', minReplicas: 2, replicationTimeoutMs: 1 }]],
	['createSmoothCluster', (o) => createSmoothCluster(redis, o), ['leasems', 'leaseMs'],
		[
			[{ leaseMs: 1500.5 }, 'smooth cluster: leaseMs must be an integer >= 1'],
			[{ snapshotTtlMs: -1 }, 'smooth cluster: snapshotTtlMs must be an integer >= 1'],
			[{ onError: true }, 'smooth cluster: onError must be a function']
		],
		[{ leaseMs: 10000 }, { leaseMs: null }, { breaker: null }]],
	['createTopicBroadcast', (o) => createTopicBroadcast(redis, o), ['requestTimeout', 'requestTimeoutMs'],
		[
			[{ heartbeat: 0 }, 'topic-broadcast: heartbeat must be a number > 0 (milliseconds) - got an integer.'],
			[{ heartbeat: '10000' }, 'topic-broadcast: heartbeat must be a number > 0 (milliseconds)'],
			[{ heartbeat: MAX + 1 }, overflow('topic-broadcast: heartbeat')],
			[{ requestTimeoutMs: MAX + 1 }, overflow('topic-broadcast: requestTimeoutMs')],
			[{ presenceTtlMs: -1 }, 'topic-broadcast: presenceTtlMs must be a number > 0'],
			[{ onError: 'log' }, 'topic-broadcast: onError must be a function'],
			[{ keyPrefix: 7 }, 'topic-broadcast: keyPrefix must be a string - got an integer.']
		],
		[{ heartbeat: 2500.5 }, { heartbeat: null }, { breaker: null }, { metrics: null }, { keyPrefix: null }, { keyPrefix: 'app:' }]],
	['createRedisFence', (o) => createRedisFence(redis, o), ['keyprefix', 'keyPrefix'], [], [{}]],
	['createFunctionLibrary', (o) => createFunctionLibrary(redis, '#!lua name=test', o), ['breakr', 'breaker'],
		[[{ metrics: 1 }, 'redis functions: metrics must be an object (or omitted)']],
		[{ breaker: null }, { metrics: null }]],
	['createIdempotencyStore', (o) => createRedisIdempotency(redis, o), ['acquireTTL', 'acquireTtl'],
		[[{ breaker: 'on' }, 'redis idempotency: breaker must be an object (or omitted)']],
		[{ breaker: null }, { metrics: null }, { maxResultBytes: null }]],
	['createUpgradeBucket', (o) => createUpgradeBucket(redis, { perMinute: 1, ...o }), ['perminute', 'perMinute'],
		[],
		// Fractional blocks are accepted, as the local bucket accepts them.
		[{ breaker: null }, { metrics: null }, { blockDuration: 1000 }, { blockDuration: 0.5 }, { siege: { perMinute: 1, blockDuration: 1.5 } }]],
	['createLocalUpgradeBucket', (o) => createLocalUpgradeBucket({ perMinute: 1, ...o }), ['maxEntrie', 'maxEntries'],
		[[{ metrics: 'on' }, 'local upgrade-bucket: metrics must be an object (or omitted)']],
		// The shared options type declares emergency and breaker.
		[{ blockDuration: 0.5 }, { emergency: {}, breaker: null }]],
	['createRetryBudget', (o) => createRetryBudget(redis, o), ['capacty', 'capacity'],
		[[{ breaker: 7 }, 'redis retry budget: breaker must be an object (or omitted)']],
		[{ breaker: null }]],
	['createWebhookBreaker', (o) => createWebhookBreaker(redis, o), ['resetms', 'resetMs'],
		[[{ breaker: 'x' }, 'redis webhook breaker: breaker must be an object (or omitted)']],
		[{ breaker: null }]],
	['createWebhookAdmission', (o) => createWebhookAdmission(redis, o), ['refilPerSec', 'refillPerSec'],
		[[{ breaker: 1 }, 'redis webhook admission: breaker must be an object (or omitted)']],
		[{ breaker: null }, { maxKeys: null }]],
	['createDeadLetter', (o) => createRedisDeadLetter(redis, o), ['forgetUserID', 'forgetUserId'],
		[[{ metrics: 'on' }, 'redis dead-letter: metrics must be an object (or omitted)']],
		[{ breaker: null }, { metrics: null }]],
	['createForgetJobStore', (o) => createRedisForgetJobStore(redis, o), ['Max', 'max'], [], [{ max: null }, { max: 1 }]],
	['createPgClient', (o) => createPgClient({ pool: pool(), ...o }), ['maxInflight', 'maxInFlight'],
		[[{ autoShutdown: 'false' }, 'postgres: autoShutdown must be true or false'], [{ preparedStatements: 'false' }, 'postgres: preparedStatements must be true or false'], [{ connectionString: 5 }, 'postgres: connectionString must be a string'], [{ options: 'x' }, 'postgres: options must be an object']],
		[{ autoShutdown: false }, { preparedStatements: false }, { preparedStatements: true }, { preparedStatements: null }, { metrics: null }, { maxInFlight: null }]],
	['createAlarmStore', (o) => createPgAlarmStore(pg, { autoMigrate: false, ...o }), ['duebatch', 'dueBatch'],
		[[{ autoMigrate: 'false' }, 'postgres alarm store: autoMigrate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createIdempotencyStore', (o) => createPgIdempotency(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['acquireTTL', 'acquireTtl'],
		[[{ autoMigrate: 0 }, 'postgres idempotency: autoMigrate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createJobQueue', (o) => createJobQueue(pg, { autoMigrate: false, ...o }), ['visibilitytimeout', 'visibilityTimeout'],
		[[{ autoMigrate: 'no' }, 'postgres jobs: autoMigrate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createTaskRunner', (o) => createTaskRunner(pg, { autoMigrate: false, recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0, ...o }), ['dispatchIntervall', 'dispatchInterval'],
		[
			[{ recoveryInterval: MAX + 1 }, overflow('postgres tasks: recoveryInterval')],
			[{ dispatchInterval: MAX + 1 }, overflow('postgres tasks: dispatchInterval')],
			[{ awaitPollInterval: MAX + 1 }, overflow('postgres tasks: awaitPollInterval')],
			[{ serializeErrorCause: 'yes' }, 'postgres tasks: serializeErrorCause must be true or false']
		],
		[{ breaker: null }, { metrics: null }, { idempotency: null }, { platform: null }, { heartbeatInterval: null }]],
	['createNotifyBridge', (o) => createNotifyBridge(pg, { channel: 'test', ...o }), ['pollinterval', 'pollInterval'],
		[[{ autoReconnect: 'false' }, 'notify bridge: autoReconnect must be true or false'], [{ allowSystemTopics: 1 }, 'notify bridge: allowSystemTopics must be true or false']],
		[{ breaker: null }, { metrics: null }, { parse: null }]],
	['createReplay', (o) => createPgReplay(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['cleanupInterva', 'cleanupInterval'],
		[[{ autoMigrate: 'false' }, 'postgres replay: autoMigrate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createDeadLetter', (o) => createPgDeadLetter(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['TTLms', 'ttlMs'],
		[[{ autoMigrate: 1 }, 'postgres dead-letter: autoMigrate must be true or false']],
		[{ breaker: null }, { metrics: null }]],
	['createAggregateGenerationStore', (o) => createPgAggregateGenerationStore(pg, { namespace: 'agg', ...o }), ['maxTopic', 'maxTopics'],
		[[{ maxTopics: 0 }, 'postgres aggregate generations: maxTopics must be an integer >= 1'], [{ autoMigrate: 'false' }, 'postgres aggregate generations: autoMigrate must be true or false']],
		[{ maxTopics: 1 }, { autoMigrate: false }]],
	['createForgetJobStore', (o) => createPgForgetJobStore(pg, { autoMigrate: false, ...o }), ['automigrate', 'autoMigrate'],
		[[{ autoMigrate: 'false' }, 'postgres forget jobs: autoMigrate must be true or false']],
		[{ max: null }, { max: 1 }]],
	['postgresMigrations', (o) => postgresMigrations({ store: 'jobs', ...o }), ['tabel', 'table'], [], [{}]],
	['createCircuitBreaker', (o) => createCircuitBreaker(o), ['resettimeout', 'resetTimeout'],
		[[{ resetTimeout: MAX + 1 }, overflow('circuit breaker: resetTimeout')], [{ onStateChange: 'log' }, 'circuit breaker: onStateChange must be a function']],
		[{ onStateChange: null }, { resetTimeout: 0 }, { resetTimeout: MAX }]],
	['createDegradationPolicy', (o) => createDegradationPolicy(o), ['jitterms', 'jitterMs'], [], [{ mitigation: null }]],
	['createAdmissionControl', (o) => createAdmissionControl({ classes: { background: ['MEMORY'] }, ...o }), ['aggregater', 'aggregator'],
		[[{ metrics: 'on' }, 'admission control: metrics must be an object (or omitted)']],
		[{ metrics: null }, { aggregator: null }]],
	['createBusValidator', (o) => createBusValidator(o), ['maxbytes', 'maxBytes'],
		[[{ allowedSystemTopics: '__x' }, 'bus validator: allowedSystemTopics must be an array of strings'], [{ label: 5 }, 'bus validator: label must be a string']],
		[{ allowedSystemTopics: [] }, { label: 'my bus' }]],
	['createForgetStore', (o) => createForgetStore({}, o), ['Redis', 'redis'], [], [{ redis: null }]],
	['createMetrics', (o) => createMetrics(o), ['maxseries', 'maxSeries'],
		[[{ prefix: 5 }, 'createMetrics: prefix must be a string'], [{ defaultBuckets: ['fast'] }, 'createMetrics: defaultBuckets must be an array of finite numbers']],
		[{ prefix: '' }, { defaultBuckets: [0.1, 1] }, { mapTopic: null }]],
	['wirePublishRateMetrics', (o) => wirePublishRateMetrics(mockPlatform(), metrics, o), ['topn', 'topN'],
		[[{ mapTopic: 'all' }, 'wirePublishRateMetrics: mapTopic must be a function']],
		[{ mapTopic: null }, { topN: 3 }]],
	['wireClusterPublishRateMetrics', (o) => wireClusterPublishRateMetrics({ topPublishers: [] }, metrics, o), ['topn', 'topN'],
		[[{ mapTopic: 1 }, 'wireClusterPublishRateMetrics: mapTopic must be a function']],
		[{ mapTopic: null }]]
];

it('rejects non-string Redis leader identifiers before coercion', () => {
	const value = { toString() { throw new Error('coerced'); } };
	expect(() => createLeader(redis, { key: value })).toThrow(/key must be a string/);
	expect(() => createLeader(redis, { instanceId: 7 })).toThrow(/instanceId must be a string/);
	expect(() => createClusterClock(redis, { leaderKey: value })).toThrow(/leaderKey must be a string/);
});

it('recognizes the tenant-qualified erasure extractor in task runner options', () => {
	keep(createTaskRunner(pg, { autoMigrate: false, recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0, forgetIdentity: () => null }));
	expect(unknownWarnings()).toEqual([]);
});

it('recognizes the tenant-qualified registry extractor while reporting a misspelt option', () => {
	keep(createConnectionRegistry(redis, { identifyIdentity: () => null }));
	expect(unknownWarnings()).toEqual([]);
	keep(createConnectionRegistry(redis, { identifyIdentity: () => null, identifyIdentitiy: () => null }));
	expect(unknownWarnings()).toHaveLength(1);
	expect(unknownWarnings()[0]).toContain("identifyIdentitiy (did you mean 'identifyIdentity'?)");
});

describe.each(cases)('%s', (factory, build, [typo, suggestion], invalid, valid) => {
	it('warns once, with a did-you-mean, for a near-miss key and still constructs', () => {
		const before = unknownWarnings().length;
		keep(build({ [typo]: 1 }));
		keep(build({ [typo]: 2 }));
		const added = unknownWarnings().slice(before);
		expect(added).toHaveLength(1);
		expect(added[0]).toMatch(new RegExp(
			`^\\[extensions\\] unknown ${factory.replace(/[()]/g, '\\$&')} option\\(s\\): ${typo} \\(did you mean '${suggestion}'\\?\\) - ` +
			`not recognized by ${factory.replace(/[()]/g, '\\$&')} and ignored\\. Check the spelling against the documented options \\(\\w+ in [\\w/.-]+\\.d\\.ts\\)\\.$`
		));
	});

	it.each(invalid.map(([options, message]) => [JSON.stringify(options), options, message]))(
		'refuses %s with the accepted values', (_shown, options, message) => {
			expect(() => keep(build(options))).toThrow(message);
		}
	);

	it.each(valid.map((options) => [JSON.stringify(options), options]))('accepts %s', (_shown, options) => {
		expect(() => keep(build(options))).not.toThrow();
	});
});

describe('qualified session identity options', () => {
	it('recognizes the declared extractor while preserving its validation', () => {
		const forgetIdentity = () => ({ tenantId: 'acme', userId: 'one' });
		keep(createDistributedSession(redis, { forgetIdentity }));
		expect(unknownWarnings()).toEqual([]);
		expect(() => createDistributedSession(redis, { forgetIdentity: 'owner' })).toThrow('forgetIdentity must be a function');
		expect(() => createDistributedSession(redis, { forgetIdentity, forgetUserId: () => 'one' })).toThrow('forgetUserId and forgetIdentity are mutually exclusive');
		expect(unknownWarnings()).toEqual([]);
	});

	it('still warns once and suggests the declared key for a misspelling', () => {
		for (let i = 0; i < 2; i++) keep(createDistributedSession(redis, { forgetIdentit: () => null }));
		expect(unknownWarnings()).toEqual([
			"[extensions] unknown createDistributedSession option(s): forgetIdentit (did you mean 'forgetIdentity'?) - " +
			'not recognized by createDistributedSession and ignored. Check the spelling against the documented options (DistributedSessionOptions in redis/session.d.ts).'
		]);
	});
});

/**
 * Optional options whose own check is written `options.x !== undefined` (or
 * a destructuring default), which a null used to reach and fail. Each must
 * now take its default, as an omitted key does.
 */
const nullDefaults = [
	['createPubSubBus', (o) => createPubSubBus(redis, o), ['onDegraded', 'onRecovered', 'degradationPolicy', 'maxEnvelopeBytes']],
	['createShardedBus', (o) => createShardedBus(redis, o), ['shardKey', 'subscribersAggregator', 'maxEnvelopeBytes']],
	['redis createReplay', (o) => createReplay(redis, o), ['storage', 'size', 'ttlSeconds', 'durability', 'localFanoutOnStorageFailure', 'maxDataBytes', 'forgetUserId', 'forgetTenantId']],
	['redis createReplay (stream)', (o) => createReplay(redis, { storage: 'stream', ...o }), ['size', 'ttlSeconds', 'idempotencyTtl', 'maxDataBytes']],
	['createPresence', (o) => createPresence(redis, o), ['clientUpdateFields', 'selfPreservation', 'maxEnvelopeBytes']],
	['createCursor', (o) => createCursor(redis, o), ['position', 'maxEnvelopeBytes']],
	['createRateLimit', (o) => createRateLimit(redis, { points: 2, interval: 1000, ...o }), ['blockDuration', 'keyBy', 'tenant', 'budget', 'localFloorOnStorageFailure']],
	['createCompositeRateLimit', (o) => createCompositeRateLimit(redis, { dimensions, ...o }), ['tenant', 'localFloorOnStorageFailure', 'emergency']],
	['createGroup', (o) => createGroup(redis, 'room', o), ['maxEnvelopeBytes']],
	['createDistributedSession', (o) => createDistributedSession(redis, o), ['identify', 'maxAgeMs', 'forgetUserId']],
	['createConnectionRegistry', (o) => createConnectionRegistry(redis, { identify: () => null, ...o }), ['attributes', 'sessionIdentify', 'maxEnvelopeBytes']],
	['createLeader', (o) => createLeader(redis, o), ['key', 'instanceId', 'onError', 'mapKey']],
	['createDistributedLock', (o) => createDistributedLock(redis, o), ['keyPrefix', 'fence', 'mapKey']],
	['createClockSkewSampler', (o) => createClockSkewSampler(redis, { immediate: false, ...o }), ['onSkew', 'onWarn', 'onTrip', 'onError', 'fence', 'onFence']],
	['createClusterClock', (o) => createClusterClock(redis, { immediate: false, ...o }), ['ntp', 'leader', 'leaderKey', 'legacyLeaderKeyFallback', 'onSample', 'onWarn', 'onTrip', 'onDrift', 'onError']],
	['createPublishRateAggregator', (o) => createPublishRateAggregator(redis, o), ['subjects']],
	['redis createAlarmStore', (o) => createRedisAlarmStore(redis, o), ['keyPrefix']],
	['createCrdtCluster', (o) => createCrdtCluster(redis, o), ['maxEnvelopeBytes']],
	['createSmoothCluster', (o) => createSmoothCluster(redis, o), ['maxEnvelopeBytes']],
	['createTopicBroadcast', (o) => createTopicBroadcast(redis, o), ['maxEnvelopeBytes']],
	['createRedisFence', (o) => createRedisFence(redis, o), ['keyPrefix']],
	['redis createIdempotencyStore', (o) => createRedisIdempotency(redis, o), ['keyPrefix', 'ttlSeconds', 'acquireTtl']],
	['createUpgradeBucket', (o) => createUpgradeBucket(redis, { perMinute: 1, ...o }), ['blockDuration', 'elevated', 'siege']],
	['redis createDeadLetter', (o) => createRedisDeadLetter(redis, o), ['max', 'ttlMs', 'forgetUserId', 'forgetTombstoneMs']],
	['postgres createIdempotencyStore', (o) => createPgIdempotency(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['ttlSeconds', 'acquireTtl', 'cleanupInterval']],
	['createTaskRunner', (o) => createTaskRunner(pg, { autoMigrate: false, recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0, ...o }),
		['fenceTtl', 'recoveryInterval', 'recoveryBatchSize', 'dispatchInterval', 'dispatchBatchSize', 'awaitPollInterval', 'awaitTimeout', 'cleanupInterval', 'rowTtl', 'maxPayloadBytes', 'forgetUserId', 'onStateChange']],
	['createNotifyBridge', (o) => createNotifyBridge(pg, { channel: 'test', ...o }), ['maxEnvelopeBytes']],
	['postgres createReplay', (o) => createPgReplay(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['size', 'ttlSeconds', 'cleanupInterval', 'localFanoutOnStorageFailure', 'maxDataBytes', 'maxPending', 'maxPendingBytes', 'forgetUserId', 'forgetTenantId']],
	['postgres createDeadLetter', (o) => createPgDeadLetter(pg, { autoMigrate: false, cleanupInterval: 0, ...o }), ['max', 'ttlMs', 'cleanupInterval', 'forgetUserId']],
	['createDegradationPolicy', (o) => createDegradationPolicy(o), ['jitterMs', 'recoveryJitterMs']],
	['createBusValidator', (o) => createBusValidator(o), ['maxBytes']],
	['capabilityCookie', (o) => capabilityCookie({ secret: '0123456789abcdef', ...o }), ['previousSecret']]
];

it.each([
	['redis replay', o => createReplay(redis, o)],
	['redis stream replay', o => createReplay(redis, { storage: 'stream', ...o })],
	['postgres replay', o => createPgReplay(pg, { autoMigrate: false, cleanupInterval: 0, ...o })],
	['redis idempotency', o => createRedisIdempotency(redis, o)],
	['postgres idempotency', o => createPgIdempotency(pg, { autoMigrate: false, cleanupInterval: 0, ...o })],
	['presence', o => createPresence(redis, o)],
	['cursor', o => createCursor(redis, o)],
	['registry', o => createConnectionRegistry(redis, { identify: () => null, ...o })]
])('%s refuses the old ttl spelling before applying a default', (_name, build) => {
	expect(() => keep(build({ ttlSeconds: -1 }))).toThrow('ttlSeconds');
	for (const options of [{ ttl: 60 }, { ttl: 0 }, { ttl: undefined }, { ttl: 60, ttlSeconds: 30 }]) {
		expect(() => keep(build(options))).toThrow(/ttl was renamed to ttlSeconds \(seconds, same value\)/);
	}
	expect(() => keep(build({ ttlSeconds: 30 }))).not.toThrow();
});

it('keeps ttl in milliseconds for distributed sessions', () => {
	expect(() => keep(createDistributedSession(redis, { ttl: 3600000 }))).not.toThrow();
});

describe.each(nullDefaults)('%s: null means not set', (_factory, build, keys) => {
	it.each(keys)('%s: null takes the default', (key) => {
		expect(() => keep(build({ [key]: null }))).not.toThrow();
	});
});

describe('a refused credential option names the kind of value, never the value', () => {
	const srcDir = fileURLToPath(new URL('../../src', import.meta.url));
	const sourceFiles = (dir = srcDir) => readdirSync(dir).flatMap((name) => {
		const full = path.join(dir, name);
		if (statSync(full).isDirectory()) return sourceFiles(full);
		return name.endsWith('.js') ? [full] : [];
	});
	const parseSource = (source) => acorn.parse(source, { ecmaVersion: 'latest', sourceType: 'module', allowHashBang: true });
	const walkAst = (node, visit) => {
		if (!node || typeof node.type !== 'string') return;
		visit(node);
		for (const key in node) {
			const value = node[key];
			if (Array.isArray(value)) for (const child of value) walkAst(child, visit);
			else if (value && typeof value.type === 'string') walkAst(value, visit);
		}
	};
	const PASSWORD = 'canary-pw-0451';
	const REDIS_URL = `redis://app:${PASSWORD}@cache.internal:6379/0`;
	const PG_URL = `postgres://app:${PASSWORD}@db.internal:5432/app`;
	const WITHHELD = 'The value is not shown because this option can carry a credential.';

	/** The error a build throws, and everything a reader of the log would get: the inspected error and each console line. */
	function refusal(build) {
		const printed = [];
		const error = vi.spyOn(console, 'error').mockImplementation((...args) => { printed.push(...args); });
		const log = vi.spyOn(console, 'log').mockImplementation((...args) => { printed.push(...args); });
		let thrown;
		try { keep(build()); } catch (e) { thrown = e; }
		error.mockRestore();
		log.mockRestore();
		printed.push(...warn.mock.calls.flat());
		return { thrown, text: [inspect(thrown, { depth: 8 }), ...printed.map(String)].join('\n') };
	}

	/** Nothing of the value: not the password, not the host, not the bytes of a Buffer rendered as numbers. */
	function expectWithheld(text) {
		expect(text).not.toContain(PASSWORD);
		expect(text).not.toContain('.internal');
		expect(text).not.toMatch(/\d+,\d+,\d+/);
	}

	const carriers = (url) => [
		['a URL instance', new URL(url), 'an instance of URL'],
		['an array', [url], 'an array'],
		['a { href } wrapper', { href: url }, 'an object'],
		['a Buffer', Buffer.from(url), 'an instance of Buffer'],
		['a function', () => url, 'a function']
	];
	const bags = [
		['a JSON string', JSON.stringify({ password: PASSWORD, host: 'cache.internal' }), 'a string'],
		['an array', [{ password: PASSWORD }], 'an array'],
		['a function', () => ({ password: PASSWORD }), 'a function']
	];

	it.each(carriers(REDIS_URL))('createRedisClient url as %s', (_label, value, kind) => {
		const { thrown, text } = refusal(() => createRedisClient({ url: value, autoShutdown: false, options: { lazyConnect: true } }));
		expect(thrown.message).toBe(`redis client: url must be a string - got ${kind}. ${WITHHELD}`);
		expectWithheld(text);
	});

	it.each(bags)('createRedisClient options as %s', (_label, value, kind) => {
		const { thrown, text } = refusal(() => createRedisClient({ url: 'redis://localhost:6379', autoShutdown: false, options: value }));
		expect(thrown.message).toBe(`redis client: options must be an object - got ${kind}. ${WITHHELD}`);
		expectWithheld(text);
	});

	it.each(carriers(PG_URL))('createPgClient connectionString as %s', (_label, value, kind) => {
		const { thrown, text } = refusal(() => createPgClient({ connectionString: value, autoShutdown: false }));
		expect(thrown.message).toBe(`postgres: connectionString must be a string - got ${kind}. ${WITHHELD}`);
		expectWithheld(text);
	});

	it.each(bags)('createPgClient options as %s', (_label, value, kind) => {
		const { thrown, text } = refusal(() => createPgClient({ pool: pool(), options: value }));
		expect(thrown.message).toBe(`postgres: options must be an object - got ${kind}. ${WITHHELD}`);
		expectWithheld(text);
	});

	it.each([
		['a connection string', PG_URL],
		['a config object', { connectionString: PG_URL, password: PASSWORD }],
		['an array', [PG_URL]]
	])('createPgClient pool as %s', (_label, value) => {
		const { thrown, text } = refusal(() => createPgClient({ pool: value }));
		expect(thrown.message).toBe('postgres: pool must be a pg.Pool instance');
		expectWithheld(text);
	});

	it.each([
		['secret', 'an array', [PASSWORD + PASSWORD]],
		['secret', 'an object', { value: PASSWORD + PASSWORD }],
		['secret', 'a Buffer', Buffer.from(PASSWORD + PASSWORD)],
		['secret', 'a short string', PASSWORD],
		['secret', 'a padded string', PASSWORD[0].repeat(40)],
		['previousSecret', 'an array', [PASSWORD + PASSWORD]],
		['previousSecret', 'a short string', PASSWORD],
		['previousSecret', 'a number', 4510451]
	])('capabilityCookie %s as %s', (key, _label, value) => {
		const { thrown, text } = refusal(() => capabilityCookie({ secret: '0123456789abcdef', [key]: value }));
		expect(thrown.message).toMatch(new RegExp(`^capability-cookie: ${key} (must be|has too few)`));
		expect(text).not.toContain(PASSWORD);
		expect(text).not.toContain(PASSWORD[0].repeat(8));
		expect(text).not.toMatch(/\d+,\d+,\d+/);
	});

	it('a connection URL handed to another option never appears in the error', () => {
		const wrong = [
			() => createRedisClient({ autoShutdown: REDIS_URL, options: { lazyConnect: true } }),
			() => createRedisClient({ autoShutdown: false, keyPrefix: new URL(REDIS_URL), options: { lazyConnect: true } }),
			() => createPubSubBus(redis, { breaker: REDIS_URL }),
			() => createPgClient({ pool: pool(), autoShutdown: PG_URL }),
			() => createPgClient({ pool: pool(), metrics: PG_URL }),
			() => createReplay(redis, { storage: REDIS_URL }),
			() => createAggregateGenerationStore(redis, { namespace: 'agg', durability: REDIS_URL }),
			() => capabilityCookie({ secret: '0123456789abcdef', sameSite: REDIS_URL })
		];
		for (const build of wrong) {
			const { thrown, text } = refusal(build);
			expect(thrown.message).not.toContain('.internal');
			expect(text).not.toContain(PASSWORD);
		}
	});

	it('keeps refused names and nested values out of custom validation errors', () => {
		const secret = 'DO_NOT_SHOW';
		const raw = 'postgres://app:' + secret + '@db.internal/app';
		const reserved = 'pg_' + secret;
		const oversized = secret.repeat(7);
		const toString = vi.fn(() => raw);
		const constructor = vi.fn(() => ({ name: secret }));
		const forged = Object.create(Object.defineProperty({}, 'constructor', { get: constructor }));
		for (const build of [
			() => createPgClient({ connectionString: forged }),
			() => createPgClient({ connectionString: Object.create({ constructor: { name: secret } }) }),
			...[raw, reserved, oversized, { toString }].flatMap(value => [
				() => createJobQueue(mockPgClient(), { table: value }),
				() => createNotifyBridge(mockPgClient(), { channel: value })
			]),
			() => createAdmissionControl({ classes: { normal: [raw] } }),
			() => createAdmissionControl({ classes: { normal: [{ toString }] } }),
			() => createMetrics({ prefix: raw }).counter('events', 'example'),
			...[raw, '__' + secret, { toString }].map(value =>
				() => createMetrics().counter('events', 'example', { labelNames: [value] })),
			() => createMetrics().counter('events', 'example', { labelNames: [secret, secret] }),
			() => createCompositeRateLimit(mockRedisClient(), { dimensions: { [raw]: {}, other: {} } })
		]) {
			const { thrown, text } = refusal(build);
			expect(thrown).toBeInstanceOf(Error);
			expect(text).not.toContain(secret);
		}
		expect(toString).not.toHaveBeenCalled();
		expect(constructor).not.toHaveBeenCalled();
	});

	it('omits strings and binary data even on non-credential options', () => {
		const bare = `app:${PASSWORD}@cache.internal:6379/0?db=1`;
		const tagForged = new String(bare);
		Object.setPrototypeOf(tagForged, Object.prototype);
		tagForged.toString = String.prototype.toString;
		tagForged[Symbol.toStringTag] = 'Fake';
		const bareCases = [
			() => createPubSubBus(redis, { channel: { [bare]: 1 } }),
			() => createPubSubBus(redis, { breaker: bare }),
			() => createReplay(redis, { storage: bare }),
			() => createRedisClient({ autoShutdown: `:secret-${PASSWORD}@localhost`, options: { lazyConnect: true } }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379/0?tag=a@` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379/0/@` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379?x=@/y` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379#a@` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379//0` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379/0?next=//other` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379?p=\\\\share` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}\\\\tail@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}@cache.internal:6379 and https://docs.example` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}/part2@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}?part2@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `app:${PASSWORD}#part2@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `app:a/${PASSWORD}@cache.internal:6379/0?tag=a@` }),
			() => createPubSubBus(redis, { breaker: `:@host/0?password=a//${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `user:first@host/0?password=a//${PASSWORD} and https://docs.example` }),
			() => createPubSubBus(redis, { breaker: `user:first@host/0#a//${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD} https://part@host` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}=http://part@host` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD} a:\\/part@host` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}/x a:\\\\part@host` }),
			() => createPubSubBus(redis, { breaker: `:${PASSWORD} http://part@host` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1 and user:${PASSWORD}/p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1/0 and user:${PASSWORD}/p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1,user:${PASSWORD}/p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1 and user:${PASSWORD}?p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1 and user:${PASSWORD}#p@host2` }),
			() => createPubSubBus(redis, { breaker: `:first@host1 and :${PASSWORD}/p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@h1:6379/0\nuser:${PASSWORD}@h2:6379/0` }),
			() => createPubSubBus(redis, { breaker: `user:first@h1/0\r\nuser:${PASSWORD}@h2/0` }),
			() => createPubSubBus(redis, { breaker: `user:first@h1/0\tuser:${PASSWORD}@h2/0` }),
			() => createPubSubBus(redis, { breaker: `user:first@h1\nuser:${PASSWORD}/p@h2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1/0 and user:${PASSWORD}/p@host2?db=1` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1/0 and user:${PASSWORD}?p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:first@host1/0 and user:${PASSWORD}#p@host2` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD} @ https://part@host` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}@ https://part@host` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}@/x https://part@host` }),
			() => createPubSubBus(redis, { breaker: `[user:first@h1][user:${PASSWORD}/p@h2]` }),
			() => createPubSubBus(redis, { breaker: `user:first@h1=user:${PASSWORD}/p@h2` }),
			() => createPubSubBus(redis, { breaker: `//${PASSWORD}@host:6379/0?tag=a@` }),
			() => createPubSubBus(redis, { breaker: `//${PASSWORD}@host/0 and user:pw@h2` }),
			() => createPubSubBus(redis, { breaker: `//host/0?token=${PASSWORD} and user:pw@h2` }),
			() => createPubSubBus(redis, { breaker: `//host/0?token=${PASSWORD}&tag=a:b@c` }),
			() => createPubSubBus(redis, { channel: Symbol(`//${PASSWORD}@host:6379/0/@`) }),
			() => createPubSubBus(redis, { channel: { [`//${PASSWORD}@host:6379/0/@`]: 1 } }),
			() => createPubSubBus(redis, { channel: Symbol(`app:${PASSWORD}@cache.internal:6379//0`) }),
			() => createPubSubBus(redis, { channel: { [`app:${PASSWORD}@host//0`]: 1 } }),
			() => createPubSubBus(redis, { channel: new String(bare) }),
			() => createPubSubBus(redis, { channel: { nested: new String(bare) } }),
			() => createPubSubBus(redis, { channel: { toJSON() { return new String(bare); } } }),
			() => createPubSubBus(redis, { channel: tagForged }),
			() => createPubSubBus(redis, { channel: { nested: tagForged } })
		];
		expect(refusal(() => createPubSubBus(redis, { breaker: bare })).thrown.message)
			.not.toContain('cache.internal');
		for (const build of bareCases) {
			const { thrown, text } = refusal(build);
			expect(thrown.message).not.toContain('cache.internal');
			expect(text).not.toContain(PASSWORD);
		}
		const revoked = Proxy.revocable({}, {});
		revoked.revoke();
		for (const proxyBuild of [
			() => createPubSubBus(redis, { channel: new Proxy(new String(bare), {}) }),
			() => createPubSubBus(redis, { channel: { nested: new Proxy(new String(bare), {}) } }),
			() => createPubSubBus(redis, { channel: new Proxy(new Uint8Array(Buffer.from(PASSWORD, 'utf8')), {}) }),
			() => createPubSubBus(redis, { channel: { nested: new Proxy(new Uint8Array(Buffer.from(PASSWORD, 'utf8')), {}) } }),
			() => createPubSubBus(redis, { channel: revoked.proxy }),
			() => createRedisClient({ url: revoked.proxy, autoShutdown: false, options: { lazyConnect: true } }),
			() => createRedisClient({ options: revoked.proxy, autoShutdown: false }),
			() => createPubSubBus(redis, { breaker: `https:/\n/host/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/\n/host/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:/\t/host/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=pw1\nhttps://h2/0?a=1&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=pw1 https://h2/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=\npw1\nhttps://h2/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\n/run/redis.sock?a=1#frag&password=pw1\nhttps://h2/0?a=1&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `host1?a=1#frag\n?password=pw1\nhttps://h2/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `host1?a=1#frag\n?password=pw1\nuser:a#${PASSWORD}@h2/0` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=pw1\n//a&${PASSWORD}@h2/0` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=pw1\nuser:a/b&${PASSWORD}@h2/0` }),
			() => createPubSubBus(redis, { channel: Symbol(`postgres:app?host=h&password=pw1\nhttps://h2/0#access_token=${PASSWORD}`) }),
			() => createPubSubBus(redis, { channel: { [`postgres:app?host=h&password=pw1\nhttps://h2/0#access_token=${PASSWORD}`]: 1 } }),
			() => createPubSubBus(redis, { breaker: `{"url":"https:\\u002f\\u002fhost/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `"\\u002f\\u002f${PASSWORD}@host/0"` }),
			() => createPubSubBus(redis, { breaker: `{"url":"https://host/0\\u003ftoken=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `{"url":"//${PASSWORD}\\u0040host/0"}` }),
			() => createPubSubBus(redis, { breaker: `https:\\u002f\\u002fhost/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\u002f\\u002f${PASSWORD}@h1/0 and user:pw@h2` }),
			() => createRedisClient({ autoShutdown: `redis://${PASSWORD}=***:pw@cache.internal:6379/0`, options: { lazyConnect: true } }),
			() => createPubSubBus(redis, { breaker: `https://${PASSWORD}=***@h1/0?password=pw1` }),
			() => createPubSubBus(redis, { breaker: `//${PASSWORD}=***@h1/0?password=pw1` }),
			() => createPubSubBus(redis, { breaker: `redis://app:a/${PASSWORD}=***@cache.internal:6379/0?password=pw1` }),
			() => createPubSubBus(redis, { breaker: `user:a/${PASSWORD}=***@h1 and user:pw2@h2` }),
			() => createPubSubBus(redis, { breaker: `{"a":"https://${PASSWORD}=***@h1","b":"https://u:pw@h2"}` }),
			() => createPubSubBus(redis, { breaker: JSON.stringify(JSON.stringify(`postgres:app?host=h&password=\npw1\nhttps://h2/0?a=1&token=${PASSWORD}`)) }),
			() => createPubSubBus(redis, { breaker: JSON.stringify({ payload: JSON.stringify({ dsn: `postgres:app?host=h&password=\r\npw1\nhttps://h2/0?a=1&token=${PASSWORD}` }) }) }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `cache.internal:6379\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"postgres:app\\u003fhost=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u003fhost=h&password=pw1&token=${PASSWORD}\nhttps://h2/0` }),
			() => createPubSubBus(redis, { breaker: `foo\npostgres:app?host=h&password=${PASSWORD}\nhttps://h2/0#access_token=tail` }),
			() => createPubSubBus(redis, { breaker: `foo\npostgres:app\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\tpostgresql:app\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\n/run/redis.sock\\u003fa=1#frag&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo:bar\n/run/redis.sock\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo:bar\n\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo:bar\ncache.internal:6379\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `host1?a=1#frag\n\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\npostgres:app\\u003fhost=h&password=${PASSWORD}\nhttps://h2/0?x=1` }),
			() => createPubSubBus(redis, { breaker: `foo\n/run/redis.sock\\u003fa=1#frag&password=${PASSWORD}\nuser:pw@h2` }),
			() => createPubSubBus(redis, { breaker: JSON.stringify(`cache.internal:6379\\u003fpassword=${PASSWORD}`) }),
			() => createPubSubBus(redis, { breaker: JSON.stringify(`[::1]:6379\\u003fpassword=${PASSWORD}`) }),
			() => createPubSubBus(redis, { breaker: JSON.stringify(`foo\npostgres:app\\u003fhost=h&password=${PASSWORD}`) }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u003fhost=h\\u0026password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password\\u003d${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: JSON.stringify(`foo\npostgres:app\\u003fhost=h&password=${PASSWORD}\\u005c`) }),
			() => createPubSubBus(redis, { breaker: JSON.stringify({ dir: 'C:\\u005c', dsn: `foo\npostgres:app\\u003fhost=h&password=${PASSWORD}` }) }),
			() => createPubSubBus(redis, { breaker: JSON.stringify({ a: `foo\npostgres:app\\u003fhost=h&password=${PASSWORD}`, b: 'postgres:app?host=h&password=pw1', c: 'x\\u005c' }) }),
			() => createPubSubBus(redis, { breaker: `{"a":"\\u005cx","b":"postgres:app\\\\u003fhost=h&\\u0070assword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `{"u":"https:\\u005cu002f\\u005cu002fhost/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `\\u005b::1\\u005d:6379?password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"\\u005b::1\\u005d:6379?password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `foo\\u005bpostgres:app?host=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\\u000apostgres:app?host=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&pass\\u0009word=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\npostgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\n/run/redis.sock?a=1#frag&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"postgres:app?host=h&pass\\tword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"host1?a=1#frag\\n?password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:\\\\node1.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:\\\\tenant.internal/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:/\\redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\token_${PASSWORD}@cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `https:\\\\\\u005b::1\\u005d/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `{"u":"http:\\u005c\\u005credis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"u":"http:\\u005c\\u005credis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\u005c\\u005capi.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:\\u005c\\u005capi.internal/0?password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\u005c\\u005ctoken_${PASSWORD}@cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `http:\\u005c/node.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:\\u002f\\u005cnode.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `{"u":"http:\\u005cu005c\\u005cu005credis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:\\\\node1.internal/0\\u0023access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:/\\node.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:\\/api.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\token_${PASSWORD}\\u0040cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: JSON.stringify({ u: `http:\\\\redis.internal/0\\u003ftoken=${PASSWORD}` }) }),
			() => createPubSubBus(redis, { breaker: `http:\\\\api.internal/0\nfoo\npostgres:app\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\share\\dir\nfoo\npostgres:app\\u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\api.internal/0\n/run/redis.sock\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\api.internal/0\n\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\u2028postgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\u00a0postgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\ufeffpostgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:\\redis.internal/0?token=${PASSWORD} and https://docs.example` }),
			() => createPubSubBus(redis, { breaker: `http:/redis.internal/0?token=${PASSWORD} http://h2/0?x=1` }),
			() => createPubSubBus(redis, { breaker: `http:\\redis.internal/0?token=${PASSWORD} \\\\share\\dir` }),
			() => createPubSubBus(redis, { breaker: `foo\nhttp:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\nhttp:\\redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"u":"foo\\nhttp:/redis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"u":"foo\\u000ahttp:/redis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `url:http:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https:redis.internal/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `ws:redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `file:C:/secret/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\token_${PASSWORD}\\u005cu0040cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `["\\\\\\\\token_${PASSWORD}\\\\u005cu0040cache.internal/0"]` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0\\u005cu005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:\\redis.internal/0\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\cache.internal/0\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\/node.internal/0\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:/\\redis.internal/0\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis://app:${PASSWORD}=***\\u0040cache.internal:6379/0?db=1` }),
			() => createPubSubBus(redis, { breaker: `{"url":"https://${PASSWORD}=***\\\\u0040h1/0?a=1"}` }),
			() => createPubSubBus(redis, { breaker: `\\u002f\\u002f${PASSWORD}=***@h1/0\npostgres:app?host=h&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `user\\u003a${PASSWORD}=***@h1/0\npostgres:app?host=h&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}=***\\u0040h1/0\npostgres:app?host=h&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `\\\\u:pw@h1/0\nfoo\npostgres:app\\u005cu003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\u:pw@h1/0\nfoo:bar\n/run/redis.sock\\u005cu003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\u:pw@h1/0\nfoo:bar\n\\u005cu003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=pw1&token=${PASSWORD}\nhttps://h2/0?a=1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=pw1#access_token=${PASSWORD}\nhttps://h2/0?a=1` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=pw1&token=${PASSWORD}\nuser:pw2@h2/0` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=pw1&token=${PASSWORD}\n//u:p@h2/0` }),
			() => createPubSubBus(redis, { breaker: `?host=h&password=pw1&token=${PASSWORD}\nhttps://h2/0?a=1` }),
			() => createPubSubBus(redis, { breaker: `cache.internal:6379?password=pw1&token=${PASSWORD}\nhttps://h2/0?a=1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u003fhost=h&password=pw1&token=${PASSWORD}\nhttps://h2/0?a=1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=***1&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=***a#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=***a&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=\n***a&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=***1&x=1\nhttps://${PASSWORD}=***\\u0040h2/0` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=***1&x=1\n//${PASSWORD}=***\\u0040h2/0` }),
			() => createPubSubBus(redis, { breaker: `https://u:pw1@h1/p\ncustom://user:${PASSWORD}=***@h2/p` }),
			() => createPubSubBus(redis, { breaker: `https://u:pw1@h1/p\nfoo\ncustom://user:${PASSWORD}=***\\u0040h2/0` }),
			() => createPubSubBus(redis, { breaker: `redis://app:${PASSWORD}?rest\\u0040cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `redis://app:${PASSWORD}#rest\\u005cu0040cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `redis://app:${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `//${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `http:/${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `user:${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `redis://app:${PASSWORD}?password=x&rest@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `https://u:pw1@h1/p\ncustom://app:${PASSWORD}?password=***&x@h2/p` }),
			() => createPubSubBus(redis, { breaker: `what?\nhttps://u:pw1@h1/p\nrediss://${PASSWORD}&password=***@h2/p` }),
			() => createPubSubBus(redis, { breaker: `user\\u003a${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `\\u002f\\u002f${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `http\\u003a\\u002f\\u002fapp:${PASSWORD}?password=x@cache.internal:6379` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=***&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=***#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=***&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres://db.internal/app?password=p@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres://db.internal/app?user=alice@corp&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=p@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `cache.internal:6379?password=p@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `[::1]:6379?password=p@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https://api.internal/users?email=alice@example.com&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https://api.internal/users?token=t@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `https://hooks.internal/in#access_token=t@${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `//api.internal/users?email=alice@example.com&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `http:/api.internal/users?email=alice@example.com&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis://app:pw1@cache.internal:6379/0?email=a@b&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres://db.internal/app?user=alice\\u0040corp&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&password=\t&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?password=&token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?host=h&token=${PASSWORD}&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?token=${PASSWORD}&password=***` }),
			() => createPubSubBus(redis, { breaker: `err: {"dsn":"postgres:app?host=h&password=","token":"${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?token=${PASSWORD}&next=https://h2/0?x=1&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?token=${PASSWORD}&next=http:/h2/0?x=1&password=` }),
			() => createPubSubBus(redis, { breaker: `[::1]:5432?token=${PASSWORD}&next=http://h2?x=1&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?token=${PASSWORD}&next=https://h2/0#frag&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?token=${PASSWORD}&next=//h2&password=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?token=${PASSWORD}&x=a:b#frag@c&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `?token=${PASSWORD}&host=db.internal:5432&password=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `/run/redis.sock?token=${PASSWORD}&host=db.internal:5432&password=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `db.internal?token=${PASSWORD}&host=h:5432&password=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?token=${PASSWORD}&next=https://h2/0?x=1&\\u0070assword=pw1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u003ftoken=${PASSWORD}&next=https://h2/0?x=1&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app\\u005cu003ftoken=${PASSWORD}&next=https://h2/0?x=1&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `postgres:app?token=${PASSWORD}&next=https://h2/0?x=1&p\\tassword=pw1` }),
			() => createPubSubBus(redis, { breaker: `foo\\n/run/redis.sock?token=${PASSWORD}&next=https://h2/0#frag&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `?token=${PASSWORD}&host=db.internal:5432&p\\tassword=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `a&b\\n?token=${PASSWORD}&host=db.internal:5432&password=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `?token=${PASSWORD}&host=db.internal:5432&\\\\u0070assword=pw1&user=alice@corp` }),
			() => createPubSubBus(redis, { breaker: `\\\\${PASSWORD}@h1/0\npostgres:app?host=h&p\\tassword=pw1` }),
			() => createPubSubBus(redis, { breaker: `host/\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `/sock/\\u003fa=${PASSWORD}#&password=1` }),
			() => createPubSubBus(redis, { breaker: `/var/run/\\u0070g.sock\\u003fa=${PASSWORD}#&password=1` }),
			() => createPubSubBus(redis, { breaker: `host/\n\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `host\\\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `\\\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `/sock\\\\u003fa=${PASSWORD}#&password=1` }),
			() => createPubSubBus(redis, { breaker: `postgres:db\\\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `h\\\\u0061ost\\u003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `host\\\\u003f\\\\u0070assword=${PASSWORD} \\\\x@h` }),
			() => createPubSubBus(redis, { breaker: `host\\\\u003f\\\\u0070assword=${PASSWORD}&b=c:d@e` }),
			() => createPubSubBus(redis, { breaker: `host/\\u003f\\\\u0070assword=${PASSWORD} \\\\x@h` }),
			() => createPubSubBus(redis, { breaker: `postgres:${PASSWORD}?a=1&\\u0070assword=2\\u005cu0040h` }),
			() => createPubSubBus(redis, { breaker: `u:${PASSWORD} host?a=1&\\u0070assword=2 \\u005cu0040h` }),
			() => createPubSubBus(redis, { breaker: `h1\\u005cu003f${PASSWORD}?password=2&password=1` }),
			() => createPubSubBus(redis, { breaker: `host\\u005cu005cu005cu005cu005cu005cu003fa=${PASSWORD}&//h/p?x&password=1` }),
			() => createPubSubBus(redis, { breaker: `\\\\h1\\u005cu005cu005cu005cu005cu005cu003fa=${PASSWORD}?x&password=1` }),
			() => createPubSubBus(redis, { breaker: '\\u005c' + 'u005c'.repeat(14) + `u0061 foo\\npostgres:app?host=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: '\\u005c' + 'u005c'.repeat(14) + `u0061 postgres:app?host=h&p\\tassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: '{"a":"' + '\\u005c' + 'u005c'.repeat(16) + `u0061 foo\\u005cnhttp:/redis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: '\\u005c' + 'u005c'.repeat(13) + `u0061 host\\\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: 'postgres:app\\u005c' + 'u005c'.repeat(15) + `u003fhost=h&password=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: 'host' + '\\'.repeat(65536) + `u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\cache.internal/0\\\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\cache.internal/0\\\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\${PASSWORD}\\\\u0040cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\cache.internal/0\\u005c\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/\\\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\u1234.internal/0\\\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\u1234.internal/0\\\\u003fpassword=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `\\\\u1234${PASSWORD}\\\\u0040cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\Udead.internal/0\\\\u0023${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:/\\u1234.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `/\\u1234${PASSWORD}\\u0040cache.internal/0` }),
			() => createPubSubBus(redis, { breaker: `redis:\\\\u003f.internal/0\\\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:/\\u003f.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\u005c\\u005cu1234.internal/0\\\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:\\u002f\\u005cu1234.internal/0\\u005cu003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `redis:/\t\\u1234.internal/0\\u003ftoken=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\nht\ttp:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\nhttp\t:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `foo\nhttps\n:redis.internal/0#access_token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"u":"foo\\nht\\ttp:/redis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `foo\nht\ttp:/redis.internal/0?token=${PASSWORD} and https://docs.example` }),
			() => createPubSubBus(redis, { breaker: `\`http:/redis.internal/0?token=${PASSWORD}\`` }),
			() => createPubSubBus(redis, { breaker: `[url]http:/redis.internal/0?token=${PASSWORD}` }),
			() => createPubSubBus(redis, { breaker: `err: {"u":"foo\\u007fhttp:/redis.internal/0?token=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0?token=${PASSWORD} and https://docs.example` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0?token=${PASSWORD}&password=pw1` }),
			() => createPubSubBus(redis, { breaker: `{"dir":"C:\\u005c","dsn":"postgres:app?host=h&\\u005cu0070assword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `{"a":"line1\\nline2","b":"postgres:app?host=h&\\u005cu0070assword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `{"u":"foo\\npostgres:app?host=h&\\u005cu0070assword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: JSON.stringify({ dir: 'C:\\u005c', dsn: `postgres:app?host=h&\\u0070assword=${PASSWORD}` }) }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"postgres:app?host=h&\\u0070assword=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"p\\u006fstgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\u0020postgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `err: {"url":"foo\\fpostgres:app?host=h&password=${PASSWORD}"}` }),
			() => createPubSubBus(redis, { breaker: `http:\\\\redis.internal/0?token=${PASSWORD}\nfoo\npostgres:app\\u003fhost=h&password=pw2` }),
			() => createPubSubBus(redis, { breaker: `foo\\u0020postgres:app?host=h&password=${PASSWORD} and http:\\\\redis.internal/0?token=tok2` }),
			() => createPubSubBus(redis, { channel: Symbol(`{"url":"postgres:app?host=h&\\u0070assword=${PASSWORD}"}`) })
		]) {
			const { thrown, text } = refusal(proxyBuild);
			expect(thrown.name).toBe('Error');
			expect(text).not.toContain(PASSWORD);
			expect(text).not.toContain(Buffer.from(PASSWORD, 'utf8').slice(0, 4).join(','));
		}
		for (const text of ['private-path', 'private-key', 'private-token', 'private-user']) {
			const { thrown } = refusal(() => createPubSubBus(redis, { breaker: text }));
			expect(thrown.message).not.toContain(text);
		}
		for (const queryDsn of [
			`postgres:app?host=h&password=${PASSWORD}`,
			`postgresql:app?host=h&password=${PASSWORD}&sslmode=require`,
			`?host=h&password=${PASSWORD}`,
			`/run/redis.sock?password=${PASSWORD}`,
			`cache.internal:6379?password=${PASSWORD}`,
			`postgres:app?host=h&password=${PASSWORD}&x=//y`,
			`/run/redis.sock?password=${PASSWORD}&x=//y`,
			`?host=h&password=${PASSWORD}&x=//y`,
			`cache.internal:6379?password=${PASSWORD}&x=//y`,
			`foo\n/run/redis.sock?a=1#frag&password=${PASSWORD}\nuser:pw2@h2/0`,
			`foo\n/run/redis.sock?password=a#${PASSWORD}\nuser:pw2@h2/0`,
			`host1?a=1#frag\n?password=${PASSWORD}\nuser:pw2@h2/0`
		]) {
			const { thrown, text } = refusal(() => createPubSubBus(redis, { breaker: queryDsn }));
			expect(thrown.message).not.toContain('password=');
			expect(text).not.toContain(PASSWORD);
			expect(text).not.toContain('pw2');
		}

		const secretBuf = Buffer.from(PASSWORD, 'utf8');
		const secretBytes = new Uint8Array(secretBuf);
		const bytePattern = secretBuf.slice(0, 4).join(',');
		let getterReads = 0;
		const statefulGetter = {};
		Object.defineProperty(statefulGetter, 'buf', {
			enumerable: true,
			get() { return getterReads++ === 0 ? secretBuf : {}; }
		});
		for (const build of [
			() => createPubSubBus(redis, { channel: secretBuf }),
			() => createPubSubBus(redis, { channel: secretBytes }),
			() => createPubSubBus(redis, { channel: new ArrayBuffer(16) }),
			() => createPubSubBus(redis, { channel: { nested: secretBuf, arr: [secretBytes] } }),
			() => createPubSubBus(redis, { channel: { toJSON() { return secretBuf; } } }),
			() => createPubSubBus(redis, { channel: { nested: { toJSON() { return secretBuf; } }, arr: [{ toJSON() { return secretBytes; } }] } }),
			() => createPubSubBus(redis, { channel: statefulGetter })
		]) {
			const { thrown, text } = refusal(build);
			expect(thrown.message).toContain('got a value of type object');
			expect(text).not.toContain(PASSWORD);
			expect(text).not.toContain(bytePattern);
			expect(text).not.toContain('"type":"Buffer"');
		}
		expect(getterReads).toBe(0);
	});

	it('keeps masked diagnostics for invalid metric samples', () => {
		const counter = createMetrics().counter('retries_total', 'Retries');
		const { thrown } = refusal(() => counter.inc(undefined, REDIS_URL));
		expect(thrown.message).toContain('redis://***@cache.internal:6379/0');
		expect(thrown.message).not.toContain(PASSWORD);
	});

	it('rejects large ordinary options without converting or traversing them', () => {
		const serialize = vi.fn(() => 'private-token');
		const invalid = { contents: 'private-token'.repeat(10000), toJSON: serialize };
		const { thrown } = refusal(() => createPubSubBus(redis, { channel: invalid }));
		expect(thrown.message).toContain('got a value of type object');
		expect(serialize).not.toHaveBeenCalled();
	});

	it.each(['#', '/', '?'])('createRedisClient: a url the parser refuses (%s in the password) is not shown at all', (char) => {
		const canary = 'canary-pw-7713';
		const url = `redis://app:${canary}${char}rest@cache.internal:6379`;
		const { thrown, text } = refusal(() => createRedisClient({ url, autoShutdown: false, options: { lazyConnect: true } }));
		expect(text).not.toContain(canary);
		expect(thrown).toBeInstanceOf(TypeError);
		expect(thrown.code).toBeUndefined();
		expect(thrown.message).toBe('redis: failed to create client (ERR_INVALID_URL); the url is not shown because it can carry a credential');
		// The parser's error carries the whole string as `input`; only its name and code remain.
		expect(thrown.cause.name).toBe('TypeError');
		expect(thrown.cause.code).toBe('ERR_INVALID_URL');
		expect(Object.keys(thrown.cause)).toEqual(['code']);
		const shown = inspect(thrown, { depth: 4 });
		expect(shown).not.toContain(canary);
		expect(shown).not.toContain('rest@');
		expect(shown).not.toContain('.internal');
	});

	it.each(['#', '/', '?', '@', ':', '\\'])('createRedisClient: refuses an encoded %s in the host name', delimiter => {
		const { thrown, text } = refusal(() => createRedisClient({ url: 'redis://cache' + encodeURIComponent(delimiter) + 'canary:6379', autoShutdown: false, options: { lazyConnect: true } }));
		expect(thrown.message).toBe('redis: failed to create client (ERR_INVALID_URL); the url is not shown because it can carry a credential');
		expect(text).not.toContain('canary');
	});

	it.each(['http://', 'redis+tls://', 'postgres://'])('createRedisClient: refuses the scheme %s without showing the address', scheme => {
		const { thrown, text } = refusal(() => createRedisClient({ url: scheme + 'app:canary-pw-7713@cache.internal:6379', autoShutdown: false, options: { lazyConnect: true } }));
		expect(thrown.message).toBe('redis: failed to create client (ERR_INVALID_URL_SCHEME); the url is not shown because it can carry a credential');
		expect(text).not.toContain('canary');
		expect(text).not.toContain('cache.internal');
	});

	it('createRedisClient: hands the driver an address that every supported version reads alike', () => {
		for (const [url, expected] of [
			['redis://app:back\\slash@cache:6380/2', { host: 'cache', port: 6380, username: 'app', password: 'back\\slash', db: 2 }],
			['app:br[ack]et@cache:6380', { host: 'cache', port: 6380, username: 'app', password: 'br[ack]et' }],
			['redis://app:pw@m\u00fcnchen.example:6390/2', { host: 'xn--mnchen-3ya.example', port: 6390, username: 'app', password: 'pw', db: 2 }],
			['valkey://app:pw@cache:6380/2', { host: 'cache', port: 6380, username: 'app', password: 'pw', db: 2 }],
			['tcp://10.0.0.1:6380', { host: '10.0.0.1', port: 6380 }],
			['valkeys://cache:6380', { host: 'cache', port: 6380, tls: true }],
			['REDISS://cache:6380', { host: 'cache', port: 6380, tls: true }],
			['//cache:6380/2', { host: 'cache', port: 6380, db: 2 }],
			['redis://cache:6380\n', { host: 'cache', port: 6380 }],
			['cache:6380', { host: 'cache', port: 6380 }],
			['[::1]:6380', { host: '::1', port: 6380 }],
			['6380', { host: 'localhost', port: 6380 }],
			['localhost:6380/', { host: 'localhost', port: 6380 }],
			['localhost:6380/?db=1', { host: 'localhost', port: 6380, db: 1 }],
			['app:pw@cache:6380', { host: 'cache', port: 6380, username: 'app', password: 'pw' }],
			['unix:///run/redis.sock?db=3', { path: '/run/redis.sock', db: 3 }],
			['redis+unix:///run/redis.sock', { path: '/run/redis.sock' }],
			['/run/redis.sock?db=3', { path: '/run/redis.sock', db: 3 }]
		]) {
			const client = keep(createRedisClient({ url, autoShutdown: false, options: { lazyConnect: true } }));
			expect(client.redis.options).toMatchObject(expected);
			// ioredis 5.10 connects to a socket with this name.
			expect(client.redis.options.path).not.toBe('/');
		}
	});

	it.each(['#', '/', '?'])('createPgClient: a pool error refusing the connection string (%s in the password) does not carry it', async (char) => {
		const canary = 'canary-pw-7713';
		const refused = () => {
			// The URL parser's own error, as an older pg-connection-string passes it on: `input` is the whole string.
			try { new URL(`postgres://app:${canary}${char}rest@db.internal:5432/app`); } catch (e) { return e; }
			throw new Error('the URL parser accepted the connection string');
		};
		const throwing = { query() { throw refused(); }, connect() { throw refused(); }, on() {}, end: async () => {} };
		const rejecting = { query: async () => { throw refused(); }, connect: async () => { throw refused(); }, on() {}, end: async () => {} };
		for (const external of [throwing, rejecting]) {
			const client = createPgClient({ pool: external });
			for (const call of [() => client.query('SELECT 1'), () => client.connect()]) {
				let error;
				try { await call(); } catch (e) { error = e; }
				expect(error).toBeInstanceOf(TypeError);
				expect(error.code).toBe('ERR_INVALID_URL');
				expect(error.input).toBe('[redacted: unparsable url]');
				expect(inspect(error, { depth: 4 })).not.toContain(canary);
			}
			await client.end();
		}
	});

	it.each(['#', '/', '?'])('createPgClient: createClient() with a connection string the parser refuses (%s) does not carry it', async (char) => {
		const canary = 'canary-pw-7713';
		const client = createPgClient({ connectionString: `postgres://app:${canary}${char}rest@db.internal:5432/app`, autoShutdown: false });
		let error;
		try { client.createClient(); } catch (e) { error = e; }
		expect(error?.code).toBe('ERR_INVALID_URL');
		expect(inspect(error, { depth: 4 })).not.toContain(canary);
		await client.end();
	});

	it('refusals use the shared formatters for caller input', () => {
		// Values a refusal may print without a formatter: a type name, a length,
		// a literal, and the server's own version reply.
		const allowed = (node) => node.type === 'Literal' ||
			(node.type === 'UnaryExpression' && node.operator === 'typeof') ||
			(node.type === 'MemberExpression' && node.property.name === 'length') ||
			(node.type === 'CallExpression' && ['describeValue', 'describeKind', 'describeArgument'].includes(node.callee.name)) ||
			(node.type === 'ConditionalExpression' && allowed(node.consequent) && allowed(node.alternate)) ||
			(node.type === 'TemplateLiteral' && (node.expressions.length === 0 ||
				(node.quasis[0].value.cooked === '' && allowed(node.expressions[0])))) ||
			(node.type === 'MemberExpression' && node.object.name === 'support');
		const endsWithGot = (node) => {
			if (node.type === 'Literal') return typeof node.value === 'string' && /\bgot\s*$/.test(node.value);
			if (node.type === 'TemplateLiteral') return /\bgot\s*$/.test(node.quasis.at(-1).value.cooked);
			return node.type === 'BinaryExpression' && node.operator === '+' && endsWithGot(node.right);
		};
		const raw = [];
		for (const file of sourceFiles()) {
			const source = readFileSync(file, 'utf8');
			// A cooked string containing "got" needs the literal text or an
			// escape. Keep escaped spellings and line continuations in scope.
			if (!source.includes('got') && !source.includes('\\')) continue;
			const where = (node) => `${path.relative(srcDir, file).split(path.sep).join('/')}: ${source.slice(node.start, node.end)}`;
			walkAst(parseSource(source), (node) => {
				if (node.type === 'TemplateLiteral') {
					node.expressions.forEach((expression, i) => {
						if (/\bgot\s*$/.test(node.quasis[i].value.cooked) && !allowed(expression)) raw.push(where(expression));
					});
				} else if (node.type === 'BinaryExpression' && node.operator === '+' && endsWithGot(node.left) && !allowed(node.right)) {
					raw.push(where(node.right));
				}
			});
		}
		expect(raw).toEqual([]);
	}, 30000); // This checks the entire source tree, including filesystem I/O.

	it('every factory option declared as a credential is one of the options pinned above', () => {
		const declared = [];
		for (const file of sourceFiles()) {
			const source = readFileSync(file, 'utf8');
			// A credential() identifier is literal text or contains a Unicode escape.
			if (!source.includes('credential') && !source.includes('\\u')) continue;
			const ast = parseSource(source);
			walkAst(ast, (node) => {
				if (node.type !== 'CallExpression' || node.callee.name !== 'defineOptions') return;
				const schema = node.arguments[1];
				if (schema?.type !== 'ObjectExpression') return;
				for (const property of schema.properties) {
					if (property.value?.type === 'CallExpression' && property.value.callee.name === 'credential') {
						declared.push(path.relative(srcDir, file).split(path.sep).join('/') + ' ' + property.key.name);
					}
				}
			});
		}
		expect(declared.sort()).toEqual([
			'capability-cookie.js previousSecret',
			'capability-cookie.js secret',
			'postgres/index.js connectionString',
			'postgres/index.js options',
			'postgres/index.js pool',
			'redis/index.js options',
			'redis/index.js url'
		]);
	});
});

describe('null takes the default, observed', () => {
	it('a null fence keyPrefix writes the default fence: key', async () => {
		const fence = createRedisFence(redis, { keyPrefix: null });
		await fence.acquire('t1', 'f1', 30);
		expect(await redis.redis.get(redis.key('fence:t1'))).toBe('f1');
	});

	it('the caller options object is not modified', () => {
		const options = { size: null, ttlSeconds: null };
		keep(createReplay(redis, options));
		expect(options).toEqual({ size: null, ttlSeconds: null });
	});

	it('a null pub/sub systemChannel still turns the health events off', async () => {
		// open() subscribes the connection to the system channel; the default
		// channel shows the comparison is live.
		const breaker = createCircuitBreaker();
		const platform = mockPlatform();
		const announcing = keep(createPubSubBus(redis, { breaker }));
		const heard = mockWs();
		await announcing.hooks.open(heard, { platform });
		expect(heard.isSubscribed('__realtime')).toBe(true);
		const silent = keep(createPubSubBus(redis, { breaker, systemChannel: null }));
		const quiet = mockWs();
		await silent.hooks.open(quiet, { platform });
		expect(quiet.isSubscribed('__realtime')).toBe(false);
		expect(platform.subscribed).toEqual([]);
	});
});

describe('values shared with the in-memory plugins read the same way', () => {
	it('group meta is shallow-copied as the in-memory groups plugin copies it', async () => {
		const meta = { tier: 'vip' };
		const vip = keep(createGroup(redis, 'vip-room', { meta }));
		meta.tier = 'changed';
		expect(await vip.getMeta()).toEqual({ tier: 'vip' });
		const empty = keep(createGroup(redis, 'empty-room', { meta: {} }));
		expect(await empty.getMeta()).toEqual({});
	});

	it('cursor viewport and backpressure keys are checked as the in-memory plugin checks them', () => {
		const before = unknownWarnings().length;
		keep(createCursor(redis, { viewport: { enabled: true, paddng: 8 }, backpressure: { enabled: true, maxBuffered: 1 } }));
		keep(createCursor(redis, { viewport: { enabled: true, paddng: 8 }, backpressure: { enabled: true, maxBuffered: 1 } }));
		expect(unknownWarnings().slice(before)).toEqual([
			"[extensions] unknown createCursor option(s): viewport.paddng (did you mean 'viewport.padding'?), backpressure.maxBuffered - " +
			'not recognized by createCursor and ignored. Check the spelling against the documented options (RedisCursorOptions in redis/cursor.d.ts).'
		]);
		// The shorthand `true` has no keys to check.
		keep(createCursor(redis, { viewport: true, backpressure: true }));
		expect(unknownWarnings().slice(before)).toHaveLength(1);
	});

	it('replay maxTopics is a documented key on every backend', () => {
		const before = unknownWarnings().length;
		keep(createReplay(redis, { maxTopics: 50 }));
		keep(createReplay(redis, { maxTopics: 50, storage: 'stream' }));
		keep(createPgReplay(pg, { maxTopics: 50 }));
		expect(unknownWarnings().slice(before)).toEqual([]);
	});

	// As the in-memory lock, session, smooth and webhook-control factories
	// read `options ?? {}`.
	it.each([
		['createDistributedLock', () => createDistributedLock(redis, null)],
		['createDistributedSession', () => createDistributedSession(redis, null)],
		['createSmoothCluster', () => createSmoothCluster(redis, null)],
		['createRetryBudget', () => createRetryBudget(redis, null)],
		['createWebhookBreaker', () => createWebhookBreaker(redis, null)],
		['createWebhookAdmission', () => createWebhookAdmission(redis, null)],
		['createCrdtCluster', () => createCrdtCluster(redis, null)]
	])('%s takes a null options object as no options', (_name, build) => {
		expect(() => keep(build())).not.toThrow();
	});
});

describe('construction-rate behaviour', () => {
	it('a per-room factory warns once for a typo shared by every room', () => {
		const before = unknownWarnings().length;
		for (let i = 0; i < 5; i++) keep(createGroup(redis, `room-${i}`, { memberTTL: 60 }));
		expect(unknownWarnings().slice(before)).toEqual([
			"[extensions] unknown createGroup option(s): memberTTL (did you mean 'memberTtl'?) - not recognized by createGroup " +
			'and ignored. Check the spelling against the documented options (RedisGroupOptions in redis/groups.d.ts).'
		]);
	});

	it('createReplay with storage stream reports a typo once across both entry points', () => {
		const before = unknownWarnings().length;
		keep(createReplay(redis, { storage: 'stream', idempotencyTTL: 60 }));
		expect(unknownWarnings().slice(before)).toHaveLength(1);
	});

	it('the metric options form warns for a key the instrument ignores and judges allowNegative', () => {
		const before = unknownWarnings().length;
		metrics.counter('typed_total', 'Typed', { labelNames: ['a'], buckets: [1] });
		expect(unknownWarnings().slice(before)).toEqual([
			"[extensions] unknown counter() / gauge() option(s): buckets - not recognized by counter() / gauge() and ignored. " +
			'Check the spelling against the documented options (MetricOptions in prometheus/index.d.ts).'
		]);
		expect(() => metrics.histogram('typed_seconds', 'Typed', { allowNegative: 'yes' }))
			.toThrow('metric: allowNegative must be true or false - got a string of 3 UTF-16 code units.');
		expect(() => metrics.histogram('typed2_seconds', 'Typed', { allowNegative: true, buckets: [-1, 1] })).not.toThrow();
	});

	it('migrate and validateSchema judge their options before any I/O', async () => {
		const before = unknownWarnings().length;
		await expect(migrate(null, { store: 'nope', lockTimeout: 1 })).rejects.toThrow('unknown store');
		await expect(validateSchema(null, { store: 'nope', tabel: 'x' })).rejects.toThrow('unknown store');
		expect(unknownWarnings().slice(before)).toEqual([
			"[extensions] unknown migrate option(s): lockTimeout (did you mean 'lockTimeoutMs'?) - not recognized by migrate and ignored. " +
			'Check the spelling against the documented options (PostgresMigrationOptions in postgres/index.d.ts).',
			"[extensions] unknown validateSchema option(s): tabel (did you mean 'table'?) - not recognized by validateSchema and ignored. " +
			'Check the spelling against the documented options (PostgresSchemaOptions in postgres/index.d.ts).'
		]);
	});

	it('migrateReplayToStream reports an unknown key', async () => {
		const before = unknownWarnings().length;
		await migrateReplayToStream(redis, { topics: [], dryrun: true });
		expect(unknownWarnings().slice(before)).toHaveLength(1);
		expect(unknownWarnings().at(-1)).toContain("dryrun (did you mean 'dryRun'?)");
	});
});
