import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import ts from 'typescript';
import { inventoryMarkdown } from '../scripts/check-doc-code.js';
import { npmCli } from './helpers/npm-cli.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');

function run(command, args, cwd) {
	const result = spawnSync(command, args, { cwd, encoding: 'utf8', timeout: 60_000 });
	expect(result.error, result.stderr).toBeUndefined();
	expect(result.status, result.stdout + result.stderr).toBe(0);
	return result.stdout;
}

// Five separately bounded subprocesses run in sequence before the in-process type checks.
it('resolves its boot-banner version and typechecks consumers from the packed package', () => {
	const workRoot = join(root, '.cross-repo-gate');
	mkdirSync(workRoot, { recursive: true });
	const work = mkdtempSync(join(workRoot, 'declarations-'));
	try {
		const npm = npmCli('packed declarations test');
		const packed = JSON.parse(run(process.execPath, [npm, 'pack', '--json', '--ignore-scripts', '--pack-destination', work], root));
		const installed = join(work, 'node_modules/svelte-adapter-uws-extensions');
		mkdirSync(installed, { recursive: true });
		// Relative paths: GNU tar (Git Bash, Linux) reads a drive-letter path as host:path.
		run('tar', ['-xf', packed[0].filename, '--strip-components=1', '-C', 'node_modules/svelte-adapter-uws-extensions'], work);
		const manifest = JSON.parse(readFileSync(join(work, 'node_modules/svelte-adapter-uws-extensions/package.json'), 'utf8'));
		const redisTypes = join(installed, 'src/redis');
		for (const file of readdirSync(redisTypes).filter(name => name.endsWith('.d.ts'))) {
			expect(readFileSync(join(redisTypes, file), 'utf8'), file).not.toMatch(/client: RedisClient\b(?! \| RedisClusterClient)/);
		}
		expect(manifest.dependencies['@types/pg']).toEqual(expect.any(String));
		writeFileSync(join(work, 'version-consumer.mjs'), `
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
const entry = import.meta.resolve('svelte-adapter-uws-extensions/testing');
if (!entry.startsWith('file:') || !existsSync(fileURLToPath(entry))) throw new Error('Missing testing entry');
let directory = dirname(fileURLToPath(entry));
let version;
for (let depth = 0; depth < 12; depth++) {
  const candidate = join(directory, 'package.json');
  if (existsSync(candidate)) {
    const pkg = JSON.parse(readFileSync(candidate, 'utf8'));
    if (pkg.name === 'svelte-adapter-uws-extensions' && typeof pkg.version === 'string') {
      version = pkg.version;
      break;
    }
  }
  const parent = dirname(directory);
  if (parent === directory) break;
  directory = parent;
}
if (!version) throw new Error('Testing entry has no readable owning package version');
process.stdout.write(version);
`);
		expect(run(process.execPath, ['version-consumer.mjs'], work)).toBe(JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).version);
		writeFileSync(join(work, 'task-consumer.mjs'), `
import assert from 'node:assert/strict';
import { createTaskRunner, TaskEnqueueCapacityError } from 'svelte-adapter-uws-extensions/postgres/tasks';
import { mockPgClient } from 'svelte-adapter-uws-extensions/testing';
const tasks = createTaskRunner(mockPgClient(), { maxPending: 2, maxPendingPerUser: 1, maxPendingBytes: 128,
  forgetIdentity: () => ({ tenantId: 'demo', userId: 'authenticated-user' }),
  recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
const published = [];
async function enqueueJob(input) {
  try {
    const id = await tasks.enqueue('simulate-work', { input });
    published.push(await tasks.counts());
    return { id };
  } catch (error) {
    if (error instanceof TaskEnqueueCapacityError) return { code: error.code, limit: error.limit };
    throw error;
  }
}
try {
  assert.equal(typeof (await enqueueJob({ duration: 1 })).id, 'string');
  assert.deepEqual(await enqueueJob({ duration: 1 }), { code: 'TASK_ENQUEUE_CAPACITY', limit: 'maxPendingPerUser' });
  assert.equal(published.length, 1);
  assert.equal((await tasks.list()).length, 1);
} finally { tasks.destroy(); }
`);
		run(process.execPath, ['task-consumer.mjs'], work);
		const guide = readFileSync(join(installed, 'MIGRATION.md'), 'utf8');
		const examples = inventoryMarkdown(guide, 'MIGRATION.md').filter(block =>
			block.language === 'ts' && block.content.includes('type GroupSubscription =')
		);
		expect(examples).toHaveLength(1);
		writeFileSync(join(work, 'consumer.ts'), `
import { createDistributedSession, type DistributedSessionOptions } from 'svelte-adapter-uws-extensions/redis/session';
import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';
import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';
import type { SmoothCluster, SmoothClusterHandlers } from 'svelte-adapter-uws-extensions/redis/smooth';
// An app that wraps the handlers with three arguments keeps compiling.
export function wrapLeave(cluster: SmoothCluster, handlers: SmoothClusterHandlers) {
  cluster.onMessage({ ...handlers, onLeave: (topic: string, identity: string, origin: string) => { handlers.onLeave?.(topic, identity, origin); } });
}
import { createClusterClock } from 'svelte-adapter-uws-extensions/redis/clock';
import { createClockSkewSampler } from 'svelte-adapter-uws-extensions/redis/clock-skew';
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';
import { createReplay as redisReplay, type ReplayPublishOutcome } from 'svelte-adapter-uws-extensions/redis/replay';
import { createDeadLetter as redisLetters, type DeadLetterRecord, type RedisDeadLetterOptions } from 'svelte-adapter-uws-extensions/redis/dead-letter';
import { createDeadLetter as pgLetters, type PgDeadLetterOptions } from 'svelte-adapter-uws-extensions/postgres/dead-letter';
import { createReplay as pgReplay } from 'svelte-adapter-uws-extensions/postgres/replay';
import { Cluster, type Redis } from 'ioredis';
import { createRedisClient, createRedisClusterClient, type RedisClient, type RedisClusterClient } from 'svelte-adapter-uws-extensions/redis';
import { createGroup } from 'svelte-adapter-uws-extensions/redis/groups';
import { createCursor } from 'svelte-adapter-uws-extensions/redis/cursor';
import { createRateLimit, type ConsumeResult } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';
import { createTaskRunner, TaskEnqueueCapacityError, type TaskEnqueueCapacityLimit } from 'svelte-adapter-uws-extensions/postgres/tasks';
import { createForgetJobStore, type RedisForgetJobStore } from 'svelte-adapter-uws-extensions/redis/forget-jobs';
import { createForgetJobStore as createPgForgetJobStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';
import type { PgClient, PostgresStoreStatus } from 'svelte-adapter-uws-extensions/postgres';
import { createAggregateGenerationStore, type PgAggregateGenerationStore } from 'svelte-adapter-uws-extensions/postgres/aggregate-generations';
import { createAggregateGenerationStore as createRedisGenerations, type RedisAggregateGenerationStore } from 'svelte-adapter-uws-extensions/redis/aggregate-generations';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';
import type { Platform, WebSocket } from 'svelte-adapter-uws';
import { mockPlatform, mockWs } from 'svelte-adapter-uws-extensions/testing';
import { createMetrics, wireBreakerMetrics } from 'svelte-adapter-uws-extensions/prometheus';
import { createCircuitBreaker, type CircuitBreaker } from 'svelte-adapter-uws-extensions/breaker';
import { createDegradationPolicy, type DegradationNotice } from 'svelte-adapter-uws-extensions/degradation';
const notice: DegradationNotice = { messageKey: 'orders.unavailable', messageParams: { service: 'Redis', retry: 30, transient: true, detail: null } };
// @ts-expect-error Applications supply display copy.
const displayNotice: DegradationNotice = { bannerCopy: 'Saving orders is unavailable.' };
createDegradationPolicy({ mitigation: { ...notice, rpcs: ['orders/create'] }, recovery: notice });
// @ts-expect-error Notice parameters are scalar interpolation values.
createDegradationPolicy({ mitigation: { messageParams: { nested: {} } } });
// @ts-expect-error Notice keys are strings.
createDegradationPolicy({ recovery: { messageKey: 5 } });
const builtInBreaker = createCircuitBreaker();
const releaseProbe: () => void = builtInBreaker.guard('tenant');
releaseProbe();
const legacyBreaker: CircuitBreaker = { ...builtInBreaker, guard: () => 1 };
const stopBreakerMetrics: () => void = wireBreakerMetrics(legacyBreaker, createMetrics());
stopBreakerMetrics();
// @ts-expect-error A breaker cannot be replaced by an arbitrary object.
wireBreakerMetrics({}, createMetrics());
const socket = mockWs({ id: 'alice' });
const platform = mockPlatform({ sockets: [socket] });
platform.trace.enabled = true;
const extracted: { traceparent: string } | null = platform.trace.extract({});
platform.onPublishRate(events => { const rate: number = events[0].deliveriesPerSec; });
platform._emitPublishRate([{ topic: 'room', messagesPerSec: 1, bytesPerSec: 32 }]);
platform._emitPublishRate([{ topic: 'room', messagesPerSec: 1, bytesPerSec: 32, deliveriesPerSec: 2 }]);
platform.publishBatched([{ topic: 'room', event: 'changed', coalesceKey: 'latest' }], { compress: true });
const compressed: boolean | undefined = platform.publishedBatches[0].options?.compress;
const coalesceKey: string | undefined = platform.publishedBatches[0].messages[0].coalesceKey;
// @ts-expect-error Compression must be boolean.
platform.publishBatched([], { compress: 'true' });
// @ts-expect-error Coalescing keys must be strings.
platform.publishBatched([{ topic: 'room', event: 'changed', coalesceKey: 1 }]);
const redis: RedisClient = createRedisClient({ options: { db: 1 } });
const clustered: RedisClusterClient = createRedisClusterClient(new Cluster([{ host: '127.0.0.1', port: 6379 }], {
  lazyConnect: true, redisOptions: { connectTimeout: 5000 }
}), { keyPrefix: 'chat:', autoShutdown: false });
const single: Redis = redis.duplicate({ db: 2 });
const subscriber: Cluster = clustered.duplicate({ enableReadyCheck: false, maxRedirections: 4 });
const masters: Redis[] = clustered.redis.nodes('master');
for (const client of [redis, clustered]) {
  createPubSubBus(client, { channel: client.key('events') });
  createShardedBus(client, { channelPrefix: client.key('topics:') });
  createDistributedSession(client, { forgetUserId: () => null });
  createDistributedLock(client);
  createLeader(client);
  redisReplay(client);
  redisLetters(client);
  createPresence(client);
  createCursor(client);
  createGroup(client, 'room');
  createForgetJobStore(client);
}
// @ts-expect-error The Cluster wrapper requires a Cluster.
createRedisClusterClient(single);
// @ts-expect-error A bare Cluster lacks the wrapper's prefix and lifecycle.
createPubSubBus(subscriber);
// @ts-expect-error Standalone duplicates take RedisOptions.
redis.duplicate({ maxRedirections: 4 });
// @ts-expect-error A Cluster duplicate takes ClusterOptions.
clustered.duplicate({ db: 1 });
const observer = { success() {}, failure(error: unknown) {} };
createDistributedSession(redis, { breaker: observer });
createDistributedLock(redis, { breaker: observer });
createLeader(redis, { breaker: observer });
createClusterClock(redis, { breaker: observer });
createClockSkewSampler(redis, { breaker: observer });
createPublishRateAggregator(redis, { breaker: observer });
createDistributedSession(redis, { breaker: { ...observer, guard() {} } });
createDistributedSession(redis, { breaker: builtInBreaker });
// @ts-expect-error Both outcome callbacks are required.
createDistributedSession(redis, { breaker: { success() {} } });
// @ts-expect-error A supplied guard must be callable.
createLeader(redis, { breaker: { ...observer, guard: true } });
// @ts-expect-error Gated operations still require a circuit breaker.
createGroup(redis, 'room', { breaker: observer });
createPresence(redis).join(socket, 'room:lobby', platform);
createPubSubBus(redis).activate(platform);
const erasureJobs: RedisForgetJobStore = createForgetJobStore(redis);
declare const jobPgClient: PgClient;
const letterOptions: RedisDeadLetterOptions & PgDeadLetterOptions = {
  forgetTenantId: ({ topic }) => topic,
  forgetUserId: (record: DeadLetterRecord) => record.key ?? record.webhookId
};
const acceptsShared: boolean = redisLetters(redis, letterOptions).sharedParticipantKeys;
pgLetters(jobPgClient, letterOptions);
// @ts-expect-error Shared events carry only topic, event and data.
pgLetters(jobPgClient, { forgetTenantId: record => record.webhookId });
createNotifyBridge(jobPgClient, { channel: 'orders', gapTopics: topics => topics.filter(topic => topic.startsWith('orders:')) });
createNotifyBridge(jobPgClient, { channel: 'orders', multiListener: 'all', gapTopics: async topics => topics });
createNotifyBridge(jobPgClient, { channel: 'orders', gapTopics: () => ['orders'] as const });
createNotifyBridge(jobPgClient, { channel: 'orders', multiListener: 'advisory', lockId: 7, gapTopics: async () => ['orders'] as const });
// @ts-expect-error An advisory leader cannot supply every worker's subscriptions.
createNotifyBridge(jobPgClient, { channel: 'orders', multiListener: 'advisory', lockId: 7, gapTopics: (topics: string[]) => topics });
// @ts-expect-error An advisory leader needs a complete list.
createNotifyBridge(jobPgClient, { channel: 'orders', multiListener: 'advisory', lockId: 7 });
const cappedRunner = createTaskRunner(jobPgClient, { maxPending: 8, maxPendingPerTenant: 4, maxPendingPerUser: 2, maxPendingBytes: 1048576 });
const pressure: Promise<{ pending: number; inputBytes: number; oldestAgeSeconds: number }> = cappedRunner.pendingStats();
const capacityLimit: TaskEnqueueCapacityLimit = new TaskEnqueueCapacityError('maxPending').limit;
// @ts-expect-error Pending-row limits are numeric.
createTaskRunner(jobPgClient, { maxPending: '8' });
const pgGenerations: PgAggregateGenerationStore = createAggregateGenerationStore(jobPgClient, { namespace: 'consumer', maxTopics: 10, autoMigrate: false });
const aggregateGenerationStore: RedisAggregateGenerationStore = pgGenerations;
createRedisGenerations(redis, { namespace: 'consumer' }).destroy();
void aggregateGenerationStore.issueErasure().then(token => aggregateGenerationStore.advanceGeneration('topic', token));
void pgGenerations.ready();
const generationSchema: Promise<PostgresStoreStatus> = pgGenerations.recheck();
void generationSchema;
const pgErasureJobs: RedisForgetJobStore = createPgForgetJobStore(jobPgClient);
void pgErasureJobs;
const erasureLease: Promise<boolean | 'cancelled'> = erasureJobs.renew({ id: 'job', runId: 'run', leaseMs: 1000 });
void erasureLease;
declare const nativePlatform: Platform;
for (const replay of [redisReplay(redis), redisReplay(redis, { storage: 'stream' }), pgReplay(jobPgClient)]) {
  const callerSeq: true = replay.features.callerSeq;
  const generated: Promise<ReplayPublishOutcome> = replay.publish(nativePlatform, 'room', 'event', 1);
  const defaultOptions: Promise<ReplayPublishOutcome> = replay.publish(nativePlatform, 'room', 'event', 1, null);
  const supplied: Promise<ReplayPublishOutcome> = replay.publish(nativePlatform, 'other', 'event', 2, { seq: 42 });
  // @ts-expect-error a publish result must be inspected before treating it as success
  const legacy: Promise<boolean> = generated;
}
for (const bus of [createPubSubBus(redis), createShardedBus(redis)]) {
  const wrapped = bus.wrap(nativePlatform);
  const admitted: boolean = wrapped.relayCoalesced('room', 'changed', { n: 1 }, null);
  const processId: string | undefined = wrapped.processId;
  // @ts-expect-error Coalescing keys must be strings or null.
  wrapped.relayCoalesced('room', 'changed', null, 1);
  // @ts-expect-error The process identity is read-only.
  wrapped.processId = 'replacement';
}
createRateLimit(redis, { points: 3, interval: 1000, budget: 'tenant' });
const limiter = createRateLimit(redis, { points: 3, interval: 1000, budget: 'principal' });
const charged: Promise<ConsumeResult> = limiter.consumeKey('alice', 2, 'north');
const predicted: Promise<ConsumeResult> = limiter.peekKey('alice', undefined, null);
// @ts-expect-error Explicit keys must be strings.
limiter.consumeKey(42);
// @ts-expect-error The cost precedes the tenant.
limiter.peekKey('alice', 'north');
// @ts-expect-error A global budget is not a declared scope.
createRateLimit(redis, { points: 3, interval: 1000, budget: 'global' });
createPresence(redis, { consistencyAuditIntervalMs: 0 });
createPresence(redis, { consistencyAuditIntervalMs: 5000 });
// @ts-expect-error The consistency audit interval must be numeric.
createPresence(redis, { consistencyAuditIntervalMs: '5000' });
const cursor = createCursor(redis, { viewport: { enabled: true, padding: 64, cell: 128 }, backpressure: { enabled: true, maxBufferedBytes: 4096 } });
createCursor(redis, { viewport: true, backpressure: true });
createCursor(redis, { binary: false });
createCursor(redis, { binary: true, dictionary: false });
// @ts-expect-error The binary wire switch must be boolean.
createCursor(redis, { binary: 'json' });
// @ts-expect-error The dictionary wire switch must be boolean.
createCursor(redis, { dictionary: 1 });
cursor.viewport(socket, 'room', { x: 0, y: 0, w: 100, h: 100 });
cursor.viewport(socket, 'room', { x: 0, y: 0, w: 100, h: 100, zoom: 2 });
const rect: { x: number; y: number; w: number; h: number; zoom: number } | null = cursor.viewportFor(socket, 'room');
declare const liveSocket: WebSocket<{ id: string }>;
const frame = { type: 'cursor', topic: 'room', data: { x: 1 } };
const handled: true | undefined = cursor.hooks.message(liveSocket, { msg: frame, platform: nativePlatform });
cursor.hooks.message(liveSocket, { data: frame, platform: nativePlatform });
cursor.hooks.message(liveSocket, { data: new ArrayBuffer(0), msg: frame, platform: nativePlatform });
// @ts-expect-error A message needs either msg or data.
cursor.hooks.message(liveSocket, { platform: nativePlatform });
const mockSocket: WebSocket<{ id: string }> = socket;
const presence = createPresence(redis);
const group = createGroup(redis, 'room');
${examples[0].content}
const subscription: GroupSubscription = group.hooks.subscribe(socket, '__group:room', { platform });
const result: Promise<false | 'RATE_LIMITED' | void> = subscription;
// @ts-expect-error A cancelled join can ask the client to retry.
const narrowResult: Promise<false | void> = subscription;
for (const ws of [socket, liveSocket]) {
  presence.join(ws, 'room', nativePlatform);
  cursor.update(ws, 'room', { x: 1, y: 1 }, nativePlatform);
  group.join(ws, nativePlatform);
}
// @ts-expect-error Socket user data cannot establish presence.
presence.join(liveSocket.getUserData(), 'room', nativePlatform);
// @ts-expect-error The platform cannot act as a cursor socket.
cursor.update(nativePlatform, 'room', { x: 1, y: 1 }, nativePlatform);
// @ts-expect-error A group needs a socket, including in tests.
group.join(socket.getUserData(), platform);
// @ts-expect-error Viewports require a socket.
cursor.viewport({}, 'room', { x: 0, y: 0, w: 1, h: 1 });
const cursorStats: number[] = [cursor.stats().viewportsReported, cursor.stats().perSubscriberFlushes, cursor.stats().bpSkips, cursor.stats().culledEntriesDropped];
// @ts-expect-error Viewport width must be numeric.
cursor.viewport(socket, 'room', { x: 0, y: 0, w: '100', h: 100 });
// @ts-expect-error Backpressure enablement must be boolean.
createCursor(redis, { backpressure: { enabled: 'true' } });
interface SessionData { userId: string; count: number }
const options: DistributedSessionOptions<SessionData> = { forgetUserId: data => data.userId };
const explicit = createDistributedSession<SessionData>(redis, options);
const inferred = createDistributedSession(redis, { forgetUserId: (data: SessionData) => data.userId });
const defaults: DistributedSessionOptions = { forgetUserId: data => typeof data === 'string' ? data : null };
createDistributedSession(redis, defaults);
explicit.set('token', { userId: 'user', count: 1 });
inferred.set('token', { userId: 'user', count: 1 });
// @ts-expect-error Inferred writes require the complete data shape.
inferred.set('token', { userId: 5 });
// @ts-expect-error Explicit writes require the complete data shape.
explicit.set('token', { userId: 'user' });
createPgClient({ connectionString: 'postgres://localhost/example' }).query('SELECT 1').then(result => result.rows);
createPgClient({ connectionString: process.env.DATABASE_URL });
const pgFromEnv = { connectionString: process.env.DATABASE_URL };
createPgClient(pgFromEnv);
declare const pool: PgClient['pool'];
createPgClient({ pool, autoShutdown: false });
createPgClient({ pool, connectionString: 'postgres://localhost/example' }).createClient();
// @ts-expect-error A client needs a connection string or an existing pool.
createPgClient({});
// @ts-expect-error Pool configuration alone does not supply a connection.
createPgClient({ options: { max: 10 } });
`);
		run(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '--strict', '--noEmit', '--target', 'es2022', '--module', 'esnext', '--moduleResolution', 'bundler', '--skipLibCheck', 'false', '--types', 'node', 'consumer.ts'], work);
		const deprecatedFile = join(work, 'deprecated-consumer.ts');
		writeFileSync(deprecatedFile, "import { WS_REQUEST_ID_KEY } from 'svelte-adapter-uws-extensions/testing';\nexport const carrier = WS_REQUEST_ID_KEY;\n");
		const compilerOptions = { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext, moduleResolution: ts.ModuleResolutionKind.Bundler };
		// ts.sys is not a LanguageServiceHost: its useCaseSensitiveFileNames is a
		// boolean where the host contract wants a function, and on a
		// case-sensitive file system the service calls it.
		const service = ts.createLanguageService({
			useCaseSensitiveFileNames: () => ts.sys.useCaseSensitiveFileNames,
			fileExists: ts.sys.fileExists,
			readFile: ts.sys.readFile,
			readDirectory: ts.sys.readDirectory,
			directoryExists: ts.sys.directoryExists,
			getDirectories: ts.sys.getDirectories,
			realpath: ts.sys.realpath,
			getNewLine: () => ts.sys.newLine,
			getScriptFileNames: () => [deprecatedFile],
			getScriptVersion: () => '0',
			getScriptSnapshot: file => {
				const content = ts.sys.readFile(file);
				return content === undefined ? undefined : ts.ScriptSnapshot.fromString(content);
			},
			getCurrentDirectory: () => work,
			getCompilationSettings: () => compilerOptions,
			getDefaultLibFileName: options => ts.getDefaultLibFilePath(options)
		});
		try {
			expect(service.getSemanticDiagnostics(deprecatedFile)).toEqual([]);
			expect(service.getSuggestionDiagnostics(deprecatedFile).some(diagnostic => diagnostic.code === 6385)).toBe(true);
		} finally { service.dispose(); }
	} finally {
		rmSync(work, { recursive: true, force: true });
	}
}, 120_000);
