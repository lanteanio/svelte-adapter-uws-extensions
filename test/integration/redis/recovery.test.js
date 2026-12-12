import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { scanKeys } from '../../../src/shared/redis-scan.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { mockWs } from '../../helpers/mock-ws.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createAlarmStore } from '../../../src/redis/alarm-store.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { runVerification } from '../../../docs/tools/recovery-verify.mjs';
let source, restored;
beforeAll(() => {
	source = createBackendClient({ keyPrefix: 'recovery-source:' });
	restored = createBackendClient({ keyPrefix: 'recovery-restored:' });
});
afterAll(async () => {
	if (source) { await resetBackendKeys(source); await source.quit(); }
	if (restored) { await resetBackendKeys(restored); await restored.quit(); }
});
it('verifies actual Redis dump restoration and rejects an incomplete authority group', async () => {
	await resetBackendKeys(source); await resetBackendKeys(restored);
	const replay = createReplay(source, { size: 10, ttlSeconds: 600 });
	await replay.publish({ publish() { return true; } }, 'private-room', 'message', { hidden: 'private-payload' });
	const stream = createReplay(source, { storage: 'stream', size: 10, ttlSeconds: 600 });
	await stream.publish({ publish() { return true; } }, 'stream-room', 'message', { value: 1 });
	const alarms = createAlarmStore(source);
	await alarms.set('private-room', Date.now() + 60000, { alarmId: 'notify' }, await alarms.nextGeneration('private-room'));
	const deletedGeneration = await alarms.nextGeneration('private-deleted');
	await alarms.set('private-deleted', 1, null, deletedGeneration);
	await alarms.delete('private-deleted', deletedGeneration);
	const pendingGeneration = await alarms.nextGeneration('private-deleted');
	const failedGeneration = await alarms.nextGeneration('private-failed');
	await alarms.set('private-failed', 1, { alarmId: 'notify' }, failedGeneration);
	await alarms.claim('private-failed', failedGeneration);
	await alarms.fail('private-failed', failedGeneration, 1, { errorClass: 'handler', failedAt: 2 });
	const retryGeneration = await alarms.nextGeneration('private-retry');
	await alarms.set('private-retry', 1, null, retryGeneration);
	await alarms.claim('private-retry', retryGeneration);
	await alarms.fail('private-retry', retryGeneration, 1, { errorClass: 'handler', failedAt: 2 });
	await alarms.requeue('private-retry', retryGeneration, 1, { at: Date.now() + 60000 });
	await createDeadLetter(source).add({ webhookId: 'delivery', topic: 'private-room', event: 'message', data: { value: 4 }, attempts: 1, error: 'failure' });
	const lease = 'dlq:metrics-owner:{dlq}';
	const leaseKey = source.key(lease);
	await source.redis.set(leaseKey, 'private-sampler-token', 'PX', 5000);
	const records = [];
	const sourceKeys = await scanKeys(source.redis, source.key('*'));
	expect(sourceKeys).toContain(leaseKey);
	for (const key of sourceKeys) {
		if (key === leaseKey) continue;
		records.push({ key: key.slice(source.key('').length), expiresAt: await source.redis.eval("local ttl = redis.call('PTTL', KEYS[1]); if ttl < 0 then return ttl end; local clock = redis.call('TIME'); return clock[1] * 1000 + math.floor(clock[2] / 1000) + ttl", 1, key), dump: (await source.redis.dumpBuffer(key)).toString('base64') });
	}
	for (const record of records) {
		await restored.redis.restore(restored.key(record.key), record.expiresAt < 0 ? 0 : record.expiresAt, Buffer.from(record.dump, 'base64'), ...(record.expiresAt < 0 ? [] : ['ABSTTL']));
	}
	const config = { schemaVersion: 1, redis: { keyPrefix: restored.key(''), families: ['replay','alarms','dead-letter'], minimumKeys: { replay: 4, alarms: 8, 'dead-letter': 3 } } };
	let report;
	if (typeof restored.redis.nodes === 'function') report = await runVerification(config, { redis: restored.redis });
	else {
		mkdirSync('source/recovery-drill', { recursive: true });
		writeFileSync('source/recovery-drill/redis-scope.json', JSON.stringify(config));
		report = JSON.parse(execFileSync(process.execPath, ['docs/tools/recovery-verify.mjs', 'source/recovery-drill/redis-scope.json'], {
			encoding: 'utf8', windowsHide: true, timeout: 30000,
			env: { ...process.env, RECOVERY_REDIS_URL: process.env.INTEGRATION_REDIS_URL }
		}));
	}
	expect(report.ok, JSON.stringify(report)).toBe(true);
	expect(records.some(record => record.key === lease)).toBe(false);
	expect(await restored.redis.exists(restored.key(lease))).toBe(0);
	expect(report.redis.checks).toContainEqual({ scope: 'dead-letter', name: 'metrics_owner_absent', ok: true });
	expect(report.redis.scannedKeys).toBe(records.length);
	expect(JSON.stringify(report)).not.toMatch(/private-room|private-payload|recovery-restored:/);
	const restoredAlarms = createAlarmStore(restored);
	expect(await restoredAlarms.get('private-deleted')).toBeNull();
	expect(await restoredAlarms.nextGeneration('private-deleted')).toBe((BigInt(pendingGeneration) + 1n).toString());
	expect(await restoredAlarms.set('private-deleted', 1, null, pendingGeneration)).toBe(false);
	expect(await restoredAlarms.getExecution('private-failed', failedGeneration)).toMatchObject({ status: 'failed', attempt: 1, meta: { alarmId: 'notify' } });
	const orderKey = restored.key('alarm:{alarms}:execution-order'), executionId = 'private-failed\0\0' + failedGeneration;
	await restored.redis.zrem(orderKey, executionId);
	const unindexed = await runVerification(config, { redis: restored.redis });
	expect(unindexed.redis.checks).toContainEqual({ scope: 'alarms', name: 'execution_authority', ok: false });
	await restored.redis.zadd(orderKey, 0, executionId);
	expect(await restoredAlarms.claim('private-retry', retryGeneration)).toEqual({ attempt: 2 });
	expect(await restoredAlarms.complete('private-retry', retryGeneration, 2)).toBe(true);
	// An older worker cancelling a requeued schedule removes it the topic-only
	// way and leaves its retry counter behind; that counter is inert.
	const staleGeneration = await restoredAlarms.nextGeneration('private-stale');
	await restoredAlarms.set('private-stale', 1, null, staleGeneration);
	await restoredAlarms.claim('private-stale', staleGeneration);
	await restoredAlarms.fail('private-stale', staleGeneration, 1, { errorClass: 'handler', failedAt: 2 });
	await restoredAlarms.requeue('private-stale', staleGeneration, 1, { at: 1 });
	await restored.redis.zrem(restored.key('alarm:{alarms}:due'), 'private-stale');
	await restored.redis.hdel(restored.key('alarm:{alarms}:meta'), 'private-stale');
	await restored.redis.hdel(restored.key('alarm:{alarms}:current'), 'private-stale');
	expect(await restored.redis.hget(restored.key('alarm:{alarms}:attempt'), 'private-stale')).toBe(staleGeneration + ':2');
	const stale = await runVerification(config, { redis: restored.redis });
	expect(stale.ok, JSON.stringify(stale)).toBe(true);
	const replacement = await restoredAlarms.nextGeneration('private-stale');
	await restoredAlarms.set('private-stale', 1, null, replacement);
	expect(await restoredAlarms.claim('private-stale', replacement)).toEqual({ attempt: 1 });
	expect(await restoredAlarms.complete('private-stale', replacement, 1)).toBe(true);
	await restored.redis.hset(restored.key('alarm:{alarms}:committed'), 'private-room', '0');
	const corruptAlarm = await runVerification(config, { redis: restored.redis });
	expect(corruptAlarm.ok).toBe(false);
	expect(corruptAlarm.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
	await restored.redis.hset(restored.key('alarm:{alarms}:committed'), 'private-room', '1');
	await restored.redis.hdel(restored.key('alarm:{alarms}:reserved'), 'private-room');
	const missingAuthority = await runVerification(config, { redis: restored.redis });
	expect(missingAuthority.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
	await restored.redis.del(restored.key('replay:seq:{private-room}'));
	const partial = await runVerification(config, { redis: restored.redis });
	expect(partial.ok).toBe(false);
	expect(partial.redis.checks).toContainEqual({ scope: 'replay', name: 'sequence_authority', ok: false });
	await restored.redis.hdel(restored.key('alarm:{alarms}:meta'), 'private-room');
	const unpaired = await runVerification(config, { redis: restored.redis });
	expect(unpaired.redis.checks).toContainEqual({ scope: 'redis', name: 'paired_membership', ok: false });
	const artifact = JSON.stringify({ schemaVersion: 1, records });
	mkdirSync('source/recovery-drill', { recursive: true });
	writeFileSync('source/recovery-drill/redis-dump.json', artifact + '\n');
	writeFileSync('source/recovery-drill/redis-report.json', JSON.stringify({ archiveSha256: createHash('sha256').update(artifact).digest('hex'), restored: report, corruptAlarm, missingAuthority, partial, unpaired }, null, 2) + '\n');
	await resetBackendKeys(restored);
	await restored.redis.set(restored.key('dlq:seq:{dlq}'), 'not-an-integer');
	const empty = await runVerification({ schemaVersion: 1, redis: { keyPrefix: restored.key(''), families: ['dead-letter'] } }, { redis: restored.redis });
	expect(empty.complete).toBe(true);
	expect(empty.ok).toBe(false);
	expect(empty.redis.checks).toContainEqual({ scope: 'redis', name: 'paired_membership', ok: false });
});

it('verifies session records and registry routing with their default prefixes', async () => {
	await resetBackendKeys(source);
	const sessions = createDistributedSession(source, { forgetUserId: data => data.userId });
	const token = await sessions.create({ userId: 'user' });
	const registry = createConnectionRegistry(source, {
		identify: ws => ws.getUserData().userId,
		sessionIdentify: ws => ws.getUserData().appSession,
		heartbeat: 60000
	});
	try {
		await registry.hooks.open(mockWs({ userId: 'user', appSession: 'byuser:routing-token', [WS_SESSION_ID]: 'connection-token' }), { platform: mockPlatform() });
		expect(await source.redis.type(source.key('sess:' + token))).toBe('string');
		expect(await source.redis.type(source.key('regsess:byuser:routing-token'))).toBe('hash');
		// A store without forgetIdentity keeps the legacy coverage key beside
		// the record and its erasure index.
		expect(await source.redis.type(source.key('sess:identity:v1:legacy-active'))).toBe('string');
		const expected = { sessions: 3, registry: 2 };
		for (const families of [['sessions'], ['registry'], ['sessions', 'registry']]) {
			const report = await runVerification({ schemaVersion: 1, redis: {
				keyPrefix: source.key(''), families,
				minimumKeys: Object.fromEntries(families.map(id => [id, expected[id]]))
			} }, { redis: source.redis });
			expect(report.ok, JSON.stringify(report)).toBe(true);
			for (const id of families) expect(report.redis.observations[id].keys).toBe(expected[id]);
		}
	} finally { await registry.destroy(); }
});
