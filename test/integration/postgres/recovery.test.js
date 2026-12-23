import { execFileSync } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import { expect, it } from 'vitest';
import pg from 'pg';
import { createPgClient, postgresMigrations } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createAggregateGenerationStore } from '../../../src/postgres/aggregate-generations.js';
import { createForgetClusterStore, createForgetJobStore } from '../../../src/postgres/forget-jobs.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { createAlarmStore } from '../../../src/postgres/alarm-store.js';
import { manifest, runVerification, postgresRecoveryConfig, connectPostgresRecovery } from '../../../docs/tools/recovery-verify.mjs';
import { PROJECT_NAME } from '../global-setup-postgres.js';

it('restores a real PostgreSQL archive and detects partial replay and sequence restoration read-only', async () => {
	const admin = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const connection = database => { const url = new URL(process.env.INTEGRATION_POSTGRES_URL); url.pathname = '/' + database; return url.href; };
	// The stack's project name follows the host port unless one is given.
	const project = PROJECT_NAME;
	const container = execFileSync('docker', ['compose', '-p', project, '-f', 'test/integration/docker-compose.yml', 'ps', '-q', 'postgres'], { encoding: 'utf8', windowsHide: true }).trim();
	const config = { schemaVersion: 1, postgres: { stores: Object.fromEntries(manifest.postgres.map(item => [item.id, item.table])) } };
	let source, reader, replay, tasks, cache, dlq, erasures;
	try {
		await admin.query('CREATE DATABASE recovery_source');
		await admin.query('CREATE DATABASE recovery_restored');
		source = createPgClient({ connectionString: connection('recovery_source'), autoShutdown: false });
		replay = createReplay(source, { cleanupInterval: 0 });
		await replay.publish({ publish() { return true; } }, 'private-room', 'message', { hidden: 'private-payload' });
		await createJobQueue(source).enqueue('mail', { value: 1 });
		tasks = createTaskRunner(source, { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 });
		await tasks.ready(); await tasks.enqueue('work', { value: 2 });
		cache = createIdempotencyStore(source, { cleanupInterval: 0 });
		await cache.ready(); await (await cache.acquire('private-key', 600)).commit({ value: 3 });
		dlq = createDeadLetter(source, { cleanupInterval: 0 });
		await dlq.add({ webhookId: 'delivery', topic: 'private-room', event: 'message', data: { value: 4 }, attempts: 1, error: 'failure' });
		const aggregates = createAggregateGenerationStore(source, { namespace: 'archive' });
		const reset = await aggregates.issueErasure();
		await aggregates.advanceGeneration('private-aggregate', reset);
		const pending = await aggregates.issueErasure();
		erasures = createForgetJobStore(source);
		await erasures.begin({ id: 'opaque-job', runId: 'owner', leaseMs: 60000, userId: 'private-erasure-user', userIdHash: 'private-hash', tenantId: 'acme', cascade: true, shared: ['durable'] });
		await erasures.abandon({ id: 'opaque-job' });
		const roster = { namespace: 'archive', workers: ['east', 'west'] }, incarnation = randomUUID();
		const inbox = createForgetClusterStore(source, roster);
		const request = { id: randomUUID(), origin: 'east', shared: [], run: { userId: 'private-cluster-user', tenantId: null, cascade: true } };
		for (const worker of roster.workers) await inbox.join(worker, incarnation);
		for (const id of [request.id, randomUUID()]) await inbox.begin('east', incarnation, { ...request, id });
		const [, done] = await inbox.pending('east', incarnation, 2);
		for (const worker of roster.workers) await inbox.record(worker, incarnation, done.id, { status: 'completed', rowsAffected: 1, surfaces: {} });
		await inbox.markErased(['d'.repeat(43)], { at: 1, until: 2 });
		const alarms = createAlarmStore(source); await alarms.ready();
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
		const older = await alarms.nextGeneration('retired-with-execution');
		await alarms.set('retired-with-execution', 1, null, older);
		await alarms.claim('retired-with-execution', older);
		const latest = await alarms.nextGeneration('retired-with-execution');
		await alarms.set('retired-with-execution', 1, null, latest);
		await alarms.delete('retired-with-execution', latest);
		const dump = execFileSync('docker', ['exec', container, 'pg_dump', '-U', 'test', '-d', 'recovery_source', '-Fc'], { windowsHide: true, timeout: 30000 });
		execFileSync('docker', ['exec', '-i', container, 'pg_restore', '-U', 'test', '-d', 'recovery_restored', '--exit-on-error', '--no-owner', '--no-acl'], { input: dump, windowsHide: true, timeout: 30000 });
		const readerUrl = new URL(connection('recovery_restored'));
		readerUrl.searchParams.set('query_timeout', '999999999');
		readerUrl.searchParams.set('statement_timeout', '0');
		readerUrl.searchParams.set('options', '-c search_path=public -c default_transaction_read_only=off');
		reader = new pg.Client(postgresRecoveryConfig(readerUrl.href));
		await connectPostgresRecovery(reader);
		expect((await reader.query('SHOW default_transaction_read_only')).rows[0].default_transaction_read_only).toBe('on');
		expect((await reader.query('SHOW search_path')).rows[0].search_path).toBe('public');
		mkdirSync('source/recovery-drill', { recursive: true });
		writeFileSync('source/recovery-drill/postgres-scope.json', JSON.stringify(config));
		const report = JSON.parse(execFileSync(process.execPath, ['docs/tools/recovery-verify.mjs', 'source/recovery-drill/postgres-scope.json'], {
			encoding: 'utf8', windowsHide: true, timeout: 30000,
			env: { ...process.env, RECOVERY_POSTGRES_URL: readerUrl.href }
		}));
		expect(report.ok, JSON.stringify(report)).toBe(true);
		expect(Object.keys(report.postgres.observations)).toHaveLength(manifest.postgres.length);
		const stores = ['replay', 'jobs', 'tasks', 'idempotency', 'dead-letter', 'alarm-store', 'forget-jobs', 'forget-cluster', 'aggregate-generations'];
		expect(Number(report.postgres.observations['schema-migrations'].rows)).toBe(stores.reduce((sum, store) => sum + postgresMigrations({ store }).length, 0));
		expect(report.postgres.checks).toContainEqual({ scope: 'dead-letter', name: 'scope_counts', ok: true });
		expect(report.postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_authority', ok: true });
		expect(JSON.stringify(report)).not.toMatch(/private-room|private-payload|private-key|private-erasure-user|private-cluster-user|private-hash|private-aggregate/);
		await expect(reader.query('DELETE FROM svti_tasks')).rejects.toMatchObject({ code: '25006' });
		const restored = createPgClient({ connectionString: connection('recovery_restored'), autoShutdown: false });
		try {
			const restoredTasks = createTaskRunner(restored, { autoMigrate: false, maxPending: 1, cleanupInterval: 0, dispatchInterval: 0, recoveryInterval: 0 });
			try {
				expect(await restoredTasks.pendingStats()).toMatchObject({ pending: 1, inputBytes: 4 });
				await expect(restoredTasks.enqueue('work')).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CAPACITY', limit: 'maxPending' });
			} finally { restoredTasks.destroy(); }
			expect(report.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_capacity', ok: true });
			expect(report.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_triggers', ok: true });
			await restored.query('ALTER TABLE svti_tasks DISABLE TRIGGER svti_tasks_pending_insert');
			const disabled = await runVerification(config, { postgres: reader });
			expect(disabled.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_capacity', ok: true });
			expect(disabled.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_triggers', ok: false });
			expect(disabled.ok).toBe(false);
			await restored.query('ALTER TABLE svti_tasks ENABLE TRIGGER svti_tasks_pending_insert');
			await restored.query('ALTER TABLE svti_tasks_pending DISABLE TRIGGER svti_tasks_pending_release');
			const disabledRelease = await runVerification(config, { postgres: reader });
			expect(disabledRelease.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_capacity', ok: true });
			expect(disabledRelease.postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_triggers', ok: false });
			expect(disabledRelease.ok).toBe(false);
			await restored.query('ALTER TABLE svti_tasks_pending ENABLE TRIGGER svti_tasks_pending_release');
			await restored.query("UPDATE svti_tasks_pending SET input_bytes=0 WHERE scope='g'");
			expect((await runVerification(config, { postgres: reader })).postgres.checks).toContainEqual({ scope: 'tasks', name: 'pending_capacity', ok: false });
			await restored.query("UPDATE svti_tasks_pending SET input_bytes=4 WHERE scope='g'");
			const resumed = createAggregateGenerationStore(restored, { namespace: 'archive', autoMigrate: false });
			expect(await resumed.readGeneration('private-aggregate')).toEqual(reset);
			expect(await resumed.advanceGeneration('private-aggregate', pending)).toEqual(pending);
			expect((await resumed.issueErasure()).sequence).toBe('3');
			expect(report.postgres.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: true });
			await restored.query("UPDATE svti_aggregate_generations SET issued = 1 WHERE namespace = 'archive'");
			expect((await runVerification(config, { postgres: reader })).postgres.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: false });
			await restored.query("UPDATE svti_aggregate_generations SET issued = 3 WHERE namespace = 'archive'");
			const restoredJobs = createForgetJobStore(restored, { autoMigrate: false });
			try {
				expect(await restoredJobs.renew({ id: 'opaque-job', runId: 'owner', leaseMs: 1000 })).toBe('cancelled');
				expect((await restoredJobs.get({ id: 'opaque-job' })).userIdHash).toBeNull();
			} finally { restoredJobs.destroy(); }
			const restoredInbox = createForgetClusterStore(restored, { ...roster, autoMigrate: false });
			expect(await restoredInbox.pending('west', incarnation, 2)).toEqual([request]);
			expect(await restoredInbox.erasure('d'.repeat(43))).toEqual({ at: 1, until: 2 });
			// Everything that can be lost on its own, with the check that has to name it.
			const failing = async () => (await runVerification(config, { postgres: reader })).postgres.checks.filter(item => !item.ok).map(item => item.scope + ' ' + item.name);
			expect(await failing()).toEqual([]);
			for (const [lose, restore, expected] of [
				['ALTER TABLE svti_forget_cluster RENAME TO lost', 'ALTER TABLE lost RENAME TO svti_forget_cluster', ['forget-cluster table_present']],
				['ALTER TABLE svti_forget_cluster_requests RENAME TO lost', 'ALTER TABLE lost RENAME TO svti_forget_cluster_requests', ['forget-cluster-requests table_present']],
				['ALTER TABLE svti_forget_cluster_documents RENAME TO lost', 'ALTER TABLE lost RENAME TO svti_forget_cluster_documents', ['forget-cluster-documents table_present']],
				['ALTER TABLE svti_forget_cluster_documents RENAME COLUMN stale_until TO lost', 'ALTER TABLE svti_forget_cluster_documents RENAME COLUMN lost TO stale_until', ['forget-cluster-documents column_types']],
				["UPDATE svti_forget_cluster SET namespace='other'", "UPDATE svti_forget_cluster SET namespace='archive'", ['forget-cluster request_workers']],
				["UPDATE svti_schema_migrations SET version=4 WHERE store='forget-cluster' AND version=3", "UPDATE svti_schema_migrations SET version=3 WHERE store='forget-cluster' AND version=4", ['forget-cluster schema_versions']],
				["UPDATE svti_schema_migrations SET table_name='lost' WHERE store='forget-cluster' AND version=3", "UPDATE svti_schema_migrations SET table_name='svti_forget_cluster' WHERE table_name='lost'", ['forget-cluster schema_versions']],
				["UPDATE svti_schema_migrations SET checksum='x' || checksum WHERE store='forget-cluster' AND version=1", "UPDATE svti_schema_migrations SET checksum=substr(checksum, 2) WHERE store='forget-cluster' AND version=1", ['forget-cluster schema_versions']],
				// The store starts without any row of its own as well.
				["UPDATE svti_schema_migrations SET table_name='lost' WHERE store='forget-cluster'", "UPDATE svti_schema_migrations SET table_name='svti_forget_cluster' WHERE table_name='lost'", []],
				["ALTER TABLE svti_forget_cluster_requests DROP CONSTRAINT chk_svti_forget_cluster_state; UPDATE svti_forget_cluster_requests SET owed=NULL WHERE intent IS NOT NULL", "UPDATE svti_forget_cluster_requests SET owed='{east,west}' WHERE intent IS NOT NULL", ['forget-cluster-requests request_states']],
				["ALTER TABLE svti_forget_cluster_documents DROP CONSTRAINT chk_svti_forget_cluster_documents; UPDATE svti_forget_cluster_documents SET erased_at=-1", 'UPDATE svti_forget_cluster_documents SET erased_at=1', ['forget-cluster-documents erasure_times']]
			]) {
				await restored.query(lose);
				expect(await failing(), lose).toEqual(expected);
				await restored.query(restore);
			}
			expect(await failing()).toEqual([]);
			expect(report.postgres.checks).toContainEqual({ scope: 'alarms', name: 'retired_watermarks', ok: true });
			expect(report.postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_counts', ok: true });
			await restored.query('ALTER TABLE svti_alarms_executions DISABLE TRIGGER svti_alarms_count_insert');
			expect((await runVerification(config, { postgres: reader })).postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_triggers', ok: false });
			await restored.query('ALTER TABLE svti_alarms_executions ENABLE TRIGGER svti_alarms_count_insert');
			await restored.query('UPDATE svti_alarms_counts SET records = records + 1');
			expect((await runVerification(config, { postgres: reader })).postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_counts', ok: false });
			await restored.query('UPDATE svti_alarms_counts SET records = records - 1');
			const { rows: [floor] } = await restored.query("DELETE FROM svti_alarms_floors WHERE bucket=get_byte(decode(md5('retired-with-execution'),'hex'),0) RETURNING bucket, watermark");
			const missingFloor = await runVerification(config, { postgres: reader });
			expect(missingFloor.postgres.checks).toContainEqual({ scope: 'alarms', name: 'retired_watermarks', ok: false });
			expect(missingFloor.postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_authority', ok: false });
			await restored.query('INSERT INTO svti_alarms_floors(bucket,watermark) VALUES($1,$2)', [floor.bucket, floor.watermark]);
			const restoredAlarms = createAlarmStore(restored, { autoMigrate: false });
			expect(await restoredAlarms.get('private-deleted')).toBeNull();
			expect(await restoredAlarms.nextGeneration('private-deleted')).toBe((BigInt(pendingGeneration) + 1n).toString());
			expect(await restoredAlarms.set('private-deleted', 1, null, pendingGeneration)).toBe(false);
			expect(await restoredAlarms.getExecution('private-failed', failedGeneration)).toMatchObject({ status: 'failed', attempt: 1, meta: { alarmId: 'notify' } });
			expect(await restoredAlarms.claim('private-retry', retryGeneration)).toEqual({ attempt: 2 });
			await restored.query("UPDATE svti_alarms_generations SET committed = 0, reserved = 0 WHERE topic = 'private-failed'");
			const orphaned = await runVerification(config, { postgres: reader });
			expect(orphaned.postgres.checks).toContainEqual({ scope: 'alarms', name: 'execution_authority', ok: false });
			await restored.query("UPDATE svti_alarms_generations SET committed = $1, reserved = $1 WHERE topic = 'private-failed'", [failedGeneration]);
			await restored.query("UPDATE svti_alarms_generations SET committed = 0 WHERE topic = 'private-room'");
			const corruptAlarm = await runVerification(config, { postgres: reader });
			expect(corruptAlarm.ok).toBe(false);
			expect(corruptAlarm.postgres.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
			await restored.query("UPDATE svti_alarms_generations SET committed = 1 WHERE topic = 'private-room'");
			await restored.query("DELETE FROM svti_alarms_generations WHERE topic = 'private-room'");
			const missingAuthority = await runVerification(config, { postgres: reader });
			expect(missingAuthority.postgres.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
			await restored.query('UPDATE svti_dead_letter_scopes SET records = records + 1');
			const miscounted = await runVerification(config, { postgres: reader });
			expect(miscounted.postgres.checks).toContainEqual({ scope: 'dead-letter', name: 'scope_counts', ok: false });
			await restored.query('UPDATE svti_dead_letter_scopes SET records = records - 1');
			await restored.query('DELETE FROM svti_replay_seq');
			const partial = await runVerification(config, { postgres: reader });
			expect(partial.ok).toBe(false);
			expect(partial.postgres.checks).toContainEqual({ scope: 'replay', name: 'sequence_authority', ok: false });
			await restored.query("SELECT setval(pg_get_serial_sequence('svti_jobs','svti_jobs_id'),1,false)");
			const stale = await runVerification(config, { postgres: reader });
			expect(stale.postgres.checks).toContainEqual({ scope: 'jobs', name: 'serial_sequence_authority', ok: false });
			mkdirSync('source/recovery-drill', { recursive: true });
			writeFileSync('source/recovery-drill/postgres.dump', dump);
			writeFileSync('source/recovery-drill/postgres-report.json', JSON.stringify({ archiveSha256: createHash('sha256').update(dump).digest('hex'), restored: report, corruptAlarm, missingAuthority, partial, stale }, null, 2) + '\n');
		} finally { await restored.end(); }
	} finally {
		erasures?.destroy(); replay?.destroy(); tasks?.destroy(); cache?.destroy(); dlq?.destroy?.();
		await reader?.end(); await source?.end();
		await admin.query('DROP DATABASE IF EXISTS recovery_source WITH (FORCE)');
		await admin.query('DROP DATABASE IF EXISTS recovery_restored WITH (FORCE)');
		await admin.end();
	}
}, 120000);
