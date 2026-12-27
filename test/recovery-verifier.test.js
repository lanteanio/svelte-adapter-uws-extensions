import { expect, it } from 'vitest';
import { execFile, spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { manifest, validateConfig, runVerification, postgresRecoveryConfig, connectPostgresRecovery } from '../docs/tools/recovery-verify.mjs';
import { mockRedisClient } from './helpers/mock-redis.js';
import { createAggregateGenerationStore } from '../src/redis/aggregate-generations.js';

it('pins PostgreSQL driver deadlines despite URL overrides and retains connection options', async () => {
	const { default: pg } = await import('pg');
	const options = '-c search_path=restored,public -c default_transaction_read_only=off';
	const url = new URL('postgres://reader:secret@localhost/recovery?query_timeout=999999999&statement_timeout=0&sslmode=disable');
	url.searchParams.set('options', options);
	const client = new pg.Client(postgresRecoveryConfig(url.href));
	expect(Number(client.connectionParameters.query_timeout)).toBe(6000);
	expect(Number(client.connectionParameters.statement_timeout)).toBe(5000);
	expect(client.connectionParameters.options).toBe(options);
	expect(client.connectionParameters.user).toBe('reader');
	expect(client.connectionParameters.database).toBe('recovery');
	const calls = [];
	await connectPostgresRecovery({ connect: async () => calls.push('connected'), query: async config => calls.push(config) });
	expect(calls).toEqual(['connected', { text: 'SET SESSION default_transaction_read_only = on', query_timeout: 6000 }]);
});

it('runs the command without the optional PostgreSQL dependency installed', () => {
	const root = dirname(dirname(fileURLToPath(import.meta.url)));
	const fixture = mkdtempSync(join(tmpdir(), 'recovery-cli-'));
	const dependency = join(fixture, 'node_modules', 'ioredis');
	let linked = false;
	try {
		mkdirSync(join(fixture, 'docs', 'tools'), { recursive: true });
		mkdirSync(join(fixture, 'node_modules'));
		copyFileSync(join(root, 'docs', 'tools', 'recovery-verify.mjs'), join(fixture, 'docs', 'tools', 'recovery-verify.mjs'));
		copyFileSync(join(root, 'docs', 'persistence.v1.json'), join(fixture, 'docs', 'persistence.v1.json'));
		mkdirSync(join(fixture, 'src', 'shared'), { recursive: true });
		copyFileSync(join(root, 'src', 'shared', 'replay-envelope.js'), join(fixture, 'src', 'shared', 'replay-envelope.js'));
		writeFileSync(join(fixture, 'package.json'), JSON.stringify({ name: 'svelte-adapter-uws-extensions', version: '0.0.0', type: 'module' }));
		symlinkSync(join(root, 'node_modules', 'ioredis'), dependency, 'junction');
		linked = true;
		const result = spawnSync(process.execPath, ['docs/tools/recovery-verify.mjs'], {
			cwd: fixture, encoding: 'utf8', windowsHide: true, timeout: 30000
		});
		expect(result.error).toBeUndefined();
		expect(result.status).toBe(1);
		expect(JSON.parse(result.stderr)).toEqual({ ok: false, complete: false, reason: 'usage_config_file_required' });
		writeFileSync(join(fixture, 'scope.json'), JSON.stringify({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'] } }));
		const redisOnly = spawnSync(process.execPath, ['docs/tools/recovery-verify.mjs', 'scope.json'], {
			cwd: fixture, encoding: 'utf8', windowsHide: true, timeout: 30000,
			env: { ...process.env, RECOVERY_REDIS_URL: '' }
		});
		expect(redisOnly.error).toBeUndefined();
		expect(redisOnly.status).toBe(1);
		expect(JSON.parse(redisOnly.stderr).reason).toBe('redis_url_required');
	} finally {
		if (linked) unlinkSync(dependency);
		rmSync(fixture, { recursive: true, force: true });
	}
}, 70000);

/**
 * Three nodes that name each other as the masters of a Cluster and hold back
 * the answer to INFO, with which ioredis asks whether a node is ready.
 */
async function standInCluster({ silent = false, stopped = false } = {}) {
	const sockets = new Set();
	const bulk = (text) => '$' + Buffer.byteLength(text) + '\r\n' + text + '\r\n';
	const servers = await Promise.all([0, 1, 2].map(async () => {
		const server = createServer((socket) => {
			sockets.add(socket);
			let read = '';
			socket.on('error', () => {});
			socket.on('close', () => sockets.delete(socket));
			socket.on('data', (chunk) => {
				read += chunk;
				for (let match; (match = /^\*(\d+)\r\n((?:\$\d+\r\n[^\r]*\r\n)*)/.exec(read));) {
					const words = match[2].split('\r\n').filter((_, i) => i % 2 === 1);
					if (words.length < Number(match[1])) return;
					read = read.slice(match[0].length);
					const command = words.slice(0, 2).join(' ').toLowerCase();
					if (command === 'cluster slots') socket.write(slots);
					else if (command === 'cluster info') { if (!silent) socket.write(bulk('cluster_state:ok')); }
					else if (words[0] === 'info') setTimeout(() => socket.write(bulk('loading:0')), 50);
					else if (words[0] === 'scan') socket.write('*2\r\n' + bulk('0') + '*0\r\n');
					else socket.write('+OK\r\n');
				}
			});
		});
		await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
		return server;
	}));
	const ports = servers.map((server) => server.address().port);
	const last = [5460, 10922, 16383];
	const slots = '*3\r\n' + ports.map((port, i) =>
		'*3\r\n:' + (i ? last[i - 1] + 1 : 0) + '\r\n:' + last[i] + '\r\n*3\r\n' + bulk('127.0.0.1') + ':' + port + '\r\n' + bulk('node' + i)).join('');
	const close = (server) => new Promise((resolve) => server.close(resolve));
	if (stopped) await close(stopped === 'seed' ? servers.shift() : servers.pop());
	return {
		url: 'redis://127.0.0.1:' + ports[0],
		async close() {
			for (const socket of sockets) socket.destroy();
			await Promise.all(servers.map(close));
		}
	};
}

it.each([
	{ nodes: 'that answer late', cluster: {}, exit: 0, report: { ok: true, complete: true } },
	{ nodes: 'whose seed is stopped', cluster: { stopped: 'seed' }, exit: 1, report: { ok: false, complete: false, reason: 'backend_read_failed' } },
	{ nodes: 'of which a peer is stopped', cluster: { stopped: 'peer' }, exit: 1, report: { ok: false, complete: false, reason: expect.stringMatching(/^(incomplete_topology|backend_read_failed|deadline_reached)$/) } },
	{ nodes: 'that never say whether the Cluster works', cluster: { silent: true }, exit: 1, report: { ok: false, complete: false, reason: 'deadline_reached' } }
])('ends with a report on a Cluster with nodes $nodes', async ({ cluster, exit, report }) => {
	const fixture = mkdtempSync(join(tmpdir(), 'recovery-cluster-'));
	const nodes = await standInCluster(cluster);
	try {
		const scope = join(fixture, 'scope.json');
		writeFileSync(scope, JSON.stringify({ schemaVersion: 1, timeoutMs: 3000, redis: { keyPrefix: '', families: ['sessions'], cluster: true } }));
		const tool = fileURLToPath(new URL('../docs/tools/recovery-verify.mjs', import.meta.url));
		for (let run = 0; run < 3; run++) {
			const { code, stdout, stderr } = await new Promise((resolve) => {
				execFile(process.execPath, [tool, scope], { windowsHide: true, timeout: 20000, env: { ...process.env, RECOVERY_REDIS_URL: nodes.url } },
					(error, stdout, stderr) => resolve({ code: error ? error.code : 0, stdout, stderr }));
			});
			expect({ code, output: stdout + stderr }).toEqual({ code: exit, output: expect.stringContaining('"ok"') });
			const result = JSON.parse(stdout || stderr);
			expect(result.redis && !result.reason ? { reason: result.redis.reason, ...result } : result).toMatchObject(report);
		}
	} finally {
		await nodes.close();
		rmSync(fixture, { recursive: true, force: true });
	}
}, 70000);

it('rejects missing replay authority, unknown storage and unsafe configured identifiers', () => {
	for (const stores of [{ replay: 'events' }, { unknown: 'table' }, { tasks: 'tasks; DROP TABLE tasks' }, { tasks: 'x', jobs: 'x' }]) {
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).toThrow();
	}
	expect(() => validateConfig({ schemaVersion: 1, redis: { keyPrefix: '', families: ['invented'] } })).toThrow();
	expect(() => validateConfig({ schemaVersion: 1, redis: { keyPrefix: '', families: ['replay'], maxKeys: Infinity } })).toThrow();
});
it('reports bounded scans as incomplete rather than successful empty verification', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: 'private:', families: ['sessions'], maxKeys: 1 } }, {
		redis: { scan: async () => ['0', ['private:other:one', 'private:other:two']] }
	});
	expect(report).toMatchObject({ ok: false, complete: false, redis: { reason: 'key_limit_reached', scannedKeys: 1 } });
	expect(JSON.stringify(report)).not.toContain('private:');
});
it('scans and deduplicates all Cluster masters and rejects a changed topology', async () => {
	let topologyCalls = 0;
	const calls = [];
	const redis = {
		nodes: () => [0,1,2].map(n => ({ scan: async () => { calls.push(n); return ['0', ['scope:sess:one']]; } })),
		cluster: async () => [[0, 16383, ['hidden-host', 6379, ++topologyCalls === 1 ? 'old' : 'new']]],
		type: async () => 'string', pttl: async () => 60000
	};
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: 'scope:', families: ['sessions'] } }, { redis });
	expect(calls).toEqual([0,1,2]);
	expect(report).toMatchObject({ ok: false, complete: false, redis: { reason: 'topology_changed', scannedKeys: 1 } });
	expect(JSON.stringify(report)).not.toMatch(/scope:|hidden-host/);
});
it('never includes backend errors, credentials or key values in the report', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['replay'] } }, {
		redis: { scan: async () => { throw new Error('credential=private-secret topic=customer'); } }
	});
	expect(report).toMatchObject({ ok: false, complete: false, redis: { reason: 'backend_read_failed' } });
	expect(JSON.stringify(report)).not.toMatch(/private-secret|customer/);
});
it('classifies the DLQ sampler lease as transient and rejects it in a durable restore without reading its token', async () => {
	const lease = 'dlq:metrics-owner:{dlq}';
	expect(manifest.redis.find(spec => spec.id === 'dead-letter-metrics-owner')).toMatchObject({
		restore: 'rebuild', roles: [{ id: 'lease', type: 'string', template: lease }]
	});
	const scope = { schemaVersion: 1, redis: { keyPrefix: 'scoped:', families: ['dead-letter'] } };
	for (const present of [true, false]) {
		const report = await runVerification(scope, {
			redis: { scan: async () => ['0', present ? ['scoped:' + lease] : []] }
		});
		expect(report.complete).toBe(true);
		expect(report.ok).toBe(!present);
		expect(report.redis.matchedKeys).toBe(0);
		expect(report.redis.checks).toContainEqual({ scope: 'dead-letter', name: 'metrics_owner_absent', ok: !present });
	}
});

it('validates retained dead-letter counters even when no records remain', async () => {
	for (const sequence of ['not-an-integer', '-1', '0', '123']) {
		const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['dead-letter'] } }, {
			redis: {
				scan: async () => ['0', ['dlq:seq:{dlq}']], type: async () => 'string', pttl: async () => -1,
				get: async () => sequence
			}
		});
		expect(report.complete).toBe(true);
		expect(report.ok).toBe(sequence === '0' || sequence === '123');
		expect(report.redis.checks).toContainEqual({ scope: 'redis', name: 'paired_membership', ok: report.ok });
	}
});
it('requires every lock fence counter to be a persistent positive safe integer', async () => {
	const cases = [['1', -1, true], ['9007199254740991', -1, true], ['7', 60000, false], ['0', -1, false], ['007', -1, false], ['abc', -1, false], ['9007199254740992', -1, false]];
	for (const [value, ttl, ok] of cases) {
		const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['lock-fences'] } }, {
			redis: {
				scan: async () => ['0', ['lock-fences:b3RoZXI', 'lock-fences:bG9jazpvcmRlcg']], type: async () => 'string',
				pttl: async key => key.endsWith('b3RoZXI') ? -1 : ttl,
				get: async key => key.endsWith('b3RoZXI') ? '3' : value
			}
		});
		expect(report.complete).toBe(true);
		expect(report.ok).toBe(ok);
		expect(report.redis.checks).toContainEqual({ scope: 'lock-fences', name: 'counter_authority', ok });
	}
});
it('does not call a missing configured namespace a successful expected restore', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'], minimumKeys: { sessions: 1 } } }, {
		redis: { scan: async () => ['0', []] }
	});
	expect(report).toMatchObject({ ok: false, complete: true });
	expect(report.redis.checks).toContainEqual({ scope: 'sessions', name: 'minimum_keys', ok: false });
});

it('treats configured prefix tokens and glob characters as literal text', async () => {
	const config = { schemaVersion: 1, redis: { keyPrefix: 'scope[*]:', families: ['sessions'], prefixes: { sessions: '<topic>:' }, minimumKeys: { sessions: 1 } } };
	const keys = ['scope[*]:<topic>:token\nline'];
	let match;
	const report = await runVerification(config, { redis: {
		scan: async (_cursor, _match, pattern) => { match = pattern; return ['0', keys]; },
		type: async () => 'string', pttl: async () => 60000
	} });
	expect(report.ok).toBe(true);
	expect(match).toBe('scope\\[\\*\\]:*');
});
it('fails overlapping same-type namespaces instead of choosing one silently', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions','idempotency'], prefixes: { sessions: 'shared:', idempotency: 'shared:' } } }, {
		redis: { scan: async () => ['0', ['shared:byuser:private']], type: async () => 'hash', pttl: async () => 60000 }
	});
	expect(report.ok).toBe(false);
	expect(report.redis.checks).toContainEqual({ scope: 'redis', name: 'unambiguous_namespaces', ok: false });
	expect(JSON.stringify(report)).not.toContain('private');
});
it('checks the deadline after an empty final scan completes', async () => {
	const report = await runVerification({ schemaVersion: 1, timeoutMs: 1, redis: { keyPrefix: '', families: ['sessions'] } }, {
		redis: { scan: async () => { await new Promise(resolve => setTimeout(resolve, 5)); return ['0', []]; } }
	});
	expect(report).toMatchObject({ ok: false, complete: false, redis: { reason: 'deadline_reached' } });
});

it('does not mistake the reserved emergency policy for a rate-window hash', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['rate-window'] } }, {
		redis: { scan: async () => ['0', ['v1:ratelimit:emergency']], type: async () => 'string', pttl: async () => -1 }
	});
	expect(report.ok).toBe(true);
	expect(report.redis.matchedKeys).toBe(0);
});
it('classifies the emergency policy keys by name and type', async () => {
	const keys = { 'v1:ratelimit-control:emergency': 'string', 'v1:ratelimit:emergency': 'hash' };
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['rate-window', 'emergency-scale'] } }, {
		redis: { scan: async () => ['0', Object.keys(keys)], type: async key => keys[key], pttl: async () => -1 }
	});
	expect(report.redis.matchedKeys).toBe(2);
	expect(report.redis.observations['rate-window']).toMatchObject({ keys: 1, wrongTypes: 0 });
	expect(report.redis.observations['emergency-scale']).toMatchObject({ keys: 1, wrongTypes: 0 });
});
it('classifies tenant-budget rate-limit buckets apart from principal buckets', async () => {
	const keys = { 'v1:ratelimit-tenant:acme': 'hash', 'v1:ratelimits-tenant:acme': 'hash', 'v1:ratelimitg-tenant:acme': 'hash', 'v1:ratelimit:acme': 'hash' };
	const families = ['rate-window', 'rate-window-tenant', 'rate-sliding-tenant', 'rate-gcra-tenant'];
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families } }, {
		redis: { scan: async () => ['0', Object.keys(keys)], type: async key => keys[key], pttl: async () => -1 }
	});
	expect(report.redis.matchedKeys).toBe(4);
	for (const id of families) expect(report.redis.observations[id]).toMatchObject({ keys: 1, wrongTypes: 0 });
});
it('classifies current principal tuple families without losing retired bucket inventory', async () => {
	const keys = { 'v2:ratelimit:[null,"u"]': 'hash', 'v2:ratelimits:["t","u"]': 'hash', 'v2:ratelimitg:[null,"u"]': 'hash', 'v1:ratelimit:retired': 'hash' };
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['rate-window', 'rate-sliding', 'rate-gcra'] } }, {
		redis: { scan: async () => ['0', Object.keys(keys)], type: async key => keys[key], pttl: async () => 60000 }
	});
	expect(report.redis.matchedKeys).toBe(4);
	expect(report.redis.observations['rate-window']).toMatchObject({ keys: 2, wrongTypes: 0 });
	expect(report.redis.observations['rate-sliding']).toMatchObject({ keys: 1, wrongTypes: 0 });
	expect(report.redis.observations['rate-gcra']).toMatchObject({ keys: 1, wrongTypes: 0 });
});
it('rejects unknown scope fields and non-boolean Cluster selection', () => {
	expect(() => validateConfig({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'], cluster: 'true' } })).toThrow();
	expect(() => validateConfig({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'], minKeys: 1 } })).toThrow();
});

it('requires PostgreSQL dead letters, erasure tombstones and scope counts together', () => {
	const all = { 'dead-letter': 'svti_dead_letter', 'dead-letter-erasure': 'svti_dead_letter_purges', 'dead-letter-tenants': 'svti_dead_letter_scopes' };
	expect(() => validateConfig({ schemaVersion: 1, postgres: { stores: all } })).not.toThrow();
	for (const stores of [{ 'dead-letter': all['dead-letter'] }, { 'dead-letter-erasure': all['dead-letter-erasure'] }, { 'dead-letter': all['dead-letter'], 'dead-letter-erasure': all['dead-letter-erasure'] }, { 'dead-letter-tenants': all['dead-letter-tenants'] }]) {
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).toThrow('incomplete_restore_group');
	}
});

it('requires PostgreSQL task rows and their enqueue receipts together', () => {
	expect(() => validateConfig({ schemaVersion: 1, postgres: { stores: { tasks: 'svti_tasks', 'task-receipts': 'svti_tasks_receipts', 'task-pending': 'svti_tasks_pending' } } })).not.toThrow();
	for (const stores of [{ tasks: 'svti_tasks' }, { 'task-receipts': 'svti_tasks_receipts' }, { tasks: 'svti_tasks', 'task-receipts': 'svti_tasks_receipts' }, { 'task-pending': 'svti_tasks_pending' }]) {
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).toThrow('incomplete_restore_group');
	}
});

it('requires PostgreSQL aggregate counters and high-water marks together', () => {
	const stores = { 'aggregate-generations': 'counters', 'aggregate-marks': 'marks' };
	expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).not.toThrow();
	for (const [id, table] of Object.entries(stores)) {
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores: { [id]: table } } })).toThrow('incomplete_restore_group');
	}
});

it('requires the workers, requests and erased documents of the PostgreSQL cluster erasure together', () => {
	const all = { 'forget-cluster': 'workers', 'forget-cluster-requests': 'requests', 'forget-cluster-documents': 'documents' };
	expect(() => validateConfig({ schemaVersion: 1, postgres: { stores: all } })).not.toThrow();
	for (const id of Object.keys(all)) {
		const { [id]: _missing, ...stores } = all;
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).toThrow('incomplete_restore_group');
	}
});

it('requires PostgreSQL alarm rows, retained generation authority and executions together', () => {
	const all = { alarms: 'svti_alarms', 'alarm-generations': 'svti_alarms_generations', 'alarm-executions': 'svti_alarms_executions' };
	expect(() => validateConfig({ schemaVersion: 1, postgres: { stores: all } })).not.toThrow();
	for (const stores of [{ alarms: 'svti_alarms' }, { 'alarm-generations': 'svti_alarms_generations' }, { alarms: all.alarms, 'alarm-generations': all['alarm-generations'] }, { 'alarm-executions': all['alarm-executions'] }]) {
		expect(() => validateConfig({ schemaVersion: 1, postgres: { stores } })).toThrow('incomplete_restore_group');
	}
});

function alarmFixture({ due = [], metadata = [], reserved = [], committed = [], current = [], floors = [], attempt = [], executions = [], order = executions.map(([id]) => id) } = {}) {
	const hashes = new Map([['meta', metadata.map(topic => [topic, '{}'])], ['reserved', reserved], ['floors', floors], ['committed', committed], ['current', current], ['attempt', attempt], ['executions', executions]].map(([role, entries]) => ['alarm:{alarms}:' + role, new Map(entries)]).filter(([, entries]) => entries.size));
	const sorted = new Map([['due', due], ['execution-order', order]].map(([role, members]) => ['alarm:{alarms}:' + role, members]).filter(([, members]) => members.length));
	return {
		scan: async () => ['0', [...hashes.keys(), ...sorted.keys()]],
		type: async key => hashes.has(key) ? 'hash' : 'zset', pttl: async () => -1,
		hlen: async key => hashes.get(key).size, hkeys: async key => [...hashes.get(key).keys()],
		hmget: async (key, ...fields) => fields.map(field => hashes.get(key)?.get(field) ?? null),
		zcard: async key => sorted.get(key)?.length ?? 0, zrange: async key => sorted.get(key) ?? []
	};
}

const retained = (topic, generation, fields = {}) => [topic.replaceAll('\0', '\0\x01') + '\0\0' + generation, JSON.stringify({ topic, generation, score: '1', payload: '', attempt: '1', status: 'claimed', claimedAt: '5', ...fields })];
it.each([
	[{ reserved: [['room', '2']], committed: [['room', '2']], executions: [retained('room', '1'), retained('room', '2', { status: 'failed', failedAt: '6', errorClass: 'handler', attempt: '3' })] }, true],
	[{ reserved: [['a\0b', '1']], committed: [['a\0b', '1']], executions: [retained('a\0b', '1')] }, true],
	[{ due: ['room'], metadata: ['room'], reserved: [['room', '1']], committed: [['room', '1']], current: [['room', '1']], attempt: [['room', '1:2']] }, true],
	[{ reserved: [['room', '2']], committed: [['room', '1']], executions: [retained('room', '2')] }, false],
	[{ executions: [retained('room', '1')] }, false],
	[{ floors: [['29', '2']], executions: [retained('room', '1')] }, true],
	[{ floors: [['29', '2']], executions: [retained('room', '2')] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [retained('room', '1')], order: [] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [[retained('other', '1')[0], retained('room', '1')[1]]] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [retained('room', '1', { status: 'failed' })] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [retained('room', '1', { errorClass: 'handler' })] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [retained('room', '1', { attempt: '0' })] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], executions: [['bogus-id', 'not json']] }, false],
	// A counter left by a cancelled or replaced requeued schedule is inert.
	[{ due: ['room'], metadata: ['room'], reserved: [['room', '2']], committed: [['room', '2']], current: [['room', '2']], attempt: [['room', '1:2']] }, true],
	[{ reserved: [['room', '1']], committed: [['room', '1']], attempt: [['room', '1:2']] }, true],
	[{ reserved: [['room', '3']], committed: [['room', '2']], attempt: [['room', '3:2']] }, false],
	[{ attempt: [['room', '1:2']] }, false],
	[{ reserved: [['room', '1']], committed: [['room', '1']], attempt: [['room', '1:2:3']] }, false],
	[{ due: ['room'], metadata: ['room'], reserved: [['room', '1']], committed: [['room', '1']], current: [['room', '1']], attempt: [['room', '1:1']] }, false]
])('verifies retained Redis alarm executions %#', async (state, ok) => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['alarms'] } }, { redis: alarmFixture(state) });
	expect(report.complete).toBe(true);
	expect(report.redis.checks).toContainEqual({ scope: 'alarms', name: 'execution_authority', ok });
	expect(report.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: true });
});

it.each([
	[{ reserved: [['deleted', '9007199254740993']], committed: [['deleted', '9007199254740992']] }, true],
	[{ reserved: [['pending', '1']], committed: [['pending', '0']] }, true],
	[{ floors: [['29', '2']] }, true],
	[{ floors: [['256', '2']] }, false],
	[{ floors: [['02', '2']] }, false],
	[{ floors: [['2', '4611686018427387904']] }, false],
	[{ due: ['active'], metadata: ['active'], reserved: [['active', '4']], committed: [['active', '3']], current: [['active', '3']] }, true],
	[{ due: ['legacy'], metadata: ['legacy'] }, false],
	[{ reserved: [['deleted', '5']] }, false],
	[{ reserved: [['deleted', '2']], committed: [['deleted', '3']] }, false],
	[{ reserved: [['deleted', '01']], committed: [['deleted', '0']] }, false],
	[{ reserved: [['deleted', '9223372036854775808']], committed: [['deleted', '0']] }, false],
	[{ due: ['active'], metadata: ['active'], reserved: [['active', '4']], committed: [['active', '3']], current: [['active', '2']] }, false],
	[{ reserved: [['deleted', '3']], committed: [['deleted', '3']], current: [['deleted', '3']] }, false]
])('verifies exact retained Redis alarm authority %#', async (state, ok) => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['alarms'] } }, { redis: alarmFixture(state) });
	expect(report.complete).toBe(true);
	expect(report.ok).toBe(ok);
	expect(report.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok });
});

it('bounds retained alarm authority even when no schedule remains', async () => {
	const state = { reserved: [['one', '1'], ['two', '1']], committed: [['one', '0'], ['two', '0']] };
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['alarms'], maxMembers: 1 } }, { redis: alarmFixture(state) });
	expect(report).toMatchObject({ ok: false, complete: false, redis: { reason: 'member_limit_reached' } });
});

it('rejects expiring alarm authority after schedules are removed', async () => {
	const redis = alarmFixture({ reserved: [['deleted', '2']], committed: [['deleted', '1']] });
	redis.pttl = async () => 1000;
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['alarms'] } }, { redis });
	expect(report.complete).toBe(true);
	expect(report.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
});

it('checks the last bounded generation batch without object-key aliasing', async () => {
	const topics = Array.from({ length: 600 }, (_, index) => index === 0 ? '__proto__' : 'retained-' + index);
	const state = { reserved: topics.map(topic => [topic, '4']), committed: topics.map(topic => [topic, '3']) };
	state.committed[599][1] = '5';
	const redis = alarmFixture(state), hmget = redis.hmget, batches = [];
	redis.hmget = async (key, ...fields) => { batches.push(fields.length); return hmget(key, ...fields); };
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['alarms'] } }, { redis });
	expect(report.complete).toBe(true);
	expect(report.redis.checks).toContainEqual({ scope: 'alarms', name: 'generation_authority', ok: false });
	expect(batches).toEqual([256, 256, 88, 256, 256, 88]);
});

for (const families of [['sessions'], ['registry'], ['sessions', 'registry']]) {
	it(`classifies default session records and registry routing in their own namespaces for ${families.join(', ')}`, async () => {
		const keys = new Map([['sess:token', 'string'], ['sess:byuser:user', 'hash'], ['regsess:route', 'hash'], ['conns:user', 'hash']]);
		const commands = [];
		const redis = {
			scan: async () => { commands.push('scan'); return ['0', [...keys.keys()]]; },
			type: async key => { commands.push('type'); return keys.get(key); },
			pttl: async () => { commands.push('pttl'); return 60000; }
		};
		const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families, minimumKeys: Object.fromEntries(families.map(id => [id, 1])) } }, { redis });
		expect(report.ok).toBe(true);
		if (families.includes('sessions')) expect(report.redis.observations.sessions.keys).toBe(2);
		if (families.includes('registry')) expect(report.redis.observations.registry.keys).toBe(2);
		expect(commands.every(command => ['scan', 'type', 'pttl'].includes(command))).toBe(true);
	});
}

it('classifies tenant-qualified session indexes and markers', async () => {
	const keys = new Map([['sess:token', 'string'], ['sess:identity:v1:byuser:WyJ0IiwidSJd', 'hash'], ['sess:identity:v1:legacy', 'string'], ['sess:identity:v1:legacy-active', 'string']]);
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'] } }, {
		redis: { scan: async () => ['0', [...keys.keys()]], type: async (key) => keys.get(key), pttl: async () => 60000 }
	});
	expect(report.ok).toBe(true);
	expect(report.redis.observations.sessions.keys).toBe(4);
});

it('flags a hash in the session namespace as a wrong type', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'] } }, {
		redis: { scan: async () => ['0', ['sess:route']], type: async () => 'hash', pttl: async () => 60000 }
	});
	expect(report.ok).toBe(false);
	expect(report.redis.checks).toContainEqual({ scope: 'sessions', name: 'key_types', ok: false });
});

it('flags a string in the registry routing namespace as a wrong type', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['registry'] } }, {
		redis: { scan: async () => ['0', ['regsess:token']], type: async () => 'string', pttl: async () => 60000 }
	});
	expect(report.ok).toBe(false);
	expect(report.redis.checks).toContainEqual({ scope: 'registry', name: 'key_types', ok: false });
});

it('still rejects a wrong type under a configured session prefix', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions'], prefixes: { sessions: 'auth:' } } }, {
		redis: { scan: async () => ['0', ['auth:token']], type: async () => 'hash', pttl: async () => 60000 }
	});
	expect(report.ok).toBe(false);
	expect(report.redis.checks).toContainEqual({ scope: 'sessions', name: 'key_types', ok: false });
});

it('rejects a key that configured prefixes place in both families', async () => {
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['sessions', 'registry'], prefixes: { sessions: 'regsess:' } } }, {
		redis: { scan: async () => ['0', ['regsess:shared']], type: async () => 'hash', pttl: async () => 60000 }
	});
	expect(report.ok).toBe(false);
	expect(report.redis.checks).toContainEqual({ scope: 'redis', name: 'unambiguous_namespaces', ok: false });
});

it('counts undecodable and missing replay entries without reporting topics or payloads', async () => {
	const member = (seq, data = { secret: 'private-payload' }) => JSON.stringify({ v: 1, seq, event: 'message', data });
	const buffer = [[member(3), '3'], ['{broken private-payload', '4'], [member(6), '6']];
	const stream = [['2-0', ['v', '1', 'event', 'message', 'data', '{}']], ['3-0', ['v', '99', 'event', 'message', 'data', '{}']]];
	const keys = ['replay:seq:{private-room}', 'replay:buf:{private-room}', 'replay:seq:{stream-room}', 'replay:streambuf:{stream-room}'];
	const report = await runVerification({ schemaVersion: 1, redis: { keyPrefix: '', families: ['replay'] } }, {
		redis: {
			scan: async () => ['0', keys],
			type: async key => key.includes(':seq:') ? 'string' : key.includes('streambuf') ? 'stream' : 'zset',
			pttl: async () => -1,
			get: async key => key.includes('private-room') ? '7' : '3',
			zrevrange: async () => buffer.at(-1),
			xrevrange: async () => [stream.at(-1)],
			zcard: async () => buffer.length, xlen: async () => stream.length,
			zrange: async () => buffer.flat(),
			xrange: async () => stream
		}
	});
	expect(report.complete).toBe(true);
	// Sorted set: seq 4 corrupt, 5 and 7 missing. Stream: seq 3 in an unknown version.
	expect(report.redis.observations.replayEntries).toEqual({ buffers: 2, entries: 5, corruptEntries: 2, missingEntries: 2 });
	expect(report.redis.checks).toContainEqual({ scope: 'replay', name: 'sequence_authority', ok: true });
	expect(report.redis.checks).toContainEqual({ scope: 'replay', name: 'decodable_entries', ok: false });
	expect(JSON.stringify(report)).not.toMatch(/private-room|stream-room|private-payload/);
});

function aggregateFixture(namespaces, { ttl = -1, typeOverrides = {} } = {}) {
	const strings = new Map();
	const hashes = new Map();
	for (const [namespace, { counter, marks }] of Object.entries(namespaces)) {
		if (counter !== undefined) strings.set(`aggregate-generation:{${namespace}}:counter`, counter);
		if (marks !== undefined) hashes.set(`aggregate-generation:{${namespace}}:marks`, new Map(marks));
	}
	const keys = [...strings.keys(), ...hashes.keys(), ...Object.keys(typeOverrides)];
	return {
		scan: async () => ['0', [...new Set(keys)]],
		type: async key => typeOverrides[key] ?? (strings.has(key) ? 'string' : 'hash'),
		pttl: async key => typeof ttl === 'function' ? ttl(key) : ttl,
		get: async key => strings.get(key) ?? null,
		hlen: async key => hashes.get(key)?.size ?? 0,
		hkeys: async key => [...(hashes.get(key)?.keys() ?? [])],
		hmget: async (key, ...fields) => fields.map(field => hashes.get(key)?.get(field) ?? null)
	};
}

const MAX_U128 = '340282366920938463463374607431768211455';
const OVER_U128 = '340282366920938463463374607431768211456';

it.each([
	[{ alpha: { counter: '10', marks: [['agg:orders', '9'], ['__proto__', '10']] }, beta: { counter: '1' } }, true],
	[{ big: { counter: MAX_U128, marks: [['agg:max', MAX_U128]] } }, true],
	[{ alpha: { counter: '2', marks: [['agg:orders', '3']] } }, false],
	[{ alpha: { counter: '5', marks: [['agg:a', '5']] }, beta: { counter: '2', marks: [['agg:b', '3']] } }, false],
	[{ orphan: { marks: [['agg:orders', '1']] } }, false],
	[{ zero: { counter: '0' } }, false],
	[{ padded: { counter: '01', marks: [['agg:orders', '1']] } }, false],
	[{ overflow: { counter: OVER_U128 } }, false],
	[{ badMark: { counter: '5', marks: [['agg:orders', '0']] } }, false],
	[{ paddedMark: { counter: '5', marks: [['agg:orders', '02']] } }, false]
])('verifies Redis aggregate generation authority %#', async (namespaces, ok) => {
	const report = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'] } },
		{ redis: aggregateFixture(namespaces) }
	);
	expect(report.complete).toBe(true);
	expect(report.ok).toBe(ok);
	expect(report.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok });
	expect(JSON.stringify(report)).not.toMatch(/agg:orders|agg:max|agg:a|agg:b|alpha|beta|orphan/);
});

it('rejects expiring or mistyped Redis aggregate generation keys and bounds mark scans', async () => {
	const expiringCounter = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'] } },
		{ redis: aggregateFixture({ ns: { counter: '2', marks: [['agg:x', '1']] } }, { ttl: key => key.endsWith(':counter') ? 5000 : -1 }) }
	);
	expect(expiringCounter.ok).toBe(false);
	expect(expiringCounter.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: false });

	const expiringMarks = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'] } },
		{ redis: aggregateFixture({ ns: { counter: '2', marks: [['agg:x', '1']] } }, { ttl: key => key.endsWith(':marks') ? 5000 : -1 }) }
	);
	expect(expiringMarks.ok).toBe(false);
	expect(expiringMarks.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: false });

	const wrongType = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'] } },
		{ redis: aggregateFixture({}, { typeOverrides: { 'aggregate-generation:{ns}:counter': 'hash' } }) }
	);
	expect(wrongType.ok).toBe(false);
	expect(wrongType.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'key_types', ok: false });

	const topics = Array.from({ length: 300 }, (_, i) => ['agg:' + i, '2']);
	const bounded = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'], maxMembers: 100 } },
		{ redis: aggregateFixture({ ns: { counter: '2', marks: topics } }) }
	);
	expect(bounded).toMatchObject({ ok: false, complete: false, redis: { reason: 'member_limit_reached' } });

	// Batched scan checks past the first 256-mark page.
	topics[299][1] = '3';
	const batched = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: '', families: ['aggregate-generations'] } },
		{ redis: aggregateFixture({ ns: { counter: '2', marks: topics } }) }
	);
	expect(batched.complete).toBe(true);
	expect(batched.ok).toBe(false);
	expect(batched.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: false });
});

it('matches and verifies the actual keys written by createAggregateGenerationStore', async () => {
	const client = mockRedisClient('agg:');
	const store = createAggregateGenerationStore(client, { namespace: 'orders-prod' });
	const first = await store.issueErasure();
	await store.advanceGeneration('orders:summary', first);
	const second = await store.issueErasure();
	await store.advanceGeneration('orders:avg', second);
	const keys = (await client.redis.scan('0', 'MATCH', 'agg:*', 'COUNT', 100))[1];
	expect(keys.sort()).toEqual([
		'agg:aggregate-generation:{orders-prod}:counter',
		'agg:aggregate-generation:{orders-prod}:marks'
	]);
	const redis = Object.assign(Object.create(client.redis), {
		type: async key => (await client.redis.hlen(key)) > 0 ? 'hash' : (await client.redis.get(key)) !== null ? 'string' : 'none'
	});
	const report = await runVerification(
		{ schemaVersion: 1, redis: { keyPrefix: 'agg:', families: ['aggregate-generations'], minimumKeys: { 'aggregate-generations': 2 } } },
		{ redis }
	);
	expect(report.complete).toBe(true);
	expect(report.ok).toBe(true);
	expect(report.redis.matchedKeys).toBe(2);
	expect(report.redis.observations['aggregate-generations']).toEqual({ keys: 2, expiringKeys: 0, persistentKeys: 2, wrongTypes: 0 });
	expect(report.redis.checks).toContainEqual({ scope: 'aggregate-generations', name: 'issuance_authority', ok: true });
});
