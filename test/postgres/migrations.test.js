import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPgClient, migrate, postgresMigrations, postgresReadiness, validateSchema } from '../../src/postgres/index.js';
import { createReplay } from '../../src/postgres/replay.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { topicTenantScopeSql } from '../../src/shared/tenant-topic.js';

afterEach(() => {
	setOperationalEventSink(null);
});

describe('PostgreSQL migration contracts', () => {
	it('keeps published migration checksums immutable', () => {
		const expected = {
			replay: [
				'95cad9e6180f1ac2e0c2ec852f7999cbe93f6f8a93e1db3b7da36aab65dfd9ce',
				'c2767b2b839b55691f7ed6f1765593557f6dac4df93fe0c135d33cfc0cbcc608',
				'56a67eb06059997d56a3a8d7953bb5b28f87dc0d2285056c795b417a69df26f1',
				'4a9e46dd529ed38614d0ff3dad7a70e554f36f728ee7d8e3488fd3c05804994e',
				'71402cd6cc7bae1b1bb02445bb691dd0e2a39111fedc8a244eff93c0d7e64b21',
				'7d4a69c0a087bdbf97899efa4e06f17655591eb5df5a071b12aaf8e779a8bbc3'
			],
			jobs: ['11f28312fe2e244e9ae6d46b047f4a2a7f9a55a41376be0feacd4004229c13c9', '5ef2532f61b39c4c9624b34b8cc9bc16688da0f6bc9a909db0bb98d7cc097faa'],
			tasks: ['974a263bf65bdcaef75e66700a146bceb117b925eef1cad9435abafa2c5702ae', '0704682d4a9506e64c399c2a5df98b306c9200c89ab8d4ae7e0939a61eb678ce'],
			idempotency: ['85bbe9cab20fccf9d78a3e0e95d16cb8ee0fd2958f8a48a5beef3ee2b576ba48', 'f7d87331da8e2891e9f9eea36489a3c0af90ac70b9a72acce89da068427ee499'],
			'dead-letter': ['d71e2cd0374adc70f47e952165a315c1f1b0a0b9301cd71954a4d2d93c785a9d', '2391d3029698b6b26609c93cb1db6b8f976a2f47f71d4135d03e406a2ed75d7b'],
			'alarm-store': ['95b27e2254ed8aeff9736649f151c5f4f9953ae985c597657ab62bcabb996ab2', '641d90e61f980753b9f05b92aed76a0d9ca05abfb542b0e944b0e0555fe74499']
		};
		for (const [store, checksums] of Object.entries(expected)) expect(postgresMigrations({ store }).slice(0, checksums.length).map(entry => entry.checksum)).toEqual(checksums);
	});
	it('adds monotonic fence_seq to tasks as version 9 without changing earlier versions', () => {
		const versions = postgresMigrations({ store: 'tasks' });
		expect(versions.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
		expect(versions[9].statements[0]).toContain("target, 'svti_tasks_admit'");
		expect(versions[8].statements).toEqual([
			'ALTER TABLE svti_tasks ADD COLUMN IF NOT EXISTS fence_seq BIGINT NOT NULL DEFAULT 0',
			'DO $migration$ BEGIN ALTER TABLE svti_tasks ADD CONSTRAINT chk_svti_tasks_fence_seq CHECK (fence_seq >= 0) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$',
			'ALTER TABLE svti_tasks VALIDATE CONSTRAINT chk_svti_tasks_fence_seq'
		]);
	});
	it('builds the listing indexes concurrently in tasks version 10 and preserves versions 3 through 9', () => {
		const versions = postgresMigrations({ store: 'tasks' });
		expect(versions.slice(2, 9).map(entry => entry.checksum)).toEqual([
			'6484809be1b981f3df8bdaaa99b67160e37fcaabe4971fc83e449b85857f9d37',
			'bb12310407c8013262a20865fd50fe2eb54a410a4bef1302398cb1fca726d5a7',
			'bfaa6d6a6bd36098de3cee5eb7ec5e9e251849e865b39c2fc7831aebef476110',
			'ec021309125f283f248708127f5b8d10f832f984540b5088cc1d68061d61e6f1',
			'cc812bcf3e279abca9bfe95ea3d4f449709c7a78d0a6afdea88cc744e410fd22',
			'90170b057fcfd0a297b80ed6e344e267f0a4324ebf1acf2bc7de6607324318f4',
			'ce879ff109d1e32adc6c2841fbbb8fe5cbd05f91d7a3e12cc4379e83b467e689'
		]);
		expect(versions[9].statements.filter(sql => sql.startsWith('CREATE INDEX'))).toEqual([
			'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_recent ON svti_tasks (created_at NULLS FIRST)',
			'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_named ON svti_tasks (hashtext(name), created_at)',
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_failed ON svti_tasks (created_at) WHERE status = 'failed'"
		]);
		expect(versions[9].statements.at(-1)).toBe('ANALYZE svti_tasks');
	});
	it('adds claim ownership to jobs as version 3 without changing earlier versions', () => {
		const versions = postgresMigrations({ store: 'jobs' });
		expect(versions.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5]);
		expect(versions[2].statements).toEqual([
			'ALTER TABLE svti_jobs ADD COLUMN IF NOT EXISTS claim_token UUID',
			'DO $migration$ BEGIN LOCK TABLE svti_jobs IN ACCESS EXCLUSIVE MODE; UPDATE svti_jobs SET claim_token = gen_random_uuid() WHERE claimed_at IS NOT NULL AND claim_token IS NULL; BEGIN ALTER TABLE svti_jobs ADD CONSTRAINT chk_svti_jobs_claim_token CHECK ((claimed_at IS NULL AND claim_token IS NULL) OR (claimed_at IS NOT NULL AND claim_token IS NOT NULL)) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END; END $migration$',
			'ALTER TABLE svti_jobs VALIDATE CONSTRAINT chk_svti_jobs_claim_token'
		]);
	});
	it('adds dead-letter capture receipts and data sizes as version 5', () => {
		const { statements } = postgresMigrations({ store: 'dead-letter' })[4];
		expect(statements).toEqual([
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS capture_key TEXT',
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS capture_identity TEXT',
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS capture_hash TEXT',
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS data_bytes BIGINT',
			'DO $migration$ BEGIN ALTER TABLE svti_dead_letter ADD CONSTRAINT chk_svti_dead_letter_capture CHECK ((capture_key IS NULL AND capture_identity IS NULL AND capture_hash IS NULL) OR (capture_key IS NOT NULL AND capture_identity IS NOT NULL AND capture_hash IS NOT NULL)) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$',
			'ALTER TABLE svti_dead_letter VALIDATE CONSTRAINT chk_svti_dead_letter_capture',
			'CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_dead_letter_capture_hash ON svti_dead_letter (capture_hash) WHERE capture_hash IS NOT NULL'
		]);
	});
	it('adds retained alarm executions as version 4 without changing the generation migration', () => {
		const versions = postgresMigrations({ store: 'alarm-store' });
		expect(versions.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5, 6, 7]);
		expect(versions[2].checksum).toBe('861868ed365e9b05d3bb5afd851994312b576d7a130bd4a53de7e30dbc496570');
		expect(versions[3].statements[0]).toBe('ALTER TABLE svti_alarms ADD COLUMN IF NOT EXISTS attempt BIGINT NOT NULL DEFAULT 1');
		expect(versions[3].statements[1]).toMatch(/^CREATE TABLE IF NOT EXISTS svti_alarms_executions \(.*PRIMARY KEY \(topic, generation\)\)$/);
		// Version 4 creates the executions table and no other relation.
		expect(versions[3].statements.filter(statement => /^CREATE TABLE/.test(statement))).toHaveLength(1);
		expect(versions[6].statements).toEqual([
			'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_alarms_fire_at_topic ON svti_alarms (fire_at, topic)'
		]);
	});
	it('adds bounded dead-letter erasure fences as version 3', () => {
		const versions = postgresMigrations({ store: 'dead-letter' });
		expect(versions.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
		expect(versions[6].statements).toEqual([
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS traceparent TEXT',
			'ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS tracestate TEXT'
		]);
		expect(versions[2].checksum).toBe('5552bd3f6e44ed8eadfe658ff62d7fcaaa44aee25e51cdb87aa2e7f90599fe1b');
		expect(versions[2].statements).toEqual([
			'CREATE TABLE IF NOT EXISTS svti_dead_letter_purges (scope TEXT NOT NULL, user_id TEXT NOT NULL, purged_at BIGINT NOT NULL, PRIMARY KEY (scope, user_id))',
			'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_dead_letter_purges_expiry ON svti_dead_letter_purges (purged_at)'
		]);
	});
	it('adds dead-letter tenant scopes, their counts and the scope index as version 4', () => {
		const { statements } = postgresMigrations({ store: 'dead-letter' })[3];
		expect(statements).toHaveLength(4);
		expect(statements[0]).toBe("ALTER TABLE svti_dead_letter ADD COLUMN IF NOT EXISTS scope TEXT NOT NULL DEFAULT ''::text");
		expect(statements[1]).toBe('CREATE TABLE IF NOT EXISTS svti_dead_letter_scopes (scope TEXT NOT NULL, records BIGINT NOT NULL, oldest BIGINT NOT NULL, PRIMARY KEY (scope))');
		expect(statements[3]).toBe('CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_dead_letter_scope ON svti_dead_letter (scope, svti_dead_letter_id)');
		// One locked block derives the scope of existing rows from their topics,
		// replaces the function in the table's schema with a pinned search_path,
		// recreates the four statement triggers and rebuilds the counts.
		const block = statements[2];
		expect(block).toMatch(/^DO \$migration\$ DECLARE target text; BEGIN LOCK TABLE svti_dead_letter IN SHARE ROW EXCLUSIVE MODE; SELECT '"' \|\| replace\(n\.nspname, '"', '""'\) \|\| '"' INTO target FROM pg_class c JOIN pg_namespace n ON n\.oid = c\.relnamespace WHERE c\.oid = 'svti_dead_letter'::regclass;/);
		expect(block).toContain(`UPDATE svti_dead_letter SET scope = ${topicTenantScopeSql('topic')} WHERE scope = '' AND ${topicTenantScopeSql('topic')} <> '';`);
		expect(block).toContain("EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, 'svti_dead_letter_scopes_sync', replace($sync$");
		// Every table the body names carries the schema placeholder.
		const body = /\$sync\$([\s\S]*?)\$sync\$/.exec(block)[1];
		expect(body.match(/"svti_dead_letter(?:_scopes)?"/g).length).toBe(body.match(/@S@\."svti_dead_letter(?:_scopes)?"/g).length);
		expect(body).not.toMatch(/(?:FROM|INTO|UPDATE) (?!@S@)\w*svti/);
		for (const [event, referencing] of [['INSERT', 'REFERENCING NEW TABLE AS added '], ['UPDATE', 'REFERENCING OLD TABLE AS removed NEW TABLE AS added '], ['DELETE', 'REFERENCING OLD TABLE AS removed '], ['TRUNCATE', '']]) {
			expect(block).toContain(`EXECUTE format('CREATE OR REPLACE TRIGGER %I AFTER ${event} ON %s.%I ${referencing}FOR EACH STATEMENT EXECUTE FUNCTION %s.%I()', 'svti_dead_letter_scopes_${event.toLowerCase()}', target, 'svti_dead_letter', target, 'svti_dead_letter_scopes_sync');`);
		}
		expect(block).toMatch(/DELETE FROM svti_dead_letter_scopes; INSERT INTO svti_dead_letter_scopes \(scope, records, oldest\) SELECT scope, count\(\*\), min\(svti_dead_letter_id\) FROM svti_dead_letter GROUP BY scope; END \$migration\$$/);
	});
	it('keeps every generated dead-letter identifier within the PostgreSQL limit for the longest table name', () => {
		const table = 'a'.repeat(42);
		const names = postgresMigrations({ store: 'dead-letter', table }).flatMap(entry => entry.statements)
			.flatMap(statement => [...statement.matchAll(/\bidx_[a-z0-9_]+|\ba{42}_[a-z_]+/g)].map(match => match[0]));
		expect(names).toContain(table + '_scopes_truncate');
		for (const name of names) expect(name.length, name).toBeLessThanOrEqual(63);
	});
	it('refuses a dead-letter table whose scope-count trigger is disabled', async () => {
		const client = mockPgClient();
		await migrate(client, { store: 'dead-letter' });
		const query = client.query.bind(client);
		client.query = async (text, ...rest) => {
			const result = await query(text, ...rest);
			if (!String(text?.text ?? text).includes('FROM pg_trigger t')) return result;
			return { ...result, rows: result.rows.map(row => row.name.endsWith('_delete') ? { ...row, enabled: 'D' } : row) };
		};
		await expect(validateSchema(client, { store: 'dead-letter' })).rejects.toThrow('missing or incompatible trigger svti_dead_letter_scopes_delete');
	});
	it('keeps every generated alarm identifier within the PostgreSQL limit for the longest table name', () => {
		const table = 'a'.repeat(42);
		const names = postgresMigrations({ store: 'alarm-store', table }).flatMap(entry => entry.statements)
			.flatMap(statement => [...statement.matchAll(/\b(?:chk|idx)_[a-z0-9_]+|\ba{42}_[a-z_]+/g)].map(match => match[0]));
		expect(names.length).toBeGreaterThan(10);
		for (const name of names) expect(name.length, name).toBeLessThanOrEqual(63);
		expect(Math.max(...names.map(name => name.length))).toBeGreaterThan(55);
	});
	it.each(['replay', 'jobs', 'tasks', 'idempotency', 'dead-letter', 'alarm-store'])('migrates and validates %s repeatedly', async store => {
		const client = mockPgClient();
		await migrate(client, { store });
		await migrate(client, { store });
		await validateSchema(client, { store });
	});
	it.each(['replay', 'jobs', 'tasks', 'idempotency', 'dead-letter', 'alarm-store'])('adopts a manually provisioned %s schema without a ledger', async store => {
		// Every version's SQL applied by hand, as the docs describe; migrate()
		// then replays the earlier versions over the later column definitions.
		const client = mockPgClient();
		for (const version of postgresMigrations({ store })) for (const statement of version.statements) await client.query(statement);
		await validateSchema(client, { store });
		await migrate(client, { store });
		await validateSchema(client, { store });
	});
	it('does not change the migration corpus when a caller edits the returned manifest', () => {
		const original = postgresMigrations({ store: 'jobs' });
		const copy = postgresMigrations({ store: 'jobs' });
		copy[0].statements.length = 0;
		expect(postgresMigrations({ store: 'jobs' })).toEqual(original);
		expect(original.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5]);
		expect(original.every(entry => /^[0-9a-f]{64}$/.test(entry.checksum))).toBe(true);
	});
	it('uses one initialization flight and exposes a retryable failure', async () => {
		const client = mockPgClient();
		const connect = client.connect;
		client.connect = vi.fn().mockRejectedValueOnce(new Error('unavailable')).mockImplementation(connect);
		const jobs = createJobQueue(client);
		expect(jobs.status()).toEqual({ state: 'idle', error: null });
		const first = jobs.ready();
		expect(jobs.ready()).toBe(first);
		await expect(first).rejects.toThrow('unavailable');
		expect(jobs.status()).toMatchObject({ state: 'failed' });
		await jobs.ready();
		expect(jobs.status()).toEqual({ state: 'ready', error: null });
		expect(client.connect).toHaveBeenCalledTimes(2);
	});
	it('latches failed automatic migrations until an explicit readiness retry', async () => {
		const client = mockPgClient();
		const connect = client.connect;
		const failure = new Error('duplicate legacy identity');
		client.connect = vi.fn().mockRejectedValueOnce(failure).mockImplementation(connect);
		const jobs = createJobQueue(client);
		await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
		await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
		await expect(jobs.claim('test')).rejects.toBe(failure);
		expect(client.connect).toHaveBeenCalledTimes(1);
		await jobs.ready();
		await jobs.enqueue('test', { repaired: true });
		expect(client.connect).toHaveBeenCalledTimes(2);
		expect(jobs.status()).toEqual({ state: 'ready', error: null });
	});
	it.each(['PG_CAPACITY_EXCEEDED', '08006', '40001', '53300', '55P03', '57014', '57P01', 'ECONNRESET', 'ECONNREFUSED', 'ECONNABORTED', 'ETIMEDOUT', 'EAI_AGAIN'])('retries automatic initialization after transient %s', async code => {
		const client = mockPgClient();
		const connect = client.connect;
		const failure = Object.assign(new Error('temporary initialization refusal'), { code });
		client.connect = vi.fn().mockRejectedValueOnce(failure).mockImplementation(connect);
		const jobs = createJobQueue(client);
		await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
		expect(jobs.status()).toEqual({ state: 'idle', error: failure });
		await jobs.enqueue('test', { recovered: true });
		expect(client.connect).toHaveBeenCalledTimes(2);
		expect(jobs.status()).toEqual({ state: 'ready', error: null });
	});
	// built: what the index-state read after the failure reports (null = not consulted).
	function failingDdl(client, pattern, failure, built = null) {
		const connect = client.connect;
		let pending = true;
		client.indexReads = 0;
		client.connect = vi.fn(async (...args) => {
			const connection = await connect(...args);
			const query = connection.query;
			return { ...connection, query: (statement, values) => {
				const text = statement.text ?? statement;
				if (pending && pattern.test(text)) { pending = false; return Promise.reject(failure); }
				if (text.includes('indisready')) { client.indexReads++; return Promise.resolve({ rows: built === null ? [] : [{ built }] }); }
				return query(statement, values);
			} };
		});
	}
	it.each([
		['statement timeout', /VALIDATE CONSTRAINT/, Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' }), null],
		['lock timeout after a concurrent index build', /CREATE INDEX CONCURRENTLY/, Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' }), true]
	])('latches a DDL %s until an explicit readiness retry', async (_, pattern, failure, built) => {
		const client = mockPgClient();
		failingDdl(client, pattern, failure, built);
		const jobs = createJobQueue(client);
		await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
		await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
		expect(jobs.status()).toEqual({ state: 'failed', error: failure });
		expect(client.connect).toHaveBeenCalledTimes(1);
		await jobs.ready();
		await jobs.enqueue('test', { repaired: true });
		expect(client.connect).toHaveBeenCalledTimes(2);
	});
	it('retries a lock deadline hit by DDL, before a concurrent build, a statement timeout outside DDL, and a driver read timeout', async () => {
		const cases = [
			[/ADD COLUMN/, Object.assign(new Error('temporary deadline'), { code: '55P03' }), null, 0],
			[/CREATE INDEX CONCURRENTLY/, Object.assign(new Error('temporary deadline'), { code: '55P03' }), false, 1],
			[/CREATE INDEX CONCURRENTLY/, Object.assign(new Error('temporary deadline'), { code: '55P03' }), null, 1],
			[/pg_try_advisory_lock/, Object.assign(new Error('temporary deadline'), { code: '57014' }), null, 0],
			[/VALIDATE CONSTRAINT/, new Error('Query read timeout'), null, 0]
		];
		for (const [pattern, failure, built, reads] of cases) {
			const client = mockPgClient();
			failingDdl(client, pattern, failure, built);
			const jobs = createJobQueue(client);
			await expect(jobs.enqueue('test', {})).rejects.toBe(failure);
			expect(jobs.status()).toEqual({ state: 'idle', error: failure });
			expect(client.indexReads).toBe(reads);
			await jobs.enqueue('test', { recovered: true });
			expect(client.connect).toHaveBeenCalledTimes(2);
		}
	});
	it('keeps disabled automatic migration read-only and reports an absent schema', async () => {
		const client = mockPgClient();
		client.connect = vi.fn(client.connect);
		client.query = vi.fn(client.query);
		const replay = createReplay(client, { autoMigrate: false, cleanupInterval: 0 });
		const action = "replay table svti_replay is absent. For a new store, run migrate(pg, { store: 'replay', table: 'svti_replay' })";
		await expect(replay.ready()).rejects.toThrow(action);
		const unavailable = new Error('confidential backend detail');
		const aggregate = await postgresReadiness(client, [replay, { ready() { throw unavailable; } }]).catch(error => error);
		expect(aggregate).toBeInstanceOf(AggregateError);
		expect(aggregate.message).toContain(action);
		expect(aggregate.message).not.toContain(unavailable.message);
		expect(aggregate.errors[1]).toBe(unavailable);
		expect(client.connect).not.toHaveBeenCalled();
		expect(client.query.mock.calls.every(([statement]) => statement.text.startsWith('SELECT '))).toBe(true);
		replay.destroy();
	});
	it('returns every failed component from the aggregate gate, including synchronous errors', async () => {
		const first = new Error('first'), second = new Error('second');
		const client = { check: vi.fn().mockResolvedValue({}) };
		const components = [{ ready() { throw first; } }, { ready: async () => { throw second; } }];
		await expect(postgresReadiness(client, components)).rejects.toMatchObject({ errors: [first, second] });
	});
	it('checks the reported status of a readiness component without a catalog recheck', async () => {
		const failure = new Error('schema drift');
		const client = { check: vi.fn().mockResolvedValue({}) };
		const component = { ready: vi.fn().mockResolvedValue(), status: () => ({ state: 'failed', error: failure }) };
		await expect(postgresReadiness(client, [component], { recheck: true })).rejects.toMatchObject({ errors: [failure] });
		expect(component.ready).toHaveBeenCalledOnce();
	});
	it('shares concurrent rechecks and reports schema drift and repair without rerunning startup', async () => {
		const client = mockPgClient();
		const replay = createReplay(client, { cleanupInterval: 0 });
		try {
			await replay.ready();
			let missingColumn = true;
			const transportFailure = new Error('database connection dropped');
			let interrupted = false;
			const query = client.query.bind(client);
			client.query = vi.fn(async (sql, values) => {
				if (interrupted) throw transportFailure;
				const result = await query(sql, values);
				if (missingColumn && sql.text.includes('FROM pg_attribute a LEFT JOIN')) {
					return { ...result, rows: result.rows.filter(row => row.column_name !== 'topic') };
				}
				return result;
			});
			const check = replay.recheck();
			expect(replay.recheck()).toBe(check);
			const failed = await check;
			expect(failed).toMatchObject({ state: 'failed', error: { code: 'PG_SCHEMA_INCOMPATIBLE', message: expect.stringContaining('is missing expected column topic') } });
			await replay.ready();
			expect(replay.status()).toEqual(failed);
			interrupted = true;
			await expect(replay.recheck()).rejects.toBe(transportFailure);
			expect(replay.status()).toEqual(failed);
			interrupted = false;
			missingColumn = false;
			await expect(replay.recheck()).resolves.toEqual({ state: 'ready', error: null });
			expect(replay.status()).toEqual({ state: 'ready', error: null });
			expect(client.query.mock.calls.every(([sql]) => sql.text.startsWith('SELECT '))).toBe(true);
		} finally { replay.destroy(); }
	});
	it('destroys the migration checkout after a failed statement', async () => {
		const release = vi.fn(), error = new Error('DDL failed');
		const client = { connect: async () => ({ query: async () => { throw error; }, release }) };
		await expect(migrate(client, { store: 'jobs' })).rejects.toBe(error);
		expect(release).toHaveBeenCalledExactlyOnceWith(true);
	});

	it('adds replay last use, seeded from the newest event of each topic, as version 3', () => {
		const versions = postgresMigrations({ store: 'replay' });
		expect(versions.map(entry => entry.version)).toEqual([1, 2, 3, 4, 5, 6]);
		expect(versions[5].statements).toEqual([
			'CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_replay_in_use ON svti_replay_seq (topic) WHERE vacant_until IS NULL'
		]);
		expect(versions[2].statements).toEqual([
			'ALTER TABLE svti_replay_seq ADD COLUMN IF NOT EXISTS last_used_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()',
			'DO $migration$ BEGIN LOCK TABLE svti_replay_seq IN SHARE ROW EXCLUSIVE MODE; UPDATE svti_replay_seq s SET last_used_at = COALESCE((SELECT r.created_at FROM svti_replay r WHERE r.topic = s.topic ORDER BY r.seq DESC LIMIT 1), to_timestamp(0)); END $migration$'
		]);
		expect(versions.flatMap(entry => entry.statements).filter(sql => /INDEX/.test(sql) && sql.includes('last_used_at'))).toEqual([]);
		// The epoch keeps its version 1 column: random values are written by the store.
		expect(versions.flatMap(entry => entry.statements).join(' ')).not.toMatch(/SEQUENCE|nextval/);
	});

	it('refuses a manually provisioned column no version defines before running any DDL', async () => {
		const client = mockPgClient();
		await client.query('CREATE TABLE IF NOT EXISTS svti_replay_seq (topic TEXT NOT NULL, seq BIGINT NOT NULL DEFAULT 0, epoch BIGINT NOT NULL DEFAULT 7, PRIMARY KEY (topic))');
		await expect(migrate(client, { store: 'replay' })).rejects.toThrow('postgres schema: incompatible default for svti_replay_seq.epoch');
		// Version 1 would have created the event table first.
		expect((await client.query('SELECT to_regclass($1) IS NOT NULL AS present', ['svti_replay'])).rows).toEqual([{ present: false }]);
	});

	describe('an automatic start beside a session that holds the lock', () => {
		const LOCK = "hashtextextended(current_database() || ':' || current_schema() || ':svti_schema_migrations', 0)";
		let client, holder, passed, tick;
		beforeEach(async () => {
			client = mockPgClient();
			holder = await client.connect();
			await holder.query(`SELECT pg_advisory_lock(${LOCK})`);
			passed = 0; tick = null;
			setRuntimeEnv({ clock: { monotonic: () => passed }, timers: { set(cb, ms) { return setImmediate(() => { passed += ms; tick?.(); cb(); }); }, clear: clearImmediate } });
		});
		afterEach(() => resetRuntimeEnv());

		it('gives up a minute after the last recorded migration', async () => {
			let rows = 0;
			tick = () => {
				if (rows < 3 && passed > 40000 * (rows + 1)) holder.query("INSERT INTO svti_schema_migrations (table_name, store, version, checksum) VALUES ($1, $2, $3, $4)", ['svti_other', 'jobs', ++rows, 'x']);
			};
			await holder.query('CREATE TABLE IF NOT EXISTS svti_schema_migrations (table_name TEXT NOT NULL)');
			const jobs = createJobQueue(client);
			await expect(jobs.ready()).rejects.toMatchObject({ code: '55P03', message: 'postgres migrations: advisory lock deadline exceeded' });
			expect(rows).toBe(3);
			expect(passed).toBeGreaterThan(120000 + 59000);
			expect(passed).toBeLessThan(120000 + 61500);
			expect(jobs.status().state).toBe('idle');
			holder.release(true);
			await jobs.enqueue('test', {});
			expect(jobs.status()).toEqual({ state: 'ready', error: null });
		});

		it('repeats a try that finds the pool full and reports another connection error', async () => {
			const connect = client.connect;
			const full = Object.assign(new Error('full'), { [Symbol.for('svti.pg.capacityRefusal')]: true });
			client.connect = vi.fn(connect).mockImplementationOnce(connect).mockRejectedValueOnce(full).mockRejectedValueOnce(new Error('timeout exceeded when trying to connect')).mockImplementationOnce(connect).mockRejectedValueOnce(new Error('server is gone'));
			await expect(createJobQueue(client).ready()).rejects.toThrow('server is gone');
			expect(client.connect).toHaveBeenCalledTimes(5);
			client.connect = vi.fn(connect).mockRejectedValueOnce(full);
			await expect(createJobQueue(client).ready()).rejects.toBe(full);
		});

		it('keeps an explicit migrate() at its own limit', async () => {
			await expect(migrate(client, { store: 'jobs' })).rejects.toMatchObject({ code: '55P03' });
			expect(passed).toBeGreaterThanOrEqual(5000);
			expect(passed).toBeLessThan(6000);
		});
	});

	it('explicitly unlocks the advisory lock before releasing on success and on post-lock failure', async () => {
		// Success path: record ordering of lock, unlock, and release(true)
		const events = [];
		const base = mockPgClient();
		const origConnect = base.connect.bind(base);
		base.connect = async (...args) => {
			const conn = await origConnect(...args);
			const origQuery = conn.query.bind(conn);
			const origRelease = conn.release.bind(conn);
			conn.query = async (input, values) => {
				const text = typeof input === 'string' ? input : input.text;
				if (text.includes('pg_try_advisory_lock')) events.push('lock');
				if (text.includes('pg_advisory_unlock')) events.push('unlock');
				return origQuery(input, values);
			};
			conn.release = (destroy) => {
				events.push(`release:${destroy}`);
				return origRelease(destroy);
			};
			return conn;
		};
		await migrate(base, { store: 'jobs' });
		expect(events).toEqual(['lock', 'unlock', 'release:true']);

		// Failure after lock acquired: still unlocks before release(true), original error wins even if unlock fails
		const failEvents = [];
		const ddlError = new Error('DDL syntax failure');
		const release = vi.fn((destroy) => failEvents.push(`release:${destroy}`));
		const failingClient = {
			connect: async () => ({
				query: async (input) => {
					const text = typeof input === 'string' ? input : input.text;
					if (text.includes('set_config')) return { rows: [] };
					if (text.includes('pg_try_advisory_lock')) {
						failEvents.push('lock');
						return { rows: [{ acquired: true }] };
					}
					if (text.includes('pg_advisory_unlock')) {
						failEvents.push('unlock');
						throw new Error('unlock transport error');
					}
					throw ddlError;
				},
				release
			})
		};
		await expect(migrate(failingClient, { store: 'jobs' })).rejects.toBe(ddlError);
		expect(failEvents).toEqual(['lock', 'unlock', 'release:true']);
		expect(release).toHaveBeenCalledExactlyOnceWith(true);
	});

	it.each([
		['port 6432', { connectionString: 'postgres://admin:supersecretpw@db.internal:6432/app' }, 'port 6432'],
		['pgbouncer=true', { connectionString: 'postgres://admin:supersecretpw@db.internal:5432/app?pgbouncer=true' }, 'pgbouncer=true'],
		['Supabase pooler host', { connectionString: 'postgres://admin:supersecretpw@aws-0-us-east-1.pooler.supabase.com:5432/postgres' }, 'Supabase pooler endpoint'],
		['port 6543', { connectionString: 'postgres://admin:supersecretpw@db.internal:6543/postgres' }, 'port 6543'],
		['Neon pooler host', { connectionString: 'postgres://admin:supersecretpw@ep-autumn-pond-123456-pooler.us-east-2.aws.neon.tech/neondb' }, 'Neon pooler endpoint'],
		['preparedStatements: false', { preparedStatements: false }, 'preparedStatements: false'],
		['pool options port 6432', { options: { port: 6432, host: 'db.internal' } }, 'port 6432'],
		['pool options Neon host', { options: { host: 'ep-test-pooler.us-east-1.aws.neon.tech', port: 5432 } }, 'Neon pooler endpoint']
	])('warns once per client without leaking credentials when migrating via %s', async (_label, clientOpts, expectedIndicator) => {
		const records = [];
		setOperationalEventSink((record) => records.push(record));

		const mock = mockPgClient();
		const externalPool = {
			options: clientOpts.options ?? (clientOpts.connectionString ? { connectionString: clientOpts.connectionString } : undefined),
			query: mock.query.bind(mock),
			connect: mock.connect.bind(mock),
			end: async () => {},
			on: () => {}
		};
		const pg = createPgClient({
			pool: externalPool,
			...(clientOpts.connectionString ? { connectionString: clientOpts.connectionString } : {}),
			...(clientOpts.options ? { options: clientOpts.options } : {}),
			...(clientOpts.preparedStatements !== undefined ? { preparedStatements: clientOpts.preparedStatements } : {})
		});

		await migrate(pg, { store: 'jobs' });
		await migrate(pg, { store: 'replay' });

		expect(records).toHaveLength(1);
		expect(records[0]).toMatchObject({
			component: 'runtime.postgres.migrations',
			event: 'postgres.migrations.transaction-pooler',
			severity: 'warn',
			attributes: { indicator: expectedIndicator, store: 'jobs' }
		});
		const serialized = JSON.stringify(records[0]);
		expect(serialized).not.toContain('supersecretpw');
		expect(serialized).not.toContain('db.internal');
		expect(serialized).not.toContain('aws-0-us-east-1');
		expect(serialized).not.toContain('ep-autumn-pond');
		expect(serialized).not.toContain('ep-test-pooler');
	});

	it('does not call pg_advisory_unlock when the advisory lock was never acquired (55P03)', async () => {
		const queries = [], limits = [];
		const release = vi.fn();
		const client = {
			connect: async () => ({
				query: async (input) => {
					const text = typeof input === 'string' ? input : input.text;
					queries.push(text);
					if (text.includes('pg_try_advisory_lock')) { limits.push(input.query_timeout); return { rows: [{ acquired: false }] }; }
					return { rows: [] };
				},
				release
			})
		};
		await expect(migrate(client, { store: 'jobs', lockTimeoutMs: 15 })).rejects.toMatchObject({ code: '55P03' });
		// An answer that takes longer than the rest of the 15 ms still counts.
		expect(Math.min(...limits)).toBe(1000);
		expect(queries.some((sql) => sql.includes('pg_advisory_unlock'))).toBe(false);
		expect(release).toHaveBeenCalledExactlyOnceWith(true);
	});

	it('still resolves and releases(true) when DDL succeeds and best-effort pg_advisory_unlock rejects', async () => {
		const base = mockPgClient();
		const releaseCalls = [];
		const origConnect = base.connect.bind(base);
		base.connect = async (...args) => {
			const conn = await origConnect(...args);
			const origQuery = conn.query.bind(conn);
			const origRelease = conn.release.bind(conn);
			conn.query = async (input, values) => {
				const text = typeof input === 'string' ? input : input.text;
				if (text.includes('pg_advisory_unlock')) throw new Error('unlock transport error');
				return origQuery(input, values);
			};
			conn.release = (destroy) => {
				releaseCalls.push(destroy);
				return origRelease(destroy);
			};
			return conn;
		};
		await expect(migrate(base, { store: 'jobs' })).resolves.toBeUndefined();
		expect(releaseCalls).toEqual([true]);
	});

	it.each([
		['direct URL with 6432 password', 'postgres://admin:6432@db.internal:5432/app'],
		['malformed URL with @bar:6432 in password', 'postgres://admin:p#foo@bar:6432@db.internal:5432/app'],
		['malformed URL with ?pgbouncer=true in password', 'postgres://admin:p?pgbouncer=true@db.internal:5432/app'],
		['libpq string with foo@bar:6432 in password', 'host=db.internal port=5432 user=admin password=foo@bar:6432 dbname=app'],
		['libpq string with pooler text in quoted password', "host=db.internal port=5432 password='x-pooler.y port=6432' dbname=app"]
	])('does not emit a transaction-pooler warning for %s', async (_label, connectionString) => {
		const records = [];
		setOperationalEventSink((record) => records.push(record));
		const mock = mockPgClient();
		const externalPool = {
			options: { connectionString },
			query: mock.query.bind(mock),
			connect: mock.connect.bind(mock),
			end: async () => {},
			on: () => {}
		};
		const pg = createPgClient({ pool: externalPool, connectionString });
		await migrate(pg, { store: 'jobs' });
		expect(records).toEqual([]);
	});

	it.each([
		['libpq single-quoted port 6432', "host=db.internal port='6432' user=admin password=supersecretpw dbname=app", 'port 6432'],
		['libpq Neon pooler host', "host='ep-1-pooler.us-east-2.aws.neon.tech' port=5432 password=supersecretpw", 'Neon pooler endpoint'],
		['malformed URL with real port 6432 after unencoded ? in password', 'postgres://admin:p?x=1@db.internal:6432/app', 'port 6432'],
		['malformed URL with Neon host and email in query', 'postgres://admin:p[1@ep-1-pooler.neon.tech:5432/db?application_name=ops@example.com', 'Neon pooler endpoint']
	])('detects transaction pooling in %s without leaking credentials', async (_label, connectionString, expectedIndicator) => {
		const records = [];
		setOperationalEventSink((record) => records.push(record));
		const mock = mockPgClient();
		const rawPool = {
			options: { connectionString },
			query: mock.query.bind(mock),
			connect: mock.connect.bind(mock),
			end: async () => {},
			on: () => {}
		};
		// Pass raw pool directly (checks client.options fallback when not wrapped by createPgClient)
		await migrate(rawPool, { store: 'jobs' });
		expect(records).toHaveLength(1);
		expect(records[0]).toMatchObject({
			event: 'postgres.migrations.transaction-pooler',
			severity: 'warn',
			attributes: { indicator: expectedIndicator, store: 'jobs' }
		});
		const serialized = JSON.stringify(records[0]);
		expect(serialized).not.toContain('supersecretpw');
		expect(serialized).not.toContain('db.internal');
		expect(serialized).not.toContain('ep-1-pooler');
	});
});
