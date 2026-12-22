import { randomBytes, randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createPgClient, migrate, postgresMigrations } from '../../../src/postgres/index.js';
import { createTaskRunner, TaskEnqueueCapacityError } from '../../../src/postgres/tasks.js';

const schema = 'admission_' + randomUUID().replaceAll('-', '').slice(0, 12);
const table = 'admission_tasks';
const admit = table + '_admit';
const identity = { tenantId: 'east', userId: 'one' };
const clients = [], runners = [];
let owner;

function connect(settings = '') {
	const pg = createPgClient({
		connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false,
		// The default client limit would reject half the 200 concurrent calls.
		maxInFlight: 256, options: { options: `-c search_path=${schema} ${settings}` }
	});
	clients.push(pg);
	return pg;
}

function runner(pg, options = {}) {
	const r = createTaskRunner(pg, { table, autoMigrate: false, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0, ...options });
	runners.push(r);
	return r;
}

beforeEach(async () => {
	owner = connect();
	await owner.query(`CREATE SCHEMA ${schema}`);
	await migrate(owner, { store: 'tasks', table });
});

afterEach(async () => {
	vi.restoreAllMocks();
	while (runners.length) runners.pop().destroy();
	try { await owner.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); }
	finally { await Promise.all(clients.splice(0).map(pg => pg.end())); }
});

it.each([
	['unbounded', { maxPending: Infinity, maxPendingBytes: Infinity }],
	['stamped', { maxPending: 2, forgetIdentity: () => identity }]
])('uses one query per %s enqueue, receipt, duplicate and conflict at read committed', async (_, options) => {
	expect((await owner.query('SHOW transaction_isolation')).rows[0].transaction_isolation).toBe('read committed');
	const events = [];
	const r = runner(owner, { ...options, onStateChange: event => events.push(event.taskId) });
	await r.ready();
	// Observe SQL on the actual driver checkouts, including BEGIN and COMMIT.
	const submit = vi.spyOn(pg.Query.prototype, 'submit');
	function expectOneQuery(scope) {
		const statements = submit.mock.contexts;
		expect(statements).toEqual([expect.objectContaining({
			name: 'tasks_admit_' + table, text: expect.stringContaining('SELECT * FROM ' + admit + '(')
		})]);
		expect(statements[0].values[0]).toBe(scope);
		submit.mockClear();
	}
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: 'original' };
	const scope = JSON.stringify(['east', 'send', 'key']);
	const id = await r.enqueue('send', { input: 'plain' });
	expectOneQuery(null);
	const receipt = await r.enqueueOnce('send', submission);
	expectOneQuery(scope);
	expect(await r.enqueueOnce('send', submission)).toEqual(receipt);
	expectOneQuery(scope);
	await expect(r.enqueueOnce('send', { ...submission, input: 'different' })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	expectOneQuery(scope);
	if (options.maxPending === 2) {
		await expect(r.enqueue('send')).rejects.toMatchObject({ limit: 'maxPending' });
		expectOneQuery(null);
		await expect(r.enqueueOnce('send', { ...submission, idempotencyKey: 'new' })).rejects.toMatchObject({ limit: 'maxPending' });
		expectOneQuery(JSON.stringify(['east', 'send', 'new']));
	}
	expect(events).toEqual([id, receipt.taskId]);
	expect(await r.counts()).toMatchObject({ pending: 2, total: 2 });
});

function accepted(outcomes, limit) {
	for (const { status, reason } of outcomes) {
		if (status === 'rejected') {
			expect(reason).toBeInstanceOf(TaskEnqueueCapacityError);
			expect(reason).toMatchObject({ code: 'TASK_ENQUEUE_CAPACITY', limit });
		}
	}
	return outcomes.filter(item => item.status === 'fulfilled').map(item => item.value);
}

it.each([
	['maxPending', { maxPending: 1, maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingPerTenant', { maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingPerUser', { maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingBytes', { maxPendingBytes: 4 }]
])('admits one of 40 producers and reports %s first across pools', async (limit, limits) => {
	const options = { ...limits, forgetIdentity: () => identity };
	const a = runner(owner, options), b = runner(connect(), options);
	await Promise.all([a.ready(), b.ready()]);
	// Both scopes start without a counter row. The JSON string costs four UTF-8 bytes.
	const input = '\u00e9';
	const outcomes = await Promise.allSettled(Array.from({ length: 40 }, (_, i) => i % 2
		? a.enqueue('send', { input })
		: b.enqueueOnce('send', { tenantId: 'east', idempotencyKey: String(i), input })));
	const winners = accepted(outcomes, limit);
	expect(winners).toHaveLength(1);
	expect(await a.pendingStats()).toMatchObject({ pending: 1, inputBytes: 4 });
	expect(await b.counts()).toMatchObject({ pending: 1, total: 1 });
	const { rows } = await owner.query(`SELECT svti_tasks_id FROM ${table}_receipts`);
	expect(rows).toEqual(winners[0].taskId ? [{ svti_tasks_id: winners[0].taskId }] : []);
});

it.each([[Infinity, 200], [50, 50]])('admits 200 parallel enqueues up to maxPending %s under a repeatable read default', async (maxPending, expected) => {
	const strict = connect('-c default_transaction_isolation=repeatable\\ read');
	expect((await strict.query('SHOW transaction_isolation')).rows[0].transaction_isolation).toBe('repeatable read');
	const r = runner(strict, { maxPending });
	await r.ready();
	const outcomes = await Promise.allSettled(Array.from({ length: 200 }, (_, input) => r.enqueue('send', { input })));
	const ids = accepted(outcomes, 'maxPending');
	expect(ids).toHaveLength(expected);
	expect(new Set(ids).size).toBe(expected);
	expect(await r.pendingStats()).toMatchObject({ pending: expected });
	const { rows } = await owner.query(`SELECT svti_tasks_id FROM ${table}`);
	expect(rows.map(row => row.svti_tasks_id).sort()).toEqual(ids.sort());
});

it.each([['read committed', ''], ['repeatable read', '-c default_transaction_isolation=repeatable\\ read']])('reports a value jsonb refuses before conflicts and limits at %s, and keeps the breaker healthy', async (_, settings) => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const service = runner(connect(settings), { maxPending: 1, breaker });
	const options = { tenantId: 'west', idempotencyKey: 'key' };
	const invalid = { input: JSON.rawJSON('1e200000') };
	await service.enqueueOnce('send', options);
	await expect(service.enqueue('send', invalid)).rejects.toMatchObject({ code: '22003' });
	for (const idempotencyKey of ['key', 'new']) {
		await expect(service.enqueueOnce('send', { ...options, ...invalid, idempotencyKey })).rejects.toMatchObject({ code: '22003' });
	}
	expect(breaker.state).toBe('healthy');
	expect(await service.counts()).toMatchObject({ total: 1 });
	breaker.destroy();
});

it('refuses the receipt of another user, and charges the bytes the caller sent', async () => {
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: '\0' };
	const one = runner(owner, { forgetIdentity: () => identity });
	const two = runner(owner, { forgetIdentity: () => ({ ...identity, userId: 'two' }) });
	await one.enqueueOnce('send', submission);
	await expect(two.enqueueOnce('send', submission)).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	expect(await one.pendingStats()).toMatchObject({ pending: 1, inputBytes: Buffer.byteLength(JSON.stringify('\0')) });
});

it('refuses new tasks and receipts when the global counter is missing', async () => {
	const r = runner(owner);
	await r.ready();
	await owner.query(`DELETE FROM ${table}_pending WHERE scope = 'g'`);
	const message = 'postgres tasks: pending capacity accounting is missing';
	await expect(r.enqueue('send')).rejects.toThrow(message);
	const submission = { tenantId: null, idempotencyKey: 'key' };
	await expect(r.enqueueOnce('send', submission)).rejects.toMatchObject({ code: 'TASK_ENQUEUE_OUTCOME_UNKNOWN', cause: { message } });
	expect(await r.lookupEnqueueReceipt('send', submission)).toBeNull();
	expect(await r.counts()).toMatchObject({ total: 0 });
});

it('replaces the functions of version 10 while a producer transaction is open', async () => {
	const statements = postgresMigrations({ store: 'tasks', table })[9].statements.filter(sql => sql.startsWith('DO '));
	expect(statements).toHaveLength(2);
	const producer = await owner.connect(), migration = await owner.connect();
	try {
		await producer.query('BEGIN');
		await producer.query(`SELECT * FROM ${table}_pending`);
		await producer.query(`UPDATE ${table} SET updated_at = now()`);
		await migration.query('SET lock_timeout = 500');
		for (const sql of statements) await migration.query(sql);
	} finally {
		await producer.query('ROLLBACK');
		producer.release();
		migration.release(true);
	}
	await runner(owner).ready();
});

it.each(['list_recent', 'list_named', 'list_failed'])('requires the %s listing index even with a complete ledger', async suffix => {
	const index = 'idx_' + table + '_' + suffix;
	await owner.query('DROP INDEX ' + index);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible index ' + index);
});

it.each([
	['list_recent', '(created_at)'],
	['list_named', '(hashtext(name), created_at NULLS FIRST)'],
	['list_failed', "(created_at) WHERE status IN ('running', 'failed')"]
])('rejects an incompatible %s index without tightening older index checks', async (suffix, definition) => {
	const user = 'idx_' + table + '_user';
	await owner.query(`DROP INDEX ${user}; CREATE INDEX ${user} ON ${table}(user_id NULLS FIRST)`);
	await runner(owner).ready();
	const index = 'idx_' + table + '_' + suffix;
	await owner.query(`DROP INDEX ${index}; CREATE INDEX ${index} ON ${table}${definition}`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible index ' + index);
});

it('keeps listing indexes separate for tables with overlapping names', async () => {
	for (const suffix of ['_failed', '_name', '_list']) {
		const other = table + suffix;
		await migrate(owner, { store: 'tasks', table: other });
		await runner(owner, { table: other }).ready();
	}
	await runner(owner).ready();
});

it('upgrades long committed names from version 9 and accepts them on a fresh install', async () => {
	const name = 'x' + randomBytes(3000).toString('base64url');
	const old = 'retained_tasks';
	const options = { store: 'tasks', table: old };
	const versions = postgresMigrations(options);
	for (const { version, checksum, statements } of versions.slice(0, 9)) {
		for (const statement of statements) await owner.query(statement);
		await owner.query('INSERT INTO svti_schema_migrations(table_name,store,version,checksum) VALUES ($1,$2,$3,$4)', [old, 'tasks', version, checksum]);
	}
	await owner.query(`INSERT INTO ${old}(svti_tasks_id,name,status,fence,fence_expires_at,result)
		VALUES(gen_random_uuid(),$1,'committed',gen_random_uuid(),now(),'42')`, [name]);
	await migrate(owner, options);
	const stats = await owner.query('SELECT staattnum FROM pg_statistic WHERE starelid = $1::regclass', ['idx_' + old + '_list_named']);
	expect(stats.rows).toContainEqual({ staattnum: 1 });
	expect(await runner(owner, { table: old }).list({ name })).toMatchObject([{ name, result: 42 }]);
	const fresh = runner(owner);
	fresh.register(name, async ({ input }) => input);
	await fresh.run(name, { input: 24 });
	expect(await fresh.list({ name })).toMatchObject([{ name, input: 24, result: 24 }]);
});

it('checks the full name before paging even for matching hashes and combined filters', async () => {
	const names = ['job105254', 'job154236'];
	expect((await owner.query('SELECT hashtext($1) = hashtext($2) AS same', names)).rows[0].same).toBe(true);
	const statuses = ['pending', 'running', 'committed', 'failed'];
	await owner.query(`INSERT INTO ${table}(svti_tasks_id,name,status,input,result,fence,fence_expires_at,created_at)
		SELECT gen_random_uuid(), ($1::text[])[1+i%2], ($2::text[])[1+i/2%4], to_jsonb(i), to_jsonb(i+100),
			gen_random_uuid(), now(), now()+i*interval '1 second' FROM generate_series(0,31) i`, [names, statuses]);
	const r = runner(owner);
	const rows = Array.from({ length: 32 }, (_, i) => ({
		name: names[i % 2], status: statuses[Math.floor(i / 2) % 4], input: i, result: i + 100
	})).reverse();
	for (const name of [undefined, ...names, 'absent']) {
		for (const status of [undefined, ...statuses]) {
			const matches = rows.filter(row => (!name || row.name === name) && (!status || row.status === status));
			expect(await r.list({ name, status, limit: 3, offset: 1 })).toMatchObject(matches.slice(1, 4));
		}
	}
});

it('rejects a missing admission function on ready even with a complete migration ledger', async () => {
	await owner.query(`DROP FUNCTION IF EXISTS ${admit}`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it.each(['STABLE', 'SET search_path = pg_catalog, pg_temp'])('rejects an incompatible admission function on ready after ALTER FUNCTION %s', async change => {
	await owner.query(`ALTER FUNCTION ${admit} ${change}`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it.each([
	['_pending_sync', '_pending_insert'], ['_pending_release', '_pending_release']
])('rejects %s without its fixed search_path on ready', async (fn, trigger) => {
	await owner.query(`ALTER FUNCTION ${table + fn} RESET search_path`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible trigger ' + table + trigger);
});

it('rejects a changed admission body even when the signature and settings match', async () => {
	const { rows: [fn] } = await owner.query('SELECT pg_get_functiondef($1::regproc) AS definition', [admit]);
	await owner.query(fn.definition.replace(/\bBEGIN\b/i, 'BEGIN RETURN;'));
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it('leaves only the admission function on the search_path of its caller', async () => {
	const { rows } = await owner.query(`SELECT proname AS name, proconfig AS config FROM pg_proc
		WHERE pronamespace = $1::regnamespace ORDER BY proname`, [schema]);
	const fixed = ['search_path=pg_catalog, pg_temp'];
	expect(rows).toEqual([
		{ name: admit, config: null },
		{ name: table + '_pending_release', config: fixed },
		{ name: table + '_pending_sync', config: fixed }
	]);
	await runner(owner).ready();
});

async function withRuntimeRole(run) {
	const role = schema + '_runtime';
	await owner.query(`CREATE ROLE ${role} NOLOGIN`);
	try {
		await owner.query(`GRANT USAGE ON SCHEMA ${schema} TO ${role}`);
		await owner.query(`GRANT SELECT ON svti_schema_migrations TO ${role}`);
		await owner.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ${table}, ${table}_receipts, ${table}_pending, ${table}_sampler TO ${role}`);
		const runtime = connect('-c role=' + role);
		expect((await runtime.query('SELECT current_user AS name')).rows[0].name).toBe(role);
		await run(runtime, role);
	} finally {
		await owner.query(`DROP OWNED BY ${role}`);
		await owner.query(`DROP ROLE ${role}`);
	}
}

it('stores the rows of application triggers that name a table without its schema', () => withRuntimeRole(async (runtime, role) => {
	await owner.query(`CREATE TABLE task_log (source text NOT NULL, id uuid NOT NULL)`);
	await owner.query(`GRANT INSERT ON task_log TO ${role}`);
	await owner.query(`CREATE FUNCTION log_task() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN INSERT INTO task_log VALUES (TG_TABLE_NAME, NEW.svti_tasks_id); RETURN NULL; END $$`);
	for (const target of [table, table + '_receipts']) {
		await owner.query(`CREATE TRIGGER log_task AFTER INSERT ON ${target} FOR EACH ROW EXECUTE FUNCTION log_task()`);
	}
	const r = runner(runtime);
	await r.ready();
	const id = await r.enqueue('send');
	const { taskId } = await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'key' });
	expect(await r.counts()).toMatchObject({ pending: 2, total: 2 });
	const { rows } = await owner.query('SELECT source, id FROM task_log');
	expect(rows).toHaveLength(3);
	expect(rows).toEqual(expect.arrayContaining([
		{ source: table, id }, { source: table, id: taskId }, { source: table + '_receipts', id: taskId }
	]));
}));

it('shows application triggers a receipt and its task together, and fires none for a call over a limit', async () => {
	await owner.query('CREATE TABLE seen (n serial, event text)');
	await owner.query(`CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE detail text := ''; BEGIN
			IF TG_LEVEL = 'ROW' THEN detail := format(' task=%s receipt=%s',
				(SELECT count(*) FROM ${table} WHERE svti_tasks_id = NEW.svti_tasks_id),
				(SELECT count(*) FROM ${table}_receipts WHERE svti_tasks_id = NEW.svti_tasks_id)); END IF;
			INSERT INTO seen (event) VALUES (concat(TG_ARGV[0], ' ', TG_WHEN, ' ', TG_OP, ' ', TG_LEVEL, detail,
				' pending=', (SELECT records FROM ${table}_pending WHERE scope = 'g')));
			RETURN NEW; END $$`);
	for (const [target, label] of [[table, 'task'], [table + '_receipts', 'receipt']]) {
		for (const time of ['BEFORE', 'AFTER']) for (const level of ['ROW', 'STATEMENT']) for (const event of ['INSERT', 'UPDATE']) {
			// The name sorts after the counting triggers.
			await owner.query(`CREATE TRIGGER z_${time}_${level}_${event} ${time} ${event} ON ${target} FOR EACH ${level} EXECUTE FUNCTION note(${label})`);
		}
	}
	const r = runner(owner, { maxPending: 2 });
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: 1 };
	const events = async () => (await owner.query('WITH gone AS (DELETE FROM seen RETURNING *) SELECT event FROM gone ORDER BY n')).rows.map(row => row.event);
	const sequence = (write, pending) => [
		`receipt BEFORE INSERT STATEMENT pending=${pending}`,
		`receipt BEFORE UPDATE STATEMENT pending=${pending}`,
		`receipt BEFORE INSERT ROW task=0 receipt=0 pending=${pending}`,
		...(write === 'UPDATE' ? [`receipt BEFORE UPDATE ROW task=0 receipt=0 pending=${pending}`] : []),
		`task BEFORE INSERT STATEMENT pending=${pending}`,
		`task BEFORE INSERT ROW task=0 receipt=1 pending=${pending}`,
		`receipt AFTER ${write} ROW task=1 receipt=1 pending=${pending}`,
		`receipt AFTER UPDATE STATEMENT pending=${pending}`,
		`receipt AFTER INSERT STATEMENT pending=${pending}`,
		`task AFTER INSERT ROW task=1 receipt=1 pending=${pending}`,
		`task AFTER INSERT STATEMENT pending=${pending + 1}`
	];
	const first = await r.enqueueOnce('send', submission);
	expect(await events()).toEqual(sequence('INSERT', 0));
	const unchanged = sequence('INSERT', 1).filter(event => event.includes('STATEMENT') || event.startsWith('receipt BEFORE'))
		.map(event => event.replace('pending=2', 'pending=1'));
	expect(await r.enqueueOnce('send', submission)).toEqual(first);
	expect(await events()).toEqual(unchanged);
	await expect(r.enqueueOnce('send', { ...submission, input: 2 })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	expect(await events()).toEqual(unchanged);

	await owner.query(`UPDATE ${table}_receipts SET created_at = 1, dedup_expires_at = 2`);
	await events();
	const second = await r.enqueueOnce('send', submission);
	expect(second.taskId).not.toBe(first.taskId);
	expect(await events()).toEqual(sequence('UPDATE', 1));
	expect(await r.pendingStats()).toMatchObject({ pending: 2, inputBytes: 2 });

	await expect(r.enqueue('send')).rejects.toMatchObject({ limit: 'maxPending' });
	await expect(r.enqueueOnce('send', { ...submission, idempotencyKey: 'new' })).rejects.toMatchObject({ limit: 'maxPending' });
	expect(await r.enqueueOnce('send', submission)).toEqual(second);
	expect(await events()).toEqual([]);
});

it('returns the receipt and stores the task with the values a BEFORE trigger sets', async () => {
	const id = '00000000-0000-4000-8000-000000000001';
	await owner.query(`CREATE FUNCTION rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN NEW.svti_tasks_id := '${id}'; NEW.dedup_expires_at := NEW.created_at + 60000; RETURN NEW; END $$`);
	await owner.query(`CREATE TRIGGER rewrite BEFORE INSERT ON ${table}_receipts FOR EACH ROW EXECUTE FUNCTION rewrite()`);
	const receipt = await runner(owner).enqueueOnce('send', { tenantId: null, idempotencyKey: 'key' });
	const { rows: [stored] } = await owner.query(`SELECT svti_tasks_id AS id, dedup_expires_at::float8 AS expires FROM ${table}_receipts`);
	expect(receipt).toEqual({ taskId: id, dedupExpiresAt: stored.expires });
	expect((await owner.query(`SELECT svti_tasks_id AS id FROM ${table}`)).rows).toEqual([{ id }]);
});

it('returns the receipt when a BEFORE trigger drops the task', async () => {
	await owner.query("CREATE FUNCTION drop_row() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'");
	await owner.query(`CREATE TRIGGER drop_row BEFORE INSERT ON ${table} FOR EACH ROW EXECUTE FUNCTION drop_row()`);
	const receipt = await runner(owner).enqueueOnce('send', { tenantId: null, idempotencyKey: 'key' });
	const { rows } = await owner.query(`SELECT svti_tasks_id AS id FROM ${table}_receipts`);
	expect(rows).toEqual([{ id: receipt.taskId }]);
	expect(await runner(owner).counts()).toMatchObject({ total: 0 });
});

const suspend = (level, target) => `CREATE FUNCTION suspend() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''suspended''; END';
	CREATE TRIGGER suspend BEFORE INSERT ON ${target} FOR EACH ${level} EXECUTE FUNCTION suspend()`;
const policies = (...rules) => [`ALTER TABLE ${table}_receipts ENABLE ROW LEVEL SECURITY`,
	...rules.map((rule, i) => `CREATE POLICY rule_${i} ON ${table}_receipts FOR ${rule}`)].join(';');
it.each([
	['a row trigger on the receipts', 'P0001', suspend('ROW', table + '_receipts')],
	['a statement trigger on the receipts', 'P0001', suspend('STATEMENT', table + '_receipts')],
	['a statement trigger on the tasks', 'P0001', suspend('STATEMENT', table)],
	['an INSERT policy', '42501', policies('SELECT USING (true)', 'INSERT WITH CHECK (false)', 'UPDATE USING (true)')],
	['a missing UPDATE policy', '42501', policies('SELECT USING (true)', 'INSERT WITH CHECK (true)')],
	['an UPDATE policy', '42501', policies('SELECT USING (true)', 'INSERT WITH CHECK (true)', 'UPDATE USING (false)')]
])('lets %s refuse a repeat and a conflict', (_, code, ddl) => withRuntimeRole(async runtime => {
	const r = runner(runtime);
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: 1 };
	const receipt = await r.enqueueOnce('send', submission);
	await owner.query(ddl);
	await expect(r.enqueueOnce('send', submission)).rejects.toMatchObject({ code });
	await expect(r.enqueueOnce('send', { ...submission, input: 2 })).rejects.toMatchObject({ code });
	expect(await r.lookupEnqueueReceipt('send', submission)).toEqual(receipt);
	expect(await r.counts()).toMatchObject({ total: 1 });
	// A full queue refuses before the insert, so only the lookup runs.
	expect(await runner(runtime, { maxPending: 1 }).enqueueOnce('send', submission)).toEqual(receipt);
}));

it('applies row policies whose function names a table without its schema', () => withRuntimeRole(async (runtime, role) => {
	await owner.query('CREATE TABLE allowed (value text PRIMARY KEY)');
	await owner.query("INSERT INTO allowed VALUES ('send'), ('east')");
	await owner.query(`GRANT SELECT ON allowed TO ${role}`);
	await owner.query(`CREATE FUNCTION is_allowed(candidate text) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
		BEGIN RETURN EXISTS (SELECT 1 FROM allowed WHERE value = candidate); END $$`);
	for (const [target, column] of [[table, 'name'], [table + '_receipts', 'tenant_id']]) {
		await owner.query(`ALTER TABLE ${target} ENABLE ROW LEVEL SECURITY`);
		await owner.query(`CREATE POLICY only_allowed ON ${target} USING (true) WITH CHECK (is_allowed(${column}))`);
	}
	const r = runner(runtime, { forgetIdentity: input => ({ tenantId: input, userId: 'one' }) });
	await r.ready();
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: 'east' };
	const id = await r.enqueue('send', { input: 'east' });
	const { taskId } = await r.enqueueOnce('send', submission);
	await expect(r.enqueue('forbidden', { input: 'east' })).rejects.toMatchObject({ code: '42501' });
	await expect(r.enqueueOnce('forbidden', submission)).rejects.toMatchObject({ code: '42501' });
	await expect(r.enqueueOnce('send', { ...submission, tenantId: 'west', input: 'west' })).rejects.toMatchObject({ code: '42501' });
	const tasks = await owner.query(`SELECT svti_tasks_id AS id FROM ${table} ORDER BY created_at`);
	expect(tasks.rows).toEqual([{ id }, { id: taskId }]);
	const receipts = await owner.query(`SELECT svti_tasks_id AS id FROM ${table}_receipts`);
	expect(receipts.rows).toEqual([{ id: taskId }]);
	expect(await r.pendingStats()).toMatchObject({ pending: 2 });
}));

it('requires EXECUTE on the admission function before a runtime role can become ready', () => withRuntimeRole(async (runtime, role) => {
	await owner.query(`REVOKE EXECUTE ON FUNCTION ${admit} FROM PUBLIC, ${role}`);
	const r = runner(runtime);
	await expect(r.ready()).rejects.toThrow('missing EXECUTE privilege on ' + admit);
	await owner.query(`GRANT EXECUTE ON FUNCTION ${admit} TO ${role}`);
	await r.ready();
	await r.enqueue('send');
	await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'key' });
	expect(await r.pendingStats()).toMatchObject({ pending: 2 });
}));
