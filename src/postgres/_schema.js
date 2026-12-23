import { createHash } from 'node:crypto';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { alarmCapacitySchema, compactAlarmHistory } from './_alarm-capacity.js';
import { taskAdmission, taskCapacitySchema } from './_task-capacity.js';
import { topicTenantScopeSql } from '../shared/tenant-topic.js';

const defaults = { replay: 'svti_replay', idempotency: 'svti_idempotency', jobs: 'svti_jobs', tasks: 'svti_tasks', 'dead-letter': 'svti_dead_letter', 'alarm-store': 'svti_alarms', 'forget-jobs': 'svti_forget_jobs', 'forget-cluster': 'svti_forget_cluster', 'aggregate-generations': 'svti_aggregate_generations' };
const text = (name, required = false) => [name, 'text', required];
const timestamp = (name, required = false, fallback) => [name, 'timestamp with time zone', required, fallback];
const json = (name) => [name, 'jsonb', false];
const integer = (name, fallback = '0') => [name, 'integer', true, fallback];

/** The first two versions are immutable; schema changes add another version. */
export function schemaFor({ store, table = defaults[store] } = {}) {
	if (!Object.hasOwn(defaults, store)) throw new TypeError('postgres migrations: unknown store');
	assertSafeTableName(table, 'postgres migrations');
	table = table.toLowerCase();
	if (table === 'svti_schema_migrations') throw new TypeError('postgres migrations: the ledger table name is reserved');
	const primary = store === 'jobs' ? 'svti_jobs_id' : store === 'tasks' ? 'svti_tasks_id' : `${table}_id`;
	const schema = { store, table, tables: [], versions: [] };
	const main = { name: table, columns: [], primary: [], indexes: [], checks: [], additions: [] };
	main.privileges = ['SELECT', 'INSERT', 'UPDATE', 'DELETE'];
	schema.tables.push(main);
	const index = (suffix, columns, predicate = null, unique = false) => ({ name: `idx_${table}_${suffix}`, columns, predicate, unique });
	const check = (suffix, expression) => ({ name: `chk_${table}_${suffix}`, expression });
	if (store === 'replay') {
		main.columns = [[primary, 'bigint', true, 'serial'], text('topic', true), ['seq', 'bigint', true], text('event', true), json('data'), timestamp('created_at', false, 'now()'), text('user_id')];
		main.primary = [primary]; main.additions = ['user_id'];
		main.indexes = [index('topic_seq', ['topic', 'seq']), index('created_at', ['created_at']), index('user', ['user_id'])];
		schema.tables.push({ name: `${table}_seq`, columns: [text('topic', true), ['seq', 'bigint', true, '0'], ['epoch', 'bigint', true, '0']], primary: ['topic'], indexes: [], checks: [], additions: ['epoch'], privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE'] });
	} else if (store === 'idempotency') {
		main.columns = [text('svti_idempotency_key', true), text('status', true), json('result'), timestamp('expires_at', true), text('user_id'), text('tenant_id'), text('owner_token')];
		main.primary = ['svti_idempotency_key']; main.additions = ['user_id', 'tenant_id', 'owner_token'];
		main.indexes = [index('expires_at', ['expires_at']), index('user', ['tenant_id', 'user_id'])];
		main.checks = [check('status', "status = 'pending' OR status = 'committed'")];
	} else if (store === 'jobs') {
		main.columns = [[primary, 'bigint', true, 'serial'], text('queue', true), json('payload'), text('request_id'), text('traceparent'), text('tracestate'), timestamp('claimed_at'), timestamp('claimed_until'), integer('attempts'), timestamp('created_at', false, 'now()')];
		main.primary = [primary]; main.additions = ['request_id', 'traceparent', 'tracestate'];
		main.indexes = [index('queue_pending', ['queue', primary], 'claimed_at IS NULL'), index('visibility', ['claimed_until'], 'claimed_at IS NOT NULL')];
		main.checks = [check('attempts', 'attempts >= 0'), check('claim', '(claimed_at IS NULL AND claimed_until IS NULL) OR (claimed_at IS NOT NULL AND claimed_until IS NOT NULL AND claimed_until >= claimed_at)')];
	} else if (store === 'tasks') {
		main.columns = [[primary, 'uuid', true], text('name', true), json('input'), text('svti_idempotency_key'), text('request_id'), text('traceparent'), text('tracestate'), text('status', true), json('result'), json('error'), ['fence', 'uuid', true], timestamp('fence_expires_at', true), integer('attempts', '1'), timestamp('created_at', true, 'now()'), timestamp('updated_at', true, 'now()'), text('user_id')];
		main.primary = [primary]; main.additions = ['request_id', 'traceparent', 'tracestate', 'user_id'];
		main.indexes = [index('user', ['user_id']), index('running_fence', ['fence_expires_at'], "status = 'running'"), index('terminal_updated', ['updated_at'], "status IN ('committed', 'failed')")];
		main.checks = [check('status', "status = 'pending' OR status = 'running' OR status = 'committed' OR status = 'failed'"), check('attempts', 'attempts >= 0')];
	} else if (store === 'aggregate-generations') {
		const maximum = "'340282366920938463463374607431768211455'::numeric";
		main.columns = [text('namespace', true), ['issued', 'numeric(39,0)', true], ['topic_count', 'bigint', true]];
		main.primary = ['namespace'];
		main.privileges = ['SELECT', 'INSERT', 'UPDATE'];
		main.checks = [check('issued', 'issued >= 1 AND issued <= ' + maximum), check('count', 'topic_count >= 0')];
		schema.tables.push({
			name: table + '_marks',
			columns: [text('namespace', true), ['topic', 'bytea', true], ['mark', 'numeric(39,0)', true]],
			primary: ['namespace', 'topic'], indexes: [], additions: [],
			checks: [check('mark', 'mark >= 1 AND mark <= ' + maximum)],
			privileges: ['SELECT', 'INSERT', 'UPDATE']
		});
	} else if (store === 'forget-cluster') {
		main.columns = [text('namespace', true), text('roster', true), text('owners', true)];
		main.primary = ['namespace'];
		main.privileges = ['SELECT', 'INSERT', 'UPDATE'];
		schema.tables.push({
			name: table + '_requests',
			columns: [text('namespace', true), ['id', 'uuid', true], ['sequence', 'bigint', true, 'serial'],
				text('origin'), text('intent'), text('receipts'), ['owed', 'text[]', false], ['expires_at', 'bigint', false]],
			primary: ['namespace', 'id'], additions: [], privileges: ['SELECT', 'INSERT', 'UPDATE'],
			indexes: [index('pending', ['namespace', 'sequence'], 'intent IS NOT NULL'),
				index('expiry', ['namespace', 'expires_at'], 'expires_at IS NOT NULL')],
			checks: [check('state', '(intent IS NOT NULL AND origin IS NOT NULL AND receipts IS NOT NULL AND owed IS NOT NULL AND expires_at IS NULL) OR (intent IS NULL AND origin IS NOT NULL AND receipts IS NOT NULL AND owed IS NULL AND expires_at IS NOT NULL) OR (intent IS NULL AND origin IS NULL AND receipts IS NULL AND owed IS NULL AND expires_at IS NULL)')]
		});
	} else if (store === 'forget-jobs') {
		main.columns = [text('job_key', true), text('id', true), ['sequence', 'bigint', true, 'serial'], ['created_order', 'bigint', true],
			text('user_id_hash'), text('tenant_id'), text('user_id'), text('cascade'), ['shared','text',false,"'[]'::text"], text('status',true),
			['attempts','bigint',true,'1'], ['created_at','bigint',true], ['updated_at','bigint',true], ['completed_at','bigint',false], ['retry_at','double precision',false],
			['rows_affected','double precision',true,'0'], text('error'), ['cancel_requested','boolean',true,'false'], text('cancelled_run_id'), text('lease_run_id'), ['lease_until','double precision',true,'0']];
		main.primary = ['job_key'];
		main.indexes = [index('created',['created_at','created_order']), index('status_created',['status','created_at','created_order']),
			index('pending_due',['lease_until','created_at','created_order'], "status = 'pending'"), index('failed_due',['retry_at','created_at','created_order'], "status = 'failed'"),
			index('cancelled',['lease_until'], 'cancel_requested'), index('terminal',['updated_at','sequence'], "status IN ('completed','abandoned')")];
		main.checks = [check('status', "status IN ('pending','failed','exhausted','completed','abandoned')"), check('attempts','attempts >= 1'),
			check('released', "lease_run_id IS NOT NULL OR lease_until = 0"), check('cancelled_run', "cancelled_run_id IS NULL OR status = 'abandoned'"),
			check('cancel_privacy', 'cancel_requested = false OR (user_id IS NULL AND user_id_hash IS NULL AND cascade IS NULL)'),
			check('terminal_privacy', "(status = 'pending' OR status = 'failed' OR status = 'exhausted') OR (user_id IS NULL AND user_id_hash IS NULL AND cascade IS NULL AND shared IS NULL AND lease_run_id IS NULL AND lease_until = 0)"), check('open_steps', "status = 'completed' OR status = 'abandoned' OR shared IS NOT NULL")];
	} else if (store === 'dead-letter') {
		main.columns = [[primary, 'bigint', true, 'serial'], text('webhook_id'), text('topic', true), text('event'), json('data'), integer('attempts'), text('error'), ['failed_at', 'bigint', true], text('user_id')];
		main.primary = [primary]; main.additions = ['user_id'];
		main.indexes = [index('topic', ['topic']), index('failed_at', ['failed_at']), index('user', ['user_id'])];
	} else {
		main.columns = [text('topic', true), ['fire_at', 'bigint', true], json('meta'), text('tenant')];
		main.primary = ['topic']; main.indexes = [index('fire_at', ['fire_at'])];
	}
	const baseline = [];
	for (const relation of schema.tables) {
		baseline.push(`CREATE TABLE IF NOT EXISTS ${relation.name} (${relation.columns.map(columnSql).join(', ')}, PRIMARY KEY (${relation.primary.join(', ')}))`);
		for (const name of relation.additions) baseline.push(`ALTER TABLE ${relation.name} ADD COLUMN IF NOT EXISTS ${columnSql(relation.columns.find(column => column[0] === name))}`);
		for (const entry of relation.indexes) baseline.push(indexSql(relation.name, entry));
	}
	const constraints = [];
	schema.baseline = schema.tables.map(relation => ({ ...relation, indexes: [...relation.indexes], checks: [] }));
	schema.retiredIndexes = [];
	for (const relation of schema.tables) for (const entry of relation.checks) {
		constraints.push(`DO $migration$ BEGIN ALTER TABLE ${relation.name} ADD CONSTRAINT ${entry.name} CHECK (${entry.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`);
		constraints.push(`ALTER TABLE ${relation.name} VALIDATE CONSTRAINT ${entry.name}`);
	}
	if (store === 'replay') {
		const identity = index('identity', ['topic', 'seq'], null, true);
		const obsolete = main.indexes.shift();
		schema.retiredIndexes.push({ ...obsolete, table });
		main.indexes.push(identity); constraints.push(indexSql(table, identity));
		constraints.push(`DROP INDEX CONCURRENTLY IF EXISTS ${obsolete.name}`);
	}
	schema.checkpoints = { 1: schema.baseline, 2: schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] })) };
	const versions = [baseline, constraints];
	if (store === 'replay') {
		// Version 3: each topic's last use, for maxTopics eviction and idle
		// metadata expiry. An existing topic's last use starts at its newest
		// event's created_at (the epoch of 1970 for a topic with no event left),
		// so eviction ranks existing topics by when they were last published
		// rather than all at the migration time.
		// The column has no index: every publish writes it, and PostgreSQL makes
		// a heap-only update only while no indexed column changes.
		const sequenceTable = schema.tables[1];
		const lastUsed = timestamp('last_used_at', true, 'now()');
		sequenceTable.columns = [...sequenceTable.columns, lastUsed];
		versions.push([
			`ALTER TABLE ${sequenceTable.name} ADD COLUMN IF NOT EXISTS ${columnSql(lastUsed)}`,
			`DO $migration$ BEGIN LOCK TABLE ${sequenceTable.name} IN SHARE ROW EXCLUSIVE MODE; UPDATE ${sequenceTable.name} s SET last_used_at = COALESCE((SELECT r.created_at FROM ${table} r WHERE r.topic = s.topic ORDER BY r.seq DESC LIMIT 1), to_timestamp(0)); END $migration$`
		]);
		schema.checkpoints[3] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns] }));
		const vacant = timestamp('vacant_until');
		const expiry = index('vacant_expiry', ['vacant_until'], 'vacant_until IS NOT NULL');
		sequenceTable.columns = [...sequenceTable.columns, vacant];
		sequenceTable.indexes = [...sequenceTable.indexes, expiry];
		versions.push([
			`ALTER TABLE ${sequenceTable.name} ADD COLUMN IF NOT EXISTS ${columnSql(vacant)}`,
			indexSql(sequenceTable.name, expiry)
		]);
		schema.checkpoints[4] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns] }));
		sequenceTable.columns = [...sequenceTable.columns, ['caller_floor', 'bigint', false]];
		// The upsert evaluates this pure guard on the exact tuple PostgreSQL
		// locked, including a concurrent first publisher's ON CONFLICT tuple.
		// An exception rolls back an entire multi-topic batch.
		sequenceTable.replayGuard = { name: table + '_next_seq', body: `BEGIN
  IF prior > 0 AND ((floor_seq IS NULL) <> (given IS NULL)) THEN
    RAISE EXCEPTION USING ERRCODE = 'P0RS1', MESSAGE = 'replay sequence mode', DETAIL = prior::text;
  END IF;
  IF given IS NOT NULL AND given <= prior THEN
    RAISE EXCEPTION USING ERRCODE = 'P0RS2', MESSAGE = 'replay sequence order', DETAIL = prior::text;
  END IF;
  RETURN COALESCE(given, prior + step);
END` };
		versions.push([
			`ALTER TABLE ${sequenceTable.name} ADD COLUMN IF NOT EXISTS caller_floor BIGINT`,
			`CREATE OR REPLACE FUNCTION ${table}_next_seq(prior bigint, floor_seq bigint, given bigint, step bigint)
				RETURNS bigint LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $replay$
				${sequenceTable.replayGuard.body} $replay$`
		]);
		schema.checkpoints[5] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns] }));
		// Version 6: the topics in use, which an eviction reads past the records of
		// dropped ones. last_used_at is not in the index, see version 3.
		const inUse = index('in_use', ['topic'], 'vacant_until IS NULL');
		sequenceTable.indexes = [...sequenceTable.indexes, inUse];
		versions.push([indexSql(sequenceTable.name, inUse)]);
		schema.checkpoints[6] = schema.tables;
	}
	if (store === 'jobs') {
		// Version 3: per-claim ownership. Every claim writes a fresh token and
		// complete, fail and extend require it. A row already claimed when the
		// migration runs gets a token no worker holds, so it keeps its deadline
		// and is claimed again after it expires. The backfill and the check run
		// under one lock, so a claim written without a token cannot slip between
		// them. ADD CONSTRAINT needs ACCESS EXCLUSIVE, so the block takes it
		// first instead of upgrading a weaker lock behind other sessions.
		const ownership = check('claim_token', '(claimed_at IS NULL AND claim_token IS NULL) OR (claimed_at IS NOT NULL AND claim_token IS NOT NULL)');
		main.columns = [...main.columns, ['claim_token', 'uuid', false]];
		main.checks = [...main.checks, ownership];
		versions.push([
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS claim_token UUID`,
			`DO $migration$ BEGIN LOCK TABLE ${table} IN ACCESS EXCLUSIVE MODE; UPDATE ${table} SET claim_token = gen_random_uuid() WHERE claimed_at IS NOT NULL AND claim_token IS NULL; BEGIN ALTER TABLE ${table} ADD CONSTRAINT ${ownership.name} CHECK (${ownership.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END; END $migration$`,
			`ALTER TABLE ${table} VALIDATE CONSTRAINT ${ownership.name}`
		]);
		schema.checkpoints[3] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Rows from older producers retain their original retry range. New rows
		// store the producer's ceiling so every worker makes the same decision.
		const limit = integer('max_attempts', '2147483647');
		const retryIndex = index('retry', ['queue', primary], 'attempts < max_attempts');
		main.columns = [...main.columns, limit];
		main.indexes = [...main.indexes, retryIndex];
		versions.push([
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${columnSql(limit)}`,
			indexSql(table, retryIndex)
		]);
		schema.checkpoints[4] = schema.tables;
	}
	if (store === 'tasks') {
		const pending = index('pending_created', ['created_at'], "status = 'pending'");
		main.indexes.push(pending);
		versions.push([indexSql(table, pending)]);
		schema.checkpoints[3] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Tenant-qualified identity: identity_version 1 marks a row stamped by a
		// forgetIdentity runner (tenant_id NULL is then the untenanted scope);
		// NULL marks a row written without one, whose tenant is unknown. The
		// pending-scope index serves per-tenant dispatch with equality on the
		// task name, and replaces the creation-time index, which no claim reads
		// any more.
		const identity = index('identity', ['identity_version', 'tenant_id', 'user_id']);
		const scope = index('pending_scope', ['identity_version', 'name', 'tenant_id', 'created_at'], "status = 'pending'");
		// IS NOT NULL keeps the expression false, not unknown, for an unstamped
		// row with a tenant: a CHECK passes on unknown.
		const stamp = check('identity', '(identity_version IS NULL AND tenant_id IS NULL) OR (identity_version IS NOT NULL AND identity_version = 1)');
		main.columns = [...main.columns, ['identity_version', 'integer', false], text('tenant_id')];
		main.indexes = [...main.indexes.filter(entry => entry !== pending), identity, scope];
		main.checks = [...main.checks, stamp];
		schema.retiredIndexes.push({ ...pending, table });
		versions.push([
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS identity_version INTEGER`,
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS tenant_id TEXT`,
			`DO $migration$ BEGIN ALTER TABLE ${table} ADD CONSTRAINT ${stamp.name} CHECK (${stamp.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`,
			`ALTER TABLE ${table} VALIDATE CONSTRAINT ${stamp.name}`,
			indexSql(table, identity),
			indexSql(table, scope),
			`DROP INDEX CONCURRENTLY IF EXISTS ${pending.name}`
		]);
		schema.checkpoints[4] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Durable enqueue receipts: one mapping per JSON-encoded
		// [tenantId, name, idempotencyKey] scope, holding the task id, the exact
		// validated input bytes, the erasure owner stamp and database-time
		// epoch-millisecond creation and expiry. No foreign key: task cleanup
		// must not remove a live mapping.
		const receipts = {
			name: `${table}_receipts`,
			columns: [text('scope', true), ['svti_tasks_id', 'uuid', true], text('input', true), ['identity_version', 'integer', false], text('tenant_id'), text('user_id'), ['created_at', 'bigint', true], ['dedup_expires_at', 'bigint', true]],
			primary: ['scope'],
			indexes: [index('rcpt_expiry', ['dedup_expires_at']), index('rcpt_owner', ['identity_version', 'tenant_id', 'user_id'])],
			checks: [
				check('rcpt_owner', '(identity_version IS NULL AND tenant_id IS NULL) OR (identity_version IS NOT NULL AND identity_version = 1)'),
				check('rcpt_expiry', 'dedup_expires_at > created_at')
			],
			additions: [],
			privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE']
		};
		schema.tables.push(receipts);
		const mapping = [`CREATE TABLE IF NOT EXISTS ${receipts.name} (${receipts.columns.map(columnSql).join(', ')}, PRIMARY KEY (scope))`];
		for (const entry of receipts.checks) {
			mapping.push(`DO $migration$ BEGIN ALTER TABLE ${receipts.name} ADD CONSTRAINT ${entry.name} CHECK (${entry.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`);
			mapping.push(`ALTER TABLE ${receipts.name} VALIDATE CONSTRAINT ${entry.name}`);
		}
		for (const entry of receipts.indexes) mapping.push(indexSql(receipts.name, entry));
		versions.push(mapping);
		schema.checkpoints[5] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		const capacity = taskCapacitySchema(table);
		const age = index('pending_age', ['created_at'], "status = 'pending'");
		main.columns = [...main.columns, ['pending_input_bytes', 'bigint', false]];
		main.indexes = [...main.indexes, age];
		main.triggers = capacity.triggers;
		schema.tables.push(capacity.relation);
		versions.push([...capacity.statements, indexSql(table, age)]);
		schema.checkpoints[6] = schema.tables.map(relation => ({ ...relation }));
		const concurrent = taskCapacitySchema(table, true);
		main.triggers = concurrent.triggers;
		capacity.relation.triggers = [concurrent.releaseTrigger];
		versions.push([concurrent.upgrade]);
		schema.checkpoints[7] = schema.tables;
	}
	if (store === 'alarm-store') {
		const authority = { name: `${table}_generations`, columns: [text('topic', true), ['reserved', 'bigint', true, '0'], ['committed', 'bigint', true, '0']], primary: ['topic'], indexes: [], checks: [check('authority', 'reserved >= 0 AND committed >= 0 AND reserved >= committed')], privileges: ['SELECT', 'INSERT', 'UPDATE'] };
		main.columns = [...main.columns, ['generation', 'bigint', true]];
		main.checks = [check('generation', 'generation > 0')];
		schema.tables.push(authority);
		const generations = [
			`CREATE TABLE IF NOT EXISTS ${authority.name} (${authority.columns.map(columnSql).join(', ')}, PRIMARY KEY (topic))`,
			`DO $migration$ BEGIN LOCK TABLE ${authority.name} IN EXCLUSIVE MODE; LOCK TABLE ${table} IN SHARE ROW EXCLUSIVE MODE; ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS generation BIGINT; INSERT INTO ${authority.name} (topic, reserved, committed) SELECT topic, 1, 1 FROM ${table} WHERE generation IS NULL ON CONFLICT (topic) DO NOTHING; UPDATE ${table} a SET generation = 1 FROM ${authority.name} g WHERE a.topic = g.topic AND a.generation IS NULL AND g.reserved = 1 AND g.committed = 1; ALTER TABLE ${table} ALTER COLUMN generation SET NOT NULL; IF EXISTS (SELECT 1 FROM ${table} a LEFT JOIN ${authority.name} g ON g.topic = a.topic WHERE g.topic IS NULL OR a.generation <> g.committed OR g.reserved < g.committed) THEN RAISE EXCEPTION 'postgres alarm store: incompatible generation authority'; END IF; END $migration$`
		];
		for (const relation of [main, authority]) for (const entry of relation.checks) {
			generations.push(`DO $migration$ BEGIN ALTER TABLE ${relation.name} ADD CONSTRAINT ${entry.name} CHECK (${entry.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`);
			generations.push(`ALTER TABLE ${relation.name} VALIDATE CONSTRAINT ${entry.name}`);
		}
		versions.push(generations);
		schema.checkpoints[3] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Retained executions: a claim moves the schedule row here before the
		// handler runs. The schedule carries the attempt its next claim receives.
		const attempt = check('attempt', "attempt >= 1 AND attempt <= '9007199254740991'::bigint");
		const executions = {
			name: `${table}_executions`,
			columns: [text('topic', true), ['generation', 'bigint', true], ['fire_at', 'bigint', true], json('meta'), text('tenant'), ['attempt', 'bigint', true], text('status', true), ['claimed_at', 'bigint', true], ['failed_at', 'bigint', false], text('error_class')],
			// Byte-order topic index: executions() pages by topic, then sorts the
			// few generations of each topic incrementally.
			primary: ['topic', 'generation'], indexes: [index('execution_order', ['topic COLLATE "C"'])],
			checks: [
				check('exec_generation', 'generation > 0'),
				check('exec_attempt', "attempt >= 1 AND attempt <= '9007199254740991'::bigint"),
				check('exec_status', "(status = 'claimed' AND failed_at IS NULL AND error_class IS NULL) OR (status = 'failed' AND failed_at IS NOT NULL AND error_class = 'handler')")
			],
			privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE']
		};
		main.columns = [...main.columns, ['attempt', 'bigint', true, '1']];
		main.checks = [...main.checks, attempt];
		schema.tables.push(executions);
		const retained = [
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS attempt BIGINT NOT NULL DEFAULT 1`,
			`CREATE TABLE IF NOT EXISTS ${executions.name} (${executions.columns.map(columnSql).join(', ')}, PRIMARY KEY (topic, generation))`
		];
		for (const [relation, entries] of [[main, [attempt]], [executions, executions.checks]]) for (const entry of entries) {
			retained.push(`DO $migration$ BEGIN ALTER TABLE ${relation.name} ADD CONSTRAINT ${entry.name} CHECK (${entry.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`);
			retained.push(`ALTER TABLE ${relation.name} VALIDATE CONSTRAINT ${entry.name}`);
		}
		for (const entry of executions.indexes) retained.push(indexSql(executions.name, entry));
		versions.push(retained);
		schema.checkpoints[4] = schema.tables;
	}
	if (store === 'dead-letter') {
		const erasure = {
			name: `${table}_purges`,
			columns: [text('scope', true), text('user_id', true), ['purged_at', 'bigint', true]],
			primary: ['scope', 'user_id'],
			indexes: [index('purges_expiry', ['purged_at'])],
			checks: [], additions: [],
			privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE']
		};
		schema.tables.push(erasure);
		versions.push([
			`CREATE TABLE IF NOT EXISTS ${erasure.name} (${erasure.columns.map(columnSql).join(', ')}, PRIMARY KEY (scope, user_id))`,
			indexSql(erasure.name, erasure.indexes[0])
		]);
		schema.checkpoints[3] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Fair-share eviction: each record carries its tenant scope, statement
		// triggers keep the record count and oldest id per scope in the
		// companion table for every writer, and the (scope, id) index yields a
		// scope's oldest records. Under a lock that holds writers off, the
		// migration derives the scope of the rows already present from their
		// topics and counts them. The trigger function names its tables with the
		// schema of the record table and runs with a fixed search_path, so it
		// updates the same counts whatever the writer's search_path is.
		const counts = {
			name: `${table}_scopes`,
			columns: [text('scope', true), ['records', 'bigint', true], ['oldest', 'bigint', true]],
			primary: ['scope'], indexes: [], checks: [], additions: [],
			privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE']
		};
		const scopeColumn = ['scope', 'text', true, "''::text"];
		const byScope = index('scope', ['scope', primary]);
		const sync = `${table}_scopes_sync`;
		const source = scopeSyncSource(table, counts.name, primary);
		const config = 'search_path=pg_catalog, pg_temp';
		main.columns = [...main.columns, scopeColumn];
		main.indexes = [...main.indexes, byScope];
		main.triggers = [
			{ name: `${table}_scopes_insert`, event: 'INSERT', type: 4, oldTable: null, newTable: 'added', function: sync, source, config },
			{ name: `${table}_scopes_update`, event: 'UPDATE', type: 16, oldTable: 'removed', newTable: 'added', function: sync, source, config },
			{ name: `${table}_scopes_delete`, event: 'DELETE', type: 8, oldTable: 'removed', newTable: null, function: sync, source, config },
			{ name: `${table}_scopes_truncate`, event: 'TRUNCATE', type: 32, oldTable: null, newTable: null, function: sync, source, config }
		];
		schema.tables.push(counts);
		const triggers = main.triggers.map(entry => {
			const referencing = [entry.oldTable && `OLD TABLE AS ${entry.oldTable}`, entry.newTable && `NEW TABLE AS ${entry.newTable}`].filter(Boolean).join(' ');
			return `EXECUTE format('CREATE OR REPLACE TRIGGER %I AFTER ${entry.event} ON %s.%I ${referencing ? `REFERENCING ${referencing} ` : ''}FOR EACH STATEMENT EXECUTE FUNCTION %s.%I()', '${entry.name}', target, '${table}', target, '${sync}');`;
		});
		const derived = topicTenantScopeSql('topic');
		versions.push([
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${columnSql(scopeColumn)}`,
			`CREATE TABLE IF NOT EXISTS ${counts.name} (${counts.columns.map(columnSql).join(', ')}, PRIMARY KEY (scope))`,
			`DO $migration$ DECLARE target text; BEGIN LOCK TABLE ${table} IN SHARE ROW EXCLUSIVE MODE;`
				+ ` SELECT '"' || replace(n.nspname, '"', '""') || '"' INTO target FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = '${table}'::regclass;`
				+ ` UPDATE ${table} SET scope = ${derived} WHERE scope = '' AND ${derived} <> '';`
				+ ` EXECUTE format('CREATE OR REPLACE FUNCTION %s.%I() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS %L', target, '${sync}', replace($sync$${source}$sync$, '@S@', target));`
				+ ` ${triggers.join(' ')}`
				+ ` DELETE FROM ${counts.name}; INSERT INTO ${counts.name} (scope, records, oldest) SELECT scope, count(*), min(${primary}) FROM ${table} GROUP BY scope; END $migration$`,
			indexSql(table, byScope)
		]);
		schema.checkpoints[4] = schema.tables;
	}
	if (store === 'dead-letter') {
		// Version 5: capture receipts and the data size. A keyed capture stores
		// its key and its receipt identity as JSON text and the identity's
		// SHA-256 under a unique partial index, so one row holds a key at a time
		// whatever the key's length. data_bytes is the UTF-8 length of the data
		// JSON text written with the row; rows written before stay NULL.
		schema.checkpoints[4] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		const captureColumns = [text('capture_key'), text('capture_identity'), text('capture_hash'), ['data_bytes', 'bigint', false]];
		const receipt = index('capture_hash', ['capture_hash'], 'capture_hash IS NOT NULL', true);
		const captured = check('capture', '(capture_key IS NULL AND capture_identity IS NULL AND capture_hash IS NULL) OR (capture_key IS NOT NULL AND capture_identity IS NOT NULL AND capture_hash IS NOT NULL)');
		main.columns = [...main.columns, ...captureColumns];
		main.indexes = [...main.indexes, receipt];
		main.checks = [...main.checks, captured];
		versions.push([
			...captureColumns.map(column => `ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${columnSql(column)}`),
			`DO $migration$ BEGIN ALTER TABLE ${table} ADD CONSTRAINT ${captured.name} CHECK (${captured.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`,
			`ALTER TABLE ${table} VALIDATE CONSTRAINT ${captured.name}`,
			indexSql(table, receipt)
		]);
		schema.checkpoints[5] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
	}
	if (store === 'dead-letter') {
		const globalPage = index('page', ['failed_at', primary]);
		const topicPage = index('topic_page', ['topic', 'failed_at', primary]);
		const identity = { name: table + '_pages', columns: [text('slot', true), text('identity', true)], primary: ['slot'],
			indexes: [], checks: [], additions: [], privileges: ['SELECT'] };
		schema.tables.push(identity);
		main.indexes = [...main.indexes, globalPage, topicPage];
		// A backward scan of either B-tree supplies both descending keys. The
		// equality on topic fixes the first column of the topic-specific index.
		versions.push([
			`CREATE TABLE IF NOT EXISTS ${identity.name} (slot TEXT PRIMARY KEY, identity TEXT NOT NULL)`,
			`INSERT INTO ${identity.name} (slot, identity) VALUES ('store', gen_random_uuid()::text) ON CONFLICT (slot) DO UPDATE SET identity=EXCLUDED.identity`,
			indexSql(table, globalPage), indexSql(table, topicPage)
		]);
		schema.checkpoints[6] = schema.tables.map(relation => ({ ...relation, columns: [...relation.columns], indexes: [...relation.indexes], checks: [...relation.checks] }));
		// Version 7: nullable W3C trace context columns for replay parenting.
		const traceColumns = [text('traceparent'), text('tracestate')];
		main.columns = [...main.columns, ...traceColumns];
		versions.push(traceColumns.map(column => `ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${columnSql(column)}`));
		schema.checkpoints[7] = schema.tables;
	}
	if (store === 'alarm-store') {
		const capacity = alarmCapacitySchema(table);
		schema.tables = schema.tables.map(relation => relation.name === table + '_executions' ? { ...relation, triggers: capacity.triggers } : relation);
		schema.tables.push(capacity.relation);
		versions.push(capacity.statements);
		schema.checkpoints[5] = schema.tables;
	}
	if (store === 'alarm-store') {
		const floors = { name: table + '_floors', columns: [integer('bucket', null), ['watermark','bigint',true]],
			primary: ['bucket'], indexes: [], checks: [], privileges: ['SELECT','INSERT','UPDATE'] };
		schema.tables = schema.tables.map(relation => relation.name === table + '_generations' ? { ...relation, privileges: [...relation.privileges, 'DELETE'] } : relation);
		schema.tables.push(floors);
		versions.push([
			`CREATE TABLE IF NOT EXISTS ${floors.name} (bucket integer PRIMARY KEY, watermark bigint NOT NULL)`,
			`DO $migration$ BEGIN LOCK TABLE ${table}_generations IN EXCLUSIVE MODE; INSERT INTO ${floors.name} (bucket, watermark) SELECT n, 0 FROM generate_series(0,255) n ON CONFLICT DO NOTHING; ${compactAlarmHistory(table)}; END $migration$`
		]);
		schema.checkpoints[6] = schema.tables;
	}
	if (store === 'alarm-store') {
		// Version 7: composite (fire_at, topic) index supporting deterministic
		// keyset pagination in due() past unresolved head rows.
		const dueOrder = index('fire_at_topic', ['fire_at', 'topic']);
		schema.tables = schema.tables.map(relation => relation === main
			? { ...main, indexes: [...main.indexes, dueOrder] }
			: relation);
		versions.push([indexSql(table, dueOrder)]);
		schema.checkpoints[7] = schema.tables;
	}
	if (['jobs', 'tasks', 'dead-letter'].includes(store)) {
		const lease = { name: table + '_sampler', columns: [integer('slot', null), ['owner', 'uuid', true], timestamp('expires_at', true)],
			primary: ['slot'], indexes: [], checks: [], privileges: ['SELECT', 'INSERT', 'UPDATE', 'DELETE'] };
		const statements = [`CREATE TABLE IF NOT EXISTS ${lease.name} (slot integer PRIMARY KEY, owner uuid NOT NULL, expires_at timestamptz NOT NULL)`];
		if (store === 'jobs') {
			const age = index('sample_ready', ['created_at'], 'claimed_at IS NULL AND attempts < max_attempts');
			const expired = index('sample_expired', ['claimed_until', 'created_at'], 'claimed_at IS NOT NULL AND attempts < max_attempts');
			// Checkpoints refer to the relation objects for their own versions.
			schema.tables = schema.tables.map(relation => relation === main ? { ...main, indexes: [...main.indexes, age, expired] } : relation);
			statements.push(indexSql(table, age), indexSql(table, expired));
		}
		schema.tables = [...schema.tables, lease];
		versions.push(statements);
		schema.checkpoints[versions.length] = schema.tables;
	}
	if (store === 'tasks') {
		// Version 9: strictly monotonic fence generation for external fence stores.
		// Unlike attempts, releaseClaims() never decrements fence_seq.
		const fenceSeq = ['fence_seq', 'bigint', true, '0'];
		const fenceSeqCheck = check('fence_seq', 'fence_seq >= 0');
		schema.tables = schema.tables.map(relation => relation === main
			? { ...main, columns: [...main.columns, fenceSeq], checks: [...main.checks, fenceSeqCheck] }
			: relation);
		versions.push([
			`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${columnSql(fenceSeq)}`,
			`DO $migration$ BEGIN ALTER TABLE ${table} ADD CONSTRAINT ${fenceSeqCheck.name} CHECK (${fenceSeqCheck.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`,
			`ALTER TABLE ${table} VALIDATE CONSTRAINT ${fenceSeqCheck.name}`
		]);
		schema.checkpoints[versions.length] = schema.tables;
		// Version 10: server-side admission and newest-first task listings.
		const admission = taskAdmission(table);
		const accounting = taskCapacitySchema(table, true, true);
		const listings = [
			index('list_recent', ['created_at NULLS FIRST']),
			index('list_named', ['hashtext(name)', 'created_at']),
			index('list_failed', ['created_at'], "status = 'failed'")
		].map(entry => ({ ...entry, checkNullOrder: true }));
		schema.tables = schema.tables.map(relation => relation.name === table
			? { ...relation, admission, triggers: accounting.triggers, indexes: [...relation.indexes, ...listings] }
			: relation);
		// Existing name statistics do not cover the new hash expression.
		versions.push([admission.statement, accounting.replaceSync, ...listings.map(entry => indexSql(table, entry)), `ANALYZE ${table}`]);
		schema.checkpoints[versions.length] = schema.tables;
	}
	if (store === 'forget-cluster') {
		// Version 3: when a document was erased, for workers that start later.
		const documents = {
			name: table + '_documents',
			columns: [text('namespace', true), text('digest', true), ['erased_at', 'bigint', true], ['stale_until', 'bigint', true]],
			primary: ['namespace', 'digest'], indexes: [], additions: [],
			checks: [check('documents', 'erased_at >= 0 AND stale_until >= 0')],
			privileges: ['SELECT', 'INSERT', 'UPDATE']
		};
		schema.tables = [...schema.tables, documents];
		versions.push([
			`CREATE TABLE IF NOT EXISTS ${documents.name} (${documents.columns.map(columnSql).join(', ')}, PRIMARY KEY (${documents.primary.join(', ')}))`,
			...documents.checks.map(entry => `DO $migration$ BEGIN ALTER TABLE ${documents.name} ADD CONSTRAINT ${entry.name} CHECK (${entry.expression}) NOT VALID; EXCEPTION WHEN duplicate_object THEN NULL; END $migration$`),
			...documents.checks.map(entry => `ALTER TABLE ${documents.name} VALIDATE CONSTRAINT ${entry.name}`)
		]);
		schema.checkpoints[3] = schema.tables;
	}
	for (const [offset, statements] of versions.entries()) {
		const version = offset + 1;
		const checksum = createHash('sha256').update(JSON.stringify({ store, version, statements })).digest('hex');
		schema.versions.push({ version, checksum, statements });
	}
	return schema;
}

// The dead-letter scope-count trigger body, kept on one line so the stored
// source compares exactly. `@S@` stands for the quoted schema of the record
// table; the migration substitutes it, and validation compares against the
// same substitution. Each statement applies its change per scope in scope
// order, so concurrent multi-scope statements take the count rows in one
// order. A count that reaches zero is deleted; a scope whose oldest record was
// deleted reads its next oldest id from the (scope, id) index.
function scopeSyncSource(table, counts, primary) {
	const rows = `@S@."${table}"`;
	const scopes = `@S@."${counts}"`;
	return [
		' DECLARE delta record;',
		'BEGIN',
		`IF TG_OP = 'TRUNCATE' THEN DELETE FROM ${scopes}; RETURN NULL; END IF;`,
		`IF TG_OP <> 'INSERT' THEN`,
		`FOR delta IN SELECT scope, count(*) AS n, min(${primary}) AS lowest FROM removed GROUP BY scope ORDER BY scope LOOP`,
		`DELETE FROM ${scopes} WHERE scope = delta.scope AND records <= delta.n;`,
		`IF NOT FOUND THEN UPDATE ${scopes} AS c SET records = c.records - delta.n,`,
		`oldest = CASE WHEN c.oldest >= delta.lowest THEN (SELECT min(r.${primary}) FROM ${rows} AS r WHERE r.scope = delta.scope) ELSE c.oldest END`,
		'WHERE c.scope = delta.scope; END IF;',
		'END LOOP;',
		'END IF;',
		`IF TG_OP <> 'DELETE' THEN`,
		`FOR delta IN SELECT scope, count(*) AS n, min(${primary}) AS lowest FROM added GROUP BY scope ORDER BY scope LOOP`,
		`INSERT INTO ${scopes} AS c (scope, records, oldest) VALUES (delta.scope, delta.n, delta.lowest)`,
		'ON CONFLICT (scope) DO UPDATE SET records = c.records + EXCLUDED.records, oldest = LEAST(c.oldest, EXCLUDED.oldest);',
		'END LOOP;',
		'END IF;',
		'RETURN NULL;',
		'END '
	].join(' ');
}

function columnSql([name, type, required, fallback]) {
	return `${name} ${fallback === 'serial' ? 'BIGSERIAL' : type.toUpperCase()}${required ? ' NOT NULL' : ''}${fallback && fallback !== 'serial' ? ` DEFAULT ${fallback}` : ''}`;
}

function indexSql(table, entry) {
	return `CREATE ${entry.unique ? 'UNIQUE ' : ''}INDEX CONCURRENTLY IF NOT EXISTS ${entry.name} ON ${table} (${entry.columns.join(', ')})${entry.predicate ? ` WHERE ${entry.predicate}` : ''}`;
}
