import { incompatibleTrigger } from './_schema-triggers.js';
import { schemaFor } from './_schema.js';
import { schemaExpression } from './_schema-expression.js';
import { monotonicNow, setTimer } from '../shared/runtime.js';
import { refusedBeforeAdmission } from './_pool-operations.js';
import { withTimeoutSignal } from './_timeout-signal.js';
import { defineOptions, option } from '../shared/options.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';

export const POOLER_INDICATOR = Symbol.for('svti.pg.poolerIndicator');

function indicatorForHostPort(host, port) {
	const numericPort = typeof port === 'number'
		? port
		: typeof port === 'string' && /^\d+$/.test(port) ? Number(port) : NaN;
	if (numericPort === 6432) return 'port 6432';
	if (numericPort === 6543) return 'port 6543';
	if (typeof host === 'string' && host.length > 0) {
		const lower = host.toLowerCase();
		if (lower.endsWith('.pooler.supabase.com')) return 'Supabase pooler endpoint';
		if (lower.includes('-pooler.')) return 'Neon pooler endpoint';
	}
	return null;
}

function parseLibpqPairs(input) {
	const pairs = new Map();
	let i = 0;
	const len = input.length;
	while (i < len) {
		while (i < len && /\s/.test(input[i])) i++;
		if (i >= len) break;
		const keyStart = i;
		while (i < len && input[i] !== '=' && !/\s/.test(input[i])) i++;
		const key = input.slice(keyStart, i).toLowerCase();
		while (i < len && /\s/.test(input[i])) i++;
		if (i >= len || input[i] !== '=') {
			while (i < len && !/\s/.test(input[i])) i++;
			continue;
		}
		i++;
		while (i < len && /\s/.test(input[i])) i++;
		let value = '';
		if (i < len && input[i] === "'") {
			i++;
			while (i < len && input[i] !== "'") {
				if (input[i] === '\\' && i + 1 < len) i++;
				value += input[i++];
			}
			if (i < len && input[i] === "'") i++;
		} else {
			const valStart = i;
			while (i < len && !/\s/.test(input[i])) i++;
			value = input.slice(valStart, i);
		}
		if (key) pairs.set(key, value);
	}
	return pairs;
}

function detectMalformedUrlPooler(connectionString, schemeIndex) {
	const afterScheme = connectionString.slice(schemeIndex + 3);
	let beforeQuery = afterScheme;
	let query = '';
	const pathQuery = /\/[^?#\s]*\?([^#]*)$/.exec(afterScheme);
	if (pathQuery) {
		const qIndex = afterScheme.indexOf('?', pathQuery.index);
		beforeQuery = afterScheme.slice(0, qIndex);
		query = pathQuery[1];
	} else {
		const lastAt = afterScheme.lastIndexOf('@');
		const qIndex = afterScheme.indexOf('?', lastAt + 1);
		if (qIndex !== -1) {
			beforeQuery = afterScheme.slice(0, qIndex);
			query = afterScheme.slice(qIndex + 1).split('#')[0];
		}
	}
	if (query) {
		for (const part of query.split('&')) {
			const eq = part.indexOf('=');
			if (eq === -1) continue;
			const key = part.slice(0, eq).toLowerCase();
			const value = part.slice(eq + 1).toLowerCase();
			if (key === 'pgbouncer' && value === 'true') return 'pgbouncer=true';
		}
	}
	// Strip userinfo up to the last '@' before the path so credentials containing
	// '@', ':', '?', '#', or '-pooler.' never trigger a false positive.
	const lastAt = beforeQuery.lastIndexOf('@');
	const afterUserInfo = lastAt === -1 ? beforeQuery : beforeQuery.slice(lastAt + 1);
	const slashIndex = afterUserInfo.indexOf('/');
	const hostPort = (slashIndex === -1 ? afterUserInfo : afterUserInfo.slice(0, slashIndex)).split('#')[0];
	if (hostPort.startsWith('[')) {
		const match = /^\[([^\]]+)\](?::(\d+))?$/.exec(hostPort);
		return match ? indicatorForHostPort(match[1], match[2]) : null;
	}
	const colonIndex = hostPort.lastIndexOf(':');
	if (colonIndex !== -1 && hostPort.indexOf(':') === colonIndex) {
		return indicatorForHostPort(hostPort.slice(0, colonIndex), hostPort.slice(colonIndex + 1));
	}
	return indicatorForHostPort(hostPort, null);
}

/**
 * Inspect connection parameters for indicators of a transaction-pooling proxy
 * (PgBouncer, Supabase transaction pooler, Neon pooler). Returns a static,
 * credential-free indicator label or null.
 *
 * @param {unknown} connectionString
 * @param {unknown} [options]
 * @returns {string | null}
 */
export function detectTransactionPooler(connectionString, options) {
	if (typeof connectionString === 'string' && connectionString.length > 0) {
		const schemeIndex = connectionString.indexOf('://');
		if (schemeIndex !== -1) {
			try {
				const parsed = new URL(connectionString);
				for (const [key, value] of parsed.searchParams) {
					if (key.toLowerCase() === 'pgbouncer' && value.toLowerCase() === 'true') {
						return 'pgbouncer=true';
					}
				}
				const fromUrl = indicatorForHostPort(parsed.hostname, parsed.port);
				if (fromUrl) return fromUrl;
			} catch {
				const fromMalformed = detectMalformedUrlPooler(connectionString, schemeIndex);
				if (fromMalformed) return fromMalformed;
			}
		} else {
			// Parse libpq key=value tokens so password values are never inspected.
			const pairs = parseLibpqPairs(connectionString);
			if (pairs.get('pgbouncer')?.toLowerCase() === 'true') return 'pgbouncer=true';
			const hosts = (pairs.get('host') ?? '').split(',');
			const ports = (pairs.get('port') ?? '').split(',');
			for (const port of ports) {
				const match = indicatorForHostPort(null, port.trim());
				if (match) return match;
			}
			for (const host of hosts) {
				const match = indicatorForHostPort(host.trim(), null);
				if (match) return match;
			}
		}
	}
	if (options && typeof options === 'object') {
		return indicatorForHostPort(options.host, options.port);
	}
	return null;
}

function detectClientTransactionPooler(client) {
	if (!client || typeof client !== 'object') return null;
	if (typeof client[POOLER_INDICATOR] === 'string') return client[POOLER_INDICATOR];
	const poolOpts = client.pool?.options ?? client.options;
	const fromPool = detectTransactionPooler(poolOpts?.connectionString, poolOpts);
	if (fromPool) return fromPool;
	if (client.preparedStatements === false) return 'preparedStatements: false';
	return null;
}

const LEDGER = 'svti_schema_migrations';
const LOCK = "hashtextextended(current_database() || ':' || current_schema() || ':svti_schema_migrations', 0)";
const LOCK_TIMEOUT_MS = 5000;
// How long ready() waits for the lock, counted from the last migration any
// server recorded. One migration may run several statements of 30 s each.
const START_WAIT_MS = 60000;
const HAS_LEDGER = 'SELECT to_regclass($1) IS NOT NULL AS present';
// Migrations create the ledger in the current schema, so one further down the
// search_path belongs to other tables. A read-only server cannot serve a store.
const CAN_USE_LEDGER = "SELECT current_setting('transaction_read_only') = 'off' AND EXISTS (SELECT 1 FROM pg_class WHERE oid = to_regclass($1) AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())) AS present";
const warnedPoolerClients = new WeakSet();
// Migration DDL failures that retrying under the same bounds would repeat
// after the same full-table work: a statement deadline, or a lock deadline
// hit by a concurrent index build after the build itself finished (it then
// waits for older transactions, and the next attempt drops and rebuilds the
// index). Automatic initialization latches them; ending the long transaction
// or an explicit migrate() with raised bounds is the remedy.
const boundedDdl = new WeakSet();

function lockDeadline() {
	const error = new Error('postgres migrations: advisory lock deadline exceeded');
	error.code = '55P03';
	return error;
}

// Only a comparison of returned catalog data can confirm a schema difference.
class SchemaDifference extends Error {}

// Retain only our own guidance for aggregate reports. Components can also
// throw arbitrary driver or application errors containing sensitive details.
const readinessGuidance = new WeakMap();

function absentTable({ store, table }, relation) {
	const message = `postgres schema: ${store} table ${relation} is absent. ` +
		`For a new store, run migrate(pg, { store: '${store}', table: '${table}' }) as the schema owner or enable autoMigrate. ` +
		'If the migration was already applied, restore the missing table before retrying.';
	const error = new SchemaDifference(message);
	readinessGuidance.set(error, message);
	return error;
}

const TYPES = 'PostgresSchemaOptions in postgres/index.d.ts';
const schemaOptionsFor = (factory) => defineOptions({ factory, label: 'postgres migrations', types: TYPES }, {
	store: option.known,
	table: option.known
});
const validateInspectOptions = schemaOptionsFor('postgresMigrations');
const validateCatalogOptions = schemaOptionsFor('validateSchema');
const validateMigrateOptions = defineOptions({
	factory: 'migrate',
	label: 'postgres migrations',
	types: 'PostgresMigrationOptions in postgres/index.d.ts'
}, {
	store: option.known,
	table: option.known,
	statementTimeoutMs: option.known,
	lockTimeoutMs: option.known
});

/** Inspect the ordered SQL and checksums without connecting to a database. */
export function postgresMigrations(options) {
	options = validateInspectOptions(options);
	return schemaFor(options).versions;
}

/** Apply resumable migrations using a schema-owner connection. Existing data is never repaired or discarded. */
export async function migrate(client, options) {
	await applyMigrations(client, options);
}

// An automatic start passes `wait`. It needs no lock when nothing is left to
// migrate, and gets false when another session holds the lock.
async function applyMigrations(client, options, slot, wait) {
	options = validateMigrateOptions(options);
	const schema = schemaFor(options);
	const statementTimeoutMs = options.statementTimeoutMs ?? 30000;
	const lockTimeoutMs = options.lockTimeoutMs ?? LOCK_TIMEOUT_MS;
	for (const [name, value] of [['statementTimeoutMs', statementTimeoutMs], ['lockTimeoutMs', lockTimeoutMs]]) {
		if (!Number.isSafeInteger(value) || value <= 0 || value > 2147482647) throw new TypeError(`postgres migrations: ${name} must be an integer between 1 and 2147482647`);
	}
	const poolerIndicator = detectClientTransactionPooler(client);
	if (poolerIndicator && !warnedPoolerClients.has(client)) {
		warnedPoolerClients.add(client);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_MIGRATIONS_TRANSACTION_POOLER, {
			attributes: { indicator: poolerIndicator, store: schema.store }
		});
	}
	const connection = await withTimeoutSignal(10000, signal => client.connect(slot ? { signal, slot } : { signal })).catch(error => {
		// A waiting start gave its connection back. The pool may be full since.
		if (wait?.tries && (refusedBeforeAdmission(error) || error?.name === 'TimeoutError' || error?.message === 'timeout exceeded when trying to connect')) return null;
		throw error;
	});
	if (!connection) return false;
	let disconnected = null;
	const onError = error => { disconnected = error; };
	connection.on?.('error', onError);
	const query = (text, values, timeoutMs = statementTimeoutMs + 1000) => {
		if (disconnected) return Promise.reject(disconnected);
		return connection.query({ text, values, query_timeout: timeoutMs });
	};
	const ddl = (text, index) => query(text).catch(async error => {
		if (error && typeof error === 'object') {
			if (error.code === '57014' || (error.code === 'OPERATION_TIMEOUT' && error.cause?.code === '57014')) boundedDdl.add(error);
			else if (error.code === '55P03' && index) {
				// indisready is set once the concurrent build has scanned the
				// table; a lock deadline before that point costs nothing to retry.
				const built = await query('SELECT i.indisready AND NOT i.indisvalid AS built FROM pg_index i WHERE i.indexrelid = to_regclass($1)', [index]).catch(() => null);
				if (built?.rows[0]?.built === true) boundedDdl.add(error);
			}
		}
		throw error;
	});
	let lockAcquired = false, unchanged = false;
	try {
		if (wait) {
			// Migrations of others can hold these tables. The transaction keeps the
			// deadline for them out of the session.
			await query(`BEGIN; SET LOCAL lock_timeout = ${LOCK_TIMEOUT_MS}`);
			const ledger = await readLedger({ query }, schema, CAN_USE_LEDGER);
			const done = ledger !== null && await finished({ query }, schema, ledger);
			await query('COMMIT');
			if (done) return unchanged = true;
			const lock = await query(`SELECT pg_try_advisory_lock(${LOCK}) AS acquired`);
			if (lock.rows[0]?.acquired === false) {
				wait.recorded = ledger ? (await query(`SELECT count(*)::int AS versions FROM ${LEDGER}`)).rows[0].versions : 0;
				unchanged = true;
				return false;
			}
			// Null without a current schema: no other session will end that.
			lockAcquired = lock.rows[0]?.acquired === true;
		}
		await query("SELECT set_config('lock_timeout', $1, false), set_config('statement_timeout', $2, false)", [String(lockTimeoutMs), String(statementTimeoutMs)]);
		const deadline = monotonicNow() + lockTimeoutMs;
		while (!lockAcquired) {
			const remaining = Math.max(1, Math.ceil(deadline - monotonicNow()));
			// The query answers at once. With only the rest of the time, the last one
			// could end as a query timeout and hide that the lock is held.
			const lock = await query(`SELECT pg_try_advisory_lock(${LOCK}) AS acquired`, undefined, Math.min(Math.max(1000, remaining), statementTimeoutMs + 1000));
			if (lock.rows[0]?.acquired) {
				lockAcquired = true;
				break;
			}
			if (monotonicNow() >= deadline) throw lockDeadline();
			// A blocking lock query retains a snapshot that concurrent index
			// creation may need to finish. Poll only between completed queries.
			await new Promise(resolve => setTimer(resolve, Math.min(10, remaining)));
		}
		await query(`CREATE TABLE IF NOT EXISTS ${LEDGER} (table_name TEXT NOT NULL, store TEXT NOT NULL, version INTEGER NOT NULL, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (table_name, version))`);
		const { rows } = await query(`SELECT store, version, checksum FROM ${LEDGER} WHERE table_name = $1 ORDER BY version`, [schema.table]);
		validateLedger(rows, schema);
		if (schema.versions.some(version => !rows.some(row => row.version === version.version))) await precheckColumns({ query }, schema);
		for (const version of schema.versions) {
			if (rows.some(row => row.version === version.version)) continue;
			const checkpoint = { tables: schema.checkpoints[version.version] };
			for (const statement of version.statements) {
				if (statement.startsWith('DROP INDEX CONCURRENTLY')) {
					const name = statement.split(' ').at(-1);
					const expected = schema.retiredIndexes.find(entry => entry.name === name);
					const owner = await query('SELECT i.indisvalid, i.indrelid = to_regclass($2) AS owned FROM pg_index i WHERE i.indexrelid = to_regclass($1)', [name, expected.table]);
					if (owner.rows[0]?.owned === false) throw new Error(`postgres migrations: conflicting index ${name}`);
					const candidates = await readIndexes({ query }, expected.table);
					const actual = candidates.find(entry => entry.name === name);
					if (actual && !compatibleIndex(actual, expected)) throw new Error(`postgres migrations: conflicting index ${name}`);
				}
				if (statement.startsWith('CREATE') && statement.includes('INDEX CONCURRENTLY')) {
					const table = / ON (\w+) /.exec(statement)[1];
					await validateColumns({ query }, { tables: checkpoint.tables.filter(relation => relation.name === table) }, schema);
					const name = /INDEX CONCURRENTLY IF NOT EXISTS (\w+)/.exec(statement)[1];
					const invalid = await query('SELECT i.indisvalid, i.indrelid = to_regclass($2) AS owned FROM pg_index i WHERE i.indexrelid = to_regclass($1)', [name, table]);
					// A failed concurrent build leaves an invalid index. Only its own
					// deterministic index is removed before retrying the same migration.
					if (invalid.rows[0]?.owned === false) throw new Error(`postgres migrations: conflicting index ${name}`);
					if (invalid.rows[0]?.indisvalid === false) {
						const expected = schema.tables.find(relation => relation.name === table).indexes.find(entry => entry.name === name)
							?? schema.baseline.find(relation => relation.name === table).indexes.find(entry => entry.name === name);
						const actual = (await readIndexes({ query }, table)).find(entry => entry.name === name);
						if (!compatibleIndex({ ...actual, valid: true }, expected)) throw new Error(`postgres migrations: conflicting index ${name}`);
						await ddl(`DROP INDEX CONCURRENTLY ${name}`);
					}
				}
				await ddl(statement, /^CREATE (?:UNIQUE )?INDEX CONCURRENTLY IF NOT EXISTS (\w+)/.exec(statement)?.[1]);
			}
			await validateCatalog({ query }, checkpoint, schema);
			await query(`INSERT INTO ${LEDGER} (table_name, store, version, checksum) VALUES ($1, $2, $3, $4)`, [schema.table, schema.store, version.version, version.checksum]);
		}
		await validateCatalog({ query }, schema);
		return true;
	} finally {
		if (lockAcquired && !disconnected) {
			try {
				await connection.query({ text: `SELECT pg_advisory_unlock(${LOCK})`, query_timeout: 5000 });
			} catch {
				// Best-effort unlock before discarding the connection.
			}
		}
		// Discard this checkout, including its timeout settings and session lock,
		// on success or any failure. No session state can leak to runtime queries.
		// One that only read goes back to the pool.
		connection.release(!unchanged || disconnected !== null);
		connection.removeListener?.('error', onError);
	}
}

// Bring the tables of a store up for ready(). While another session holds the
// lock, the connection is back in the pool and each try looks at the ledger
// again: that session may be another server doing this store's work.
async function startStore(client, options, slot, waiting) {
	const wait = { tries: 0, recorded: 0 };
	let recorded = -1, expires = 0;
	while (!await applyMigrations(client, options, slot, wait)) {
		const now = monotonicNow();
		if (wait.recorded !== recorded) {
			recorded = wait.recorded;
			expires = now + START_WAIT_MS;
		} else if (now >= expires) throw lockDeadline();
		waiting(now);
		await new Promise(resolve => setTimer(resolve, Math.min(10 * 2 ** wait.tries++, 100)));
	}
}

function readColumns(client, name) {
	return client.query(`SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS data_type, a.attnotnull AS not_null, a.attgenerated AS generated, a.attidentity AS identity, pg_get_expr(d.adbin, d.adrelid) AS column_default
			FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
			WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped`, [name]);
}

/**
 * Before any DDL runs: every column an existing relation already has must
 * match the definition some version gives it. A schema provisioned by hand
 * that matches none is refused untouched, instead of being altered first and
 * rejected afterwards. Missing relations and columns are left for the DDL.
 */
async function precheckColumns(client, schema) {
	const known = new Map();
	for (const tables of [...Object.values(schema.checkpoints), schema.tables]) for (const relation of tables) {
		if (!known.has(relation.name)) known.set(relation.name, new Map());
		const columns = known.get(relation.name);
		for (const column of relation.columns) {
			if (!columns.has(column[0])) columns.set(column[0], []);
			columns.get(column[0]).push(column);
		}
	}
	for (const relation of schema.tables) {
		const { rows } = await readColumns(client, relation.name);
		for (const actual of rows) {
			const definitions = known.get(relation.name)?.get(actual.column_name) ?? [];
			if (definitions.length === 0) {
				if (actual.not_null) throw new Error(`postgres schema: unexpected required column ${relation.name}.${actual.column_name}`);
				if (actual.column_default != null || actual.generated || actual.identity) throw new Error(`postgres schema: unexpected computed column ${relation.name}.${actual.column_name}`);
				continue;
			}
			if (actual.generated || actual.identity) throw new Error(`postgres schema: incompatible generated or identity column ${relation.name}.${actual.column_name}`);
			const problems = definitions.map(definition => columnProblem(actual, definition));
			if (!problems.includes(null)) throw new Error(`postgres schema: incompatible ${problems.at(-1)} for ${relation.name}.${actual.column_name}`);
		}
	}
}

async function validateColumns(client, schema, known = schema) {
	for (const relation of schema.tables) {
		const { rows } = await readColumns(client, relation.name);
		if (!rows.length) {
			// A zero-column table is legal. Check existence only on this path.
			const result = await client.query('SELECT to_regclass($1) IS NOT NULL AS present', [relation.name]);
			if (result.rows[0]?.present === false) throw absentTable(known, relation.name);
		}
		const permitted = known.tables.find(entry => entry.name === relation.name) ?? relation;
		const columns = [...relation.columns, ...permitted.columns.filter(column => !relation.columns.some(entry => entry[0] === column[0]) && rows.some(entry => entry.column_name === column[0]))];
		for (const actual of rows) {
			if (actual.not_null && !columns.some(column => column[0] === actual.column_name)) throw new SchemaDifference(`postgres schema: unexpected required column ${relation.name}.${actual.column_name}`);
			if (!columns.some(column => column[0] === actual.column_name) && (actual.column_default != null || actual.generated || actual.identity)) throw new SchemaDifference(`postgres schema: unexpected computed column ${relation.name}.${actual.column_name}`);
		}
		for (const column of columns) {
			const [name] = column;
			const actual = rows.find(entry => entry.column_name === name);
			if (!actual) throw new SchemaDifference(`postgres schema: ${relation.name} is missing expected column ${name}`);
			if (actual.generated || actual.identity) throw new SchemaDifference(`postgres schema: incompatible generated or identity column ${relation.name}.${name}`);
			// A checkpoint replayed over a schema that already holds a later
			// version (a manually provisioned schema adopted without a ledger)
			// may find the column in its later definition; either one is valid.
			const later = permitted.columns.find(entry => entry[0] === name);
			const problem = columnProblem(actual, column);
			if (problem && (later === column || !later || columnProblem(actual, later))) throw new SchemaDifference(`postgres schema: incompatible ${problem} for ${relation.name}.${name}`);
		}
	}
}

/** The first way an existing column differs from its declaration, or null. */
function columnProblem(actual, [, type, required, fallback]) {
	if (actual.data_type !== type || actual.not_null !== required) return 'type or nullability';
	// PostgreSQL renders these literal numeric/now() defaults canonically.
	// Never lowercase SQL literals or discard grouping when comparing them.
	const defaultMatches = fallback === 'serial' ? /^nextval\(/.test(actual.column_default ?? '') : (actual.column_default ?? null) === (fallback ?? null);
	return defaultMatches ? null : 'default';
}

/** Inspect only catalogs; safe for a runtime role with no schema-creation privileges. */
export async function validateSchema(client, options) {
	options = validateCatalogOptions(options);
	const schema = schemaFor(options);
	const query = (text, values) => withTimeoutSignal(10000, signal => client.query({ text, values, query_timeout: 10000 }, undefined, { signal }));
	const rows = await readLedger({ query }, schema);
	if (rows) {
		validateLedger(rows, schema);
		if (rows.length && rows.length !== schema.versions.length) throw new SchemaDifference(`postgres migrations: incomplete ledger for ${schema.table}`);
	}
	await validateCatalog({ query }, schema);
}

/** The recorded versions of the schema's table, or null without a ledger. */
async function readLedger(client, schema, presence = HAS_LEDGER) {
	const ledger = await client.query(presence, [LEDGER]);
	if (!ledger.rows[0]?.present) return null;
	return (await client.query(`SELECT store, version, checksum FROM ${LEDGER} WHERE table_name = $1 ORDER BY version`, [schema.table])).rows;
}

// A version is recorded after its statements ran and were validated, so a full
// ledger leaves nothing to do. Any difference is decided again under the lock.
async function finished(client, schema, rows) {
	if (rows.length !== schema.versions.length) return false;
	try {
		validateLedger(rows, schema);
		await validateCatalog(client, schema);
		return true;
	} catch (error) {
		if (error instanceof SchemaDifference) return false;
		throw error;
	}
}

function validateLedger(rows, schema) {
	for (const [index, row] of rows.entries()) {
		const expected = schema.versions.find(entry => entry.version === row.version);
		if (!expected || row.version !== index + 1 || row.store !== schema.store || row.checksum !== expected.checksum) throw new SchemaDifference(`postgres migrations: incompatible ledger for ${schema.table} version ${row.version}`);
	}
}

async function readIndexes(client, table) {
	const { rows } = await client.query(`SELECT c.relname AS name, i.indisvalid AS valid, i.indisunique AS unique, i.indisprimary AS primary, am.amname AS method,
		ARRAY(SELECT pg_get_indexdef(i.indexrelid, n, true) || COALESCE((SELECT ' COLLATE ' || quote_ident(co.collname) FROM pg_collation co JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[n - 1]
			WHERE co.oid = i.indcollation[n - 1] AND co.oid <> a.attcollation), '') ||
			CASE (i.indoption[n - 1] & 3) WHEN 1 THEN ' DESC NULLS LAST' WHEN 2 THEN ' NULLS FIRST' WHEN 3 THEN ' DESC' ELSE '' END
			FROM generate_series(1, i.indnkeyatts) n) AS columns,
		pg_get_expr(i.indpred, i.indrelid) AS predicate
		FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am am ON am.oid = c.relam WHERE i.indrelid = to_regclass($1)`, [table]);
	return rows;
}

function compatibleIndex(actual, expected) {
	if (!actual?.valid || actual.method !== 'btree' || actual.unique !== expected.unique) return false;
	// Older declarations accepted either null ordering, and an index created by hand
	// can have another direction. Listing indexes rely on distinct orderings even
	// though the timestamp itself is required.
	const columns = expected.checkNullOrder ? actual.columns : actual.columns.map((column, i) => {
		const ordered = column?.replace(/ NULLS (FIRST|LAST)$/, '');
		return expected.columns[i]?.endsWith(' DESC') ? ordered : ordered?.replace(/ DESC$/, '');
	});
	const predicate = schemaExpression(actual.predicate);
	return JSON.stringify(columns) === JSON.stringify(expected.columns) && predicate !== null && predicate === schemaExpression(expected.predicate);
}

async function validateCatalog(client, schema, known = schema) {
	await validateColumns(client, schema, known);
	for (const relation of schema.tables) {
		const permitted = known.tables.find(entry => entry.name === relation.name) ?? relation;
		if (known.store === 'forget-cluster') {
			// A crash must preserve the owner roster, every pending intent and
			// every erased document.
			const storage = await client.query("SELECT relpersistence = 'p' AS durable FROM pg_class WHERE oid = to_regclass($1)", [relation.name]);
			if (!storage.rows[0]?.durable) throw new SchemaDifference(`postgres schema: permanent logged table required for ${relation.name}`);
		}
		const privileges = await client.query('SELECT privilege, has_table_privilege(to_regclass($1), privilege) AS granted FROM unnest($2::text[]) privilege', [relation.name, relation.privileges]);
		for (const privilege of privileges.rows) if (!privilege.granted) throw new SchemaDifference(`postgres schema: missing ${privilege.privilege} privilege on ${relation.name}`);
		for (const [name, , , fallback] of relation.columns) if (fallback === 'serial') {
			const sequence = await client.query(`SELECT has_sequence_privilege(pg_get_serial_sequence($1, $2), 'USAGE') OR has_sequence_privilege(pg_get_serial_sequence($1, $2), 'UPDATE') AS allowed,
				pg_get_expr(d.adbin, d.adrelid) = format('nextval(%L::regclass)', pg_get_serial_sequence($1, $2)::regclass::text) AS default_matches
				FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
				WHERE a.attrelid = to_regclass($1) AND a.attname = $2 AND NOT a.attisdropped`, [relation.name, name]);
			if (!sequence.rows[0]?.default_matches) throw new SchemaDifference(`postgres schema: incompatible serial default for ${relation.name}.${name}`);
			if (!sequence.rows[0]?.allowed) throw new SchemaDifference(`postgres schema: missing sequence privilege for ${relation.name}.${name}`);
			if (known.store === 'forget-cluster') {
				// Per-connection caches would let a later admission get a lower number.
				const order = await client.query(`SELECT s.seqcache = 1 AND s.seqincrement > 0 AND NOT s.seqcycle AND c.relpersistence = 'p' AS ordered
					FROM pg_sequence s JOIN pg_class c ON c.oid = s.seqrelid
					WHERE s.seqrelid = pg_get_serial_sequence($1, $2)::regclass`, [relation.name, name]);
				if (!order.rows[0]?.ordered) throw new SchemaDifference(`postgres schema: ascending logged sequence with NO CYCLE and CACHE 1 required for ${relation.name}.${name}`);
			}
		}
		const indexes = await readIndexes(client, relation.name);
		if (!indexes.some(entry => entry.primary && entry.valid && JSON.stringify(entry.columns) === JSON.stringify(relation.primary))) throw new SchemaDifference(`postgres schema: missing primary key on ${relation.name}`);
		for (const expected of relation.indexes) {
			if (!compatibleIndex(indexes.find(entry => entry.name === expected.name), expected)) throw new SchemaDifference(`postgres schema: missing or incompatible index ${expected.name}`);
		}
		for (const actual of indexes) {
			if (actual.unique && !actual.primary && !permitted.indexes.some(expected => expected.name === actual.name && compatibleIndex({ ...actual, valid: true }, expected))) throw new SchemaDifference(`postgres schema: unexpected unique index ${actual.name}`);
		}
		const restrictions = await client.query("SELECT conname AS name FROM pg_constraint WHERE conrelid = to_regclass($1) AND contype IN ('f', 'x')", [relation.name]);
		if (restrictions.rows.length) throw new SchemaDifference(`postgres schema: unexpected foreign-key or exclusion constraint ${restrictions.rows[0].name}`);
		const checks = await client.query(`SELECT conname AS name, convalidated AS valid, pg_get_expr(conbin, conrelid) AS expression FROM pg_constraint WHERE conrelid = to_regclass($1) AND contype = 'c'`, [relation.name]);
		for (const expected of relation.checks) {
			const actual = checks.rows.find(entry => entry.name === expected.name);
			const expression = schemaExpression(actual?.expression);
			if (!actual?.valid || expression === null || expression !== schemaExpression(expected.expression)) throw new SchemaDifference(`postgres schema: missing or incompatible check ${expected.name}`);
		}
		for (const actual of checks.rows) {
			const expected = permitted.checks.find(entry => entry.name === actual.name);
			const expression = schemaExpression(actual.expression);
			if (!expected || expression === null || expression !== schemaExpression(expected.expression)) throw new SchemaDifference(`postgres schema: unexpected or incompatible check ${actual.name}`);
		}
		if (relation.admission) {
			const fn = relation.admission;
			const result = await client.query(`SELECT p.prosrc AS body, n.nspname AS schema,
				has_function_privilege(p.oid, 'EXECUTE') AS allowed,
				p.prorettype = 'record'::regtype AND p.proretset AND l.lanname = 'plpgsql' AND p.provolatile = 'v'
				  AND p.proargnames = $3::text[] AND p.proallargtypes[p.pronargs + 1:] = ARRAY['uuid','text','text','boolean']::regtype[]::oid[]
				  AND NOT p.proisstrict AND NOT p.prosecdef AND p.proconfig IS NULL AS compatible
				FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang JOIN pg_namespace n ON n.oid = p.pronamespace
				WHERE p.oid = to_regprocedure($1) AND p.pronamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass($2))`,
			[fn.signature, relation.name, [...fn.arguments, 'id', 'expires', 'refused', 'matched']]);
			const row = result.rows[0];
			if (!row?.compatible || row.body !== fn.body.replaceAll('@S@', () => '"' + row.schema.replaceAll('"', '""') + '"')) throw new SchemaDifference(`postgres schema: missing or incompatible function ${fn.name}`);
			if (!row.allowed) throw new SchemaDifference(`postgres schema: missing EXECUTE privilege on ${fn.name}`);
		}
		if (relation.replayGuard) {
			const guard = relation.replayGuard;
			const result = await client.query(`SELECT p.prosrc AS body,
				has_function_privilege(p.oid, 'EXECUTE') AS allowed,
				p.prorettype = 'bigint'::regtype AND l.lanname = 'plpgsql' AND p.provolatile = 'i'
				  AND NOT p.proisstrict AND NOT p.prosecdef AND p.proconfig = ARRAY['search_path=pg_catalog, pg_temp'] AS compatible
				FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
				WHERE p.oid = to_regprocedure($1) AND p.pronamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass($2))`,
			[guard.name + '(bigint,bigint,bigint,bigint)', relation.name]);
			const row = result.rows[0];
			if (!row?.compatible || row.body.trim().replace(/\s+/g, ' ') !== guard.body.trim().replace(/\s+/g, ' ')) throw new SchemaDifference(`postgres schema: missing or incompatible function ${guard.name}`);
			if (!row.allowed) throw new SchemaDifference(`postgres schema: missing EXECUTE privilege on ${guard.name}`);
		}
		if (relation.triggers?.length) {
			const invalid = await incompatibleTrigger(client, relation.name, relation.triggers);
			if (invalid) throw new SchemaDifference(`postgres schema: missing or incompatible trigger ${invalid}`);
		}
	}
}

/** Await connectivity and every explicitly selected component before serving traffic. */
export async function postgresReadiness(client, components = [], { recheck = false } = {}) {
	await client.check();
	const results = await Promise.allSettled(components.map(async component => {
		let observed;
		if (recheck && typeof component.recheck === 'function') {
			observed = await component.recheck();
		} else {
			await component.ready();
			observed = component.status?.();
		}
		if (observed?.state === 'failed') throw observed.error;
	}));
	const errors = results.filter(result => result.status === 'rejected').map(result => result.reason);
	if (errors.length) {
		const guidance = errors.map(error => readinessGuidance.get(error)).filter(Boolean);
		throw new AggregateError(errors, ['PostgreSQL components are not ready.', ...guidance].join(' '));
	}
}

export function createStoreSchema(client, store, table, automatic, reserve) {
	const retryable = error => !(error && typeof error === 'object' && boundedDdl.has(error)) && (error?.code === 'PG_CAPACITY_EXCEEDED'
		|| error?.code === 'CONNECTION_FAILED'
		|| error?.name === 'TimeoutError'
		|| ['Query read timeout', 'Connection terminated unexpectedly', 'Connection terminated', 'Connection terminated due to connection timeout', 'timeout exceeded when trying to connect'].includes(error?.message)
		|| /^(08|40|53)/.test(error?.code ?? '')
		|| ['55P03', '57014', '57P01', '57P02', '57P03', 'ECONNRESET', 'ECONNREFUSED', 'ECONNABORTED', 'ETIMEDOUT', 'EPIPE', 'ENETUNREACH', 'EHOSTUNREACH', 'EAI_AGAIN'].includes(error?.code));
	let state = 'idle', failure = null, pending = null, complete = false, retryAt = 0, retryDelay = 0;
	let observation = null, checkingCatalog = null;
	// If ready() starts first, its checkout and the first queued write
	// can use the same slot in turn, even with maxInFlight set to one.
	let startupSlot;
	// Ordinary calls and rechecks that wait for the start. While that waits for
	// the lock, each of them waits `LOCK_TIMEOUT_MS` at most, and the start goes
	// on. The start holds no other reference to them.
	const calls = new Set();
	let lockedSince = null, joined = false;
	function waiting(now) {
		lockedSince ??= now;
		for (const call of calls) {
			if (now - Math.max(call.since, lockedSince) < LOCK_TIMEOUT_MS) continue;
			calls.delete(call);
			call.reject(lockDeadline());
		}
	}
	function ensure(slot) {
		if (complete) return Promise.resolve();
		if (state === 'failed') return Promise.reject(failure);
		if (!pending && checkingCatalog) return checkingCatalog.then(() => ensure(slot), () => ensure(slot));
		const started = ready(slot);
		return started === pending ? join() : started;
	}
	function join() {
		// The calls report a failed start, so it is no unhandled rejection.
		if (!joined) pending.catch(() => {});
		joined = true;
		return new Promise((resolve, reject) => { calls.add({ since: monotonicNow(), resolve, reject }); });
	}
	function reserveWrite() {
		if (!startupSlot) return reserve();
		const slot = startupSlot;
		startupSlot = undefined;
		return slot;
	}
	const status = () => observation ? { ...observation } : { state, error: failure };

	function recheck() {
		if (checkingCatalog) return checkingCatalog;
		// An in-flight startup owns its migration. A refresh itself only reads.
		const comparison = pending ? join() : Promise.resolve().then(() => validateSchema(client, { store, table }));
		checkingCatalog = comparison.then(() => {
			// A repaired cold store can run its original initialization on the
			// next ordinary operation. A read-only probe never replaces migration.
			if (!complete && state === 'failed') { state = 'idle'; failure = null; }
			observation = { state: 'ready', error: null };
			return status();
		}, error => {
			if (!(error instanceof SchemaDifference)) throw error;
			observation = { state: 'failed', error };
			return status();
		}).finally(() => { checkingCatalog = null; });
		return checkingCatalog;
	}
	function ready(slot) {
		if (complete) return Promise.resolve();
		if (pending) return pending;
		if (checkingCatalog) return checkingCatalog.then(() => ready(slot), () => ready(slot));
		if (automatic && reserve && !slot) {
			try { slot = startupSlot = reserve('connect'); }
			catch (error) { return Promise.reject(error); }
		}
		observation = null;
		state = 'checking'; failure = null; lockedSince = null; joined = false;
		pending = Promise.resolve().then(async () => {
			const delay = retryAt - monotonicNow();
			if (delay > 0) await new Promise(resolve => setTimer(resolve, delay));
			return automatic ? startStore(client, { store, table }, slot, waiting) : validateSchema(client, { store, table });
		})
			.then(() => { complete = true; state = 'ready'; }, error => {
				state = retryable(error) ? 'idle' : 'failed'; failure = error;
				if (state === 'idle') { retryDelay = Math.min(retryDelay ? retryDelay * 2 : 100, 5000); retryAt = monotonicNow() + retryDelay; }
				throw error;
			})
			.finally(() => {
				pending = null;
				startupSlot?.release();
				startupSlot = undefined;
				for (const call of calls) complete ? call.resolve() : call.reject(failure);
				calls.clear();
			});
		return pending;
	}
	return {
		// Schema/data/privilege errors and DDL statement deadlines need explicit
		// repair. Transient connection, admission and lock failures retry on the
		// next ordinary operation.
		ensure: automatic ? ensure : () => Promise.resolve(),
		reserve: reserve && reserveWrite,
		ready: () => ready(),
		recheck,
		status
	};
}
