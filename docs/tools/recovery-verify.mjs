import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import Redis from 'ioredis';
import { decodeSortedSetMember, decodeStreamFields } from '../../src/shared/replay-envelope.js';

const bytes = readFileSync(new URL('../persistence.v1.json', import.meta.url));
export const manifest = JSON.parse(bytes);
const deadLetterMetricsLease = manifest.redis.find(spec => spec.id === 'dead-letter-metrics-owner').roles[0].template;
const pkg = JSON.parse(readFileSync(new URL('../../package.json', import.meta.url)));
const manifestSha256 = createHash('sha256').update(bytes).digest('hex');
const quote = text => '"' + text.replaceAll('"', '""') + '"';
const sqlName = name => name.split('.').map(quote).join('.');
const escapeRegex = text => text.replace(/[.*+?^$()|[\]\\{}]/g, '\\$&');
const escapeGlob = text => text.replace(/[\\*?\[\]]/g, '\\$&');
const integer = text => typeof text === 'string' && /^\d+$/.test(text);
const MAX_AGGREGATE_SEQUENCE = 340282366920938463463374607431768211455n;
const aggregateSequence = text => typeof text === 'string' && text.length <= 39
	&& /^[1-9][0-9]*$/.test(text) && BigInt(text) <= MAX_AGGREGATE_SEQUENCE;
const generation = (text, zero = false) => typeof text === 'string' && text.length <= 19
	&& ((zero && text === '0') || /^[1-9][0-9]*$/.test(text)) && BigInt(text) <= 9223372036854775807n;
const attempt = text => typeof text === 'string' && /^[1-9][0-9]*$/.test(text) && Number.isSafeInteger(Number(text));
function fail(code) { throw Object.assign(new Error(code), { recoveryCode: code }); }
function bound(value, fallback, max) {
	if (value === undefined) return fallback;
	if (!Number.isSafeInteger(value) || value < 1 || value > max) fail('invalid_configuration');
	return value;
}
function keysOnly(value, allowed) {
	if (!value || typeof value !== 'object' || Array.isArray(value) || Object.keys(value).some(key => !allowed.includes(key))) fail('invalid_configuration');
}
export function validateConfig(config) {
	keysOnly(config, ['schemaVersion','timeoutMs','postgres','redis']);
	if (!config || config.schemaVersion !== 1 || (!config.postgres && !config.redis)) fail('invalid_configuration');
	const selected = { timeoutMs: bound(config.timeoutMs, 60000, 3600000) };
	if (config.postgres) {
		keysOnly(config.postgres, ['stores']);
		let stores = config.postgres.stores;
		if (!stores || Array.isArray(stores) || !Object.keys(stores).length) fail('invalid_configuration');
		if (typeof stores.alarms === 'string') {
			// Existing v1 scope files name the schedule, generations and executions.
			stores = { 'alarm-counts': stores.alarms + '_counts', 'alarm-floors': stores.alarms + '_floors', ...stores };
		}
		selected.postgres = Object.entries(stores).map(([id, table]) => {
			const spec = manifest.postgres.find(item => item.id === id);
			if (!spec || typeof table !== 'string' || !/^[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?$/.test(table)) fail('invalid_configuration');
			return { ...spec, table };
		});
		if (Boolean(stores.replay) !== Boolean(stores['replay-sequence'])) fail('incomplete_restore_group');
		if (Boolean(stores['aggregate-generations']) !== Boolean(stores['aggregate-marks'])) fail('incomplete_restore_group');
		if (Boolean(stores.tasks) !== Boolean(stores['task-receipts']) || Boolean(stores.tasks) !== Boolean(stores['task-pending'])) fail('incomplete_restore_group');
		if (new Set(['dead-letter', 'dead-letter-erasure', 'dead-letter-tenants'].map(id => Boolean(stores[id]))).size !== 1) fail('incomplete_restore_group');
		if (new Set(['alarms', 'alarm-generations', 'alarm-executions', 'alarm-counts', 'alarm-floors'].map(id => Boolean(stores[id]))).size !== 1) fail('incomplete_restore_group');
		if (new Set(['forget-cluster', 'forget-cluster-requests', 'forget-cluster-documents'].map(id => Boolean(stores[id]))).size !== 1) fail('incomplete_restore_group');
		if (new Set(Object.values(stores)).size !== Object.keys(stores).length) fail('overlapping_tables');
	}
	if (config.redis) {
		keysOnly(config.redis, ['keyPrefix','families','prefixes','minimumKeys','maxKeys','maxScanCalls','maxMembers','cluster']);
		const { keyPrefix, families, prefixes = {}, minimumKeys = {} } = config.redis;
		if (config.redis.cluster !== undefined && typeof config.redis.cluster !== 'boolean') fail('invalid_configuration');
		if (typeof keyPrefix !== 'string' || !Array.isArray(families) || !families.length || new Set(families).size !== families.length) fail('invalid_configuration');
		const specs = families.map(id => manifest.redis.find(item => item.id === id));
		if (specs.some(item => !item)) fail('invalid_configuration');
		for (const [id, prefix] of Object.entries(prefixes)) {
			if (!specs.some(item => item.id === id && item.defaultPrefix !== undefined) || typeof prefix !== 'string') fail('invalid_configuration');
		}
		for (const [id, count] of Object.entries(minimumKeys)) {
			if (!families.includes(id) || !Number.isSafeInteger(count) || count < 0) fail('invalid_configuration');
		}
		selected.redis = { ...config.redis, specs, prefixes, minimumKeys,
			maxKeys: bound(config.redis.maxKeys, 10000, 1000000),
			maxScanCalls: bound(config.redis.maxScanCalls, 10000, 1000000),
			maxMembers: bound(config.redis.maxMembers, 10000, 1000000) };
	}
	return selected;
}
const section = () => ({ complete: true, checks: [], observations: {} });
const check = (result, scope, name, ok) => result.checks.push({ scope, name, ok: Boolean(ok) });

/** Catalog and selected data checks in one read-only repeatable-read transaction. */
export async function verifyPostgres(client, specs, remaining = () => {}) {
	const result = section();
	const query = async (...args) => { remaining(); const value = await client.query(...args); remaining(); return value; };
	try {
		await query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
		await query("SET LOCAL statement_timeout = '5s'");
		await query("SET LOCAL lock_timeout = '1s'");
		await query("SET LOCAL idle_in_transaction_session_timeout = '10s'");
		const version = (await query('SHOW server_version_num')).rows[0].server_version_num;
		check(result, 'postgres', 'server_version', Number(version) >= 160000);
		const valid = new Set();
		for (const spec of specs) {
			remaining();
			const oid = (await query('SELECT to_regclass($1)::oid AS oid', [spec.table])).rows[0].oid;
			check(result, spec.id, 'table_present', oid != null);
			if (oid == null) continue;
			const base = spec.table.split('.').at(-1);
			const resolve = name => name === '$id' ? base + '_id' : name;
			const columns = (await query('SELECT attname, format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid=$1 AND attnum>0 AND NOT attisdropped', [oid])).rows;
			const columnsOk = Object.entries(spec.columns).every(([name, type]) => columns.some(column => column.attname === resolve(name) && column.type === type));
			check(result, spec.id, 'column_types', columnsOk);
			const indexes = (await query('SELECT i.indexrelid, array_agg(a.attname::text ORDER BY k.position) AS columns FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,position) JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE i.indrelid=$1 AND i.indisvalid AND i.indisready AND k.position<=i.indnkeyatts GROUP BY i.indexrelid', [oid])).rows;
			check(result, spec.id, 'index_columns', spec.indexColumns.every(required => indexes.some(index => required.every((name, i) => index.columns[i] === resolve(name)))));
			if (!columnsOk) continue;
			valid.add(spec.id);
			result.observations[spec.id] = { rows: (await query('SELECT count(*)::text AS count FROM ' + sqlName(spec.table))).rows[0].count };
			if (spec.serialColumn) {
				const column = resolve(spec.serialColumn);
				const sequence = (await query('SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=pg_get_serial_sequence($1,$2)::regclass', [spec.table, column])).rows[0];
				check(result, spec.id, 'serial_sequence_present', Boolean(sequence));
				if (sequence) {
					const state = (await query('SELECT last_value::text, is_called FROM ' + quote(sequence.nspname) + '.' + quote(sequence.relname))).rows[0];
					const max = (await query('SELECT max(' + quote(column) + ')::text AS value FROM ' + sqlName(spec.table))).rows[0].value;
					check(result, spec.id, 'serial_sequence_authority', max === null || (BigInt(state.last_value) + (state.is_called ? 1n : 0n)) > BigInt(max));
				}
			}
		}
		if (valid.has('aggregate-generations') && valid.has('aggregate-marks')) {
			const namespaces = sqlName(specs.find(item => item.id === 'aggregate-generations').table);
			const marks = sqlName(specs.find(item => item.id === 'aggregate-marks').table);
			const { rows: [resultRow] } = await query(`SELECT EXISTS (
				SELECT 1 FROM ${namespaces} n FULL JOIN
					(SELECT namespace, count(*) AS topics, min(mark) AS oldest, max(mark) AS newest FROM ${marks} GROUP BY namespace) m
					USING (namespace) WHERE n.namespace IS NULL OR n.topic_count IS DISTINCT FROM coalesce(m.topics, 0)
						OR n.issued IS NULL OR n.issued < 1 OR n.issued > 340282366920938463463374607431768211455
						OR m.oldest < 1 OR m.newest > n.issued) AS broken`);
			check(result, 'aggregate-generations', 'issuance_authority', !resultRow.broken);
		}
		if (valid.has('forget-cluster')) {
			remaining();
			const [workers, requests, documents] = ['forget-cluster', 'forget-cluster-requests', 'forget-cluster-documents'].map(id => specs.find(item => item.id === id).table);
			const { schemaFor } = await import('../../src/postgres/_schema.js');
			const schema = schemaFor({ store: 'forget-cluster', table: workers.split('.').at(-1) });
			const broken = async (table, relation) => (await query('SELECT EXISTS(SELECT 1 FROM ' + sqlName(table) + ' WHERE '
				+ schema.tables[relation].checks.map(entry => '(' + entry.expression + ') IS NOT TRUE').join(' OR ') + ') AS broken')).rows[0].broken;
			if (valid.has('schema-migrations')) {
				// Readiness accepts a schema without ledger rows, but no other gap.
				const { rows } = await query('SELECT store, version, checksum FROM ' + sqlName(specs.find(item => item.id === 'schema-migrations').table) + ' WHERE table_name=$1 ORDER BY version', [schema.table]);
				check(result, 'forget-cluster', 'schema_versions', rows.length === 0 || rows.length === schema.versions.length
					&& rows.every((row, i) => row.store === 'forget-cluster' && row.version === i + 1 && row.checksum === schema.versions[i].checksum));
			}
			if (valid.has('forget-cluster-requests')) {
				check(result, 'forget-cluster-requests', 'request_states', !await broken(requests, 1));
				// The store refuses a namespace whose requests lost their workers.
				const orphaned = (await query('SELECT EXISTS(SELECT 1 FROM ' + sqlName(requests) + ' r LEFT JOIN ' + sqlName(workers) + ' w USING(namespace) WHERE w.namespace IS NULL) AS broken')).rows[0].broken;
				check(result, 'forget-cluster', 'request_workers', !orphaned);
			}
			if (valid.has('forget-cluster-documents')) check(result, 'forget-cluster-documents', 'erasure_times', !await broken(documents, 2));
		}
		if (valid.has('tasks') && valid.has('task-pending')) {
			remaining();
			const [{ schemaFor }, { incompatibleTrigger }, { pendingCounts }] = await Promise.all([
				import('../../src/postgres/_schema.js'), import('../../src/postgres/_schema-triggers.js'), import('../../src/postgres/_task-capacity.js')
			]);
			const taskTable = specs.find(item => item.id === 'tasks').table;
			const counterTable = specs.find(item => item.id === 'task-pending').table;
			const tasks = sqlName(taskTable), counters = sqlName(counterTable);
			const base = taskTable.split('.').at(-1);
			const schema = schemaFor({ store: 'tasks', table: base });
			// The trigger's body writes the companion in the main table's schema.
			// The configured counter table must resolve to that physical relation.
			const { rows: [pair] } = await query(`SELECT to_regclass(format('%I.%I', n.nspname, c.relname || '_pending')) = to_regclass($2) AS matches
				FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=to_regclass($1)`, [taskTable, counterTable]);
			let triggersOk = pair.matches;
			for (const relation of schema.tables) {
				if (!triggersOk || !relation.triggers?.length) continue;
				const table = relation.name === base ? taskTable : counterTable;
				triggersOk = !(await incompatibleTrigger({ query }, table, relation.triggers));
			}
			check(result, 'tasks', 'pending_triggers', triggersOk);
			const { rows: [state] } = await query(`WITH expected AS (${pendingCounts(tasks)}), required AS (
				SELECT * FROM expected UNION ALL SELECT 'g',0,0 WHERE NOT EXISTS (SELECT 1 FROM expected WHERE scope='g'))
				SELECT EXISTS(SELECT 1 FROM required r FULL JOIN ${counters} c USING(scope)
				WHERE r.n IS DISTINCT FROM c.records OR r.bytes IS DISTINCT FROM c.input_bytes) AS broken`);
			check(result, 'tasks', 'pending_capacity', !state.broken);
		}
		if (valid.has('replay') && valid.has('replay-sequence')) {
			remaining();
			const rows = sqlName(specs.find(item => item.id === 'replay').table);
			const authority = sqlName(specs.find(item => item.id === 'replay-sequence').table);
			const broken = (await query('SELECT EXISTS(SELECT 1 FROM ' + rows + ' r LEFT JOIN ' + authority + ' s USING(topic) WHERE s.topic IS NULL OR s.seq<r.seq OR s.epoch<0) AS broken')).rows[0].broken;
			check(result, 'replay', 'sequence_authority', !broken);
		}
		if (valid.has('dead-letter') && valid.has('dead-letter-tenants')) {
			remaining();
			// Fair-share eviction reads these counts: each must equal its scope's rows.
			const rows = sqlName(specs.find(item => item.id === 'dead-letter').table);
			const counts = sqlName(specs.find(item => item.id === 'dead-letter-tenants').table);
			const broken = (await query('SELECT EXISTS(SELECT 1 FROM (SELECT scope, count(*) AS n FROM ' + rows + ' GROUP BY scope) r FULL JOIN ' + counts + ' c USING(scope) WHERE r.n IS DISTINCT FROM c.records) AS broken')).rows[0].broken;
			check(result, 'dead-letter', 'scope_counts', !broken);
		}
		if (valid.has('alarms') && valid.has('alarm-generations')) {
			const rows = sqlName(specs.find(item => item.id === 'alarms').table);
			const authority = sqlName(specs.find(item => item.id === 'alarm-generations').table);
			const broken = (await query('SELECT EXISTS(SELECT 1 FROM ' + authority + ' WHERE reserved IS NULL OR committed IS NULL OR reserved<0 OR committed<0 OR reserved<committed) OR EXISTS(SELECT 1 FROM ' + rows + ' a LEFT JOIN ' + authority + ' g USING(topic) WHERE g.topic IS NULL OR a.generation IS NULL OR a.generation<=0 OR a.generation<>g.committed) AS broken')).rows[0].broken;
			check(result, 'alarms', 'generation_authority', !broken);
		}
		if (valid.has('alarms') && valid.has('alarm-generations') && valid.has('alarm-executions') && valid.has('alarm-floors') && valid.has('alarm-counts')) {
			remaining();
			const rows = sqlName(specs.find(item => item.id === 'alarms').table);
			const retained = sqlName(specs.find(item => item.id === 'alarm-executions').table);
			const authority = sqlName(specs.find(item => item.id === 'alarm-generations').table);
			const [{ topicTenantScopeSql }, { alarmBucketSql, alarmCapacitySchema }, { incompatibleTrigger }] = await Promise.all([
				import('../../src/shared/tenant-topic.js'), import('../../src/postgres/_alarm-capacity.js'), import('../../src/postgres/_schema-triggers.js')
			]);
			const table = specs.find(item => item.id === 'alarms').table;
			const executionTable = specs.find(item => item.id === 'alarm-executions').table;
			const expectedTriggers = alarmCapacitySchema(table.split('.').at(-1)).triggers;
			check(result, 'alarms', 'execution_triggers', !(await incompatibleTrigger({ query }, executionTable, expectedTriggers)));
			const floors = sqlName(specs.find(item => item.id === 'alarm-floors').table);
			const counts = sqlName(specs.find(item => item.id === 'alarm-counts').table);
			const buckets = (await query('SELECT count(*) = 256 AND count(DISTINCT bucket) = 256 AND bool_and(bucket BETWEEN 0 AND 255 AND watermark IS NOT NULL AND watermark >= 0) AS ok FROM ' + floors)).rows[0].ok;
			check(result, 'alarms', 'retired_watermarks', buckets);
			const accounting = (await query(`SELECT EXISTS(SELECT 1 FROM
				(SELECT ${topicTenantScopeSql('topic')} AS scope, ${alarmBucketSql('topic')} % 32 AS shard, count(*) AS records FROM ${retained} GROUP BY 1,2) r
				FULL JOIN ${counts} c USING(scope,shard) WHERE c.scope IS NULL OR r.scope IS NULL OR c.records IS DISTINCT FROM r.records) AS broken`)).rows[0].broken;
			check(result, 'alarms', 'execution_counts', !accounting);
			// Each execution was claimed from a committed generation, and a
			// generation is either scheduled or retained, never both.
			const broken = (await query(`SELECT EXISTS(SELECT 1 FROM ${retained} e LEFT JOIN ${authority} g USING(topic)
				LEFT JOIN ${floors} f ON f.bucket = ${alarmBucketSql('e.topic')}
				WHERE e.generation IS NULL OR e.generation<=0 OR e.generation>coalesce(nullif(g.committed,0),f.watermark,0)
				OR e.attempt IS NULL OR e.attempt<1 OR e.attempt>9007199254740991 OR e.claimed_at IS NULL OR e.status IS NULL
				OR NOT ((e.status='claimed' AND e.failed_at IS NULL AND e.error_class IS NULL) OR (e.status='failed' AND e.failed_at IS NOT NULL AND e.error_class='handler')))
				OR EXISTS(SELECT 1 FROM ${rows} a JOIN ${retained} e USING(topic,generation))
				OR EXISTS(SELECT 1 FROM ${rows} WHERE attempt IS NULL OR attempt<1 OR attempt>9007199254740991) AS broken`)).rows[0].broken;
			check(result, 'alarms', 'execution_authority', !broken);
		}
		await query('ROLLBACK');
	} catch (error) {
		result.complete = false;
		result.reason = error.recoveryCode || (error.code === '57014' ? 'deadline_reached' : 'backend_read_failed');
		try { await client.query('ROLLBACK'); } catch { /* caller closes the connection */ }
	}
	return result;
}
function matchers(config) {
	return config.specs.flatMap(spec => spec.roles.map(role => {
		const template = role.template;
		const names = [];
		let cursor = 0, regex = '^' + escapeRegex(config.keyPrefix), literal = 0;
		for (const match of template.matchAll(/<([^>]+)>/g)) {
			const part = template.slice(cursor, match.index);
			regex += escapeRegex(part); literal += part.length;
			if (match[1] === 'prefix') {
				const prefix = config.prefixes[spec.id] ?? spec.defaultPrefix ?? '';
				regex += escapeRegex(prefix); literal += prefix.length;
			} else { regex += '([\\s\\S]*)'; names.push(match[1]); }
			cursor = match.index + match[0].length;
		}
		regex += escapeRegex(template.slice(cursor)) + '$'; literal += template.length - cursor;
		return { spec, role, names, regex: new RegExp(regex), literal };
	})).sort((a, b) => b.literal - a.literal);
}
async function topology(redis) {
	if (typeof redis.nodes !== 'function') return null;
	return JSON.stringify((await redis.cluster('slots')).map(row => [row[0], row[1], row[2][2]]).sort((a,b) => a[0]-b[0]));
}
/**
 * The masters of a Cluster. ioredis leaves out one it has no connection to, and
 * its keys with it, so every owner in the slot map has to be in the list.
 */
function clusterMasters(redis) {
	const masters = redis.nodes('master');
	const known = new Set(masters.map(({ options }) => options?.host + ':' + options?.port));
	if (!masters.length || redis.slots?.some(range => range?.length && !known.has(range[0]))) fail('incomplete_topology');
	return masters;
}
/** Scan every Cluster master. Key metadata and member checks have explicit caps. */
export async function verifyRedis(redis, config, remaining = () => {}) {
	const result = section(), groups = new Map(), seen = new Set(), patterns = matchers(config);
	let calls = 0, matched = 0, ambiguous = 0, fenceOk = true;
	const read = async (command, ...args) => { remaining(); const value = await redis[command](...args); remaining(); return value; };
	try {
		remaining(); const before = await topology(redis); remaining();
		const masters = typeof redis.nodes === 'function' ? clusterMasters(redis) : [redis];
		for (const node of masters) {
			let cursor = '0';
			do {
				remaining(); if (++calls > config.maxScanCalls) fail('scan_limit_reached');
				const page = await node.scan(cursor, 'MATCH', escapeGlob(config.keyPrefix) + '*', 'COUNT', 100);
				remaining(); cursor = page[0];
				for (const key of page[1]) {
					if (seen.has(key)) continue;
					if (seen.size >= config.maxKeys) fail('key_limit_reached');
					seen.add(key);
					let matches = patterns.filter(item => item.regex.test(key));
					// A legacy operator policy key shares the rate-window prefix; its type decides.
					const legacyScale = key === config.keyPrefix + 'v1:ratelimit:emergency';
					if (!matches.length) continue;
					const type = await read('type', key);
					if (type === 'none') { result.complete = false; result.reason = 'keys_changed'; continue; }
					if (legacyScale) matches = matches.filter(item => type === 'string' ? item.spec.id !== 'rate-window' : item.spec.id !== 'emergency-scale');
					if (new Set(matches.map(item => item.spec.id)).size > 1) { ambiguous++; continue; }
					const pattern = matches[0];
					if (!pattern) continue;
					const { spec, role } = pattern;
					matched++;
					const stats = result.observations[spec.id] ??= { keys: 0, expiringKeys: 0, persistentKeys: 0, wrongTypes: 0 };
					stats.keys++;
					const ttl = await read('pttl', key);
					if (ttl === -2) { result.complete = false; result.reason = 'keys_changed'; }
					else if (ttl === -1) stats.persistentKeys++; else stats.expiringKeys++;
					if (type !== role.type) { stats.wrongTypes++; continue; }
					if (spec.id === 'lock-fences') {
						// Each counter stands alone: persistent and a positive safe integer.
						const value = await read('get', key);
						fenceOk &&= ttl === -1 && integer(value) && value[0] !== '0' && Number.isSafeInteger(Number(value));
						continue;
					}
					const values = pattern.regex.exec(key).slice(1);
					const scope = values[pattern.names.indexOf('topic')] ?? values[pattern.names.indexOf('namespace')] ?? '';
					const groupId = spec.id + '\0' + scope;
					let group = groups.get(groupId);
					if (!group) { group = { family: spec.id, roles: {} }; groups.set(groupId, group); }
					group.roles[role.id] = key;
				}
			} while (cursor !== '0');
		}
		for (const spec of config.specs) {
			const stats = result.observations[spec.id] ??= { keys: 0, expiringKeys: 0, persistentKeys: 0, wrongTypes: 0 };
			check(result, spec.id, 'key_types', stats.wrongTypes === 0);
			check(result, spec.id, 'minimum_keys', stats.keys >= (config.minimumKeys[spec.id] ?? 0));
			if (spec.id === 'dead-letter') check(result, spec.id, 'metrics_owner_absent', !seen.has(config.keyPrefix + deadLetterMetricsLease));
		}
		let replayOk = true, pairOk = true, alarmOk = true, executionOk = true, aggregateOk = true;
		for (const { family, roles } of groups.values()) {
			remaining();
			if (family === 'replay') {
				const seq = roles.sequence ? await read('get', roles.sequence) : null;
				if (roles.sequence) replayOk &&= integer(seq);
				if (roles.epoch) replayOk &&= integer(await read('get', roles.epoch));
				const state = roles['sequence-state'] ? await read('get', roles['sequence-state']) : null;
				const floor = state?.startsWith('f:') ? state.slice(2) : null;
				if (floor !== null) replayOk &&= integer(seq) && integer(floor) && BigInt(floor) <= BigInt(seq);
				else if (state === 'c') replayOk &&= integer(seq);
				else if (state !== null) replayOk &&= !roles.sequence && integer(state);
				if (roles.buffer || roles.stream) {
					replayOk &&= integer(seq);
					if (roles.buffer) {
						const last = await read('zrevrange', roles.buffer, 0, 0, 'WITHSCORES');
						if (last.length) replayOk &&= integer(last[1]) && integer(seq) && BigInt(seq) >= BigInt(last[1]);
					}
					if (roles.stream) {
						const last = await read('xrevrange', roles.stream, '+', '-', 'COUNT', 1);
						if (last.length) replayOk &&= integer(seq) && BigInt(seq) >= BigInt(last[0][0].split('-')[0]);
					}
					// Read-only scrub of the retained entries: the replay readers drop
					// an entry they cannot decode and resuming clients get a truncated
					// frame for it. Count those as corrupt, together with entries that
					// decode but do not carry their own seq (a sorted-set member whose
					// seq differs from its score, a stream id that is not <seq>-0),
					// and count the seqs between the oldest retained entry and the
					// counter that have no entry at all.
					const scrub = result.observations.replayEntries ??= { buffers: 0, entries: 0, corruptEntries: 0, missingEntries: 0 };
					const seqs = [];
					scrub.buffers++;
					if (roles.buffer) {
						if (Number(await read('zcard', roles.buffer)) > config.maxMembers) fail('member_limit_reached');
						const rows = await read('zrange', roles.buffer, 0, config.maxMembers - 1, 'WITHSCORES');
						for (let i = 0; i < rows.length; i += 2) {
							scrub.entries++;
							const entry = decodeSortedSetMember(rows[i], '');
							if (entry === null || String(entry.seq) !== rows[i + 1]) scrub.corruptEntries++;
							if (integer(rows[i + 1])) seqs.push(BigInt(rows[i + 1]));
						}
					}
					if (roles.stream) {
						if (Number(await read('xlen', roles.stream)) > config.maxMembers) fail('member_limit_reached');
						const rows = await read('xrange', roles.stream, '-', '+', 'COUNT', config.maxMembers);
						for (const [id, flat] of rows) {
							scrub.entries++;
							const fields = {};
							for (let i = 0; i < flat.length; i += 2) fields[flat[i]] = flat[i + 1];
							const [ms, part] = id.split('-');
							if (part !== '0' || !integer(ms) || decodeStreamFields(fields, Number(ms), '') === null) scrub.corruptEntries++;
							if (integer(ms)) seqs.push(BigInt(ms));
						}
					}
					if (floor === null && seqs.length && integer(seq)) {
						seqs.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
						let expected = seqs[0];
						for (const value of seqs) {
							if (value > expected) scrub.missingEntries += Number(value - expected);
							if (value >= expected) expected = value + 1n;
						}
						if (BigInt(seq) >= expected) scrub.missingEntries += Number(BigInt(seq) - expected + 1n);
					}
				}
			}
			if (family === 'alarms' || family === 'dead-letter') {
				const hash = roles[family === 'alarms' ? 'metadata' : 'records'];
				const sorted = roles[family === 'alarms' ? 'due' : 'order'];
				const hashCount = hash ? Number(await read('hlen', hash)) : 0;
				const sortedCount = sorted ? Number(await read('zcard', sorted)) : 0;
				pairOk &&= hashCount === sortedCount;
				if (Math.max(hashCount, sortedCount) > config.maxMembers) fail('member_limit_reached');
				const fields = new Set(hash ? await read('hkeys', hash) : []);
				const members = sorted ? await read('zrange', sorted, 0, -1) : [];
				pairOk &&= members.every(member => fields.has(member));
				if (family === 'alarms') {
					const authority = [];
					for (const role of ['reserved', 'committed', 'current', 'floors']) {
						const key = roles[role], values = new Map();
						if (key) {
							alarmOk &&= await read('pttl', key) === -1;
							if (Number(await read('hlen', key)) > config.maxMembers) fail('member_limit_reached');
							const topics = await read('hkeys', key);
							if (topics.length > config.maxMembers) fail('member_limit_reached');
							for (let offset = 0; offset < topics.length; offset += 256) {
								const batch = topics.slice(offset, offset + 256);
								const entries = await read('hmget', key, ...batch);
								batch.forEach((topic, index) => values.set(topic, entries[index]));
							}
						}
						authority.push(values);
					}
					const [reserved, committed, current, floors] = authority;
					alarmOk &&= !roles['clear-lock'] && !roles['clear-reserved'] && !roles['clear-committed'];
					for (const [bucket, watermark] of floors) {
						const n = Number(bucket);
						alarmOk &&= Number.isInteger(n) && n >= 0 && n < 256 && String(n) === bucket
							&& generation(watermark) && BigInt(watermark) < 4611686018427387904n;
					}
					alarmOk &&= reserved.size === committed.size && current.size === members.length;
					for (const [topic, value] of reserved) {
						const watermark = committed.get(topic);
						alarmOk &&= generation(value) && generation(watermark, true) && BigInt(value) >= BigInt(watermark);
					}
					for (const topic of members) {
						const value = current.get(topic);
						alarmOk &&= generation(value) && value === committed.get(topic) && reserved.has(topic);
					}
					executionOk &&= await verifyAlarmExecutions(roles, { committed, current, floors }, config, read);
				}
				if (family === 'dead-letter' && (roles.sequence || hashCount)) {
					const seq = roles.sequence ? await read('get', roles.sequence) : null;
					pairOk &&= integer(seq) && members.every(member => integer(member) && BigInt(member) <= BigInt(seq));
				}
			}
			if (family === 'aggregate-generations') {
				const counterKey = roles.counter;
				const marksKey = roles.marks;
				if (!counterKey) { aggregateOk = false; continue; }
				const counterTtl = await read('pttl', counterKey);
				const counter = await read('get', counterKey);
				aggregateOk &&= counterTtl === -1 && aggregateSequence(counter);
				if (marksKey) {
					const marksTtl = await read('pttl', marksKey);
					aggregateOk &&= marksTtl === -1;
					const markCount = Number(await read('hlen', marksKey));
					if (markCount > config.maxMembers) fail('member_limit_reached');
					const topics = await read('hkeys', marksKey);
					if (topics.length > config.maxMembers) fail('member_limit_reached');
					const issued = aggregateSequence(counter) ? BigInt(counter) : null;
					for (let offset = 0; offset < topics.length; offset += 256) {
						const batch = topics.slice(offset, offset + 256);
						const entries = await read('hmget', marksKey, ...batch);
						for (const value of entries) {
							aggregateOk &&= issued !== null && aggregateSequence(value) && BigInt(value) <= issued;
						}
					}
				}
			}
		}
		if (config.specs.some(spec => spec.id === 'alarms')) {
			check(result, 'alarms', 'generation_authority', alarmOk);
			check(result, 'alarms', 'execution_authority', executionOk);
		}
		if (config.specs.some(spec => spec.id === 'aggregate-generations')) check(result, 'aggregate-generations', 'issuance_authority', aggregateOk);
		if (config.specs.some(spec => spec.id === 'replay')) check(result, 'replay', 'sequence_authority', replayOk);
		if (config.specs.some(spec => spec.id === 'replay')) check(result, 'replay', 'decodable_entries', !(result.observations.replayEntries?.corruptEntries > 0));
		if (config.specs.some(spec => spec.id === 'lock-fences')) check(result, 'lock-fences', 'counter_authority', fenceOk);
		if (config.specs.some(spec => ['alarms','dead-letter'].includes(spec.id))) check(result, 'redis', 'paired_membership', pairOk);
		if (before !== await topology(redis)) fail('topology_changed');
		remaining(); check(result, 'redis', 'unambiguous_namespaces', ambiguous === 0);
	} catch (error) { result.complete = false; result.reason = error.recoveryCode || 'backend_read_failed'; }
	result.scannedKeys = seen.size; result.matchedKeys = matched; result.scanCalls = calls;
	return result;
}
/**
 * Retained alarm executions: the record hash and its order index hold the same
 * ids, each record matches its id and was claimed from a committed generation,
 * and every requeued attempt counter names a committed generation of its topic.
 * The store applies a counter only to the current schedule of exactly that
 * generation, so one left behind by a cancelled or replaced schedule is inert:
 * a committed generation is never scheduled again by `set`.
 */
async function verifyAlarmExecutions(roles, { committed, current, floors }, config, read) {
	let ok = true;
	const records = roles.executions, order = roles['execution-order'], attempts = roles.attempt;
	for (const key of [records, order, attempts]) if (key) ok &&= await read('pttl', key) === -1;
	const recordCount = records ? Number(await read('hlen', records)) : 0;
	const orderCount = order ? Number(await read('zcard', order)) : 0;
	if (Math.max(recordCount, orderCount) > config.maxMembers) fail('member_limit_reached');
	ok &&= recordCount === orderCount;
	const ids = order ? await read('zrange', order, 0, -1) : [];
	for (let offset = 0; offset < ids.length; offset += 256) {
		const batch = ids.slice(offset, offset + 256);
		const values = records ? await read('hmget', records, ...batch) : batch.map(() => null);
		batch.forEach((id, index) => {
			let record = null;
			try { record = JSON.parse(values[index]); } catch { /* reported below */ }
			const failed = record?.status === 'failed';
			let bucket = 0;
			if (typeof record?.topic === 'string') {
				for (const byte of Buffer.from(record.topic)) bucket = (bucket * 33 + byte) % 256;
			}
			const watermark = committed.get(record?.topic);
			const retired = floors.get(String(bucket));
			ok &&= Boolean(record) && typeof record.topic === 'string' && generation(record.generation)
				&& id === record.topic.replaceAll('\0', '\0\x01') + '\0\0' + record.generation
				&& attempt(record.attempt) && typeof record.claimedAt === 'string' && Number.isFinite(Number(record.claimedAt))
				&& (failed ? record.errorClass === 'handler' && Number.isFinite(Number(record.failedAt)) : record.status === 'claimed' && record.failedAt === undefined && record.errorClass === undefined)
				&& (watermark !== undefined
					? generation(watermark, true) && BigInt(record.generation) <= BigInt(watermark)
					: generation(retired) && BigInt(record.generation) < BigInt(retired));
		});
	}
	if (attempts) {
		if (Number(await read('hlen', attempts)) > config.maxMembers) fail('member_limit_reached');
		const topics = await read('hkeys', attempts);
		for (let offset = 0; offset < topics.length; offset += 256) {
			const batch = topics.slice(offset, offset + 256);
			const values = await read('hmget', attempts, ...batch);
			batch.forEach((topic, index) => {
				const [owner, count, extra] = String(values[index]).split(':');
				const watermark = committed.get(topic);
				ok &&= extra === undefined && generation(owner) && attempt(count) && count !== '1'
					&& (owner === current.get(topic) || (generation(watermark, true) && BigInt(owner) <= BigInt(watermark)));
			});
		}
	}
	return ok;
}
export async function runVerification(config, clients, deadline) {
	const selected = validateConfig(config);
	deadline ??= performance.now() + selected.timeoutMs;
	const remaining = () => { if (performance.now() >= deadline) fail('deadline_reached'); };
	const report = { schemaVersion: 1, package: pkg.name, packageVersion: pkg.version, manifestSha256,
		claim: 'Selected storage invariants only; backup freshness, complete application recovery and RTO/RPO require a host drill.' };
	if (selected.postgres) report.postgres = await verifyPostgres(clients.postgres, selected.postgres, remaining);
	if (selected.redis) report.redis = await verifyRedis(clients.redis, selected.redis, remaining);
	const sections = [report.postgres, report.redis].filter(Boolean);
	report.complete = sections.every(part => part.complete);
	report.ok = report.complete && sections.every(part => part.checks.every(item => item.ok));
	return report;
}
export function postgresRecoveryConfig(connectionString) {
	const url = new URL(connectionString);
	if (!['postgres:', 'postgresql:'].includes(url.protocol)) fail('invalid_postgres_url');
	// node-pg merges URL parameters after its configuration object. Pin these
	// bounds in the URL while retaining search_path, authentication and TLS.
	url.searchParams.set('query_timeout', '6000');
	url.searchParams.set('statement_timeout', '5000');
	return { connectionString: url.href, connectionTimeoutMillis: 5000,
		query_timeout: 6000, statement_timeout: 5000, application_name: 'storage-recovery-verify' };
}
export async function connectPostgresRecovery(client) {
	await client.connect();
	await client.query({ text: 'SET SESSION default_transaction_read_only = on', query_timeout: 6000 });
}
// ioredis can give up on a Cluster without settling connect().
async function connectCluster(cluster) {
	let onEnd;
	const ended = new Promise((_, reject) => { onEnd = () => reject(Object.assign(new Error('cluster ended'), { recoveryCode: 'backend_read_failed' })); });
	cluster.once('end', onEnd);
	try { await Promise.race([cluster.connect(), ended]); }
	finally { cluster.removeListener('end', onEnd); }
}
async function main() {
	// Only a written report that says ok may end with 0, whatever else ends
	// the process.
	process.exitCode = 1;
	const args = process.argv.slice(2);
	if (args.length !== 1) fail('usage_config_file_required');
	const config = JSON.parse(readFileSync(args[0], 'utf8'));
	const selected = validateConfig(config), clients = {}, deadline = performance.now() + selected.timeoutMs;
	let timer;
	const expired = new Promise((_, reject) => {
		timer = setTimeout(() => {
			clients.postgres?.connection?.stream.destroy();
			reject(Object.assign(new Error('deadline'), { recoveryCode: 'deadline_reached' }));
		}, selected.timeoutMs);
	});
	try {
		const report = await Promise.race([verify(), expired]);
		process.stdout.write(JSON.stringify(report, null, 2) + '\n');
		if (report.ok) process.exitCode = 0;
	} finally {
		clearTimeout(timer);
		clients.redis?.disconnect();
		await clients.postgres?.end().catch(() => {});
	}

	async function verify() {
		if (selected.postgres) {
			if (!process.env.RECOVERY_POSTGRES_URL) fail('postgres_url_required');
			const { default: pg } = await import('pg');
			clients.postgres = new pg.Client(postgresRecoveryConfig(process.env.RECOVERY_POSTGRES_URL));
			clients.postgres.on('error', () => {});
			await connectPostgresRecovery(clients.postgres);
		}
		if (selected.redis) {
			if (!process.env.RECOVERY_REDIS_URL) fail('redis_url_required');
			const url = new URL(process.env.RECOVERY_REDIS_URL);
			if (!['redis:', 'rediss:'].includes(url.protocol)) fail('invalid_redis_url');
			const options = { lazyConnect: true, connectTimeout: 5000, commandTimeout: 5000, maxRetriesPerRequest: 0,
				enableOfflineQueue: false, retryStrategy: () => null };
			if (config.redis.cluster === true) {
				if (!['','/','/0'].includes(url.pathname)) fail('cluster_database_must_be_zero');
				clients.redis = new Redis.Cluster([{ host: url.hostname, port: Number(url.port || 6379) }], {
					// ioredis asks a master for its state while that one may still be
					// connecting, so the question has to be able to wait.
					lazyConnect: true, enableOfflineQueue: true, clusterRetryStrategy: () => null,
					redisOptions: { ...options, lazyConnect: false, enableOfflineQueue: true, username: decodeURIComponent(url.username) || undefined,
						password: decodeURIComponent(url.password) || undefined, ...(url.protocol === 'rediss:' ? { tls: {} } : {}) }
				});
			} else clients.redis = new Redis(process.env.RECOVERY_REDIS_URL, options);
			clients.redis.on('error', () => {});
			await (config.redis.cluster === true ? connectCluster(clients.redis) : clients.redis.connect());
		}
		return runVerification(config, clients, deadline);
	}
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
	main().catch(error => { process.stderr.write(JSON.stringify({ ok: false, complete: false, reason: error.recoveryCode || 'verification_failed' }) + '\n'); process.exitCode = 1; });
}
