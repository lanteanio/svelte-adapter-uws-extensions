import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createDeadLetter } from '../../src/postgres/dead-letter.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { migrate } from '../../src/postgres/migrations.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { monotonicNow, resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

// A focused in-memory Postgres double for exactly the queries the dead-letter
// store issues (autoMigrate:false skips DDL). It mirrors PG semantics for those
// queries (INSERT RETURNING id with the failed_at clamp, id-ordered eviction,
// db-clock TTL cutoff, count/group, jsonb round trip) so the store's
// orchestration + result mapping is verified in the default suite; real-PG
// fidelity is the job of an integration test. `nowFn` is the database clock
// (`extract(epoch from now()) * 1000`), controllable per test.
function fakePg(nowFn = () => Date.now()) {
	let rows = [];
	let purges = [];
	let nextId = 1;
	let drift = false;
	const hydrate = (r) => ({ ...r, data: r.data == null ? null : JSON.parse(r.data) });
	// node-postgres sends a number as String(n), and int8 input refuses a
	// fraction (SQLSTATE 22P02), so a bigint parameter must be a whole number.
	function int8(value) {
		if (!/^-?\d+$/.test(String(value))) {
			throw Object.assign(new Error(`invalid input syntax for type bigint: "${value}"`), { code: '22P02' });
		}
		return value;
	}
	// LEAST(NULLIF($7::bigint, 0), dbNow): Postgres LEAST ignores NULLs, so
	// 0 -> now, a future stamp -> now, a past stamp -> kept.
	function insert(values, dbNow, extra = {}) {
		const id = nextId++;
		const v = Number(values[6]);
		rows.push({
			svti_dead_letter_id: id,
			webhook_id: values[0], topic: values[1], event: values[2],
			data: values[3], attempts: values[4], error: values[5],
			failed_at: v === 0 ? dbNow : Math.min(v, dbNow),
			user_id: values[7] ?? null,
			// The column default covers a row written without a scope.
			scope: values[8] ?? '',
			traceparent: values[9] ?? null,
			tracestate: values[10] ?? null,
			data_bytes: extra.dataBytes ?? null,
			capture_key: extra.key ?? null, capture_identity: extra.identity ?? null, capture_hash: extra.hash ?? null
		});
		return { rows: [{ svti_dead_letter_id: id }], rowCount: 1 };
	}
	// Only `NOT EXISTS (SELECT 1 FROM <fences> p WHERE <c> AND <c> ...)` with
	// conditions `p.<col> = $n` or `p.<col> >= $n[::type][ - k]` is modelled;
	// anything else throws instead of passing silently.
	function capturePredicate(where, values) {
		const m = /^NOT EXISTS \( SELECT 1 FROM svti_dead_letter_purges p WHERE (.+) \)$/.exec(where);
		if (!m) throw new Error('fakePg: unmodelled capture predicate: ' + where);
		const conditions = m[1].split(' AND ').map((condition) => {
			const c = /^p\.(scope|user_id|purged_at) (=|>=) \$(\d+)(?:::(?:bigint|text))?(?: - (\d+))?$/.exec(condition);
			if (!c) throw new Error('fakePg: unmodelled fence condition: ' + condition);
			const [, column, op, index, minus] = c;
			const bound = values[Number(index) - 1];
			if (op === '=') return (p) => bound != null && p[column] === bound;
			const floor = Number(bound) - Number(minus ?? 0);
			return (p) => bound != null && p[column] >= floor;
		});
		return !purges.some((p) => conditions.every((condition) => condition(p)));
	}
	return {
		_rows: () => rows,
		_purges: () => purges,
		_drift: () => { drift = true; },
		async connect() {
			return {
				query: (sql, values) => this.query(sql.text ?? sql, sql.values ?? values),
				release() {}
			};
		},
		async query(sql, values = []) {
			let s = sql.replace(/\s+/g, ' ').trim();
			if (s === 'BEGIN' || s === 'BEGIN ISOLATION LEVEL READ COMMITTED' || s === 'COMMIT' || s === 'ROLLBACK' || s.includes('set_config')) return { rows: [], rowCount: 0 };
			if (s.includes('pg_try_advisory_xact_lock')) return { rows: [{ acquired: true }], rowCount: 1 };
			// The erasure lock: the clock is read by the outer query, after the
			// locking subquery, so it postdates the lock wait.
			if (s.includes('pg_advisory_xact_lock')) {
				if (s !== "SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS db_now FROM (SELECT pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':' || $2 || ':' || $3, 0))) AS locked") {
					throw new Error('fakePg: unmodelled erasure lock: ' + s);
				}
				// `::bigint` output: whole milliseconds.
				return { rows: [{ db_now: String(Math.floor(nowFn())) }], rowCount: 1 };
			}
			let visible = rows;
			if (s.startsWith('SELECT')) {
				const ttl = s.match(/failed_at > \(extract\(epoch from now\(\)\) \* 1000\)::bigint - (\d+)/);
				if (ttl) {
					const cutoff = nowFn() - Number(ttl[1]);
					visible = rows.filter(r => r.failed_at > cutoff);
				}
				s = s.replace(/(?: AND| WHERE) (?:TRUE|failed_at > \(extract\(epoch from now\(\)\) \* 1000\)::bigint - \d+)/, '');
			}
			if (s.startsWith('INSERT INTO svti_dead_letter_purges')) {
				if (!s.endsWith('SET purged_at = GREATEST(svti_dead_letter_purges.purged_at, EXCLUDED.purged_at)')) {
					throw new Error('fakePg: unmodelled fence write: ' + s);
				}
				const at = Number(int8(values[2]));
				const found = purges.find(p => p.scope === values[0] && p.user_id === values[1]);
				if (found) found.purged_at = Math.max(found.purged_at, at);
				else purges.push({ scope: values[0], user_id: values[1], purged_at: at });
				return { rows: [], rowCount: 1 };
			}
			// A capture already at or past its TTL produces no row and no receipt.
			if (s.startsWith('INSERT INTO svti_dead_letter (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes) SELECT') && !s.includes('svti_dead_letter_purges')) {
				const ttl = Number(/::bigint - (\d+) RETURNING svti_dead_letter_id$/.exec(s)?.[1]);
				int8(values[6]); int8(values[11]);
				const dbNow = nowFn();
				const failedAt = Number(values[6]) === 0 ? dbNow : Math.min(Number(values[6]), dbNow);
				if (failedAt <= dbNow - ttl) return { rows: [], rowCount: 0 };
				return insert(values, dbNow, { dataBytes: values[11] });
			}
			// The fenced capture, INSERT ... SELECT ... WHERE <predicate>. The
			// predicate is evaluated from the SQL text against the fence rows, so
			// a capture statement without a working fence keeps the payload.
			const fenced = /^INSERT INTO svti_dead_letter \(webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes\) SELECT \$1::text, \$2::text, \$3::text, \$4::jsonb, \$5::integer, \$6::text, LEAST\(NULLIF\(\$7::bigint, 0\), \$(\d+)::bigint\), \$8::text, \$9::text, \$10::text, \$11::text, \$14::bigint WHERE (.+) RETURNING svti_dead_letter_id$/.exec(s);
			if (fenced) {
				int8(values[6]); int8(values[11]); int8(values[12]); int8(values[13]);
				let predicate = fenced[2];
				const expiryMarker = ' AND LEAST(NULLIF($7::bigint, 0), $13::bigint) > $13::bigint - ';
				if (predicate.includes(expiryMarker)) {
					const [fencePredicate, ttl] = predicate.split(expiryMarker);
					predicate = fencePredicate;
					const dbNow = Number(values[12]);
					const failedAt = Number(values[6]) === 0 ? dbNow : Math.min(Number(values[6]), dbNow);
					if (failedAt <= dbNow - Number(ttl)) return { rows: [], rowCount: 0 };
				}
				if (!capturePredicate(predicate, values)) return { rows: [], rowCount: 0 };
				return insert(values, Number(values[Number(fenced[1]) - 1]), { dataBytes: values[13] });
			}
			// Keyed capture: the fence read, an expired holder's removal, the
			// insert the unique receipt index turns into a no-op, the holder read.
			if (s.startsWith('SELECT 1 FROM svti_dead_letter_purges WHERE scope = $1 AND user_id = $2 AND purged_at >= $3::bigint AND purged_at >= $4::bigint - ')) {
				const window = Number(/- (\d+)$/.exec(s)[1]);
				const hit = purges.some(p => p.scope === values[0] && p.user_id === values[1] && p.purged_at >= Number(values[2]) && p.purged_at >= Number(values[3]) - window);
				return { rows: hit ? [{ '?column?': 1 }] : [], rowCount: hit ? 1 : 0 };
			}
			const expiredHolder = /^DELETE FROM svti_dead_letter WHERE capture_hash = \$1 AND NOT \(failed_at > \(extract\(epoch from now\(\)\) \* 1000\)::bigint - (\d+)\)$/.exec(s);
			if (expiredHolder) {
				const before = rows.length;
				rows = rows.filter(r => !(r.capture_hash === values[0] && r.failed_at <= nowFn() - Number(expiredHolder[1])));
				return { rows: [], rowCount: before - rows.length };
			}
			if (s.startsWith('INSERT INTO svti_dead_letter (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes, capture_key, capture_identity, capture_hash) SELECT')) {
				const ttl = Number(/::bigint - (\d+) ON CONFLICT/.exec(s)?.[1]);
				int8(values[6]); int8(values[11]);
				const dbNow = nowFn();
				const failedAt = Number(values[6]) === 0 ? dbNow : Math.min(Number(values[6]), dbNow);
				if (failedAt <= dbNow - ttl) return { rows: [], rowCount: 0 };
				if (rows.some(r => r.capture_hash === values[14])) return { rows: [], rowCount: 0 };
				return insert(values, dbNow, { dataBytes: values[11], key: values[12], identity: values[13], hash: values[14] });
			}
			if (s === 'INSERT INTO svti_dead_letter (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes, capture_key, capture_identity, capture_hash) VALUES ($1, $2, $3, $4, $5, $6, LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint), $8, $9, $10, $11, $12, $13, $14, $15) ON CONFLICT (capture_hash) WHERE capture_hash IS NOT NULL DO NOTHING RETURNING svti_dead_letter_id') {
				if (rows.some(r => r.capture_hash === values[14])) return { rows: [], rowCount: 0 };
				return insert(values, nowFn(), { dataBytes: values[11], key: values[12], identity: values[13], hash: values[14] });
			}
			if (s.startsWith('SELECT holder.svti_dead_letter_id, holder.capture_identity,')) {
				const ttl = Number(/::bigint - (\d+)\) AS capture_expired/.exec(s)?.[1]);
				const holder = rows.find(r => r.capture_hash === values[0]);
				const dbNow = nowFn();
				const failedAt = Number(values[1]) === 0 ? dbNow : Math.min(Number(values[1]), dbNow);
				return { rows: [{ svti_dead_letter_id: holder?.svti_dead_letter_id ?? null, capture_identity: holder?.capture_identity ?? null, holder_live: holder ? holder.failed_at > dbNow - ttl : null, capture_expired: failedAt <= dbNow - ttl }], rowCount: 1 };
			}
			if (s === 'SELECT svti_dead_letter_id, capture_identity FROM svti_dead_letter WHERE capture_hash = $1') {
				const holder = rows.filter(r => r.capture_hash === values[0]);
				return { rows: holder.map(r => ({ svti_dead_letter_id: r.svti_dead_letter_id, capture_identity: r.capture_identity })), rowCount: holder.length };
			}
			// Seeding shorthand some tests use to fill the table directly.
			if (s === 'INSERT INTO svti_dead_letter') return insert(values, nowFn());
			if (s === 'INSERT INTO svti_dead_letter (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes) VALUES ($1, $2, $3, $4, $5, $6, LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint), $8, $9, $10, $11, $12) RETURNING svti_dead_letter_id') {
				return insert(values, nowFn(), { dataBytes: values[11] });
			}
			// The per-scope counts the triggers keep equal the rows grouped by
			// scope, with the lowest id as `oldest`; ranked by count, then the
			// oldest record, then the scope name.
			const scopeCounts = () => {
				const counts = new Map();
				for (const r of rows) {
					const entry = counts.get(r.scope) ?? { scope: r.scope, records: 0, oldest: Infinity };
					entry.records++;
					entry.oldest = Math.min(entry.oldest, r.svti_dead_letter_id);
					counts.set(r.scope, entry);
				}
				return [...counts.values()].sort((a, b) => b.records - a.records || a.oldest - b.oldest || (a.scope < b.scope ? -1 : a.scope > b.scope ? 1 : 0));
			};
			// The fair-share size trim reads the largest scope, bigints as strings.
			if (s === 'SELECT scope, records, (sum(records) OVER ())::bigint - $1::bigint AS excess, lead(records) OVER (ORDER BY records DESC, oldest, scope) AS runner_up FROM svti_dead_letter_scopes ORDER BY records DESC, oldest, scope LIMIT 1') {
				int8(values[0]);
				const [heaviest, runnerUp] = scopeCounts();
				if (!heaviest) return { rows: [], rowCount: 0 };
				return { rows: [{ scope: heaviest.scope, records: String(heaviest.records), excess: String(rows.length - Number(values[0])), runner_up: runnerUp ? String(runnerUp.records) : null }], rowCount: 1 };
			}
			// ...then deletes one scope's oldest ids, the count bound as a value...
			if (s === 'WITH victims AS ( SELECT svti_dead_letter_id FROM svti_dead_letter WHERE scope = $1 ORDER BY svti_dead_letter_id LIMIT $2 FOR UPDATE SKIP LOCKED ) DELETE FROM svti_dead_letter d USING victims WHERE d.svti_dead_letter_id = victims.svti_dead_letter_id') {
				int8(values[1]);
				const victims = new Set(rows.filter(r => r.scope === values[0]).sort((a, b) => a.svti_dead_letter_id - b.svti_dead_letter_id).slice(0, Number(values[1])));
				rows = rows.filter(r => !victims.has(r));
				return { rows: [], rowCount: victims.size };
			}
			// ...or the oldest record of each of the equally large scopes holding
			// the oldest records.
			if (s === 'WITH victims AS ( SELECT svti_dead_letter_id FROM svti_dead_letter WHERE svti_dead_letter_id IN ( SELECT (SELECT min(r.svti_dead_letter_id) FROM svti_dead_letter r WHERE r.scope = c.scope) FROM svti_dead_letter_scopes c WHERE c.records = $1 ORDER BY c.oldest, c.scope LIMIT $2 ) FOR UPDATE SKIP LOCKED ) DELETE FROM svti_dead_letter d USING victims WHERE d.svti_dead_letter_id = victims.svti_dead_letter_id') {
				int8(values[0]); int8(values[1]);
				const oldest = new Set(scopeCounts().filter(c => c.records === Number(values[0])).slice(0, Number(values[1])).map(c => c.oldest));
				const before = rows.length;
				rows = rows.filter(r => !oldest.has(r.svti_dead_letter_id));
				return { rows: [], rowCount: before - rows.length };
			}
			// ready() compares the counts with the rows; `_drift` stands in for
			// counts a write around the triggers left behind.
			if (s.startsWith('SELECT EXISTS ( SELECT 1 FROM (SELECT scope, count(*) AS n FROM svti_dead_letter GROUP BY scope) r FULL JOIN svti_dead_letter_scopes c USING (scope)')) {
				return { rows: [{ drifted: drift }], rowCount: 1 };
			}
			if (s === 'LOCK TABLE svti_dead_letter_scopes IN EXCLUSIVE MODE' || s === 'DELETE FROM svti_dead_letter_scopes') return { rows: [], rowCount: 0 };
			if (s === 'INSERT INTO svti_dead_letter_scopes (scope, records, oldest) SELECT scope, count(*), min(svti_dead_letter_id) FROM svti_dead_letter GROUP BY scope') {
				drift = false;
				return { rows: [], rowCount: scopeCounts().length };
			}
			if (s.startsWith('WITH expired AS') && s.includes('FROM svti_dead_letter_purges')) {
				const cutoff = nowFn() - values[0];
				const before = purges.length;
				purges = purges.filter(p => p.purged_at >= cutoff);
				return { rows: [], rowCount: before - purges.length };
			}
			if (s.startsWith('WITH expired AS')) {
				const cutoff = nowFn() - values[0];
				const before = rows.length;
				const inclusive = s.includes('WHERE failed_at <= ');
				const victims = new Set(rows.filter(r => inclusive ? r.failed_at <= cutoff : r.failed_at < cutoff).sort((a, b) => a.failed_at - b.failed_at).slice(0, values[1]));
				rows = rows.filter(r => !victims.has(r));
				return { rows: [], rowCount: before - rows.length };
			}
			if (s.startsWith('DELETE FROM svti_dead_letter WHERE user_id = $1')) {
				const scopedEq = s.includes('left(topic, char_length($2)) = $2');
				const before = rows.length;
				rows = rows.filter(r => r.user_id !== values[0]
					|| (scopedEq ? !r.topic.startsWith(values[1]) : r.topic.startsWith(values[1])));
				return { rows: [], rowCount: before - rows.length };
			}
			const expiredId = /^DELETE FROM svti_dead_letter WHERE svti_dead_letter_id = \$1 AND NOT \(failed_at > \(extract\(epoch from now\(\)\) \* 1000\)::bigint - (\d+)\)$/.exec(s);
			if (expiredId) {
				const id = Number(values[0]);
				const cutoff = nowFn() - Number(expiredId[1]);
				const before = rows.length;
				rows = rows.filter(r => r.svti_dead_letter_id !== id || r.failed_at > cutoff);
				return { rows: [], rowCount: before - rows.length };
			}
			if (s === 'DELETE FROM svti_dead_letter WHERE svti_dead_letter_id = $1') {
				const id = Number(values[0]);
				const before = rows.length;
				rows = rows.filter((r) => r.svti_dead_letter_id !== id);
				return { rows: [], rowCount: before - rows.length };
			}
			if (s === 'DELETE FROM svti_dead_letter') {
				const n = rows.length; rows = []; return { rows: [], rowCount: n };
			}
			if (s === 'SELECT * FROM svti_dead_letter WHERE svti_dead_letter_id = $1') {
				const r = visible.find((x) => x.svti_dead_letter_id === Number(values[0]));
				return { rows: r ? [hydrate(r)] : [], rowCount: r ? 1 : 0 };
			}
			if (s === "SELECT identity FROM svti_dead_letter_pages WHERE slot = 'store'") {
				return { rows: [{ identity: 'fake-page-identity' }], rowCount: 1 };
			}
			if (s.startsWith('SELECT svti_dead_letter_id AS id, failed_at AS at, data_bytes AS bytes FROM svti_dead_letter')) {
				if (s.includes('WHERE (topic, failed_at)')) {
					const lower = /\(topic, failed_at\) (>=|>) \(\$1::text, \(extract\(epoch from now\(\)\) \* 1000\)::bigint - (\d+)\)/.exec(s);
					visible = visible.filter(r => r.topic === values[0]);
					if (lower) {
						const cutoff = nowFn() - Number(lower[2]);
						visible = visible.filter(r => lower[1] === '>' ? r.failed_at > cutoff : r.failed_at >= cutoff);
					}
				}
				const out = [...visible]
					.sort((a, b) => b.failed_at - a.failed_at || b.svti_dead_letter_id - a.svti_dead_letter_id)
					.slice(0, Number(values.at(-1)));
				return { rows: out.map(r => ({ id: String(r.svti_dead_letter_id), at: String(r.failed_at), bytes: r.data_bytes })), rowCount: out.length };
			}
			if (s === 'SELECT * FROM svti_dead_letter WHERE svti_dead_letter_id = ANY($1::bigint[])') {
				const want = new Set(values[0].map(Number));
				const out = visible.filter(r => want.has(r.svti_dead_letter_id));
				return { rows: out.map(hydrate), rowCount: out.length };
			}
			if (s.startsWith('SELECT count(*)::int AS n FROM svti_dead_letter WHERE topic = $1')) {
				return { rows: [{ n: visible.filter((r) => r.topic === values[0]).length }], rowCount: 1 };
			}
			if (s === 'SELECT count(*)::int AS n FROM svti_dead_letter') {
				return { rows: [{ n: visible.length }], rowCount: 1 };
			}
			if (s.startsWith('SELECT * FROM svti_dead_letter WHERE topic = $1 ORDER BY')) {
				const out = visible.filter((r) => r.topic === values[0]).sort((a, b) => b.svti_dead_letter_id - a.svti_dead_letter_id).slice(0, values[1]);
				return { rows: out.map(hydrate), rowCount: out.length };
			}
			if (s.startsWith('SELECT * FROM svti_dead_letter ORDER BY')) {
				const out = visible.slice().sort((a, b) => b.svti_dead_letter_id - a.svti_dead_letter_id).slice(0, values[0]);
				return { rows: out.map(hydrate), rowCount: out.length };
			}
			if (s === 'SELECT topic, count(*) AS n, min(failed_at) AS oldest, max(failed_at) AS newest FROM svti_dead_letter GROUP BY topic') {
				const groups = new Map();
				for (const { topic, failed_at } of visible) {
					const group = groups.get(topic) ?? { topic, n: 0, oldest: failed_at, newest: failed_at };
					group.n++;
					group.oldest = Math.min(group.oldest, failed_at);
					group.newest = Math.max(group.newest, failed_at);
					groups.set(topic, group);
				}
				const out = [...groups.values()].map(g => ({ topic: g.topic, n: String(g.n), oldest: String(g.oldest), newest: String(g.newest) }));
				return { rows: out, rowCount: out.length };
			}
			// Legacy two-statement summary shape: kept so a regression back to
			// separate total and per-topic queries fails on inconsistent snapshot
			// fields rather than an unhandled-query error.
			if (s === 'SELECT count(*)::int AS total, min(failed_at) AS oldest, max(failed_at) AS newest FROM svti_dead_letter') {
				if (visible.length === 0) return { rows: [{ total: 0, oldest: null, newest: null }], rowCount: 1 };
				let oldest = Infinity, newest = -Infinity;
				for (const { failed_at } of visible) {
					oldest = Math.min(oldest, failed_at);
					newest = Math.max(newest, failed_at);
				}
				return { rows: [{ total: visible.length, oldest: String(oldest), newest: String(newest) }], rowCount: 1 };
			}
			if (s === 'SELECT topic, count(*)::int AS n FROM svti_dead_letter GROUP BY topic') {
				const groups = new Map();
				for (const { topic } of visible) groups.set(topic, (groups.get(topic) ?? 0) + 1);
				const out = [...groups.entries()].map(([topic, n]) => ({ topic, n }));
				return { rows: out, rowCount: out.length };
			}
			throw new Error('fakePg: unhandled query: ' + s);
		}
	};
}

function aliasedPg(base, table, coordination) {
	const folded = table.toLowerCase();
	const releases = [];
	async function query(sql, values) {
		const text = sql.text ?? sql;
		values = sql.values ?? values;
		if (text === 'COMMIT' || text === 'ROLLBACK') {
			const result = await base.query(text, values);
			for (const release of releases.splice(0)) release();
			return result;
		}
		if (text.includes('pg_advisory_xact_lock(hashtextextended') && !text.includes('pg_try_advisory_xact_lock')) {
			// `$1::regclass` resolves an unquoted name case-insensitively, so the
			// lock identity is the folded relation name.
			const identity = values[0].toLowerCase();
			coordination.identities.push(identity);
			releases.push(await coordination.acquire(`${identity}:${values[1]}:${values[2]}`));
		}
		if (text.startsWith('INSERT INTO') && text.includes('NOT EXISTS') && coordination.pauseCapture) {
			coordination.captureEntered();
			await coordination.captureGate;
		}
		const result = await base.query(
			text.replaceAll(`${folded}_purges`, 'svti_dead_letter_purges').replaceAll(`${folded}_scopes`, 'svti_dead_letter_scopes').replaceAll(folded, 'svti_dead_letter'),
			values
		);
		// Real PostgreSQL returns lowercase column names matching folded identifiers.
		if (result?.rows?.length) {
			return {
				...result,
				rows: result.rows.map((row) => {
					if (!row || !Object.prototype.hasOwnProperty.call(row, 'svti_dead_letter_id')) return row;
					const copy = { ...row, [`${folded}_id`]: row.svti_dead_letter_id };
					delete copy.svti_dead_letter_id;
					return copy;
				})
			};
		}
		return result;
	}
	return {
		...base,
		query,
		async connect() { return { query, release() {} }; }
	};
}

const rec = (over = {}) => ({
	webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 1 }, attempts: 3, error: 'boom', failedAt: 100, ...over
});

afterEach(() => {
	vi.useRealTimers();
	resetRuntimeEnv();
});

describe('postgres dead-letter store', () => {
	let client;
	let store;

	beforeEach(() => {
		client = fakePg();
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
	});
	afterEach(() => store.destroy());

	it('validates max and ttlMs', () => {
		expect(() => createDeadLetter(client, { max: 0 })).toThrow('positive integer');
		expect(() => createDeadLetter(client, { ttlMs: -1 })).toThrow('non-negative integer');
	});

	it('exposes the async interface with no options', () => {
		const s = createDeadLetter(client, { autoMigrate: false });
		for (const fn of ['add', 'get', 'remove', 'count', 'list', 'summary', 'clear']) {
			expect(typeof s[fn]).toBe('function');
		}
		s.destroy();
	});

	it('adds and retrieves (id as string, jsonb data round-trips)', async () => {
		const id = await store.add(rec({ data: { n: 7 } }));
		expect(typeof id).toBe('string');
		const got = await store.get(id);
		expect(got).toMatchObject({ id, webhookId: 'w1', topic: 'orders', event: 'created', attempts: 3 });
		expect(got.data).toEqual({ n: 7 });
		expect(got.failedAt).toBe(100);
		expect(await store.count()).toBe(1);
	});

	it('lists newest-first and filters by topic', async () => {
		await store.add(rec({ topic: 'a', failedAt: 10 }));
		await store.add(rec({ topic: 'a', failedAt: 20 }));
		await store.add(rec({ topic: 'b', failedAt: 30 }));
		expect((await store.list()).map((r) => r.failedAt)).toEqual([30, 20, 10]);
		expect(await store.count({ topic: 'a' })).toBe(2);
		expect(await store.list({ topic: 'b' })).toHaveLength(1);
		expect(await store.list({ limit: 1 })).toHaveLength(1);
	});

	it('removes a record', async () => {
		const id = await store.add(rec());
		expect(await store.remove(id)).toBe(true);
		expect(await store.get(id)).toBeNull();
		expect(await store.remove('999')).toBe(false);
	});

	it('summarizes total / byTopic / oldest / newest', async () => {
		await store.add(rec({ topic: 'a', failedAt: 10 }));
		await store.add(rec({ topic: 'a', failedAt: 20 }));
		await store.add(rec({ topic: 'b', failedAt: 30 }));
		expect(await store.summary()).toEqual({ total: 3, byTopic: { a: 2, b: 1 }, oldest: 10, newest: 30 });
		await store.clear();
		expect(await store.summary()).toEqual({ total: 0, byTopic: {}, oldest: null, newest: null });
	});

	it('uses one database clock reading for all fields when a topic reaches its TTL', async () => {
		const dbNow = vi.fn(() => 100_000);
		client = fakePg(dbNow);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		await store.add(rec({ topic: 'boundary', failedAt: 99_001 }));
		await store.add(rec({ topic: 'fresh', failedAt: 99_900 }));

		dbNow.mockReturnValueOnce(100_000).mockReturnValue(100_001);
		expect(await store.summary()).toEqual({ total: 2, byTopic: { boundary: 1, fresh: 1 }, oldest: 99_001, newest: 99_900 });
		expect(await store.summary()).toEqual({ total: 1, byTopic: { fresh: 1 }, oldest: 99_900, newest: 99_900 });
	});

	it('retains prototype-named topics as own summary buckets', async () => {
		for (const topic of ['__proto__', '__proto__', 'constructor', 'prototype', 'safe']) {
			await store.add(rec({ topic }));
		}
		const summary = await store.summary();
		expect(Object.getPrototypeOf(summary.byTopic)).toBe(null);
		expect(Object.keys(summary.byTopic).sort()).toEqual(['__proto__', 'constructor', 'prototype', 'safe']);
		expect(summary.byTopic.__proto__).toBe(2);
		expect(summary.byTopic.constructor).toBe(1);
		expect(summary.byTopic.prototype).toBe(1);
		expect(Object.values(summary.byTopic).reduce((sum, n) => sum + n, 0)).toBe(summary.total);
		expect(summary.total).toBe(5);
		await store.clear();
		expect(Object.getPrototypeOf((await store.summary()).byTopic)).toBe(null);
	});

	it('evicts the oldest beyond max on write', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 2 });
		await store.add(rec({ failedAt: 1 }));
		await store.add(rec({ failedAt: 2 }));
		await store.add(rec({ failedAt: 3 }));
		expect(await store.count()).toBe(2);
		expect((await store.list()).map((r) => r.failedAt)).toEqual([3, 2]);
	});

	it('refuses captures already at or past ttlMs while preserving live keyed receipts', async () => {
		let now = 100_000;
		client = fakePg(() => now);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		expect(await store.add(rec({ failedAt: 98_999 }))).toBeNull();
		expect(await store.add(rec({ failedAt: 99_000 }))).toBeNull();
		const receipt = await store.add(rec({ key: 'held', failedAt: 99_500 }));
		expect(await store.add(rec({ key: 'held', failedAt: 1 }))).toBe(receipt);
		expect(await store.add(rec({ key: 'new', failedAt: 99_000 }))).toBeNull();
		expect(client._rows()).toHaveLength(1);
		now = 100_500;
		expect(await store.add(rec({ key: 'held', failedAt: 99_500 }))).toBeNull();
		expect(client._rows()).toHaveLength(0);
		const scoped = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0, forgetUserId: () => 'u1' });
		try {
			expect(await scoped.add(rec({ failedAt: 99_000 }))).toBeNull();
			expect(client._rows()).toHaveLength(0);
		} finally { scoped.destroy(); }
	});

	it('physically drops records at or past ttlMs on write, clocked by the database', async () => {
		let now = 100_000;
		client = fakePg(() => now);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		await store.add(rec({ failedAt: 99_001 }));
		expect(client._rows()).toHaveLength(1);
		now = 100_001;
		await store.add(rec({ failedAt: 100_001 }));
		expect((await store.list()).map((r) => r.failedAt)).toEqual([100_001]);
		expect(client._rows()).toHaveLength(1);
	});
	it('bounds write cleanup and preserves the newest records across later passes', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 2, cleanupInterval: 0 });
		for (let i = 0; i < 1502; i++) await client.query('INSERT INTO svti_dead_letter', ['hook', 'orders', 'event', '{}', 1, 'failed', 100]);
		const first = await store.add(rec());
		expect(client._rows()).toHaveLength(503);
		const last = await store.add(rec());
		// The seeded rows carry no scope, so they and the captures each keep
		// their newest record under the shared cap.
		expect((await store.list()).map(r => r.id)).toEqual([last, String(Number(first) - 1)]);
	});
	it('hides expired rows from every reader while a retained backlog awaits deletion', async () => {
		let now = 100_000;
		client = fakePg(() => now);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		const expired = await store.add(rec({ failedAt: now, topic: 'expired' }));
		const live = await store.add(rec({ failedAt: now, topic: 'live' }));
		client._rows().find(r => String(r.svti_dead_letter_id) === expired).failed_at = 90_000;
		expect(client._rows()).toHaveLength(2);
		expect(await store.get(expired)).toBeNull();
		expect((await store.get(live)).id).toBe(live);
		expect(await store.count()).toBe(1);
		expect(await store.count({ topic: 'expired' })).toBe(0);
		expect((await store.list()).map(r => r.id)).toEqual([live]);
		expect(await store.list({ topic: 'expired' })).toEqual([]);
		expect(await store.summary()).toEqual({ total: 1, byTopic: { live: 1 }, oldest: now, newest: now });
		now += 1001;
		expect(await store.summary()).toEqual({ total: 0, byTopic: {}, oldest: null, newest: null });
	});
	it('does not emit a continuation for a topic row at the expired TTL boundary', async () => {
		client = fakePg(() => 100_000);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		const id = await store.add(rec({ topic: 'orders', failedAt: 100_000 }));
		client._rows().find(r => String(r.svti_dead_letter_id) === id).failed_at = 99_000;
		expect(await store.page({ topic: 'orders', limit: 1 })).toEqual({ records: [], next: null });
	});
	it('coalesces captures committed during cleanup into one trailing pass with the timer disabled', async () => {
		vi.useFakeTimers();
		let resume, entered;
		const blocked = new Promise(resolve => { resume = resolve; });
		const reached = new Promise(resolve => { entered = resolve; });
		const query = client.query.bind(client);
		let held = false;
		client.query = async (sql, values) => {
			const result = await query(sql, values);
			if (sql.trim().startsWith('SELECT scope, records,') && !held) {
				held = true; entered(); await blocked;
			}
			return result;
		};
		store = createDeadLetter(client, { autoMigrate: false, max: 2, cleanupInterval: 0 });
		const leading = store.add(rec());
		await reached;
		const ids = await Promise.all(Array.from({ length: 10 }, () => store.add(rec())));
		expect(client._rows()).toHaveLength(11);
		resume(); await leading;
		await vi.advanceTimersByTimeAsync(1);
		expect((await store.list()).map(r => r.id)).toEqual(ids.slice(-2).reverse());
		expect(vi.getTimerCount()).toBe(0);
	});

	it('add() still resolves when the size-trim eviction fails (row already persisted)', async () => {
		const base = fakePg();
		const flaky = {
			...base,
			async query(sql, values) {
				const s = sql.replace(/\s+/g, ' ').trim();
				if (s.startsWith('SELECT scope, records,')) {
					throw new Error('deadlock detected');
				}
				return base.query(sql, values);
			}
		};
		store = createDeadLetter(flaky, { autoMigrate: false, max: 1 });
		const id = await store.add(rec({ webhookId: 'kept' })); // must NOT reject
		expect(id).toBeTruthy();
		expect((await store.get(id)).webhookId).toBe('kept'); // INSERT persisted despite the trim failure
	});

	it('add() still resolves when the TTL eviction fails (row already persisted)', async () => {
		const base = fakePg();
		const flaky = {
			...base,
			async query(sql, values) {
				const s = sql.replace(/\s+/g, ' ').trim();
				if (s.startsWith('WITH expired AS')) {
					throw new Error('statement timeout');
				}
				return base.query(sql, values);
			}
		};
		store = createDeadLetter(flaky, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		const id = await store.add(rec({ webhookId: 'kept2', failedAt: Date.now() }));
		expect(id).toBeTruthy();
		expect((await store.get(id)).webhookId).toBe('kept2');
	});

	it('a future producer stamp cannot mass-evict healthy records (db clock rules)', async () => {
		let now = 100_000;
		client = fakePg(() => now);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 10_000, cleanupInterval: 0 });
		await store.add(rec({ webhookId: 'healthy', failedAt: 99_000 }));
		// A skewed producer stamps far ahead. Under a stamp-clocked cutoff this
		// would sweep everything older than future-ttl, i.e. the healthy record.
		await store.add(rec({ webhookId: 'skewed', failedAt: 10_000_000 }));
		expect((await store.list()).map((r) => r.webhookId).sort()).toEqual(['healthy', 'skewed']);
	});

	it('clamps an implausible failedAt to the database clock', async () => {
		client = fakePg(() => 50_000);
		store = createDeadLetter(client, { autoMigrate: false });
		const idFuture = await store.add(rec({ failedAt: 99_999_999 }));
		const idMissing = await store.add(rec({ failedAt: undefined }));
		const idZero = await store.add(rec({ failedAt: 0 }));
		for (const id of [idFuture, idMissing, idZero]) {
			expect((await store.get(id)).failedAt).toBe(50_000);
		}
		const idPast = await store.add(rec({ failedAt: 42_000 }));
		expect((await store.get(idPast)).failedAt).toBe(42_000);
	});

	it('the periodic sweep clears an idle queue, and destroy() stops it', async () => {
		vi.useFakeTimers();
		let now = 100_000;
		client = fakePg(() => now);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 500 });
		await store.add(rec({ failedAt: 100_000 }));
		expect(await store.count()).toBe(1);

		now = 102_000; // the record ages past ttlMs with no further writes
		await vi.advanceTimersByTimeAsync(500);
		expect(await store.count()).toBe(0); // swept by the timer, not by an add

		store.destroy();
		await store.add(rec({ failedAt: 102_000 }));
		now = 200_000;
		await vi.advanceTimersByTimeAsync(5_000);
		expect(client._rows()).toHaveLength(1); // destroyed -> no physical sweep runs
		expect(await store.count()).toBe(0); // logical expiry still applies
	});
});

describe('postgres dead-letter fair-share eviction', () => {
	let client, store;
	beforeEach(() => { client = fakePg(); });
	afterEach(() => store?.destroy());

	it('keeps every record of a tenant under its share while another tenant overflows', async () => {
		const metrics = createMetrics();
		store = createDeadLetter(client, { autoMigrate: false, max: 10, cleanupInterval: 0, metrics });
		for (let n = 0; n < 5; n++) await store.add(rec({ topic: '@t/victim/orders', data: { n } }));
		for (let n = 0; n < 10; n++) await store.add(rec({ topic: '@t/noisy/orders', data: { n } }));
		expect(await store.count()).toBe(10);
		expect(await store.count({ topic: '@t/victim/orders' })).toBe(5);
		// The noisy tenant lost its own oldest records.
		expect((await store.list({ topic: '@t/noisy/orders' })).map(r => r.data.n)).toEqual([9, 8, 7, 6, 5]);
		expect(metrics.serialize()).toContain('dead_letter_evicted_total 5');
		for (let n = 10; n < 30; n++) await store.add(rec({ topic: '@t/noisy/orders', data: { n } }));
		expect(await store.count({ topic: '@t/victim/orders' })).toBe(5);
		expect(metrics.serialize()).toContain('dead_letter_evicted_total 25');
	});

	it('breaks a tie between equally large scopes on the oldest record, whatever the tenant names', async () => {
		for (const order of [['a', 'b', 'z'], ['z', 'b', 'a']]) {
			client = fakePg();
			store?.destroy();
			store = createDeadLetter(client, { autoMigrate: false, max: 2, cleanupInterval: 0 });
			const ids = [];
			for (const tenant of order) ids.push(await store.add(rec({ topic: `@t/${tenant}/x` })));
			// The capture just made survives; the oldest record's tenant pays.
			expect(await store.get(ids[2])).not.toBeNull();
			expect((await store.list()).map(r => r.topic).sort()).toEqual(order.slice(1).map(t => `@t/${t}/x`).sort());
		}
	});

	it('stops a scope at the runner-up and lets the tie rule pick the next record', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 3, cleanupInterval: 0 });
		for (const tenant of ['b', 'b', 'a', 'a']) await client.query('INSERT INTO svti_dead_letter', ['hook', `@t/${tenant}/x`, 'event', '{}', 1, 'failed', 100, null, tenant]);
		const last = await store.add(rec({ topic: '@t/a/x' }));
		// a (3) gives up one record to reach b (2); then b holds the oldest.
		expect(client._rows().map(r => String(r.svti_dead_letter_id))).toEqual(['2', '4', last]);
	});

	it('drains equally large scopes in one statement per level, oldest records first', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 4, cleanupInterval: 0 });
		for (const tenant of ['c', 'a', 'd', 'b']) for (let n = 0; n < 2; n++) await client.query('INSERT INTO svti_dead_letter', ['hook', `@t/${tenant}/x`, 'event', JSON.stringify({ n }), 1, 'failed', 100, null, tenant]);
		const deletes = [];
		const query = client.query.bind(client);
		client.query = async (sql, values) => {
			const text = String(sql.text ?? sql).trim();
			if (text.startsWith('WITH victims AS')) deletes.push(values);
			return query(sql, values);
		};
		await store.add(rec({ topic: '@t/e/x' }));
		// Nine records over a cap of four: the four scopes at two each give up
		// their oldest record in one statement, then the oldest single record goes.
		expect(deletes).toEqual([[2, 5], [1, 1]]);
		expect(client._rows().map(r => r.topic + ':' + r.data).sort()).toEqual(['@t/a/x:{"n":1}', '@t/b/x:{"n":1}', '@t/d/x:{"n":1}', '@t/e/x:{"n":1}']);
	});

	it('stores the tenant scope of each topic and evicts the largest scope down to the others', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 5, cleanupInterval: 0 });
		await store.add(rec({ topic: 'orders', data: { n: 0 } }));
		await store.add(rec({ topic: '@t/a/orders', data: { n: 0 } }));
		await store.add(rec({ topic: '@t/', data: { n: 0 } }));
		for (let n = 0; n < 6; n++) await store.add(rec({ topic: '@t/b/orders', data: { n } }));
		// Untenanted topics share '~', a malformed tenant topic counts in ''.
		expect([...new Set(client._rows().map(r => r.scope))].sort()).toEqual(['', 'a', 'b', '~']);
		expect(client._rows().map(r => r.topic + ':' + r.data).sort()).toEqual([
			'@t/:{"n":0}', '@t/a/orders:{"n":0}', '@t/b/orders:{"n":4}', '@t/b/orders:{"n":5}', 'orders:{"n":0}'
		]);
	});

	it('reads the counts once and deletes once per capture over the cap, and never deletes under it', async () => {
		store = createDeadLetter(client, { autoMigrate: false, max: 3, cleanupInterval: 0 });
		const query = client.query.bind(client);
		const issued = [];
		client.query = async (sql, values) => {
			const text = String(sql.text ?? sql).trim();
			if (text.startsWith('SELECT scope, records,')) issued.push('counts');
			if (text.startsWith('WITH victims AS')) issued.push(['delete', ...values]);
			return query(sql, values);
		};
		for (let n = 0; n < 3; n++) await store.add(rec({ topic: '@t/noisy/orders', data: { n } }));
		expect(issued).toEqual(['counts', 'counts', 'counts']);
		issued.length = 0;
		await store.add(rec({ topic: '@t/noisy/orders', data: { n: 3 } }));
		// The scope and the row count are bound values, never subqueries.
		expect(issued).toEqual(['counts', ['delete', 'noisy', 1]]);
		expect(await store.count()).toBe(3);
	});

	it('counts evictions only from a committed cleanup pass', async () => {
		const metrics = createMetrics();
		store = createDeadLetter(client, { autoMigrate: false, max: 1, cleanupInterval: 0, metrics });
		await store.add(rec({ topic: '@t/a/orders' }));
		const query = client.query.bind(client);
		// Fail the commit of the first cleanup pass that evicted.
		let evicting = false, failed = false;
		client.query = async (sql, values) => {
			const text = String(sql.text ?? sql).trim();
			if (text.startsWith('WITH victims AS')) evicting = true;
			if (evicting && !failed && text === 'COMMIT') { failed = true; throw new Error('connection lost'); }
			return query(sql, values);
		};
		expect(await store.add(rec({ topic: '@t/a/orders' }))).not.toBeNull();
		expect(metrics.serialize()).not.toMatch(/^dead_letter_evicted_total /m);
		await store.add(rec({ topic: '@t/a/orders' }));
		expect(metrics.serialize()).toContain('dead_letter_evicted_total 1');
	});
});

// The fake answers the store's statements; a migrated schema double answers
// ready()'s catalog validation, so ready() runs its drift check for real.
async function withCatalog(fake) {
	const catalog = mockPgClient();
	await migrate(catalog, { store: 'dead-letter' });
	const isCatalog = (text) => !/advisory/.test(text) && /pg_|to_regclass|svti_schema_migrations|has_table_privilege|has_sequence_privilege/.test(text);
	const query = (sql, values) => {
		const text = typeof sql === 'string' ? sql : sql.text;
		return isCatalog(text) ? catalog.query(sql, values) : fake.query(text, sql.values ?? values);
	};
	return { ...fake, query, async connect() { return { query, release() {} }; } };
}

describe('postgres dead-letter count repair', () => {
	let fake, client, store, issued;
	beforeEach(async () => {
		fake = fakePg();
		client = await withCatalog(fake);
		issued = [];
		const query = client.query;
		client.query = (sql, values) => {
			const text = (typeof sql === 'string' ? sql : sql.text).replace(/\s+/g, ' ').trim();
			issued.push(text);
			return query(sql, values);
		};
		client.connect = async () => ({ query: client.query, release() {} });
	});
	afterEach(() => store?.destroy());
	const rebuild = () => issued.filter((text) => /^(LOCK TABLE svti_dead_letter_scopes|DELETE FROM svti_dead_letter_scopes$|INSERT INTO svti_dead_letter_scopes)/.test(text));

	it('ready() leaves matching counts alone and rebuilds drifted ones', async () => {
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
		await store.ready();
		expect(rebuild()).toEqual([]);
		fake._drift();
		const restarted = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
		try {
			await restarted.ready();
			expect(rebuild()).toHaveLength(3);
		} finally { restarted.destroy(); }
	});

	it('ready() resolves under a held count lock and the next cleanup pass rebuilds', async () => {
		vi.useFakeTimers();
		fake._drift();
		const query = client.query;
		let locked = true;
		client.query = (sql, values) => {
			const text = typeof sql === 'string' ? sql : sql.text;
			if (locked && text.startsWith('LOCK TABLE svti_dead_letter_scopes')) {
				locked = false;
				return Promise.reject(Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' }));
			}
			return query(sql, values);
		};
		client.connect = async () => ({ query: client.query, release() {} });
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
		await store.ready();
		await vi.advanceTimersByTimeAsync(0);
		// The pass rebuilt inside its own transaction, after the pass lock.
		const pass = issued.findIndex((text) => text.includes('pg_try_advisory_xact_lock'));
		expect(pass).toBeGreaterThanOrEqual(0);
		expect(issued.slice(pass).filter((text) => text.startsWith('INSERT INTO svti_dead_letter_scopes'))).toHaveLength(1);
		issued.length = 0;
		await store.add(rec());
		expect(rebuild()).toEqual([]);
	});

	it('keeps a cleanup lock timeout out of the breaker', async () => {
		const query = client.query;
		let fail = true;
		client.query = (sql, values) => {
			const text = typeof sql === 'string' ? sql : sql.text;
			if (fail && text.trim().startsWith('WITH victims AS')) {
				fail = false;
				return Promise.reject(Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' }));
			}
			return query(sql, values);
		};
		client.connect = async () => ({ query: client.query, release() {} });
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, max: 1, breaker });
		await store.add(rec());
		expect(await store.add(rec())).not.toBeNull();
		expect(fail).toBe(false);
		expect(breaker.state).toBe('healthy');
		breaker.destroy();
	});
});

describe('postgres dead-letter keyed writes', () => {
	let client, store, breaker;
	beforeEach(() => {
		client = fakePg();
		breaker = createCircuitBreaker({ failureThreshold: 1 });
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, max: 1, breaker });
	});
	afterEach(() => { store.destroy(); breaker.destroy(); });

	it('returns a retained receipt even if the repeat cannot be serialized', async () => {
		const id = await store.add(rec({ key: 'held' }));
		expect((await store.get(id)).key).toBe('held');
		expect(await store.add(rec({ key: 'held', data: 1n }))).toBe(id);
		await expect(store.add(rec({ key: 'absent', data: 1n }))).rejects.toThrow(TypeError);
		expect(breaker.state).toBe('healthy');
	});

	it('preserves a thrown undefined and charges JSON null consistently when data produces no text', async () => {
		const bad = { toJSON() { throw undefined; } };
		await expect(store.add(rec({ data: bad }))).rejects.toBeUndefined();
		await expect(store.add(rec({ key: 'absent', data: bad }))).rejects.toBeUndefined();
		const holder = await store.add(rec({ key: 'held' }));
		expect(await store.add(rec({ key: 'held', data: bad }))).toBe(holder);
		for (const data of [undefined, Symbol('no JSON'), () => {}, { toJSON() {} }]) {
			const id = await store.add(rec({ data }));
			expect((await store.get(id)).data).toBeNull();
			expect(client._rows().find(row => String(row.svti_dead_letter_id) === id).data_bytes).toBe(4);
		}
		expect(breaker.state).toBe('healthy');
	});

	it.each(['pool checkout', 'unkeyed erasure lock', 'keyed fence read'])('starts no mutation after an expired %s', async wait => {
		vi.useFakeTimers();
		let now = 100000;
		setRuntimeEnv({ clock: { now: () => now, monotonic: () => now, wallEpoch: () => now } });
		const entered = Promise.withResolvers(), resume = Promise.withResolvers(), released = Promise.withResolvers();
		const writes = [];
		const query = client.query.bind(client);
		client.connect = async () => {
			if (wait === 'pool checkout') { entered.resolve(); await resume.promise; }
			return {
				async query(input, values) {
					const sql = input.text ?? input;
					if ((wait === 'unkeyed erasure lock' && sql.includes('pg_advisory_xact_lock'))
						|| (wait === 'keyed fence read' && sql.startsWith('SELECT 1 FROM svti_dead_letter_purges'))) {
						entered.resolve(); await resume.promise;
					}
					if (/^(INSERT|DELETE|UPDATE)/.test(sql.trim())) writes.push(sql);
					return query(sql, input.values ?? values);
				},
				release() { released.resolve(); }
			};
		};
		store.destroy();
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, ttlMs: 60000,
			forgetUserId: wait === 'pool checkout' ? undefined : () => 'user' });
		const pending = store.add(rec({ key: wait === 'keyed fence read' ? 'key' : null }));
		const rejected = expect(pending).rejects.toMatchObject({ name: 'TimeoutError' });
		await entered.promise;
		now += 5001;
		await vi.advanceTimersByTimeAsync(5000);
		await rejected;
		resume.resolve();
		await released.promise;
		expect(writes).toEqual([]);
	});

	it('rechecks holder liveness after the insert conflict before returning a receipt', async () => {
		client = fakePg(() => 100_000);
		store = createDeadLetter(client, { autoMigrate: false, ttlMs: 1000, cleanupInterval: 0 });
		const expired = await store.add(rec({ key: 'conflicted', failedAt: 100_000 }));
		client._rows()[0].failed_at = 99_000;
		const query = client.query.bind(client);
		client.query = (sql, values) => {
			if (sql.trim().startsWith('DELETE FROM svti_dead_letter WHERE capture_hash = $1')) return { rows: [], rowCount: 0 };
			return query(sql, values);
		};
		try {
			const replacement = await store.add(rec({ key: 'conflicted', failedAt: 100_000 }));
			expect(replacement).not.toBe(expired);
			expect(await store.get(expired)).toBeNull();
			expect((await store.get(replacement)).failedAt).toBe(100_000);
		} finally { client.query = query; }
	});

	it('retries the insert when the holder disappears before it can be read', async () => {
		const id = await store.add(rec({ key: 'changing' }));
		const query = client.query.bind(client);
		client.query = (sql, values) => {
			if (sql.startsWith('SELECT svti_dead_letter_id, capture_identity')) client._rows().splice(0);
			return query(sql, values);
		};
		const replacement = await store.add(rec({ key: 'changing' }));
		expect(replacement).not.toBe(id);
		expect((await store.get(replacement)).key).toBe('changing');
		expect(breaker.state).toBe('healthy');
	});

	it('bounds retries on a changing key without counting the contention as a database failure', async () => {
		const query = client.query.bind(client);
		let inserts = 0;
		client.query = (sql, values) => {
			if (sql.includes('ON CONFLICT (capture_hash)')) {
				inserts++;
				return { rows: [], rowCount: 0 };
			}
			return query(sql, values);
		};
		await expect(store.add(rec({ key: 'changing' }))).rejects.toThrow('3 attempts');
		expect(inserts).toBe(3);
		expect(breaker.state).toBe('healthy');
	});

	it('counts a database failure in a keyed insert against the breaker', async () => {
		const query = client.query.bind(client);
		client.query = (sql, values) => {
			if (sql.includes('ON CONFLICT (capture_hash)')) throw new Error('database unavailable');
			return query(sql, values);
		};
		await expect(store.add(rec({ key: 'absent' }))).rejects.toThrow('database unavailable');
		expect(breaker.state).toBe('broken');
	});

	it.each(['retention', 'write'])('settles a hanging %s at the write deadline', async phase => {
		vi.useFakeTimers();
		const query = client.query.bind(client);
		let reached = false;
		client.query = (sql, values) => {
			const match = phase === 'retention' ? sql.includes('SELECT scope, records,') : sql.includes('ON CONFLICT (capture_hash)');
			if (!match) return query(sql, values);
			reached = true;
			return new Promise(() => {});
		};
		const pending = store.add(rec({ key: 'bounded' }));
		const result = phase === 'retention'
			? expect(pending).resolves.toBe('1')
			: expect(pending).rejects.toMatchObject({ name: 'TimeoutError' });
		await vi.advanceTimersByTimeAsync(5000);
		expect(reached).toBe(true);
		await result;
	});
});

describe('postgres dead-letter erasure fences', () => {
	let client, store, clockMs;
	const byAuthor = record => record.data?.author;
	const fencedRecord = (over = {}) => rec({ data: { author: 'u1', private: true }, ...over });

	beforeEach(() => {
		// Fractional like the real monotonic clock (epoch + performance.now());
		// the database side reads whole milliseconds.
		clockMs = 1_000_000.375;
		setRuntimeEnv({ clock: { now: () => clockMs, monotonic: () => clockMs, wallEpoch: () => clockMs } });
		client = fakePg(() => clockMs);
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, forgetUserId: byAuthor });
	});
	afterEach(() => store.destroy());

	it('drops an old racing capture and preserves new deliveries and other tenants', async () => {
		const startedAt = monotonicNow();
		// Fractional steps make the delivery duration fractional, as it is on
		// the real clock; the start it yields is bound as a bigint.
		clockMs += 5_000.25;
		expect(await store.purgeUser('acme', 'u1')).toBe(0);
		clockMs += 5_000.25;

		expect(await store.add(fencedRecord({ topic: '@t/acme/orders', startedAt }))).toBeNull();
		const otherTenant = await store.add(fencedRecord({ topic: '@t/globex/orders', startedAt }));
		expect(otherTenant).not.toBeNull();
		const newStart = monotonicNow();
		clockMs += 1_000;
		const newDelivery = await store.add(fencedRecord({ topic: '@t/acme/orders', startedAt: newStart }));
		expect(newDelivery).not.toBeNull();
		expect((await store.list()).map(r => r.id).sort()).toEqual([otherTenant, newDelivery].sort());
	});

	it('erases records whose forgetUserId returns 42 or 42n, keeps empty/null/throwing behavior, and warns once on invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const numStore = createDeadLetter(client, {
			autoMigrate: false,
			cleanupInterval: 0,
			forgetUserId: (r) => r.data?.author === 'bigint-42' ? 42n : r.data?.author
		});
		const throwing = createDeadLetter(client, {
			autoMigrate: false,
			cleanupInterval: 0,
			forgetUserId: () => { throw new Error('boom'); }
		});
		try {
			await numStore.add(rec({ data: { author: 42 } }));
			await numStore.add(rec({ data: { author: 'bigint-42' } }));
			await numStore.add(rec({ data: { author: '42' } }));
			await numStore.add(rec({ data: { author: 99 } }));
			await numStore.add(rec({ data: { author: '' } }));
			await numStore.add(rec({ data: { author: null } }));
			expect(await numStore.purgeUser(null, '42')).toBe(3);
			expect(await numStore.count()).toBe(3);

			await numStore.add(rec({ data: { author: { secret: 'PG_DLQ_UNIT_SECRET' } } }));
			await numStore.add(rec({ data: { author: true } }));
			await throwing.add(rec({ data: { author: 42 } }));
			const invalid = warn.mock.calls
				.map(([line]) => line)
				.filter((line) => typeof line === 'string' && line.includes('erasure.forget-user-id.invalid'));
			expect(invalid).toHaveLength(1);
			expect(invalid[0]).not.toContain('PG_DLQ_UNIT_SECRET');
			expect(invalid[0]).toContain('postgres dead-letter');
		} finally {
			warn.mockRestore();
			numStore.destroy();
			throwing.destroy();
		}
	});

	it('checks the fence before refusing an unserializable unkeyed capture', async () => {
		const startedAt = monotonicNow();
		clockMs += 1000;
		await store.purgeUser(null, 'u1');
		clockMs += 1000;
		const payload = { data: { author: 'u1', n: 1n } };
		expect(await store.add(fencedRecord({ ...payload, startedAt }))).toBeNull();
		await expect(store.add(fencedRecord(payload))).rejects.toThrow(TypeError);
	});

	it('writes the tombstone and deletes records in one locked transaction', async () => {
		await store.add(fencedRecord({ topic: '@t/acme/orders' }));
		const statements = [];
		const query = client.query.bind(client);
		client.query = async (sql, values) => {
			statements.push(sql.replace(/\s+/g, ' ').trim());
			return query(sql, values);
		};

		expect(await store.purgeUser('acme', 'u1')).toBe(1);
		expect(await store.count()).toBe(0);
		const begin = statements.indexOf('BEGIN ISOLATION LEVEL READ COMMITTED');
		const lock = statements.findIndex(s => s.includes('pg_advisory_xact_lock'));
		const tombstone = statements.findIndex(s => s.startsWith('INSERT INTO svti_dead_letter_purges'));
		const erase = statements.findIndex(s => s.startsWith('DELETE FROM svti_dead_letter WHERE user_id'));
		const commit = statements.indexOf('COMMIT');
		expect(begin).toBe(0);
		expect(lock).toBeGreaterThan(begin);
		expect(tombstone).toBeGreaterThan(lock);
		expect(erase).toBeGreaterThan(tombstone);
		expect(commit).toBeGreaterThan(erase);
		// Stamped with the clock the lock statement read after the lock.
		expect(client._purges()).toEqual([{ scope: 'acme', user_id: 'u1', purged_at: Math.floor(clockMs) }]);
	});

	it('serializes mixed-case capture and purge on one physical lock identity', async () => {
		let resumeCapture, markEntered;
		const entered = new Promise(resolve => { markEntered = resolve; });
		const chains = new Map();
		const coordination = {
			identities: [],
			pauseCapture: true,
			captureGate: new Promise(resolve => { resumeCapture = resolve; }),
			captureEntered: markEntered,
			async acquire(key) {
				const previous = chains.get(key) ?? Promise.resolve();
				let release;
				const current = new Promise(resolve => { release = resolve; });
				chains.set(key, previous.then(() => current));
				await previous;
				return release;
			}
		};
		const upper = createDeadLetter(aliasedPg(client, 'Case_DLQ', coordination), {
			table: 'Case_DLQ', autoMigrate: false, cleanupInterval: 0, forgetUserId: byAuthor
		});
		const lower = createDeadLetter(aliasedPg(client, 'case_dlq', coordination), {
			table: 'case_dlq', autoMigrate: false, cleanupInterval: 0, forgetUserId: byAuthor
		});
		try {
			const capturing = upper.add(fencedRecord({ startedAt: monotonicNow() }));
			await entered;
			let purgeSettled = false;
			const purging = lower.purgeUser(null, 'u1');
			purging.then(() => { purgeSettled = true; }, () => { purgeSettled = true; });
			await expect.poll(() => coordination.identities.length).toBe(2);
			expect(new Set(coordination.identities)).toEqual(new Set(['case_dlq_purges']));
			expect(purgeSettled).toBe(false);
			resumeCapture();
			const capturedId = await capturing;
			expect(capturedId).toBe('1');
			expect(await purging).toBe(1);
			expect(await upper.count()).toBe(0);
		} finally {
			resumeCapture();
			upper.destroy();
			lower.destroy();
		}
	});

	it('folds mixed-case table names to lowercase so add/get/list/page/keyedAdd return real ids instead of "undefined"', async () => {
		const mixedPg = aliasedPg(client, 'Case_DLQ', { identities: ['case-ns'], pauseCapture: false });
		const mixed = createDeadLetter(mixedPg, {
			table: 'Case_DLQ', autoMigrate: false, cleanupInterval: 0
		});
		try {
			const id = await mixed.add(rec({ topic: 'orders', event: 'created' }));
			expect(id).toBe('1');
			expect(id).not.toBe('undefined');
			const fetched = await mixed.get(id);
			expect(fetched).toMatchObject({ id: '1', topic: 'orders', event: 'created' });
			const listed = await mixed.list();
			expect(listed).toHaveLength(1);
			expect(listed[0].id).toBe('1');
			const paged = await mixed.page({ limit: 10 });
			expect(paged.records).toHaveLength(1);
			expect(paged.records[0]).toMatchObject({ id: '1', topic: 'orders', event: 'created' });
			const keyed1 = await mixed.add(rec({ topic: 'orders', event: 'created', key: 'k1' }));
			const keyed2 = await mixed.add(rec({ topic: 'orders', event: 'created', key: 'k1' }));
			expect(keyed1).not.toBe('undefined');
			expect(keyed2).toBe(keyed1);
		} finally {
			mixed.destroy();
		}
	});

	// The start is computed from the database clock read after the lock and
	// the monotonic time after that reply, so statement latency can only move
	// it earlier. A start computed before the INSERT was sent, against the
	// INSERT's arrival time, lands one round trip late and misses this purge.
	it('fences a purge made at the delivery start despite statement latency', async () => {
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'u1');
		const query = client.query.bind(client);
		client.query = async (sql, values) => {
			clockMs += 50;
			const result = await query(sql, values);
			clockMs += 50;
			return result;
		};
		expect(await store.add(fencedRecord({ startedAt }))).toBeNull();
		expect(client._rows()).toHaveLength(0);
	});

	// The fence and record reads follow the lock wait; a repeatable-read
	// snapshot taken before the wait would miss rows committed during it.
	it('pins read committed for fenced captures and purges', async () => {
		// The BEGIN of each transaction that takes the erasure lock (the
		// retention pass after a capture has its own plain BEGIN).
		const begins = [];
		let lastBegin;
		const query = client.query.bind(client);
		client.query = async (sql, values) => {
			const text = typeof sql === 'string' ? sql : sql.text;
			if (text.startsWith('BEGIN')) lastBegin = text;
			if (text.includes('pg_advisory_xact_lock(hashtextextended')) begins.push(lastBegin);
			return query(sql, values);
		};
		expect(await store.add(fencedRecord({ topic: '@t/acme/orders', startedAt: monotonicNow() }))).not.toBeNull();
		expect(await store.purgeUser('acme', 'u1')).toBe(1);
		expect(begins).toEqual(['BEGIN ISOLATION LEVEL READ COMMITTED', 'BEGIN ISOLATION LEVEL READ COMMITTED']);
	});

	it('pins read committed for every statement that changes the scope counts', async () => {
		// Unfenced captures, remove, clear and the retention pass all write
		// rows whose triggers update shared per-scope count rows.
		store.destroy();
		store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, max: 1 });
		const begins = [];
		const writes = [];
		let open = false;
		const query = client.query.bind(client);
		client.query = async (sql, values) => {
			const text = (typeof sql === 'string' ? sql : sql.text).replace(/\s+/g, ' ').trim();
			if (text.startsWith('BEGIN')) { begins.push(text); open = true; }
			if (text === 'COMMIT' || text === 'ROLLBACK') open = false;
			if (/^(INSERT INTO svti_dead_letter |DELETE FROM svti_dead_letter|WITH (victims|expired) AS)/.test(text)) writes.push(open);
			return query(sql, values);
		};
		const first = await store.add(rec({ topic: '@t/acme/orders' }));
		await store.add(rec({ topic: '@t/acme/orders' }));
		await store.remove(first);
		await store.clear();
		// Two captures, one eviction, remove and clear, none in autocommit.
		expect(writes).toEqual([true, true, true, true, true]);
		expect(new Set(begins)).toEqual(new Set(['BEGIN ISOLATION LEVEL READ COMMITTED']));
	});

	it('binds an integer start for a delivery that claims an absurdly early start', async () => {
		expect(await store.add(fencedRecord({ startedAt: -1e22 }))).not.toBeNull();
	});

	it('keeps an untraced post-purge capture and refuses an unscopable tenant', async () => {
		await store.purgeUser(null, 'u1');
		clockMs += 1;
		expect(await store.add(fencedRecord())).not.toBeNull();
		await expect(store.purgeUser('acme.com', 'u1')).resolves.toBe(0);
		await expect(store.purgeUser('acme:eu', 'u1')).resolves.toBe(0);
		for (const bad of ['', undefined, 7, 'bad/tenant', 'bad~tenant', 'a b', 'x'.repeat(65)]) {
			await expect(store.purgeUser(bad, 'u1')).rejects.toThrow(TypeError);
		}
	});

	it('expires and prunes tombstones after ten minutes with bounded write-time cleanup', async () => {
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'u1');
		expect(client._purges()).toHaveLength(1);
		clockMs += 10 * 60 * 1000;
		expect(await store.add(fencedRecord({ startedAt }))).toBeNull();
		clockMs += 1;
		expect(await store.add(fencedRecord({ startedAt }))).not.toBeNull();
		expect(client._purges()).toHaveLength(0);
	});
});


it('keeps dead-letter topics private when a registry omits the mapper', async () => {
	const metrics = createMetrics();
	const store = createDeadLetter(fakePg(), { autoMigrate: false, cleanupInterval: 0, metrics: { ...metrics, mapTopic: undefined } });
	await store.add({ webhookId: 'webhook', topic: 'alice@example.com', event: 'event', data: {}, attempts: 1, error: 'offline', failedAt: 1 });
	expect(metrics.serialize()).toContain('dead_letter_added_total{topic="all"} 1');
	expect(metrics.serialize()).not.toContain('alice@example.com');
});

describe('postgres dead-letter traceContext persistence', () => {
	const valid = {
		traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
		tracestate: 'vendor=value,other=2'
	};
	const other = {
		traceparent: '00-11111111111111111111111111111111-2222222222222222-01'
	};

	it('persists and returns validated traceContext via get(), list() and page(), and null for legacy/absent rows', async () => {
		const client = fakePg();
		const store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
		const withBoth = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 1 }, attempts: 1, error: 'err', failedAt: 10, traceContext: valid });
		const withParentOnly = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 2 }, attempts: 1, error: 'err', failedAt: 20, traceContext: other });
		const without = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 3 }, attempts: 1, error: 'err', failedAt: 30 });
		const invalid = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 4 }, attempts: 1, error: 'err', failedAt: 40, traceContext: { traceparent: 'not-valid', tracestate: 'x=1' } });
		const oversizedState = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 5 }, attempts: 1, error: 'err', failedAt: 50, traceContext: { traceparent: valid.traceparent, tracestate: 'a=' + 'x'.repeat(600) } });

		// Legacy row without traceparent/tracestate columns populated.
		client._rows().push({ svti_dead_letter_id: 99, webhook_id: 'w1', topic: 'orders', event: 'legacy', data: '{"n":99}', attempts: 1, error: 'err', failed_at: 5, user_id: null, scope: '~', data_bytes: 8 });

		expect((await store.get(withBoth)).traceContext).toEqual(valid);
		expect((await store.get(withParentOnly)).traceContext).toEqual(other);
		expect((await store.get(without)).traceContext).toBeNull();
		expect((await store.get(invalid)).traceContext).toBeNull();
		expect((await store.get(oversizedState)).traceContext).toEqual({ traceparent: valid.traceparent });
		expect((await store.get('99')).traceContext).toBeNull();

		const listed = new Map((await store.list({ limit: 10 })).map(r => [r.id, r.traceContext]));
		expect(listed.get(withBoth)).toEqual(valid);
		expect(listed.get(withParentOnly)).toEqual(other);
		expect(listed.get(without)).toBeNull();
		expect(listed.get('99')).toBeNull();

		const paged = new Map((await store.page({ limit: 10 })).records.map(r => [r.id, r.traceContext]));
		expect(paged.get(withBoth)).toEqual(valid);
		expect(paged.get(withParentOnly)).toEqual(other);
		expect(paged.get(without)).toBeNull();
		expect(paged.get('99')).toBeNull();
	});

	it('excludes traceContext from keyed capture receipt identity', async () => {
		const client = fakePg();
		const store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0 });
		const first = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 1 }, attempts: 1, error: 'err', failedAt: 10, key: 'k1', traceContext: valid });
		const repeat = await store.add({ webhookId: 'w1', topic: 'orders', event: 'created', data: { n: 1 }, attempts: 2, error: 'err', failedAt: 20, key: 'k1', traceContext: other });
		expect(repeat).toBe(first);
		expect((await store.get(first)).traceContext).toEqual(valid);
	});
});
