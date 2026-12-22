// A focused in-memory Postgres double for exactly the queries the dead-letter
// store issues (autoMigrate:false skips DDL). It mirrors PG semantics for those
// queries (INSERT RETURNING id with the failed_at clamp, id-ordered eviction,
// db-clock TTL cutoff, count/group, jsonb round trip) so the store's
// orchestration + result mapping is verified in the default suite; real-PG
// fidelity is the job of an integration test. `nowFn` is the database clock
// (`extract(epoch from now()) * 1000`), controllable per test.
export function fakeDeadLetterPg(nowFn = () => Date.now()) {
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
				const sharedPairs = s.endsWith("AND scope <> '@s' OR (scope = '@s' AND left(topic, 3) = '@s/' AND user_id = $3)");
				rows = rows.filter(r => sharedPairs && r.scope === '@s' ? r.user_id !== values[2]
					: r.user_id !== values[0] || r.topic.startsWith(values[1]) !== scopedEq);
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
