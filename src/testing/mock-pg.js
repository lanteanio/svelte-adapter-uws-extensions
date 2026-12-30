import { wallEpoch, randomUuid, microtask, setTimer } from '../shared/runtime.js';
import { mockPgSchema } from './_mock-pg-schema.js';
import { createPgFaultController, isPgBeginSql, isPgCommitSql, isPgRollbackSql, isPgRollbackToSavepointSql } from './_store-faults.js';

// Check decoded strings and property names independently of how the stores
// escape them. Reject the whole replay write before advancing its counters.
function parseJsonb(text) {
	if (typeof text !== 'string') return text;
	if (!text.includes('\\u')) return JSON.parse(text);
	function check(value) {
		const code = value.includes('\0') ? '22P05' : !value.isWellFormed() ? '22P02' : null;
		if (code) {
			const error = new Error('unsupported Unicode escape sequence');
			error.code = code;
			error.severity = 'ERROR';
			throw error;
		}
	}
	return JSON.parse(text, (key, value) => {
		check(key);
		if (typeof value === 'string') check(value);
		return value;
	});
}

/**
 * In-memory mock that implements the PgClient interface.
 * Parses SQL enough to simulate:
 *   - the svti_replay table + svti_replay_seq counter
 *   - the svti_idempotency key/value/expires_at table
 *   - the svti_tasks task-runner state machine
 *   - the svti_jobs queue (FOR UPDATE SKIP LOCKED claim)
 *   - pg_try_advisory_lock / pg_advisory_unlock session locks
 *   - LISTEN / NOTIFY delivery via dedicated clients
 *
 * SQL is dispatched by shape, not by table name, so custom table names
 * passed via options work as long as the column shape is recognisable.
 * Markers:
 *   - replay:        `topic`, `seq`
 *   - idempotency:   `expires_at` (without prefix), `WHERE svti_idempotency_key = $1`
 *   - tasks:         `fence_expires_at`, `svti_tasks_id`, `gen_random_uuid()`
 *
 * The clock and ids follow the injectable runtime seam (now / randomUuid),
 * so a seeded harness that swaps in a virtual clock and a seeded RNG makes
 * every TTL window, fence id, and created_at timestamp the double produces
 * reproducible. Row locks (advisory + SKIP LOCKED) and NOTIFY/LISTEN
 * delivery let the double surface concurrency behaviour - double-claim
 * races and cross-connection lock contention - that the previous naive
 * slice-based stub silently hid.
 */
export function mockPgClient(options = {}) {
	const schemaQuery = mockPgSchema();
	// Optional seeded fault engine for cross-instance LISTEN/NOTIFY delivery (a
	// simulation harness passes one). When set, each notification delivery to a
	// listener is drawn independently and deferred on the seam timer
	// (drop / delay / reorder / duplicate / corrupt). Absent (the default, and
	// every native / integration caller) => delivery stays the ordered microtask
	// flush, so existing behaviour is unchanged. Same `plan(payload)` shape as the
	// adapter's createFaultEngine.
	const notifyFaultEngine = (options.faultEngine && typeof options.faultEngine.plan === 'function')
		? options.faultEngine
		: null;
	const faultController = createPgFaultController(options.queryFaults, options.faultRng);
	/** @type {Array<{svti_replay_id: number, topic: string, seq: number, event: string, data: any, created_at: Date}>} */
	let rows = [];
	let nextId = 1;
	let tableCreated = false;

	/**
	 * table -> Set(column names). Populated from CREATE TABLE column lists and
	 * ALTER TABLE ... ADD COLUMN so the double can answer the
	 * information_schema.columns lookup that pg-migrate's drift guard now runs
	 * on every ensureTable (real Postgres answers it; the mock must too, or the
	 * guard reports every table as missing all its columns).
	 * @type {Map<string, Set<string>>}
	 */
	const tableColumns = new Map();

	/** Extract the table name and top-level column names from a CREATE TABLE DDL. */
	function parseCreateTable(ddl) {
		const open = ddl.indexOf('(');
		const close = ddl.lastIndexOf(')');
		const nameMatch = ddl.slice(0, open < 0 ? undefined : open)
			.match(/CREATE TABLE(?:\s+IF NOT EXISTS)?\s+([a-zA-Z_][a-zA-Z0-9_]*)/i);
		const table = nameMatch ? nameMatch[1] : null;
		const columns = [];
		if (open >= 0 && close > open) {
			const body = ddl.slice(open + 1, close);
			let depth = 0, cur = '';
			const parts = [];
			for (const ch of body) {
				if (ch === '(') depth++;
				else if (ch === ')') depth--;
				if (ch === ',' && depth === 0) { parts.push(cur); cur = ''; } else cur += ch;
			}
			if (cur.trim()) parts.push(cur);
			const constraintKw = /^(PRIMARY|UNIQUE|CONSTRAINT|CHECK|FOREIGN|EXCLUDE)\b/i;
			for (const part of parts) {
				const t = part.trim();
				if (!t || constraintKw.test(t)) continue;
				const im = t.match(/^([a-zA-Z_][a-zA-Z0-9_]*)/);
				if (im) columns.push(im[1]);
			}
		}
		return { table, columns };
	}

	function recordColumns(table, columns) {
		if (!table) return;
		let set = tableColumns.get(table);
		if (!set) { set = new Set(); tableColumns.set(table, set); }
		for (const c of columns) set.add(c);
	}

	/** @type {Map<string, number>} topic -> seq */
	const seqCounters = new Map();

	/**
	 * topic -> epoch. Lives on the same logical row as seqCounters (the
	 * svti_replay_seq row), mirroring the durable `epoch` column. A
	 * never-published topic has no entry and reads 0; a new topic row and
	 * every clearTopic take the random epoch the statement carries (clearTopic
	 * moves to the next value when the draw equals the stored epoch).
	 * @type {Map<string, number>}
	 */
	const epochCounters = new Map();
	const vacantUntil = new Map();
	const callerFloors = new Map();
	function replayRefusal(code, current) {
		return Object.assign(new Error('replay sequence refusal'), { code, detail: String(current) });
	}
	/** topic -> last publish (ms), the `last_used_at` column. @type {Map<string, number>} */
	const lastUsedAt = new Map();
	/** Topic rows newest first by last use, ties by topic descending. */
	function replayTopicsByUse() {
		return [...seqCounters.keys()].filter(t => !vacantUntil.has(t)).sort((a, b) =>
			(lastUsedAt.get(b) ?? 0) - (lastUsedAt.get(a) ?? 0) || (a < b ? 1 : a > b ? -1 : 0));
	}
	/** Drop topics past the cap or idle: the events go, the number and epoch stay for a day. */
	function dropReplayTopics(topics) {
		for (const topic of topics) {
			vacantUntil.set(topic, now() + 86_400_000);
			if (callerFloors.has(topic)) callerFloors.set(topic, seqCounters.get(topic));
		}
		rows = rows.filter((r) => !topics.includes(r.topic));
	}
	/** A dropped topic's day is over, or a vacant epoch expired a day ago and no cleanup removed it. */
	const replayForgotten = (topic) => vacantUntil.get(topic) <= now() - (seqCounters.get(topic) > 0 ? 0 : 86_400_000);
	/** The number of a topic, 0 once the record of a dropped one has expired. */
	const replaySeq = (topic) => replayForgotten(topic) ? 0 : seqCounters.get(topic) ?? 0;
	/** Delete topic rows and their events. */
	function deleteReplayTopics(topics) {
		const gone = new Set(topics);
		for (const topic of gone) {
			seqCounters.delete(topic);
			epochCounters.delete(topic);
			vacantUntil.delete(topic);
			callerFloors.delete(topic);
			lastUsedAt.delete(topic);
		}
		rows = rows.filter((r) => !gone.has(r.topic));
	}

	/** @type {Map<string, {status: string, result: any, expires_at: number}>} */
	const idemRows = new Map();

	/** @type {Map<string, {id: string, name: string, input: any, idempotency_key: string|null, request_id: string|null, traceparent: string|null, tracestate: string|null, status: string, result: any, error: any, fence: string, fence_expires_at: number, attempts: number, created_at: number, updated_at: number, _ins: number}>} */
	const taskRows = new Map();
	// Monotonic insertion counter. A virtual clock can stamp several rows with
	// the same created_at, so created_at alone is not a total order; `_ins`
	// breaks ties deterministically in insertion order (the durable analogue is
	// the BIGSERIAL primary key Postgres assigns each INSERT).
	let taskInsSeq = 1;
	/**
	 * Durable task receipts by scope. Times are epoch milliseconds.
	 * @type {Map<string, {id: string, input: string, identity_version: number|null, tenant_id: string|null, user_id: string|null, created_at: number, dedup_expires_at: number}>}
	 */
	const receiptRows = new Map();
	function liveRun(receipt, ts) {
		const row = receipt && taskRows.get(receipt.id);
		if (row?.status === 'running') return row;
		if (row?.status === 'committed' && receipt.dedup_expires_at !== 0 &&
			receipt.dedup_expires_at + Math.max(0, row.updated_at - receipt.created_at) > ts) return row;
	}

	/** @type {Map<number, {id: number, queue: string, payload: any, request_id: string|null, traceparent: string|null, tracestate: string|null, claimed_at: number|null, claimed_until: number|null, attempts: number, created_at: Date}>} */
	const jobRows = new Map();
	const samplerLeases = new Map();
	let jobNextId = 1;

	/** @type {Map<string, {topic: string, fire_at: string, meta: any, tenant: string|null, generation: string}>} */
	const alarmRows = new Map();
	/** @type {Map<string, {reserved: bigint, committed: bigint}>} */
	const alarmGenerations = new Map();

	// ----- Advisory locks (session-scoped, like Postgres pg_advisory_lock).
	//
	// Keyed by lock id; the value is the holder's connection identity so a
	// SECOND connection that asks for an already-held lock is refused. Locks
	// taken on the shared client (connId 0) and on dedicated clients
	// (createClient(), connId >= 1) live in the same map, so contention is
	// queryable across claimers exactly as it is in real Postgres. A
	// connection's end() releases every lock it still holds.
	/** @type {Map<number, number>} lockId -> holderConnId */
	const advisoryLocks = new Map();
	const transactionLocks = new Map();
	let nextConnId = 1;

	// ----- Row-lock model for FOR UPDATE SKIP LOCKED.
	//
	// A claim CTE that locks a row marks it here under the claiming
	// connection's identity. A concurrent claimer SKIPS any row another
	// connection currently holds (SKIP LOCKED), so two claimers never return
	// the same row. The lock is released when the holding connection commits,
	// rolls back, or releases - the shared autocommit client releases its
	// locks at the end of each query() call (every statement is its own
	// transaction), while a pinned pool connection holds them across the
	// BEGIN..COMMIT window. Keyed `"<kind>:<rowKey>"` so task rows and job
	// rows never collide.
	/** @type {Map<string, number>} lockKey -> holderConnId */
	const rowLocks = new Map();

	// ----- LISTEN / NOTIFY.
	//
	// Each LISTEN registers the issuing dedicated client on a channel. NOTIFY
	// enqueues the payload to every currently-registered listener and flushes
	// it on a microtask, so delivery is asynchronous (as the pg driver's
	// 'notification' event is) but ordered FIFO per channel. The shape mirrors
	// notify.js's dedicated-client bridge: createClient() returns an object
	// with on('notification', fn) / query('LISTEN ...') / connect() / end().
	/** @type {Map<string, Set<object>>} channel -> set of dedicated clients listening */
	const channelListeners = new Map();

	function deliverNotification(channel, payload) {
		const listeners = channelListeners.get(channel);
		if (!listeners || listeners.size === 0) return;
		// Snapshot so a listener that UNLISTENs during delivery does not
		// mutate the set we are iterating. Per-channel FIFO is preserved
		// because each NOTIFY schedules its own flush in call order.
		const snapshot = [...listeners];
		// The notify bridge confirms each new session with a probe on a private
		// svti_notify_probe_* channel. Relay faults model application traffic,
		// and this double is a direct server whose sessions stay attached, so the
		// probe is delivered without drawing on the fault engine.
		if (notifyFaultEngine && !channel.startsWith('svti_notify_probe_')) {
			// Fault-gated delivery: each listener's notification is drawn
			// independently and deferred on the seam timer (refed so a delayed /
			// reordered notify still lands before the run quiesces). A byte-flipped
			// payload reaches the listener as-is and then either fails the notify
			// bridge's JSON.parse, is dropped by its envelope/validator gate, or
			// parses to a valid-but-mutated envelope that is delivered.
			for (const conn of snapshot) {
				const plan = notifyFaultEngine.plan(payload);
				for (const d of plan) {
					const p = d.payload;
					setTimer(() => {
						if (!channelListeners.get(channel)?.has(conn)) return;
						conn._emit('notification', { channel, payload: p, processId: 0 });
					}, d.delayMs);
				}
			}
			return;
		}
		// Schedule via the runtime seam so a virtual timer wheel can drive
		// delivery deterministically; under the native default this is a plain
		// microtask, matching the pg driver's async 'notification' dispatch.
		microtask(() => {
			for (const conn of snapshot) {
				if (!channelListeners.get(channel)?.has(conn)) continue;
				conn._emit('notification', { channel, payload, processId: 0 });
			}
		});
	}

	// The double's clock. Reads the exact wall-clock epoch through the runtime
	// seam, so it has the same millisecond precision Postgres `now()` /
	// CURRENT_TIMESTAMP carry (the 1Hz-cached `now()` helper would quantize TTL
	// windows and created_at ordering to whole seconds), while a seeded harness
	// that installs a virtual clock via setRuntimeEnv still drives every TTL,
	// fence expiry, and timestamp this double produces.
	function now() {
		return wallEpoch();
	}

	function pendingRows() {
		return [...taskRows.values()].filter(row => row.status === 'pending');
	}

	function pendingBytes(row) {
		return row.pending_input_bytes ?? Buffer.byteLength(JSON.stringify(row.input ?? null));
	}

	function capacityRefusal(values) {
		const [, , , version, tenant, user] = values;
		const bytes = values[13];
		const [globalLimit, tenantLimit, userLimit, byteLimit] = values.slice(-4);
		const pending = pendingRows();
		const tenantRows = pending.filter(row => version === 1 ? row.identity_version === 1 && row.tenant_id === tenant : row.identity_version !== 1);
		if (globalLimit != null && pending.length >= globalLimit) return 'maxPending';
		if (tenantLimit != null && tenantRows.length >= tenantLimit) return 'maxPendingPerTenant';
		if (userLimit != null && version === 1 && user != null && tenantRows.filter(row => row.user_id === user).length >= userLimit) return 'maxPendingPerUser';
		if (byteLimit != null && pending.reduce((total,row) => total + pendingBytes(row), bytes) > byteLimit) return 'maxPendingBytes';
		return null;
	}

	function idemNow() {
		return now();
	}

	/**
	 * Run the SQL dispatch for one statement. `connId` is the identity of the
	 * connection issuing the statement (0 = the shared autocommit client,
	 * >= 1 = a pinned pool connection or a dedicated LISTEN client). `inTx`
	 * is true while a pinned connection is between BEGIN and COMMIT/ROLLBACK,
	 * which is what keeps its row locks held across the transaction window.
	 */
	function runQuery(textOrObj, values, connId, conn, txState) {
		if (typeof textOrObj === 'object' && textOrObj !== null) {
			values = textOrObj.values || [];
			textOrObj = textOrObj.text;
		}
		if (!values) values = [];
		let sql = textOrObj.trim().replace(/\s+/g, ' ');
		const isBegin = isPgBeginSql(sql);
		const isCommit = isPgCommitSql(sql);
		const isRollback = isPgRollbackSql(sql);
		const isRollbackSavepoint = isPgRollbackToSavepointSql(sql);
		if (txState?.aborted && !isRollback && !isRollbackSavepoint && !isCommit) {
			const abortedErr = new Error('current transaction is aborted, commands ignored until end of transaction block');
			abortedErr.code = '25P02';
			abortedErr.severity = 'ERROR';
			throw abortedErr;
		}
		const fault = txState?.aborted ? null : faultController.check(sql, values, { connId, inTx: Boolean(txState?.inTx) });
		if (fault) {
			if (fault.isDisconnect) {
				releaseConn(connId);
				if (txState) { txState.inTx = false; txState.aborted = false; }
				if (conn) {
					conn._markClosed?.();
					for (const set of channelListeners.values()) set.delete(conn);
				}
			} else if ((fault.kind === '40001' || fault.kind === '40P01') && txState?.inTx) {
				if (isCommit) {
					txState.inTx = false;
					txState.aborted = false;
					releaseRowLocks(connId);
					for (const [key, owner] of transactionLocks) if (owner === connId) transactionLocks.delete(key);
				} else {
					txState.aborted = true;
				}
			}
			throw fault.error;
		}
		const leaseWrite = /^INSERT INTO (\w+_sampler) AS lease /.exec(sql);
		if (leaseWrite) {
			const [owner, ttl] = values;
			const old = samplerLeases.get(leaseWrite[1]);
			if (old && old.owner !== owner && old.expires > now()) return { rows: [], rowCount: 0 };
			samplerLeases.set(leaseWrite[1], { owner, expires: now() + ttl });
			return { rows: [{ slot: 1 }], rowCount: 1 };
		}
		const leaseDelete = /^DELETE FROM (\w+_sampler) WHERE slot = 1 AND owner/.exec(sql);
		if (leaseDelete) {
			const held = samplerLeases.get(leaseDelete[1])?.owner === values[0];
			if (held) samplerLeases.delete(leaseDelete[1]);
			return { rows: [], rowCount: Number(held) };
		}
		// A replay read that also stamps its topic's last use: apply the stamp
		// (only to a row not used within the interval) and dispatch the read.
		const stamp = /^WITH stamp AS \( UPDATE \w+ SET last_used_at = now\(\) WHERE topic = \$1 AND vacant_until IS NULL AND last_used_at < now\(\) - interval '1 millisecond' \* (\d+) RETURNING 1 \) /.exec(sql);
		if (stamp) {
			const topic = values?.[0];
			if (seqCounters.has(topic) && (lastUsedAt.get(topic) ?? 0) < now() - Number(stamp[1])) lastUsedAt.set(topic, now());
			sql = sql.slice(stamp[0].length);
		}
		const schemaResult = schemaQuery(sql, values, connId);
		if (schemaResult) return schemaResult;

		// Transaction-control statements. On the shared autocommit client these
		// are no-ops (the mock does not model atomicity; the integration tier
		// asserts that). On a pinned pool connection they open / close the
		// row-lock window: locks a claim CTE takes inside BEGIN..COMMIT stay
		// held until COMMIT or ROLLBACK, so a concurrent claimer skips them.
		if (isBegin) {
			if (txState) { txState.inTx = true; txState.aborted = false; }
			return { rows: [], rowCount: 0 };
		}
		if (isRollbackSavepoint) {
			if (txState) txState.aborted = false;
			return { rows: [], rowCount: 0 };
		}
		if (isCommit || isRollback) {
			if (txState) {
				if (isCommit && !txState.aborted) txState.reserveRun?.();
				txState.reserveRun = null;
				txState.inTx = false;
				txState.aborted = false;
				releaseRowLocks(connId);
				for (const [key, owner] of transactionLocks) if (owner === connId) transactionLocks.delete(key);
			}
			return { rows: [], rowCount: 0 };
		}

		if (sql.includes('set_config(')) return { rows: [], rowCount: 1 };
		// The task erasure's identity lock. Blocking is not modelled: the mock
		// runs one statement at a time, so no insert is ever in flight.
		if (sql.startsWith('SELECT pg_advisory_xact_lock_shared(')) return { rows: [{}], rowCount: 1 };
		if (sql.startsWith('SELECT pg_advisory_xact_lock(')) return { rows: [{ pg_advisory_xact_lock: '' }], rowCount: 1 };
		if (sql.includes('pg_try_advisory_xact_lock')) {
			const key = values[0], owner = transactionLocks.get(key);
			const acquired = owner === undefined || owner === connId;
			if (acquired && txState?.inTx) transactionLocks.set(key, connId);
			return { rows: [{ acquired }], rowCount: 1 };
		}
		// Admission either returns the existing live receipt or checks capacity
		// and adds the pending row with its optional receipt.
		if (sql.startsWith('SELECT * FROM ') && sql.includes('_admit(')) {
			const ts = Math.floor(now());
			const existing = receiptRows.get(values[0]);
			if (existing && existing.dedup_expires_at > ts) {
				const matched = existing.input === values[2] && existing.identity_version === values[3]
					&& existing.tenant_id === values[4] && existing.user_id === values[5];
				return { rows: [{ id: existing.id, expires: String(existing.dedup_expires_at), matched }], rowCount: 1 };
			}
			const refused = capacityRefusal(values);
			if (refused) return { rows: [{ refused }], rowCount: 1 };
			const input = parseJsonb(values[12] ?? values[2]);
			const receipt = {
				id: values[1], input: values[2], identity_version: values[3] ?? null, tenant_id: values[4] ?? null,
				user_id: values[5] ?? null, created_at: ts, dedup_expires_at: ts + Number(values[6])
			};
			if (values[0] !== null) receiptRows.set(values[0], receipt);
			taskRows.set(values[1], {
				id: values[1], name: values[7], input, pending_input_bytes: values[13], idempotency_key: values[8],
				request_id: values[9] ?? null, traceparent: values[10] ?? null, tracestate: values[11] ?? null,
				user_id: values[5] ?? null, identity_version: values[3] ?? null, tenant_id: values[4] ?? null,
				status: 'pending', result: null, error: null, fence: randomUuid(), fence_expires_at: ts, attempts: 0, fence_seq: 0,
				created_at: ts, updated_at: ts, _ins: taskInsSeq++
			});
			return { rows: [{ id: receipt.id, expires: String(receipt.dedup_expires_at) }], rowCount: 1 };
		}
		if (sql.startsWith('SELECT svti_tasks_id AS id, input,') && sql.includes('dedup_expires_at') && sql.includes('WHERE scope = $1')) {
			const row = receiptRows.get(values[0]);
			if (!row) return { rows: [], rowCount: 0 };
			return {
				rows: [{
					id: row.id, input: row.input, identity_version: row.identity_version, tenant_id: row.tenant_id, user_id: row.user_id,
					expires: String(row.dedup_expires_at), live: row.dedup_expires_at > Math.floor(now())
				}],
				rowCount: 1
			};
		}
		if (sql.startsWith('WITH expired AS') && sql.includes('dedup_expires_at')) {
			const ts = Math.floor(now()), limit = Number(values[0]);
			let count = 0;
			for (const [scope, row] of [...receiptRows].sort((a, b) => a[1].dedup_expires_at - b[1].dedup_expires_at)) {
				if (count >= limit || row.dedup_expires_at > ts) break;
				if (!scope.startsWith('[') && liveRun(row, ts)) continue;
				receiptRows.delete(scope); count++;
			}
			return { rows: [], rowCount: count };
		}
		if (sql.startsWith('WITH expired AS')) {
			let count = 0;
			if (sql.includes('svti_tasks_id')) {
				const cutoff = now() - Number(values[0]) * 1000, limit = Number(values[1]);
				for (const [key, row] of [...taskRows].sort((a, b) => a[1].updated_at - b[1].updated_at)) {
					if (count >= limit) break;
					if (['committed', 'failed'].includes(row.status) && row.updated_at < cutoff && !isRowLockedByOther('task', key, connId)) {
						taskRows.delete(key); count++;
					}
				}
			} else if (sql.includes('svti_idempotency_key')) {
				for (const [key, row] of [...idemRows].sort((a, b) => a[1].expires_at - b[1].expires_at)) {
					if (count >= Number(values[0])) break;
					if (row.expires_at < idemNow()) { idemRows.delete(key); count++; }
				}
			} else {
				const ttl = sql.includes('created_at <');
				const limit = Number(values[ttl ? 1 : 2]);
				const cutoff = ttl ? now() - Number(values[0]) * 1000 : Number(values[1]);
				const eligible = rows.filter(row => ttl ? row.created_at.getTime() < cutoff : row.topic === values[0] && row.seq <= cutoff)
					.sort((a, b) => ttl ? a.created_at - b.created_at : a.seq - b.seq).slice(0, limit);
				const selected = new Set(eligible);
				rows = rows.filter(row => !selected.has(row)); count = eligible.length;
			}
			return { rows: [], rowCount: count };
		}
		if (sql.startsWith('SELECT topic FROM') && sql.includes('LIMIT 32')) {
			const selected = [...seqCounters.keys()].filter(topic => topic > values[0]).sort().slice(0, 32).map(topic => ({ topic }));
			return { rows: selected, rowCount: selected.length };
		}
		if (sql.startsWith('SELECT s.epoch, r.seq FROM') && sql.includes('OFFSET $2 LIMIT 1')) {
			const [topic, offset] = values;
			const row = rows.filter(row => row.topic === topic).sort((a, b) => b.seq - a.seq)[Number(offset)];
			const epoch = epochCounters.get(topic);
			return { rows: row && epoch != null ? [{ epoch: String(epoch), seq: row.seq }] : [], rowCount: row && epoch != null ? 1 : 0 };
		}

		// LISTEN / UNLISTEN: register or drop this dedicated client on a
		// channel. The bridge issues `LISTEN "channel"` (delimited identifier),
		// so strip the surrounding double-quotes to recover the raw name.
		if (sql.startsWith('LISTEN ')) {
			const channel = unquoteIdent(sql.slice('LISTEN '.length).trim());
			if (!channelListeners.has(channel)) channelListeners.set(channel, new Set());
			if (conn) channelListeners.get(channel).add(conn);
			return { rows: [], rowCount: 0 };
		}
		if (sql.startsWith('UNLISTEN ')) {
			const channel = unquoteIdent(sql.slice('UNLISTEN '.length).trim());
			channelListeners.get(channel)?.delete(conn);
			return { rows: [], rowCount: 0 };
		}

		// NOTIFY channel, 'payload' and the pg_notify(channel, payload)
		// function form. Delivery is enqueued to every current listener.
		if (sql.startsWith('NOTIFY ')) {
			const rest = sql.slice('NOTIFY '.length);
			const comma = rest.indexOf(',');
			const channel = unquoteIdent((comma === -1 ? rest : rest.slice(0, comma)).trim());
			const payload = comma === -1 ? '' : unquoteLiteral(rest.slice(comma + 1).trim());
			deliverNotification(channel, payload);
			return { rows: [], rowCount: 0 };
		}
		if (/^SELECT\s+pg_notify\s*\(/i.test(sql)) {
			const channel = values[0];
			const payload = values[1] ?? '';
			deliverNotification(channel, payload);
			return { rows: [], rowCount: 0 };
		}

		// Advisory locks. pg_try_advisory_lock($1) claims the lock for this
		// connection when free (or already self-held) and returns true; it
		// returns false when another connection holds it. pg_advisory_unlock
		// releases it (true if this connection held it, false otherwise).
		if (sql.includes('pg_try_advisory_lock')) {
			const lockId = values[0];
			const holder = advisoryLocks.get(lockId);
			const acquired = holder === undefined || holder === connId;
			if (acquired) advisoryLocks.set(lockId, connId);
			return { rows: [{ acquired }], rowCount: 1 };
		}
		if (sql.includes('pg_advisory_unlock')) {
			const lockId = values[0];
			const released = advisoryLocks.get(lockId) === connId;
			if (released) advisoryLocks.delete(lockId);
			return { rows: [{ pg_advisory_unlock: released }], rowCount: 1 };
		}

		// information_schema.columns lookup - pg-migrate's drift guard. Return
		// the columns recorded for the queried table so a correctly-migrated
		// table verifies clean. Matched before the generic SELECT dispatch.
		if (sql.includes('information_schema.columns')) {
			const table = values[0];
			const set = tableColumns.get(table);
			const rowsOut = set ? [...set].map((column_name) => ({ column_name })) : [];
			return { rows: rowsOut, rowCount: rowsOut.length };
		}

		// CREATE TABLE
		if (sql.startsWith('CREATE TABLE')) {
			tableCreated = true;
			const parsed = parseCreateTable(sql);
			recordColumns(parsed.table, parsed.columns);
			return { rows: [], rowCount: 0 };
		}

		// CREATE INDEX
		if (sql.startsWith('CREATE INDEX')) {
			return { rows: [], rowCount: 0 };
		}

		// ALTER TABLE - row shapes are dynamic so any added column is accepted
		// by INSERT / SELECT branches; also record `ADD COLUMN` names so the
		// information_schema drift guard sees the migrated shape.
		if (sql.startsWith('ALTER TABLE')) {
			const m = sql.match(/ALTER TABLE\s+([a-zA-Z_][a-zA-Z0-9_]*)/i);
			const addCols = [...sql.matchAll(/ADD COLUMN(?:\s+IF NOT EXISTS)?\s+([a-zA-Z_][a-zA-Z0-9_]*)/gi)].map((x) => x[1]);
			if (m && addCols.length) recordColumns(m[1], addCols);
			return { rows: [], rowCount: 0 };
		}

		// ----- Idempotency dispatch (matched first; markers: `expires_at`, `WHERE key`)

		// Acquire: INSERT ... ON CONFLICT (svti_idempotency_key) DO UPDATE ... WHERE expires_at < now() RETURNING owner_token.
		// A fresh insert or an expired-row takeover stamps the caller's owner_token
		// (values[4]) and returns it so commit/abort can compare against it.
		if (
			sql.startsWith('INSERT INTO') &&
			sql.includes('ON CONFLICT (svti_idempotency_key)') &&
			sql.includes('expires_at')
		) {
			const key = values[0];
			const acquireTtlSec = Number(values[1]);
			const ownerToken = values[4];
			const expiresAt = idemNow() + acquireTtlSec * 1000;
			const existing = idemRows.get(key);
			if (!existing || existing.expires_at < idemNow()) {
				idemRows.set(key, { status: 'pending', result: null, expires_at: expiresAt, owner_token: ownerToken, user_id: values[2] ?? null, tenant_id: values[3] ?? null });
				return { rows: [{ owner_token: ownerToken }], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Read: SELECT status, result FROM ... WHERE svti_idempotency_key = $1 AND expires_at >= now()
		if (
			sql.startsWith('SELECT status, result FROM') &&
			sql.includes('WHERE svti_idempotency_key = $1') &&
			sql.includes('expires_at')
		) {
			const key = values[0];
			const row = idemRows.get(key);
			if (!row || row.expires_at < idemNow()) {
				return { rows: [], rowCount: 0 };
			}
			return { rows: [{ status: row.status, result: row.result }], rowCount: 1 };
		}

		if (sql.startsWith('SELECT 1 FROM') && sql.includes('WHERE svti_idempotency_key = $1 AND owner_token = $2')) {
			const row = idemRows.get(values[0]);
			const owns = row?.status === values[2] && row.owner_token === values[1];
			return { rows: owns ? [{}] : [], rowCount: Number(owns) };
		}

		if (sql.startsWith('UPDATE') && sql.includes('SET expires_at = GREATEST') &&
			sql.includes('WHERE svti_idempotency_key = $1 AND owner_token = $2')) {
			const row = idemRows.get(values[0]);
			const time = idemNow();
			if (row?.status !== 'pending' || row.owner_token !== values[1] || row.expires_at <= time) {
				return { rows: [], rowCount: 0 };
			}
			row.expires_at = Math.max(row.expires_at, time + Number(values[2]) * 1000);
			return { rows: [], rowCount: 1 };
		}

		// Combined fenced task commit and paired-cache publication. The CTE
		// changes the cache and receipt only when this fence committed the task.
		if (sql.startsWith('WITH committed AS') && sql.includes('cache_commits')) {
			const [key, payload, ttlSec, ownerToken, scope, taskId, encodedResult, fence] = values;
			const cached = parseJsonb(payload);
			const result = parseJsonb(encodedResult);
			const task = taskRows.get(taskId);
			const taskCommits = Number(task?.fence === fence && task.status === 'running');
			let cacheCommits = 0;
			let removed = false;
			if (taskCommits) {
				task.status = 'committed';
				task.result = result;
				task.updated_at = now();
				const cache = idemRows.get(key);
				if (cache?.owner_token === ownerToken && cache.status === 'pending') {
					cache.status = 'committed';
					cache.result = cached;
					cache.expires_at = idemNow() + Number(ttlSec) * 1000;
					cacheCommits = 1;
					const receipt = receiptRows.get(scope);
					if (receipt?.id === taskId) {
						receiptRows.delete(scope);
						removed = true;
					}
				}
			}
			return { rows: [{ task_commits: taskCommits, cache_commits: cacheCommits, removed }], rowCount: 1 };
		}

		// Commit: UPDATE ... SET status = 'committed', result = $2::jsonb, expires_at = ...
		//   WHERE svti_idempotency_key = $1 AND owner_token = $4.
		// (Idempotency-specific: WHERE svti_idempotency_key = $1.  Task commits match a different branch below.)
		// Token-guarded: a stale owner whose row a successor took over (different
		// owner_token) matches zero rows, so the real store throws lease-lost.
		if (
			(sql.startsWith('UPDATE') || sql.startsWith('WITH cached AS')) &&
			sql.includes("status = 'committed'") &&
			sql.includes('WHERE svti_idempotency_key = $1')
		) {
			const key = values[0];
			const result = parseJsonb(values[1]);
			const ttlSec = Number(values[2]);
			const ownerToken = values[3];
			const row = idemRows.get(key);
			const needsLiveClaim = sql.includes('expires_at > clock_timestamp()');
			if (row && row.owner_token === ownerToken && (!needsLiveClaim || row.expires_at > idemNow()) &&
				(!sql.includes("AND status = 'pending'") || row.status === 'pending')) {
				row.status = 'committed';
				row.result = result;
				row.expires_at = idemNow() + ttlSec * 1000;
				if (sql.startsWith('WITH cached AS')) {
					const receipt = receiptRows.get(values[4]);
					if (receipt?.id === values[5]) {
						if (sql.includes('DELETE FROM')) {
							receiptRows.delete(values[4]);
							return { rows: [{ removed: true }], rowCount: 1 };
						}
						receipt.created_at = -1;
						receipt.dedup_expires_at = 0;
					}
				}
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Cleanup: DELETE FROM ... WHERE expires_at < now()
		if (sql.startsWith('DELETE FROM') && sql.includes('expires_at < now()')) {
			let removed = 0;
			const cutoff = idemNow();
			for (const [k, v] of idemRows) {
				if (v.expires_at < cutoff) {
					idemRows.delete(k);
					removed++;
				}
			}
			return { rows: [], rowCount: removed };
		}

		// Abort: DELETE FROM ... WHERE svti_idempotency_key = $1 AND owner_token = $2
		// (token-guarded). Matched BEFORE purge because purge's key-only matcher is
		// a prefix of this one; a stale owner (mismatched token) is a no-op.
		if (
			sql.startsWith('DELETE FROM') &&
			sql.includes('WHERE svti_idempotency_key = $1') &&
			sql.includes('owner_token')
		) {
			const key = values[0];
			const ownerToken = values[1];
			const row = idemRows.get(key);
			if (row && row.owner_token === ownerToken && (!sql.includes("AND status = 'pending'") || row.status === 'pending')) {
				idemRows.delete(key);
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Tenant-scoped erasure includes pending ownership. An empty tenant counts as NULL.
		if (sql.startsWith('DELETE FROM') && sql.includes('WHERE user_id = $1 AND ') && sql.includes('tenant_id = ')) {
			let count = 0;
			for (const [key, row] of idemRows) {
				if (row.user_id === values[0] && (row.tenant_id || null) === (values[1] ?? null)) {
					idemRows.delete(key);
					count++;
				}
			}
			return { rows: [], rowCount: count };
		}

		// Purge: DELETE FROM ... WHERE svti_idempotency_key = $1 (key-only, unconditional).
		if (sql.startsWith('DELETE FROM') && sql.includes('WHERE svti_idempotency_key = $1')) {
			const key = values[0];
			const had = idemRows.delete(key);
			return { rows: [], rowCount: had ? 1 : 0 };
		}

		// Idempotency clear (default table name).  Custom table names
		// fall through to the replay-table catch-all and would clear
		// replay rows instead - tests should use the default name.
		if (sql.startsWith('DELETE FROM svti_idempotency') && !sql.includes('WHERE')) {
			const before = idemRows.size;
			idemRows.clear();
			return { rows: [], rowCount: before };
		}

		// ----- Task runner dispatch (markers: `fence_expires_at`, `svti_tasks_id`)

		if (sql.startsWith('UPDATE') && sql.includes('SET input = $3 WHERE scope = $1 AND svti_tasks_id = $2')) {
			const [scope, id, input, prior] = values;
			const receipt = receiptRows.get(scope);
			if (receipt?.id !== id || receipt.input !== prior) return { rows: [], rowCount: 0 };
			receipt.input = input;
			return { rows: [{ input }], rowCount: 1 };
		}
		if (sql.startsWith('DELETE FROM') && sql.includes('WHERE scope = $1 AND svti_tasks_id = $2')) {
			const [scope, id, failedOnly] = values;
			const remove = receiptRows.get(scope)?.id === id && (!failedOnly || taskRows.get(id)?.status === 'failed');
			if (remove) receiptRows.delete(scope);
			return { rowCount: remove ? 1 : 0, rows: [] };
		}
		if (sql.startsWith('UPDATE') && sql.includes('SET created_at = -1, dedup_expires_at = 0')) {
			const receipt = receiptRows.get(values[0]);
			if (receipt?.id !== values[1]) return { rowCount: 0, rows: [] };
			receipt.created_at = -1;
			receipt.dedup_expires_at = 0;
			return { rowCount: 1, rows: [] };
		}

		// Task INSERT (run path): row creation with fresh fence, status='running'
		if (
			(sql.startsWith('INSERT INTO') || sql.startsWith('WITH prior_run AS')) &&
			sql.includes('svti_tasks_id') &&
			sql.includes('fence_expires_at') &&
			sql.includes('svti_idempotency_key') &&
			!sql.includes('gen_random_uuid()')
		) {
			const fenceTtlSec = Number(values[6]);
			const ts = now();
			// The identity stamp follows user_id, or the trace columns when present.
			const traced = sql.includes('traceparent');
			const reserving = sql.startsWith('WITH prior_run AS');
			let receipt;
			if (reserving) {
				const ttl = Number(values.at(-1)), scope = values.at(-2);
				const paired = sql.includes('AND owner_token =');
				if (values.at(paired ? -5 : -3).some(key => liveRun(receiptRows.get(key), ts))) return { rows: [], rowCount: 0 };
				if (paired) {
					const owner = idemRows.get(values.at(-4));
					if (owner?.status !== 'pending' || owner.owner_token !== values.at(-3)) return { rows: [], rowCount: 0 };
				}
				if (isRowLockedByOther('receipt', scope, connId)) return { rows: [], rowCount: 0 };
				if (txState?.inTx) lockRow('receipt', scope, connId);
				const row = liveRun(receiptRows.get(scope), ts);
				if (row && row.user_id === values[7] && row.tenant_id === values[traced ? 11 : 9]) {
					const status = receiptRows.get(scope).input === 'publishing' ? 'running' : row.status;
					return { rows: [{ id: row.id, status, result: row.result }], rowCount: 1 };
				}
				receipt = {
					id: values[0], input: 'null', identity_version: values[traced ? 10 : 8], tenant_id: values[traced ? 11 : 9],
					user_id: values[7], created_at: ts, dedup_expires_at: ts + ttl * 1000
				};
			}
			const task = {
				id: values[0],
				name: values[1],
				input: parseJsonb(values[2]),
				idempotency_key: values[3],
				request_id: values[4] ?? null,
				traceparent: traced ? values[8] ?? null : null,
				tracestate: traced ? values[9] ?? null : null,
				user_id: values[7] ?? null,
				identity_version: values[traced ? 10 : 8] ?? null,
				tenant_id: values[traced ? 11 : 9] ?? null,
				status: 'running',
				result: null,
				error: null,
				fence: values[5],
				fence_expires_at: ts + fenceTtlSec * 1000,
				attempts: 1,
				fence_seq: 1,
				created_at: ts,
				updated_at: ts,
				_ins: taskInsSeq++
			};
			// A separate cache can reject the lease after the INSERT, before
			// either row becomes visible to a competing runner.
			const insert = () => {
				if (receipt) receiptRows.set(values.at(-2), receipt);
				taskRows.set(task.id, task);
			};
			if (receipt && txState?.inTx) txState.reserveRun = insert;
			else insert();
			return { rows: reserving ? [{ id: values[0], status: 'started', result: null }] : [], rowCount: 1 };
		}

		if (sql.startsWith('SELECT records AS pending, input_bytes,') || sql.startsWith('SELECT g.records-coalesce(d.records,0) AS pending, g.input_bytes-coalesce(d.input_bytes,0) AS input_bytes,')) {
			const pending = pendingRows();
			const oldest = pending.reduce((time,row) => Math.min(time,row.created_at),now());
			return { rows: [{ pending: pending.length, input_bytes: pending.reduce((total,row) => total + pendingBytes(row),0), oldest_age: Math.max(0,now()-oldest)/1000 }], rowCount: 1 };
		}

		// Task heartbeat: extend fence_expires_at while owning the fence
		if (
			sql.startsWith('UPDATE') &&
			sql.includes('fence_expires_at = now() +') &&
			sql.includes('WHERE svti_tasks_id = $1 AND fence = $2 AND status = \'running\'') &&
			!sql.includes('SET fence = $3') &&
			!sql.includes("status = 'committed'") &&
			!sql.includes("status = 'failed'")
		) {
			const taskId = values[0];
			const fence = values[1];
			const ttlSec = Number(values[2]);
			const row = taskRows.get(taskId);
			if (row && row.fence === fence && row.status === 'running') {
				row.fence_expires_at = now() + ttlSec * 1000;
				row.updated_at = now();
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Task commit: conditional set status='committed' guarded by fence
		if (
			sql.startsWith('UPDATE') &&
			sql.includes("status = 'committed'") &&
			sql.includes('WHERE svti_tasks_id = $1 AND fence = $2 AND status = \'running\'')
		) {
			const taskId = values[0];
			const fence = values[1];
			const result = parseJsonb(values[2]);
			const row = taskRows.get(taskId);
			if (row && row.fence === fence && row.status === 'running') {
				row.status = 'committed';
				row.result = result;
				row.updated_at = now();
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Task fail: conditional set status='failed' guarded by fence
		if (
			sql.startsWith('UPDATE') &&
			sql.includes("status = 'failed'") &&
			sql.includes('WHERE svti_tasks_id = $1 AND fence = $2 AND status = \'running\'')
		) {
			const taskId = values[0];
			const fence = values[1];
			const error = parseJsonb(values[2]);
			const row = taskRows.get(taskId);
			if (row && row.fence === fence && row.status === 'running') {
				row.status = 'failed';
				row.error = error;
				row.updated_at = now();
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Task rearm: fence- and status-guarded fence rotation for retries. Only
		// rotates if this worker still holds the row (row.fence === priorFence)
		// and the row is still running, so a taken-over or already-terminal row
		// cannot be mutated by a stale retry.
		if (
			sql.startsWith('UPDATE') &&
			sql.includes('SET fence = $3') &&
			sql.includes('WHERE svti_tasks_id = $1 AND fence = $2')
		) {
			const taskId = values[0];
			const priorFence = values[1];
			const nextFence = values[2];
			const ttlSec = Number(values[3]);
			const attempts = Number(values[4]);
			const requireRunning = sql.includes("status = 'running'");
			const row = taskRows.get(taskId);
			if (row && row.fence === priorFence && (!requireRunning || row.status === 'running')) {
				row.fence = nextFence;
				row.fence_expires_at = now() + ttlSec * 1000;
				row.attempts = attempts;
				row.fence_seq = (row.fence_seq ?? 0) + 1;
				row.updated_at = now();
				return { rows: [], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// Task read: status, result, error, attempts, request_id
		if (
			/^SELECT status, result, error, attempts, request_id(?:, fence)? FROM/.test(sql) &&
			sql.includes('WHERE svti_tasks_id = $1')
		) {
			const taskId = values[0];
			const row = taskRows.get(taskId);
			if (!row) return { rows: [], rowCount: 0 };
			return {
				rows: [{
					status: row.status,
					result: row.result,
					error: row.error,
					attempts: row.attempts,
					request_id: row.request_id ?? null,
					...(sql.includes('request_id, fence') ? { fence: row.fence } : {})
				}],
				rowCount: 1
			};
		}

		// Task claim-pending, first statement: for each registered name, which
		// tenant scopes have pending rows of it, the walk after that name's
		// position and the walk from the start. Tenant ids are walked in
		// code-unit order, the order of a C-collation index. Row locks do not
		// hide a scope.
		if (sql.includes('AS legacy') && sql.includes('AS untenanted') && sql.includes('AS head') && sql.includes('q(name, cursor)')) {
			const limit = Number(values[1]);
			const rows = values[0].map((name, i) => {
				const cursor = values[2][i];
				let legacy = false, untenanted = false;
				const tenants = new Set();
				for (const row of taskRows.values()) {
					if (row.status !== 'pending' || row.name !== name) continue;
					if (row.identity_version == null) { if (row.tenant_id == null) legacy = true; }
					else if (row.tenant_id == null) untenanted = true;
					else tenants.add(row.tenant_id);
				}
				const sorted = [...tenants].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
				return {
					name,
					legacy,
					untenanted,
					after: cursor == null ? [] : sorted.filter((tenant) => tenant > cursor).slice(0, limit),
					head: sorted.slice(0, limit)
				};
			});
			return { rows, rowCount: rows.length };
		}

		// Task claim-pending, second statement: up to $5 oldest rows of each
		// chosen scope and registered name, ranked by their position inside the
		// scope and then by the
		// scope's rotation order, claimed up to $1. Models FOR UPDATE SKIP LOCKED:
		// rows another connection holds are skipped, so two concurrent claimers
		// get disjoint sets. The final ORDER BY is read from the statement, so a
		// statement that ranks rows differently is modelled as written.
		if (sql.includes('WITH candidates AS (') && sql.includes("status = 'pending'")) {
			// Only reads that lock with SKIP LOCKED are modelled: without it a
			// real claim would wait on rows another claim holds.
			if ((sql.match(/FOR UPDATE OF p SKIP LOCKED/g) || []).length !== 3) throw new Error('mock-pg: unmodelled task claim statement');
			const limit = Number(values[0]);
			const ttlSec = Number(values[1]);
			const names = new Set(values[2]);
			const perScope = Number(values[4]);
			const scopes = values[3].map((tenant, i) => ({ ord: values[5][i], match: (row) => row.identity_version === 1 && row.tenant_id === tenant }));
			if (Number(values[6]) > 0) scopes.push({ ord: Number(values[6]), match: (row) => row.identity_version == null && row.tenant_id == null });
			if (Number(values[7]) > 0) scopes.push({ ord: Number(values[7]), match: (row) => row.identity_version === 1 && row.tenant_id == null });
			const ts = now();
			// Each (scope, name) read skips rows another connection holds and
			// takes the next ones, as its FOR UPDATE ... SKIP LOCKED does.
			const candidates = [];
			for (const scope of scopes) {
				const scoped = [];
				for (const name of names) {
					scoped.push(...[...taskRows.values()]
						.filter((row) => row.status === 'pending' && row.name === name && scope.match(row) && !isRowLockedByOther('task', row.id, connId))
						.sort(byCreatedThenIns)
						.slice(0, perScope));
				}
				scoped.sort(byCreatedThenIns).forEach((row, i) => candidates.push({ row, pos: i + 1, ord: scope.ord }));
			}
			if (sql.includes('ORDER BY r.pos, r.ord')) candidates.sort((a, b) => a.pos - b.pos || a.ord - b.ord);
			else candidates.sort((a, b) => byCreatedThenIns(a.row, b.row));
			const claimed = candidates.slice(0, limit).map(({ row }) => row);
			const out = [];
			for (const row of claimed) {
				lockRow('task', row.id, connId);
				row.status = 'running';
				row.fence = randomUuid();
				row.fence_expires_at = ts + ttlSec * 1000;
				row.attempts += 1;
				row.fence_seq = (row.fence_seq ?? 0) + 1;
				row.updated_at = ts;
				out.push({
					id: row.id,
					name: row.name,
					input: row.input,
					idempotency_key: row.idempotency_key,
					request_id: row.request_id ?? null,
					traceparent: row.traceparent ?? null,
					tracestate: row.tracestate ?? null,
					fence: row.fence,
					attempts: row.attempts,
					fence_seq: row.fence_seq
				});
			}
			// Autocommit: the shared client releases the row locks at the end of
			// the statement (each query is its own transaction). A pinned
			// connection holds them until its COMMIT / ROLLBACK.
			if (!txState || !txState.inTx) releaseRowLocks(connId);
			return { rows: out, rowCount: out.length };
		}

		// Unstarted task claims returned by a retiring runner.
		if (sql.startsWith('UPDATE') && sql.includes('attempts = t.attempts - 1') && sql.includes('t.svti_tasks_id = c.id')) {
			const [ids, fences, status] = values;
			const rows = [];
			for (let i = 0; i < ids.length; i++) {
				const row = taskRows.get(ids[i]);
				if (row?.status !== 'running' || row.fence !== fences[i]) continue;
				row.status = status;
				row.attempts--;
				row.fence = randomUuid();
				row.fence_expires_at = 0;
				row.updated_at = now();
				const { name, attempts, request_id, traceparent, tracestate } = row;
				rows.push({ id: ids[i], name, attempts, request_id, traceparent, tracestate });
			}
			return { rows, rowCount: rows.length };
		}

		// Task erasure. Unqualified: rows with this user id and no identity
		// stamp. Qualified: rows stamped with exactly (tenant, user), plus
		// whether unstamped rows that could be this user's remain.
		if (sql.startsWith('WITH receipts AS (') && sql.includes('WHERE user_id = $1 AND identity_version IS NULL')) {
			let removed = 0;
			for (const rowsByKey of [receiptRows, taskRows]) {
				for (const [key, row] of rowsByKey) {
					if (row.user_id === values[0] && row.identity_version == null) { rowsByKey.delete(key); removed++; }
				}
			}
			return { rows: [{ removed }], rowCount: 1 };
		}
		if (sql.includes('WITH removed AS (') && sql.includes('identity_version = 1')) {
			const userId = values[0];
			const untenanted = sql.includes('identity_version = 1 AND tenant_id IS NULL');
			const tenant = untenanted ? null : values[1];
			let removed = 0;
			let residue = false;
			for (const rowsByKey of [taskRows, receiptRows]) {
				for (const [key, row] of rowsByKey) {
					if (row.identity_version == null && row.tenant_id == null && (row.user_id === userId || row.user_id == null)) residue = true;
					if (row.identity_version === 1 && (row.tenant_id ?? null) === tenant && row.user_id === userId) {
						rowsByKey.delete(key);
						removed++;
					}
				}
			}
			return { rows: [{ removed, residue }], rowCount: 1 };
		}

		// Task reclaim: stuck-row sweep with CTE + gen_random_uuid(). Same
		// SKIP LOCKED row-lock model as claim-pending above.
		if (sql.includes('WITH claimed') && sql.includes('gen_random_uuid()') && sql.includes('svti_tasks_id')) {
			const names = sql.includes('name = ANY($3::text[])') ? new Set(values[2]) : null;
			const limit = Number(values[0]);
			const ttlSec = Number(values[1]);
			const ts = now();
			const stuck = [];
			for (const row of taskRows.values()) {
				if (!(row.status === 'running' && row.fence_expires_at < ts) || (names && !names.has(row.name))) continue;
				if (isRowLockedByOther('task', row.id, connId)) continue;
				stuck.push(row);
			}
			stuck.sort((a, b) => a.fence_expires_at - b.fence_expires_at || a._ins - b._ins);
			const claimed = stuck.slice(0, limit);
			const out = [];
			for (const row of claimed) {
				lockRow('task', row.id, connId);
				row.fence = randomUuid();
				row.fence_expires_at = ts + ttlSec * 1000;
				row.attempts += 1;
				row.fence_seq = (row.fence_seq ?? 0) + 1;
				row.updated_at = ts;
				out.push({
					id: row.id,
					name: row.name,
					input: row.input,
					idempotency_key: row.idempotency_key,
					request_id: row.request_id ?? null,
					traceparent: row.traceparent ?? null,
					tracestate: row.tracestate ?? null,
					fence: row.fence,
					attempts: row.attempts,
					fence_seq: row.fence_seq
				});
			}
			if (!txState || !txState.inTx) releaseRowLocks(connId);
			return { rows: out, rowCount: out.length };
		}

		// Task list: SELECT svti_tasks_id AS id, name, input, status, ... ORDER BY created_at DESC
		if (
			sql.startsWith('SELECT svti_tasks_id AS id') &&
			sql.includes('ORDER BY created_at DESC') &&
			sql.includes('LIMIT')
		) {
			let listed = [...taskRows.values()];
			let valueIdx = 0;
			if (sql.includes('name = $')) {
				const filterName = values[valueIdx++];
				listed = listed.filter((r) => r.name === filterName);
			}
			if (sql.includes('status = $')) {
				const filterStatus = values[valueIdx++];
				listed = listed.filter((r) => r.status === filterStatus);
			}
			// Newest first; insertion order breaks created_at ties so rows
			// stamped with the same virtual-clock instant stay deterministic.
			listed.sort((a, b) => b.created_at - a.created_at || b._ins - a._ins);
			const limit = Number(values[valueIdx++]);
			const offset = Number(values[valueIdx++]);
			const sliced = listed.slice(offset, offset + limit);
			const out = sliced.map((r) => ({
				id: r.id,
				name: r.name,
				input: r.input,
				status: r.status,
				result: r.result,
				error: r.error,
				attempts: r.attempts,
				request_id: r.request_id ?? null,
				traceparent: r.traceparent ?? null,
				tracestate: r.tracestate ?? null,
				created_at: new Date(r.created_at), // determinism-allow: r.created_at is a seam-sourced (now()) epoch ms
				updated_at: new Date(r.updated_at), // determinism-allow: r.updated_at is a seam-sourced (now()) epoch ms
				fence_expires_at: new Date(r.fence_expires_at) // determinism-allow: derived from a seam-sourced epoch ms
			}));
			return { rows: out, rowCount: out.length };
		}

		// Task counts: SELECT status, COUNT(*)::int AS n ... GROUP BY status
		if (
			sql.startsWith('SELECT status, COUNT(*)::int AS n') &&
			sql.includes('GROUP BY status')
		) {
			let counted = [...taskRows.values()];
			if (sql.includes('WHERE name = $1')) {
				counted = counted.filter((r) => r.name === values[0]);
			}
			const counts = {};
			for (const r of counted) counts[r.status] = (counts[r.status] || 0) + 1;
			const out = Object.entries(counts).map(([status, n]) => ({ status, n }));
			return { rows: out, rowCount: out.length };
		}

		// Task takeover: replace and expire the fence, return the replaced one
		if (
			sql.startsWith('WITH previous AS') &&
			sql.includes("fence_expires_at = now() - interval '1 second'") &&
			sql.includes("status = 'running'") &&
			sql.includes('RETURNING previous.fence')
		) {
			const taskId = values[0];
			const row = taskRows.get(taskId);
			if (!row || row.status !== 'running') return { rows: [], rowCount: 0 };
			const previousFence = row.fence;
			row.fence = randomUuid();
			row.fence_expires_at = now() - 1000;
			row.updated_at = now();
			return { rows: [{ fence: previousFence }], rowCount: 1 };
		}

		// Task cleanup: delete terminal rows older than rowTtl
		if (
			sql.startsWith('DELETE FROM') &&
			sql.includes("status IN ('committed', 'failed')") &&
			sql.includes('updated_at <')
		) {
			const ttlSec = Number(values[0]);
			const cutoff = now() - ttlSec * 1000;
			let removed = 0;
			for (const [k, v] of taskRows) {
				if ((v.status === 'committed' || v.status === 'failed') && v.updated_at < cutoff) {
					taskRows.delete(k);
					removed++;
				}
			}
			return { rows: [], rowCount: removed };
		}

		// Task clear (default table name)
		if (sql.startsWith('DELETE FROM svti_tasks') && !sql.includes('WHERE')) {
			const before = taskRows.size;
			taskRows.clear();
			return { rows: [], rowCount: before };
		}

		// ----- Job queue dispatch (markers: `queue` column, no `svti_tasks_id`/`status`)

		// Job enqueue: INSERT INTO svti_jobs (queue, payload, request_id) VALUES ($1, $2, $3) RETURNING svti_jobs_id AS id
		if (
			sql.startsWith('INSERT INTO') &&
			sql.includes('(queue, payload, request_id') &&
			sql.includes('RETURNING svti_jobs_id AS id')
		) {
			const payload = parseJsonb(values[1]);
			const id = jobNextId++;
			jobRows.set(id, {
				id,
				queue: values[0],
				payload,
				request_id: values[2] ?? null,
				traceparent: sql.includes('traceparent') ? values[3] ?? null : null,
				tracestate: sql.includes('tracestate') ? values[4] ?? null : null,
				max_attempts: sql.includes('max_attempts') ? values.at(-1) : 2147483647,
				claimed_at: null,
				claimed_until: null,
				claim_token: null,
				attempts: 0,
				created_at: new Date(now()) // determinism-allow: created_at is the seam clock (now()) as a Date
			});
			return { rows: [{ id }], rowCount: 1 };
		}

		// Job claim: WITH claimed AS (SELECT svti_jobs_id FROM svti_jobs WHERE queue=$1 AND (claimed_at IS NULL OR (claimed_at IS NOT NULL AND claimed_until < now())) ...) UPDATE ... claim_token = gen_random_uuid() ... RETURNING ...
		// Models FOR UPDATE SKIP LOCKED: a row another connection currently
		// holds is skipped, so two concurrent claimers get disjoint rows.
		if (sql.includes('WITH claimed') && sql.includes('svti_jobs_id') && sql.includes('claimed_at IS NULL OR')) {
			const queue = values[0];
			const limit = Number(values[1]);
			const visibilityMs = Number(values[2]);
			const ts = now();
			const candidates = [];
			for (const row of jobRows.values()) {
				if (row.queue !== queue || (sql.includes('attempts < max_attempts') && row.attempts >= row.max_attempts)) continue;
				if (!(row.claimed_at === null || (row.claimed_until !== null && row.claimed_until < ts))) continue;
				if (isRowLockedByOther('job', row.id, connId)) continue;
				candidates.push(row);
			}
			candidates.sort((a, b) => a.id - b.id);
			const claimed = candidates.slice(0, limit);
			const out = [];
			for (const row of claimed) {
				lockRow('job', row.id, connId);
				row.claimed_at = ts;
				row.claimed_until = ts + visibilityMs;
				row.attempts += 1;
				if (sql.includes('claim_token = gen_random_uuid()')) row.claim_token = randomUuid();
				out.push({
					id: row.id,
					claim_token: row.claim_token,
					queue: row.queue,
					payload: row.payload,
					request_id: row.request_id ?? null,
					traceparent: row.traceparent ?? null,
					tracestate: row.tracestate ?? null,
					attempts: row.attempts,
					created_at: row.created_at
				});
			}
			if (!txState || !txState.inTx) releaseRowLocks(connId);
			return { rows: out, rowCount: out.length };
		}

		// Job complete / fail / extend by claim handle (alias j is used by no
		// other store):
		//   DELETE FROM svti_jobs j WHERE <owned>
		//   UPDATE svti_jobs j SET claimed_at = NULL, claimed_until = NULL, claim_token = NULL WHERE <owned>
		//   UPDATE svti_jobs j SET claimed_until = j.claimed_until + ... WHERE <owned>
		// The bulk statements use width_bucket to select the token or list
		// of tokens submitted for the matching id.
		if (/^(?:DELETE FROM|UPDATE) \w+ j\b/.test(sql) || sql.startsWith('WITH held AS (SELECT j.svti_jobs_id, j.claim_token')) {
			const bulk = sql.includes('$1::bigint[]');
			const array = value => Array.isArray(value) ? value : value.slice(1, -1).split(',');
			const ids = (bulk ? array(values[0]) : [values[0]]).map(id => BigInt(id));
			const tokens = (bulk ? array(values[1]) : [values[1]]).map(token => token.toLowerCase());
			const predicates = [];
			if (/j\.svti_jobs_id = \$1::bigint\b/.test(sql)) predicates.push(row => BigInt(row.id) === ids[0]);
			if (/j\.claim_token = \$2::uuid\b/.test(sql)) predicates.push(row => row.claim_token === tokens[0]);
			if (sql.includes('j.svti_jobs_id = ANY($1::bigint[])')) predicates.push(row => ids.includes(BigInt(row.id)));
			const singleToken = sql.includes('j.claim_token = ($2::uuid[])[width_bucket(j.svti_jobs_id, $1::bigint[])]');
			const tokenList = sql.includes("j.claim_token::text = ANY(string_to_array(($2::text[])[width_bucket(j.svti_jobs_id, $1::bigint[])], '|'))");
			if (singleToken || tokenList) {
				predicates.push(row => {
					const id = BigInt(row.id);
					const slot = tokens[ids.findLastIndex(bound => bound <= id)];
					return tokenList ? slot?.split('|').includes(row.claim_token) : slot === row.claim_token;
				});
			}
			if (sql.includes('j.claimed_at IS NOT NULL')) predicates.push(row => row.claimed_at !== null);
			const out = [];
			for (const row of [...jobRows.values()]) {
				if (!predicates.every(holds => holds(row))) continue;
				out.push(sql.includes('j.svti_jobs_id AS id') ? { queue: row.queue, id: row.id, claim_token: row.claim_token } : { queue: row.queue });
				if (sql.startsWith('DELETE FROM')) jobRows.delete(row.id);
				else if (sql.includes('SET claimed_at = NULL')) {
					row.claimed_at = null;
					row.claimed_until = null;
					row.claim_token = null;
				} else {
					const base = sql.includes('GREATEST(j.claimed_until, clock_timestamp())') ? Math.max(row.claimed_until, now()) : row.claimed_until;
					row.claimed_until = base + Number(values[2]);
				}
			}
			return { rows: sql.includes('RETURNING') ? out : [], rowCount: out.length };
		}

		// Read-only background queue snapshots use the same retained rows as the
		// public queue and runner methods, including expired visibility claims.
		if (sql.includes('AS queued') && sql.includes('AS observed') && sql.includes('min(created_at)')) {
			const timestamp = now();
			const pending = sql.includes("status = 'pending'")
				? [...taskRows.values()].filter(row => row.status === 'pending')
				: [...jobRows.values()].filter(row => (row.claimed_at === null || row.claimed_until <= timestamp) && (!sql.includes('attempts < max_attempts') || row.attempts < row.max_attempts));
			const oldest = pending.length ? Math.min(...pending.map(row => Number(row.created_at))) : null;
			const snapshot = { queued: pending.length, oldest, observed: timestamp };
			if (sql.includes('input_bytes')) snapshot.input_bytes = pending.reduce((total, row) => total + pendingBytes(row), 0);
			return { rows: [snapshot], rowCount: 1 };
		}


		// Job pending count for one queue
		if (
			sql.includes('pending_count') &&
			sql.includes('queue = $1') &&
			sql.includes('claimed_at IS NULL')
		) {
			const queue = values[0];
			const includeExpired = sql.includes('claimed_until <');
			const ts = now();
			let count = 0;
			for (const row of jobRows.values()) {
				const ready = row.claimed_at === null || (includeExpired && row.claimed_until !== null && row.claimed_until < ts);
				if (row.queue === queue && ready && (!sql.includes('attempts < max_attempts') || row.attempts < row.max_attempts)) count++;
			}
			return { rows: [{ pending_count: count }], rowCount: 1 };
		}

		// Job pending count across all queues
		if (sql.includes('pending_count') && sql.includes('claimed_at IS NULL')) {
			const includeExpired = sql.includes('claimed_until <');
			const ts = now();
			let count = 0;
			for (const row of jobRows.values()) {
				const ready = row.claimed_at === null || (includeExpired && row.claimed_until !== null && row.claimed_until < ts);
				if (ready && (!sql.includes('attempts < max_attempts') || row.attempts < row.max_attempts)) count++;
			}
			return { rows: [{ pending_count: count }], rowCount: 1 };
		}

		// Job clear scoped to a queue
		if (sql.startsWith('DELETE FROM svti_jobs') && sql.includes('WHERE queue = $1')) {
			const queue = values[0];
			let removed = 0;
			for (const [id, row] of jobRows) {
				if (row.queue === queue) {
					jobRows.delete(id);
					removed++;
				}
			}
			return { rows: [], rowCount: removed };
		}

		// Job clear all
		if (sql.startsWith('DELETE FROM svti_jobs') && !sql.includes('WHERE')) {
			const before = jobRows.size;
			jobRows.clear();
			return { rows: [], rowCount: before };
		}

		// ----- Durable alarm store dispatch (markers: `fire_at`, `_generations`)

		if (sql.startsWith('SET LOCAL ') || sql.startsWith('LOCK TABLE ')) {
			return { rows: [], rowCount: 0 };
		}
		if (sql.includes('_generations (topic, reserved, committed)') && sql.includes('RETURNING reserved::text AS generation')) {
			const topic = values[0];
			const state = alarmGenerations.get(topic) ?? { reserved: 0n, committed: 0n };
			state.reserved++;
			alarmGenerations.set(topic, state);
			return { rows: [{ generation: String(state.reserved) }], rowCount: 1 };
		}
		if (sql.startsWith('WITH accepted AS (UPDATE') && sql.includes('SET committed = $5::bigint') && sql.includes('(topic, fire_at, meta, tenant, generation)')) {
			const [topic, fireAt, metaJson, tenant, generation] = values;
			const state = alarmGenerations.get(topic);
			const value = BigInt(generation);
			if (!state || state.reserved !== value || state.committed >= value) return { rows: [], rowCount: 0 };
			const meta = parseJsonb(metaJson);
			state.committed = value;
			alarmRows.set(topic, {
				topic,
				fire_at: String(fireAt),
				meta: meta ?? null,
				tenant: tenant ?? null,
				generation: String(generation)
			});
			return { rows: [{ topic }], rowCount: 1 };
		}
		if (sql.includes('USING authority g') && sql.includes('a.generation = $2::bigint') && sql.includes('SELECT topic FROM removed')) {
			const had = alarmRows.get(values[0])?.generation === String(values[1]) && alarmRows.delete(values[0]);
			return { rows: had ? [{ topic: values[0] }] : [], rowCount: had ? 1 : 0 };
		}
		if (sql.startsWith('SELECT topic, fire_at, meta, generation::text AS generation FROM') && sql.includes('WHERE topic = $1')) {
			const hit = alarmRows.get(values[0]);
			return { rows: hit ? [hit] : [], rowCount: hit ? 1 : 0 };
		}
		if (sql.startsWith('SELECT topic, fire_at, meta, generation::text AS generation FROM') && sql.includes('WHERE fire_at <= $1')) {
			const cutoff = Number(values[0]);
			const hasAfter = sql.includes('(fire_at, topic) > ($2::bigint, $3::text)')
				|| sql.includes('(fire_at > $2 OR (fire_at = $2 AND topic > $3))');
			const afterFireAt = hasAfter ? Number(values[1]) : null;
			const afterTopic = hasAfter ? String(values[2]) : null;
			const limit = Number(values[hasAfter ? 3 : 1]);
			const due = [...alarmRows.values()]
				.filter((r) => {
					const at = Number(r.fire_at);
					if (at > cutoff) return false;
					if (!hasAfter) return true;
					return at > afterFireAt || (at === afterFireAt && r.topic > afterTopic);
				})
				.sort((a, b) => Number(a.fire_at) - Number(b.fire_at) || (a.topic < b.topic ? -1 : a.topic > b.topic ? 1 : 0))
				.slice(0, limit);
			return { rows: due, rowCount: due.length };
		}
		if (sql.startsWith('SELECT a.topic FROM') && sql.includes('a.generation <> g.committed LIMIT 1')) {
			return { rows: [], rowCount: 0 };
		}
		if (sql.includes('_generations SET committed = reserved WHERE committed <> reserved')) {
			for (const state of alarmGenerations.values()) state.committed = state.reserved;
			return { rows: [], rowCount: 0 };
		}
		if (sql.startsWith('DELETE FROM svti_alarms') && !sql.includes('WHERE')) {
			const before = alarmRows.size;
			alarmRows.clear();
			return { rows: [], rowCount: before };
		}
		if (sql.includes('_floors') && sql.includes('retired AS (')) {
			return { rows: [], rowCount: 0 };
		}

		if (sql.startsWith('WITH expired_vacancies AS')) {
			const removed = [...vacantUntil].filter(([, until]) => until <= now()).slice(0, Number(values[0])).map(([topic]) => topic);
			deleteReplayTopics(removed);
			return { rows: removed.map(topic => ({ topic })), rowCount: removed.length };
		}
		// Records past the limit, the ones dropped first go first.
		if (sql.startsWith('DELETE FROM') && sql.includes('ORDER BY vacant_until DESC OFFSET')) {
			const kept = Number(/OFFSET (\d+)/.exec(sql)[1]);
			const removed = [...vacantUntil].filter(([topic]) => seqCounters.get(topic) > 0)
				.sort((a, b) => b[1] - a[1]).slice(kept, kept + Number(values[0])).map(([topic]) => topic);
			deleteReplayTopics(removed);
			return { rows: [], rowCount: removed.length };
		}
		// A new epoch after a lost event, unless the topic got one since then.
		if (sql.startsWith('UPDATE') && sql.includes('clock_timestamp()') && sql.includes('RETURNING epoch')) {
			const [topic, units, floor] = values, epoch = epochCounters.get(topic);
			if (!seqCounters.has(topic)) return { rows: [], rowCount: 0 };
			const at = Math.floor(now() / 10) % 4294967295;
			if (callerFloors.has(topic)) callerFloors.set(topic, Math.max(callerFloors.get(topic), floor));
			if ((at - (epoch - 1) + 4294967295) % 4294967295 + 1 >= units) epochCounters.set(topic, epoch === at + 1 ? epoch % 4294967295 + 1 : at + 1);
			return { rows: [{ epoch: String(epochCounters.get(topic)) }], rowCount: 1 };
		}
		if (sql.includes('AS s (topic, epoch, vacant_until)')) {
			const [topic, drawn, seconds] = values;
			if (seqCounters.has(topic) && !vacantUntil.has(topic)) return { rows: [], rowCount: 0 };
			if (!vacantUntil.has(topic) || replayForgotten(topic)) {
				epochCounters.set(topic, epochCounters.get(topic) === drawn ? drawn % 4294967295 + 1 : drawn);
				callerFloors.delete(topic);
				seqCounters.set(topic, 0);
			}
			vacantUntil.set(topic, now() + seconds * 1000);
			return { rows: [{ epoch: String(epochCounters.get(topic)) }], rowCount: 1 };
		}

		if (sql.startsWith('WITH candidates AS MATERIALIZED (') && sql.includes('removed_replay AS (') && sql.includes('created_at <')) {
			const cutoff = now() - Number(values[0]) * 1000;
			const limit = Number(values[1]);
			const eligible = rows.filter(row => row.created_at.getTime() < cutoff)
				.sort((a, b) => a.created_at - b.created_at).slice(0, limit);
			const selected = new Set(eligible);
			for (const row of eligible) {
				if (callerFloors.has(row.topic)) callerFloors.set(row.topic, Math.max(callerFloors.get(row.topic), row.seq));
			}
			rows = rows.filter(row => !selected.has(row));
			return { rows: [], rowCount: eligible.length };
		}
		if (sql.startsWith('WITH RECURSIVE long AS')) {
			const topics = [...new Set(rows.map(row => row.topic))].filter(topic => topic.endsWith(':owner'));
			const jump = rows.length > seqCounters.size * 100;
			return { rows: [{ jump, topics: jump ? topics.sort() : [] }], rowCount: 1 };
		}
		if (sql.startsWith('SELECT') && sql.includes("data->'svti:json' IS NOT NULL")) {
			const found = rows.filter(row => (values[2] ? values[2].includes(row.topic) : row.topic.endsWith(':owner')) && row.event === 'set'
				&& (values[0].includes(row.data?.key) || row.data?.['svti:json'] != null || values[1].includes(row.user_id)));
			return { rows: found.map(row => ({ id: row.svti_replay_id, topic: row.topic, event: row.event, data: row.data })), rowCount: found.length };
		}
		if ((sql.startsWith('WITH locked AS MATERIALIZED (') || sql.startsWith('WITH caller_topics AS MATERIALIZED (')) && sql.includes('removed_replay AS (')) {
			if (sql.includes('r.seq <= $2')) {
				const topic = values[0];
				if (Number(values[3]) !== epochCounters.get(topic)) return { rows: [], rowCount: 0 };
				const cutoff = Number(values[1]);
				const limit = Number(values[2]);
				const eligible = rows.filter(row => row.topic === topic && row.seq <= cutoff)
					.sort((a, b) => a.seq - b.seq).slice(0, limit);
				const selected = new Set(eligible);
				for (const row of eligible) {
					if (callerFloors.has(row.topic)) callerFloors.set(row.topic, Math.max(callerFloors.get(row.topic), row.seq));
				}
				rows = rows.filter(row => !selected.has(row));
				return { rows: [], rowCount: eligible.length };
			}
			if (sql.includes('= ANY($1::bigint[])')) {
				const [ids, userId, prefix, pair, plain, stamped] = values;
				const isShared = (r) => typeof r.topic === 'string' && r.topic.startsWith('@s/');
				const pairs = sql.includes("r.user_id = $4::text AND left(r.topic, 3) = '@s/'");
				const pairsOnly = /r\.user_id = \$2 AND left\(r\.topic, char_length\(\$3\)\) (?:=|<>) \$3 AND NOT /.test(sql);
				const unscoped = sql.includes('EXISTS (SELECT 1') && !sql.includes('FALSE AS unscoped') && rows.some((r) => r.user_id === userId && isShared(r) && !stamped.includes(r.svti_replay_id));
				const scopedEq = sql.includes('left(r.topic, char_length($3)) = $3');
				const scopedNe = sql.includes('left(r.topic, char_length($3)) <> $3');
				const inScope = (r) => {
					if (!scopedEq && !scopedNe) return true;
					const t = r.topic;
					if (typeof t !== 'string' || typeof prefix !== 'string') return false;
					return scopedEq ? t.startsWith(prefix) : !t.startsWith(prefix);
				};
				let count = 0;
				for (let i = rows.length - 1; i >= 0; i--) {
					if (ids.includes(rows[i].svti_replay_id) || values.length > 1 && !stamped.includes(rows[i].svti_replay_id) && (pairs && isShared(rows[i]) && rows[i].user_id === pair || rows[i].user_id === userId && inScope(rows[i]) && !(pairsOnly && isShared(rows[i]))
						|| plain !== null && rows[i].user_id === plain && inScope(rows[i]) && !isShared(rows[i]))) {
						const removed = rows[i];
						if (callerFloors.has(removed.topic)) callerFloors.set(removed.topic, Math.max(callerFloors.get(removed.topic), removed.seq));
						rows.splice(i, 1);
						count++;
					}
				}
				return { rows: [{ removed: String(count), unscoped }], rowCount: 1 };
			}
		}
		if (sql.includes('WITH owner AS') && sql.includes('caller_floor IS NOT NULL')) {
			const [topic, size] = values;
			if (!callerFloors.has(topic)) return { rows: [], rowCount: 0 };
			const expired = rows.filter(row => row.topic === topic).sort((a, b) => b.seq - a.seq).slice(size);
			const removed = new Set(expired);
			rows = rows.filter(row => !removed.has(row));
			if (expired.length) callerFloors.set(topic, Math.max(callerFloors.get(topic), expired[0].seq));
			return { rows: [], rowCount: expired.length ? 1 : 0 };
		}

		// Batched epoch read (resume hook): SELECT topic, COALESCE(epoch, 0)
		// FROM *_seq WHERE topic = ANY($1). Topics with no seq row are simply
		// absent from the result (the store reads them as the baseline 0).
		if (sql.startsWith('SELECT') && sql.includes('AS epoch') && sql.includes('_seq') && sql.includes('WHERE topic = ANY($1)')) {
			const rows = [];
			for (const topic of values[0] || []) {
				if (seqCounters.has(topic) && !replayForgotten(topic)) {
					rows.push({ topic, epoch: String(epochCounters.get(topic) || 0) });
				}
			}
			return { rows, rowCount: rows.length };
		}

		// Epoch read-through: SELECT COALESCE(epoch, 0) FROM *_seq WHERE topic = $1.
		// A topic with no seq row reads the baseline 0.
		if (sql.startsWith('SELECT') && sql.includes('AS epoch') && sql.includes('_seq') && sql.includes('WHERE topic = $1')) {
			const topic = values[0];
			if (seqCounters.has(topic) && (!vacantUntil.has(topic) || replaySeq(topic) > 0)) {
				return { rows: [{ epoch: String(epochCounters.get(topic) || 0) }], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// clearTopic upsert: keep the seq-table row, reset seq to 0, take the
		// drawn epoch ($2), or the next value when it equals the stored one.
		if (
			sql.includes('INSERT INTO') &&
			sql.includes('_seq') &&
			sql.includes('ON CONFLICT') &&
			sql.includes('EXCLUDED.epoch') &&
			sql.includes('RETURNING epoch')
		) {
			const topic = values[0];
			const created = !seqCounters.has(topic) || vacantUntil.has(topic);
			const drawn = Number(values[1]);
			const next = seqCounters.get(topic) === 0 && !replayForgotten(topic) ? epochCounters.get(topic)
				: epochCounters.get(topic) === drawn ? (drawn % 4294967295) + 1 : drawn;
			callerFloors.delete(topic);
			vacantUntil.delete(topic);
			epochCounters.set(topic, next);
			// Keep the row with seq reset to 0 so the next publish's UPDATE
			// branch issues seq = 1 and carries this epoch forward.
			seqCounters.set(topic, 0);
			lastUsedAt.set(topic, now());
			return { rows: [{ epoch: String(next), created }], rowCount: 1 };
		}

		// maxTopics eviction: topic rows past the newest $1 by last use, at
		// most $2, dropped with their events. RETURNING the evicted topics.
		if (sql.startsWith('WITH cutoff AS') && sql.includes('last_used_at DESC')) {
			const keep = parseInt(values[0], 10);
			const limit = parseInt(values[1], 10);
			const victims = replayTopicsByUse().slice(keep, keep + limit);
			dropReplayTopics(victims);
			return { rows: victims.map((topic) => ({ topic })), rowCount: victims.length };
		}

		// The cleanup's eviction cutoff: the newest row past the cap.
		if (sql.startsWith('SELECT last_used_at::text AS at, topic FROM') && sql.includes('OFFSET $1 LIMIT 1')) {
			const topic = replayTopicsByUse()[parseInt(values[0], 10)];
			return topic === undefined
				? { rows: [], rowCount: 0 }
				: { rows: [{ at: String(lastUsedAt.get(topic) ?? 0), topic }], rowCount: 1 };
		}

		// Cleanup eviction batch: rows at or below the cutoff, at most $3.
		if (sql.startsWith('WITH victims AS') && sql.includes('::timestamptz')) {
			const at = Number(values[0]);
			const cut = String(values[1]);
			const limit = parseInt(values[2], 10);
			const victims = [...seqCounters.keys()].filter((topic) => {
				const used = lastUsedAt.get(topic) ?? 0;
				if (vacantUntil.has(topic)) return false;
				return used < at || (used === at && topic <= cut);
			}).slice(0, limit);
			dropReplayTopics(victims);
			return { rows: victims.map((topic) => ({ topic })), rowCount: victims.length };
		}

		// Topic count for the over-cap report.
		if (sql.startsWith('SELECT count(*)::bigint AS n FROM') && sql.includes('_seq')) {
			return { rows: [{ n: String(replayTopicsByUse().length) }], rowCount: 1 };
		}

		// Idle topic expiry: rows not used for $1 seconds, oldest first, at
		// most $2, deleted with their events.
		if (sql.includes('WITH idle AS') && sql.includes('last_used_at <')) {
			const cutoff = now() - parseInt(values[0], 10) * 1000;
			const limit = parseInt(values[1], 10);
			const idle = [...seqCounters.keys()]
				.filter((topic) => !vacantUntil.has(topic) && (lastUsedAt.get(topic) ?? 0) < cutoff)
				.sort((a, b) => (lastUsedAt.get(a) ?? 0) - (lastUsedAt.get(b) ?? 0))
				.slice(0, limit);
			dropReplayTopics(idle);
			for (const topic of idle) lastUsedAt.set(topic, -Infinity);
			return { rows: idle.map((topic) => ({ topic })), rowCount: idle.length };
		}

		// Batch CTE publish: UNNEST arrays -> per-topic seq bump + multi-row
		// insert in one statement. Mirrors the single-publish branches exactly:
		// a topic with no seq row seeds seq=n under its drawn epoch (INSERT
		// branch); an existing row takes seq+=n and carries its epoch forward
		// (UPDATE branch). Both stamp the last use. Per-topic seqs are assigned
		// contiguously in caller order. Returns one row per distinct topic:
		// { topic, new_high, epoch, created }.
		// A topic that expired after the ttl has no last use, one that maxTopics dropped has.
		const inUse = (topic) => lastUsedAt.get(topic) !== -Infinity;
		if (sql.includes('UNNEST') && sql.includes('ON CONFLICT') && sql.includes('new_high')) {
			const [batchTopics, batchEvents, batchDatas, batchUserIds, batchEpochs] = values;
			const data = batchDatas.map(parseJsonb);
			for (const topic of batchTopics) {
				if (callerFloors.has(topic) && replaySeq(topic)) throw replayRefusal('P0RS1', replaySeq(topic));
			}
			const perTopic = new Map();
			for (let i = 0; i < batchTopics.length; i++) {
				const topic = batchTopics[i];
				if (!perTopic.has(topic)) perTopic.set(topic, []);
				perTopic.get(topic).push(i);
			}
			const out = [];
			for (const [topic, indexes] of perTopic) {
				const hadRow = seqCounters.has(topic) && !vacantUntil.has(topic);
				const base = replaySeq(topic);
				const returned = !hadRow && base > 0 && inUse(topic);
				const high = base + indexes.length;
				seqCounters.set(topic, high);
				if (!base) callerFloors.delete(topic);
				lastUsedAt.set(topic, now());
				let epoch;
				if (!hadRow && (!vacantUntil.has(topic) || replayForgotten(topic))) {
					epoch = Math.min(...indexes.map((i) => Number(batchEpochs[i])));
					epochCounters.set(topic, epoch);
				} else {
					epoch = epochCounters.get(topic) || 0;
				}
				vacantUntil.delete(topic);
				let seq = base;
				for (const i of indexes) {
					seq += 1;
					rows.push({
						svti_replay_id: nextId++,
						topic,
						seq,
						event: batchEvents[i],
						data: data[i],
						user_id: batchUserIds?.[i] ?? null,
						created_at: new Date(now()) // determinism-allow: created_at is the seam clock (now()) as a Date
					});
				}
				out.push({ topic, new_high: String(high), n: String(indexes.length), epoch: String(epoch), opened: hadRow ? 0 : returned ? 2 : 1 });
			}
			return { rows: out, rowCount: out.length };
		}

		// CTE publish: atomic seq increment + insert in one query.
		// The reset edge is the INSERT branch (a topic with no seq row, i.e.
		// brand-new, evicted, expired or globally cleared): seq starts at 1
		// under the next generation. An existing row takes the UPDATE branch
		// (seq + 1) and carries its epoch forward unchanged, so steady-state
		// publishes never move the epoch. Both branches stamp the last use.
		if (sql.includes('WITH bumped AS') && sql.includes('ON CONFLICT') && sql.includes('RETURNING seq')) {
			const topic = values[0];
			const hadRow = seqCounters.has(topic) && !vacantUntil.has(topic);
			const current = replaySeq(topic);
			const returned = !hadRow && current > 0 && inUse(topic);
			const data = parseJsonb(values[2]);
			const given = values[5];
			if (current && callerFloors.has(topic) !== (given != null)) throw replayRefusal('P0RS1', current);
			if (given != null && given <= current) throw replayRefusal('P0RS2', current);
			if (!current) {
				if (given != null) callerFloors.set(topic, given - 1);
				else callerFloors.delete(topic);
			}
			const next = given ?? current + 1;
			seqCounters.set(topic, next);
			lastUsedAt.set(topic, now());
			let epoch;
			if (!hadRow && (!vacantUntil.has(topic) || replayForgotten(topic))) {
				epoch = Number(values[4]);
				epochCounters.set(topic, epoch);
			} else {
				epoch = epochCounters.get(topic) || 0;
			}
			vacantUntil.delete(topic);
			const row = {
				svti_replay_id: nextId++,
				topic,
				seq: next,
				event: values[1],
				data,
				user_id: values[3] ?? null,
				created_at: new Date(now()) // determinism-allow: created_at is the seam clock (now()) as a Date
			};
			rows.push(row);
			return { rows: [{ seq: String(next), epoch: String(epoch), opened: hadRow ? 0 : returned ? 2 : 1 }], rowCount: 1 };
		}

		// INSERT INTO *_seq (atomic sequence generation)
		if (sql.includes('ON CONFLICT') && sql.includes('RETURNING seq')) {
			const topic = values[0];
			const current = seqCounters.get(topic) || 0;
			const next = current + 1;
			seqCounters.set(topic, next);
			return { rows: [{ seq: String(next) }], rowCount: 1 };
		}

		// INSERT
		if (sql.startsWith('INSERT INTO')) {
			const row = {
				svti_replay_id: nextId++,
				topic: values[0],
				seq: parseInt(values[1], 10),
				event: values[2],
				data: parseJsonb(values[3]),
				created_at: new Date(now()) // determinism-allow: created_at is the seam clock (now()) as a Date
			};
			rows.push(row);
			return { rows: [row], rowCount: 1 };
		}

		// Replay gap-fill: the seq counter and the rows above $2 in one
		// statement (one snapshot). A LEFT JOIN row with null columns carries
		// the counter when no row is newer than $2.
		if (sql.includes('LEFT JOIN LATERAL') && sql.includes('current_seq')) {
			const topic = values[0];
			const since = parseInt(values[1], 10);
			if (!seqCounters.has(topic) || replayForgotten(topic)) return { rows: [], rowCount: 0 };
			const head = { caller_floor: callerFloors.get(topic) ?? null, current_seq: String(seqCounters.get(topic)), epoch: String(epochCounters.get(topic) ?? 0), vacant_until: vacantUntil.get(topic) ?? null };
			const result = rows
				.filter((r) => r.topic === topic && r.seq > since &&
					(head.caller_floor != null || r.seq > head.current_seq - values[5]) &&
					(values[2] == null || values[2] === Number(head.epoch) || (values[3] && head.caller_floor != null)))
				.sort((a, b) => a.seq - b.seq)
				.map((r) => ({ ...head, seq: String(r.seq), topic: r.topic, event: r.event, data: r.data }));
			if (values[4] != null) result.splice(Number(values[4]));
			if (result.length === 0) result.push({ ...head, seq: null, topic: null, event: null, data: null });
			return { rows: result, rowCount: result.length };
		}

		// SELECT COALESCE(seq, 0) FROM _seq table
		if (sql.includes('current_seq') && sql.includes('_seq')) {
			const topic = values[0];
			if (seqCounters.has(topic)) {
				const seq = replaySeq(topic);
				return { rows: [{ current_seq: String(seq) }], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// SELECT COALESCE(MAX(seq)
		if (sql.includes('MAX(seq)')) {
			const topic = values[0];
			const topicRows = rows.filter((r) => r.topic === topic);
			const maxSeq = topicRows.reduce((max, r) => Math.max(max, r.seq), 0);
			return { rows: [{ max_seq: String(maxSeq) }], rowCount: 1 };
		}

		// SELECT COUNT
		if (sql.includes('COUNT(*)')) {
			const topic = values[0];
			const message_count = rows.filter((r) => r.topic === topic).length;
			return { rows: [{ message_count }], rowCount: 1 };
		}

		// SELECT seq FROM ... WHERE topic = $1 AND seq >= $2 ORDER BY seq ASC LIMIT 1 (gap probe)
		if (sql.startsWith('SELECT seq FROM') && sql.includes('seq >=') && sql.includes('LIMIT 1')) {
			const topic = values[0];
			const target = parseInt(values[1], 10);
			const matches = rows
				.filter((r) => r.topic === topic && r.seq >= target)
				.sort((a, b) => a.seq - b.seq);
			if (matches.length > 0) {
				return { rows: [{ seq: String(matches[0].seq) }], rowCount: 1 };
			}
			return { rows: [], rowCount: 0 };
		}

		// SELECT seq, topic, event, data ... WHERE topic = $1 AND seq > the
		// later of $2 and the counter's window start
		if (sql.includes('SELECT seq, topic, event, data')) {
			const topic = values[0];
			let since = parseInt(values[1], 10);
			if (!callerFloors.has(topic)) since = Math.max(since, (seqCounters.get(topic) ?? 0) - values[2]);
			const result = rows
				.filter((r) => r.topic === topic && r.seq > since)
				.sort((a, b) => a.seq - b.seq)
				.map((r) => ({
					seq: String(r.seq),
					topic: r.topic,
					event: r.event,
					data: r.data
				}));
			return { rows: result, rowCount: result.length };
		}

		// Right-to-erasure purge:
		//   DELETE FROM table WHERE user_id = $1
		//     [AND left(topic, char_length($2)) =  $2]   tenant scope
		//     [AND left(topic, char_length($2)) <> $2]   untenanted scope
		//
		// The tenant predicate is MODELLED, not ignored. Matching only the
		// `user_id` half would report a cross-tenant erasure as correct - the
		// exact defect this scope exists to close - and the suite would pass
		// against semantics production does not have.
		if (sql.startsWith('DELETE FROM') && sql.includes('WHERE user_id = $1')) {
			const userId = values[0];
			const scopedEq = sql.includes('left(topic, char_length($2)) = $2');
			const scopedNe = sql.includes('left(topic, char_length($2)) <> $2');
			const prefix = values[1];
			const inScope = (r) => {
				if (!scopedEq && !scopedNe) return true;
				const t = r.topic;
				if (typeof t !== 'string' || typeof prefix !== 'string') return false;
				// `left(t, char_length(p)) = p` is exactly `t.startsWith(p)`.
				return scopedEq ? t.startsWith(prefix) : !t.startsWith(prefix);
			};
			let count = 0;
			for (let i = rows.length - 1; i >= 0; i--) {
				if (rows[i].user_id === userId && inScope(rows[i])) {
					rows.splice(i, 1);
					count++;
				}
			}
			return { rows: [], rowCount: count };
		}

		if (sql.includes('AS t(topic, cutoff, epoch)') && sql.includes('r.seq <= t.cutoff')) {
			const [topics, cutoffs, epochs] = values;
			const eligible = new Map();
			for (let i = 0; i < topics.length; i++) {
				if (Number(epochs[i]) === epochCounters.get(topics[i]) && !callerFloors.has(topics[i])) {
					eligible.set(topics[i], Number(cutoffs[i]));
				}
			}
			const before = rows.length;
			rows = rows.filter(row => !eligible.has(row.topic) || row.seq > eligible.get(row.topic));
			return { rows: [], rowCount: before - rows.length };
		}

		// Seq-based inline trim: DELETE WHERE topic = $1 AND seq <= $2
		if (sql.includes('DELETE FROM') && sql.includes('seq <=') && !sql.includes('OFFSET') && !sql.includes('cutoff_seq')) {
			const topic = values[0];
			if (sql.includes('epoch = $3') && (values[2] == null || Number(values[2]) !== epochCounters.get(topic) || callerFloors.has(topic))) {
				return { rows: [], rowCount: 0 };
			}
			const cutoffSeq = parseInt(values[1], 10);
			const before = rows.length;
			rows = rows.filter((r) => r.topic !== topic || r.seq > cutoffSeq);
			return { rows: [], rowCount: before - rows.length };
		}

		// Range-based inline trim: DELETE WHERE topic = $1 AND seq <= (SELECT ... OFFSET $2 LIMIT 1)
		if (sql.includes('DELETE FROM') && sql.includes('seq <=') && sql.includes('OFFSET')) {
			const topic = values[0];
			const offset = parseInt(values[1], 10);
			const topicRows = rows
				.filter((r) => r.topic === topic)
				.sort((a, b) => b.seq - a.seq);
			if (offset < topicRows.length) {
				const cutoffSeq = topicRows[offset].seq;
				const before = rows.length;
				rows = rows.filter((r) => r.topic !== topic || r.seq > cutoffSeq);
				return { rows: [], rowCount: before - rows.length };
			}
			return { rows: [], rowCount: 0 };
		}

		// Range-based periodic cleanup: DELETE using OFFSET-based cutoff per topic
		if (sql.includes('DELETE FROM') && sql.includes('cutoff_seq') && sql.includes('DISTINCT topic')) {
			const offset = parseInt(values[0], 10);
			const topics = [...new Set(rows.map((r) => r.topic))];
			let totalRemoved = 0;
			for (const topic of topics) {
				const topicRows = rows
					.filter((r) => r.topic === topic)
					.sort((a, b) => b.seq - a.seq);
				if (offset < topicRows.length) {
					const cutoffSeq = topicRows[offset].seq;
					const before = rows.length;
					rows = rows.filter((r) => r.topic !== topic || r.seq > cutoffSeq);
					totalRemoved += before - rows.length;
				}
			}
			return { rows: [], rowCount: totalRemoved };
		}

		// DELETE FROM table WHERE topic = $1 AND svti_replay_id NOT IN (... LIMIT $2)
		if (sql.includes('DELETE FROM') && sql.includes('NOT IN') && sql.includes('LIMIT')) {
			const topic = values[0];
			const limit = parseInt(values[1], 10);
			const topicRows = rows
				.filter((r) => r.topic === topic)
				.sort((a, b) => b.seq - a.seq);
			const keepIds = new Set(topicRows.slice(0, limit).map((r) => r.svti_replay_id));
			const before = rows.length;
			rows = rows.filter((r) => r.topic !== topic || keepIds.has(r.svti_replay_id));
			return { rows: [], rowCount: before - rows.length };
		}

		// DELETE FROM *_seq WHERE topic = $1
		if (sql.includes('DELETE FROM') && sql.includes('_seq') && sql.includes('WHERE topic')) {
			const topic = values[0];
			seqCounters.delete(topic);
			epochCounters.delete(topic);
			lastUsedAt.delete(topic);
			return { rows: [], rowCount: 1 };
		}

		// DELETE FROM table WHERE topic = $1
		if (sql.includes('DELETE FROM') && sql.includes('WHERE topic')) {
			const topic = values[0];
			const before = rows.length;
			rows = rows.filter((r) => r.topic !== topic);
			return { rows: [], rowCount: before - rows.length };
		}

		// DELETE FROM *_seq (clear all sequence rows)
		if (sql.includes('DELETE FROM') && sql.includes('_seq')) {
			const before = seqCounters.size;
			seqCounters.clear();
			epochCounters.clear();
			vacantUntil.clear();
			callerFloors.clear();
			lastUsedAt.clear();
			return { rows: [], rowCount: before };
		}

		// DELETE FROM table (clear all)
		if (sql.startsWith('DELETE FROM')) {
			const before = rows.length;
			rows = [];
			return { rows: [], rowCount: before };
		}

		return { rows: [], rowCount: 0 };
	}

	// ----- Row-lock helpers (SKIP LOCKED model). ------------------------------

	function lockKey(kind, rowKey) {
		return kind + ':' + rowKey;
	}

	function isRowLockedByOther(kind, rowKey, connId) {
		const holder = rowLocks.get(lockKey(kind, rowKey));
		return holder !== undefined && holder !== connId;
	}

	function lockRow(kind, rowKey, connId) {
		rowLocks.set(lockKey(kind, rowKey), connId);
	}

	function releaseRowLocks(connId) {
		for (const [k, holder] of rowLocks) {
			if (holder === connId) rowLocks.delete(k);
		}
	}

	// FIFO order for pending-task claims: oldest created_at first, insertion
	// order as a stable tie-break so claims are deterministic under a virtual
	// clock that can stamp several rows with the same now() value.
	function byCreatedThenIns(a, b) {
		return a.created_at - b.created_at || a._ins - b._ins;
	}

	// Strip a delimited SQL identifier ("name" -> name, ""x"" -> "x"). Bare
	// identifiers pass through unchanged.
	function unquoteIdent(token) {
		if (token.length >= 2 && token[0] === '"' && token[token.length - 1] === '"') {
			return token.slice(1, -1).replace(/""/g, '"');
		}
		return token;
	}

	// Strip a single-quoted SQL string literal ('x' -> x, ''y'' -> 'y').
	function unquoteLiteral(token) {
		if (token.length >= 2 && token[0] === "'" && token[token.length - 1] === "'") {
			return token.slice(1, -1).replace(/''/g, "'");
		}
		return token;
	}

	// Build a dedicated client (the LISTEN/NOTIFY connection notify.js opens
	// via createClient()). It carries its own connection identity so its
	// advisory locks and row locks are distinct from the pool's, and an
	// onNotification listener registry mirroring the pg.Client event surface.
	function makeDedicatedClient() {
		const connId = nextConnId++;
		const listeners = new Map();
		const txState = { inTx: false, aborted: false };
		let open = false;
		const dedicated = {
			_connId: connId,
			_markClosed() { open = false; },
			_emit(event, arg) {
				const fns = listeners.get(event);
				if (!fns) return;
				for (const fn of [...fns]) fn(arg);
			},
			on(event, fn) {
				if (!listeners.has(event)) listeners.set(event, new Set());
				listeners.get(event).add(fn);
				return dedicated;
			},
			removeListener(event, fn) {
				listeners.get(event)?.delete(fn);
				return dedicated;
			},
			async connect() {
				open = true;
				txState.inTx = false;
				txState.aborted = false;
			},
			async query(textOrObj, vals) {
				return runQuery(textOrObj, vals, connId, dedicated, txState);
			},
			async end() {
				open = false;
				txState.inTx = false;
				txState.aborted = false;
				// Session end releases this connection's advisory + row locks
				// and drops it from every channel it was listening on, matching
				// Postgres session-scoped semantics.
				releaseConn(connId);
				for (const set of channelListeners.values()) set.delete(dedicated);
				listeners.clear();
			},
			_isOpen() { return open; }
		};
		return dedicated;
	}

	function releaseConn(connId) {
		schemaQuery.release(connId);
		for (const [key, owner] of transactionLocks) if (owner === connId) transactionLocks.delete(key);
		for (const [lockId, holder] of advisoryLocks) {
			if (holder === connId) advisoryLocks.delete(lockId);
		}
		releaseRowLocks(connId);
	}

	const client = {
		async check() { return { serverVersionNum: 160015 }; },
		// `pool.connect()` returns a pinned-connection wrapper. The pinned
		// connection has its own connection identity, so row locks a claim CTE
		// takes inside its BEGIN..COMMIT window stay held against concurrent
		// claimers until the transaction ends (release() also drops them, in
		// case a caller forgets to COMMIT/ROLLBACK). The shared autocommit
		// `client.query()` path (connId 0) releases its locks per statement.
		pool: {
			async connect() {
				const connId = nextConnId++;
				const txState = { inTx: false, aborted: false };
				return {
					query: async (textOrObj, vals) =>
						runQuery(textOrObj, vals, connId, null, txState),
					release: (error) => {
						txState.inTx = false;
						txState.aborted = false;
						if (error) releaseConn(connId);
						else {
							releaseRowLocks(connId);
							for (const [key, owner] of transactionLocks) if (owner === connId) transactionLocks.delete(key);
						}
					}
				};
			}
		},

		async connect() { return client.pool.connect(); },

		async query(textOrObj, values) {
			// The shared client is autocommit: connId 0, no transaction window,
			// so each statement's row locks are released the moment it returns.
			return runQuery(textOrObj, values, 0, null, null);
		},

		// Dedicated LISTEN/NOTIFY connection (notify.js opens one via this).
		createClient() {
			return makeDedicatedClient();
		},

		async end() {},

		// Test helpers
		_getRows() { return rows; },
		_getSeqCounters() { return seqCounters; },
		_getIdemRows() { return idemRows; },
		_getTaskRows() { return taskRows; },
		_getReceiptRows() { return receiptRows; },
		_getJobRows() { return jobRows; },
		_getAlarmRows() { return alarmRows; },
		_getAdvisoryLocks() { return advisoryLocks; },
		_getRowLocks() { return rowLocks; },
		_getChannelListeners() { return channelListeners; },
		// Fire a NOTIFY as if a foreign session emitted it (the trigger /
		// pg_notify side notify.js does not own). Delivers to every dedicated
		// client currently LISTENing on the channel.
		_notify(channel, payload) { deliverNotification(channel, payload); },
		// Deterministic query fault injection controls (40001, 40P01, DISCONNECT, 57P01, 57P03).
		_injectFault(spec) { faultController.injectFault(spec); },
		_setQueryFaults(faults) { faultController.setConfig(faults); },
		_clearFaults() { faultController.clear(); },
		_faultStats() { return faultController.stats(); },
		_reset() {
			rows = [];
			nextId = 1;
			tableCreated = false;
			tableColumns.clear();
			seqCounters.clear();
			epochCounters.clear();
			vacantUntil.clear();
			callerFloors.clear();
			lastUsedAt.clear();
			idemRows.clear();
			taskRows.clear();
			taskInsSeq = 1;
			receiptRows.clear();
			jobRows.clear();
			samplerLeases.clear();
			jobNextId = 1;
			alarmRows.clear();
			alarmGenerations.clear();
			advisoryLocks.clear();
			transactionLocks.clear();
			rowLocks.clear();
			channelListeners.clear();
			nextConnId = 1;
			faultController.clear();
			faultController.resetStats();
		}
	};
	return client;
}
