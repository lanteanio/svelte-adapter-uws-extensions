/**
 * Postgres-backed idempotency store.
 *
 * Caches the result of an effectful operation under a stable key so that
 * retries within `ttlSeconds` return the original outcome rather than re-executing.
 * Same contract as the Redis backend, durable on disk.
 *
 * Three states are exposed via the `acquire(idempotencyKey)` return value:
 *   - acquired: the caller owns the slot; runs the work, then `commit(result)` or `abort()`.
 *   - pending:  another caller acquired the slot and has not committed yet.
 *   - result:   a previous run committed; the cached result is returned.
 *
 * A short `acquireTtl` (default 60s) bounds how long a pending row lives so
 * a crashed owner cannot deadlock the key. On `commit` the long `ttlSeconds`
 * (default 48h) governs the cache lifetime. The periodic cleanup job
 * deletes rows whose `expires_at` has passed, so stale pending rows
 * naturally clear without manual intervention.
 *
 * Table schema (migrated automatically if autoMigrate is true):
 *   svti_idempotency (
 *     svti_idempotency_key TEXT        PRIMARY KEY,
 *     status               TEXT        NOT NULL,
 *     result               JSONB,
 *     expires_at           TIMESTAMPTZ NOT NULL
 *   )
 *   + index on (expires_at) for cheap cleanup
 *
 * @module svelte-adapter-uws-extensions/postgres/idempotency
 */

import { taskAcquisition } from '../shared/task-slot.js';
import { sendRegardless } from '../shared/breaker-admission.js';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { decodeJsonb, encodeJsonb } from './_jsonb.js';
import { createStoreSchema } from './migrations.js';
import { pastLimit, refusedBeforeAdmission, rejectedStatement } from './_pool-operations.js';
import { retryRelease } from '../shared/retry-release.js';
import { withBreaker, pgFailure } from './_breaker.js';
import { userIdText } from '../shared/forget-identity.js';
import { randomUuid, monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';
import { scheduleCleanup, sweepFailureCode, sweepFailureSnapshot } from './_cleanup.js';
import { MAX_IDEMPOTENCY_KEY_LENGTH, MAX_IDEMPOTENCY_TTL_SECONDS as MAX_TTL_SECONDS } from '../shared/caps.js';
import { IdempotencyResultTooLargeError, IdempotencyLeaseLostError } from '../shared/errors.js';
import { defineOptions, describeValue, option } from '../shared/options.js';

export { IdempotencyResultTooLargeError, IdempotencyLeaseLostError };

const DEFAULT_MAX_RESULT_BYTES = 256 * 1024;

// Standard 8 KiB PostgreSQL pages allow 2704 bytes per B-tree entry.
// The index tuple and the text length header take 8 and 4 bytes.
const MAX_KEY_BYTES = 2692;
// The ownership index has two length headers and up to three alignment
// bytes, or a NULL bitmap and one length header when one ID is absent.
const MAX_OWNER_BYTES = 2684;

function validateText(value, field) {
	if (value === null) return;
	if (value.includes('\0')) throw new Error(`postgres idempotency: ${field} must not contain NUL`);
	if (!value.isWellFormed()) throw new Error(`postgres idempotency: ${field} must be well-formed Unicode`);
}

// A UTF-16 code unit takes at most three bytes. Only long text needs counting.
function exceedsBytes(text, max) {
	return text.length * 3 > max && Buffer.byteLength(text) > max;
}

/**
 * @typedef {Object} PgIdempotencyOptions
 * @property {string} [table='svti_idempotency'] - Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`.
 * @property {number} [ttlSeconds=172800] - Result cache lifetime in seconds. Default 48 hours.
 * @property {number} [acquireTtl=60] - Pending-slot lifetime in seconds. Default 60 seconds.
 * @property {number} [maxResultBytes=262144] - Cap on the JSON-encoded byte length
 *   of a committed result. Past the cap, `commit(result)` rejects with
 *   `IdempotencyResultTooLargeError` (`code: 'IDEMPOTENCY_RESULT_TOO_LARGE'`) and
 *   the row is left in the pending state for the `acquireTtl` to expire. Same
 *   default and semantics as the Redis backend so the two stores are
 *   drop-in interchangeable. Pass `Infinity` to disable.
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {number} [cleanupInterval=60000] - Maximum jitter delay between bounded maintenance passes (ms). 0 disables.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional circuit breaker.
 * @property {any} [metrics] - Optional metrics registry (Prometheus).
 */

/**
 * @typedef {Object} PgIdempotencyStore
 * @property {(key: string, ttlSec?: number, meta?: { user?: string | number | bigint, tenant?: string | null }) => Promise<import('../redis/idempotency.js').IdempotencySlot>} acquire
 * @property {(key: string) => Promise<void>} purge
 * @property {(tenantId: string | null, userId: string) => Promise<number>} purgeUser - Right-to-erasure: delete this user's rows.
 * @property {() => Promise<void>} clear
 * @property {() => void} destroy - Stop the cleanup timer.
 */

const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createIdempotencyStore',
	label: 'postgres idempotency',
	types: 'PgIdempotencyOptions in postgres/idempotency.d.ts'
}, {
	table: option.known,
	ttlSeconds: option.known,
	acquireTtl: option.known,
	maxResultBytes: option.known,
	autoMigrate: option.boolean,
	cleanupInterval: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Postgres-backed idempotency store.
 *
 * @param {import('./index.js').PgClient} client
 * @param {PgIdempotencyOptions} [options]
 * @returns {PgIdempotencyStore}
 */
export function createIdempotencyStore(client, options = {}) {
	options = validateOptions(options);
	if (options.ttlSeconds !== undefined) {
		if (typeof options.ttlSeconds !== 'number' || options.ttlSeconds < 1 || !Number.isInteger(options.ttlSeconds) || options.ttlSeconds > MAX_TTL_SECONDS) {
			throw new Error(`postgres idempotency: ttlSeconds must be a positive integer at most ${MAX_TTL_SECONDS}, got ${describeValue(options.ttlSeconds)}`);
		}
	}
	if (options.acquireTtl !== undefined) {
		if (typeof options.acquireTtl !== 'number' || options.acquireTtl < 1 || !Number.isInteger(options.acquireTtl) || options.acquireTtl > MAX_TTL_SECONDS) {
			throw new Error(`postgres idempotency: acquireTtl must be a positive integer at most ${MAX_TTL_SECONDS}, got ${describeValue(options.acquireTtl)}`);
		}
	}
	const maxResultBytes = options.maxResultBytes ?? DEFAULT_MAX_RESULT_BYTES;
	if (maxResultBytes !== Infinity && (!Number.isInteger(maxResultBytes) || maxResultBytes < 1)) {
		throw new Error(`postgres idempotency: maxResultBytes must be a positive integer or Infinity, got ${describeValue(maxResultBytes)}`);
	}

	const rawTable = options.table || 'svti_idempotency';
	assertSafeTableName(rawTable, 'postgres idempotency');
	const table = rawTable.toLowerCase();
	const ttl = options.ttlSeconds || 48 * 3600;
	const acquireTtl = options.acquireTtl || 60;
	const autoMigrate = options.autoMigrate !== false;
	const cleanupInterval = options.cleanupInterval !== undefined ? options.cleanupInterval : 60000;

	const b = options.breaker;
	const m = options.metrics;
	const mAcquired = m?.counter('idempotency_acquired_total', 'Slots acquired (caller runs work)');
	const mHits = m?.counter('idempotency_hits_total', 'Cached results returned');
	const mPending = m?.counter('idempotency_pending_total', 'Slots reported as pending');
	const mCommits = m?.counter('idempotency_commits_total', 'Results committed');
	const mAborts = m?.counter('idempotency_aborts_total', 'Slots aborted');

	// In-flight dedup strictly for ttlSec === 0 owners so concurrent callers
	// receive the committed result without persisting any post-commit cache.
	/** @type {Map<string, { key: string, userId: string | null, tenantId: string | null, expiresAt: number, promise: Promise<{ committed: true, value: unknown } | { committed: false, fallbackToDb?: boolean, error?: unknown }>, resolve: (outcome: { committed: true, value: unknown } | { committed: false, fallbackToDb?: boolean, error?: unknown }) => void, timer: any, settled: boolean }>} */
	const inFlightZeroTtl = new Map();

	function settleZeroTtl(entry, outcome) {
		if (!entry || entry.settled) return;
		entry.settled = true;
		if (entry.timer !== null) {
			clearTimer(entry.timer);
			entry.timer = null;
		}
		if (inFlightZeroTtl.get(entry.key) === entry) {
			inFlightZeroTtl.delete(entry.key);
		}
		entry.resolve(outcome);
	}

	function registerZeroTtl(key, userId, tenantId) {
		const previous = inFlightZeroTtl.get(key);
		if (previous) settleZeroTtl(previous, { committed: false });
		let resolve;
		const promise = new Promise((r) => { resolve = r; });
		const delayMs = Math.min(0x7fffffff, acquireTtl * 1000);
		const entry = { key, userId, tenantId, expiresAt: monotonicNow() + delayMs, promise, resolve, timer: null, settled: false };
		entry.timer = setTimer(() => settleZeroTtl(entry, { committed: false }), delayMs);
		entry.timer?.unref?.();
		inFlightZeroTtl.set(key, entry);
		return entry;
	}

	const schema = createStoreSchema(client, 'idempotency', table, autoMigrate);
	const ensureTable = schema.ensure;

	if (autoMigrate) schema.ready().catch(() => {});


	function validateKey(idempotencyKey) {
		if (typeof idempotencyKey !== 'string' || idempotencyKey.length === 0) {
			throw new Error('postgres idempotency: idempotencyKey must be a non-empty string');
		}
		if (idempotencyKey.length > MAX_IDEMPOTENCY_KEY_LENGTH) {
			throw new Error('postgres idempotency: idempotencyKey must be at most ' + MAX_IDEMPOTENCY_KEY_LENGTH + ' characters');
		}
		validateText(idempotencyKey, 'idempotencyKey');
	}

	const failedSweeps = {};
	const cleanup = scheduleCleanup({
		client, table, kind: 'idempotency', interval: cleanupInterval, metrics: m,
		ready: ensureTable, healthy: () => !b || b.isHealthy,
		success() { b?.success(); delete failedSweeps.cleanup; },
		failure(error) { failedSweeps.cleanup = sweepFailureCode(error); pgFailure(b, error); },
		async work(budget) {
			while (budget.available) {
				const limit = budget.limit;
				const count = await budget.remove(`WITH expired AS (
					SELECT svti_idempotency_key FROM ${table} WHERE expires_at < now()
					ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED
				) DELETE FROM ${table} r USING expired
				WHERE r.svti_idempotency_key = expired.svti_idempotency_key`, [limit]);
				if (count < limit) break;
			}
		}
	});

	// UPDATE may evaluate a plain time predicate before it waits for a row
	// lock. Take the lock first, then compare the deadline on the server.
	function pendingOwner(token, requireLive) {
		return `(SELECT ${requireLive ? 'expires_at > clock_timestamp()' : 'true'} FROM (
			SELECT expires_at FROM ${table}
			 WHERE svti_idempotency_key = $1 AND owner_token = ${token} AND status = 'pending'
			   FOR UPDATE
		) AS held)`;
	}

	// What ends a slot passes the limit of the client: a refused result would let
	// a retry do the finished work again. acquire() bounds how many there are.
	function commitFor(idempotencyKey, owner, resultTtl, inFlightEntry) {
		const { ownerToken } = owner;
		return async function commit(result) {
			// A first result can still win after expiry if nobody took the row.
			// A second attempt (a smaller receipt after a refused answer) needs
			// the original lease to still be live when the receipt is written.
			const retry = owner.committing;
			owner.committing = true;
			if (resultTtl === 0) {
				let res;
				try {
					res = await withBreaker(b, () => client.query({
						name: 'idem_discard_' + table,
						text: `DELETE FROM ${table} WHERE svti_idempotency_key = $1 AND owner_token = $2 AND status = 'pending'`,
						values: [idempotencyKey, ownerToken]
					}, undefined, pastLimit));
				} catch (error) {
					settleZeroTtl(inFlightEntry, { committed: false });
					throw error;
				}
				if (!res || res.rowCount === 0) {
					settleZeroTtl(inFlightEntry, { committed: false });
					throw new IdempotencyLeaseLostError(idempotencyKey);
				}
				// Box in `{ committed, value }` so a committed thenable is
				// never assimilated by JS Promise resolution.
				settleZeroTtl(inFlightEntry, { committed: true, value: result === undefined ? null : result });
				mCommits?.inc();
				return;
			}
			const payload = JSON.stringify(result === undefined ? null : result);
			if (typeof payload !== 'string') throw new TypeError('postgres idempotency: result must be JSON serializable');
			const bytes = Buffer.byteLength(payload);
			if (bytes > maxResultBytes) {
				// Throw BEFORE writing so the row stays in the pending state.
				// After successful work, leave the lease to expire.
				throw new IdempotencyResultTooLargeError(bytes, maxResultBytes);
			}
			// Token- and status-guarded UPDATE: only commit if this owner still
			// holds the row in the pending state. A stale owner whose acquireTtl
			// expired and whose row a successor took over, or a repeat commit
			// after the row already committed, matches zero rows here - refuse
			// rather than clobber.
			const statement = {
				name: (retry ? 'idem_retry_commit_' : 'idem_commit_') + table,
				text: `UPDATE ${table}
				          SET status = 'committed',
				              result = $2::jsonb,
				              expires_at = clock_timestamp() + ($3 || ' seconds')::interval
				        WHERE svti_idempotency_key = $1 AND owner_token = $4 AND status = 'pending' AND ${pendingOwner('$4', retry)}`,
				values: [idempotencyKey, encodeJsonb(payload), resultTtl, ownerToken]
			};
			const res = await withBreaker(b, () => owner.lease?.commitResult ? owner.lease.commitResult(statement) : client.query(statement, undefined, pastLimit));
			if (!res || res.rowCount === 0) {
				throw new IdempotencyLeaseLostError(idempotencyKey);
			}
			mCommits?.inc();
		};
	}

	function removePending(idempotencyKey, ownerToken) {
		return client.query({
			name: 'idem_abort_' + table,
			text: `DELETE FROM ${table} WHERE svti_idempotency_key = $1 AND owner_token = $2 AND status = 'pending'`,
			values: [idempotencyKey, ownerToken]
		}, undefined, pastLimit);
	}

	// One at a time. Many slots can wait for the end of one outage, and their
	// repeats must not use up the operations the client allows its callers.
	let lastRepeat = Promise.resolve();
	function repeatRemoval(idempotencyKey, ownerToken) {
		const repeat = lastRepeat.then(() => removePending(idempotencyKey, ownerToken));
		lastRepeat = repeat.catch(() => {});
		return repeat;
	}

	function abortFor(idempotencyKey, owner, inFlightEntry, breaker) {
		return async function abort() {
			// Token- and status-guarded DELETE: release the row only if this
			// owner still holds it in the pending state. A token mismatch (a
			// successor re-acquired) or an already-committed row matches zero
			// rows and is a silent no-op.
			try {
				await withBreaker(breaker, () => removePending(idempotencyKey, owner.ownerToken));
				mAborts?.inc();
			} catch (error) {
				// Once a commit was tried, the work may be done.
				if (!owner.committing) retryRelease(client, repeatRemoval, idempotencyKey, owner.ownerToken, acquireTtl * 1000);
				throw error;
			} finally {
				settleZeroTtl(inFlightEntry, { committed: false });
			}
		};
	}

	async function attemptAcquire(idempotencyKey, userId, tenantId, resultTtl) {
		// Insert a fresh pending row, OR take over an existing row whose
		// expires_at has passed (crashed owner / expired cached result).
		// `xmax = 0` distinguishes a fresh insert from a takeover but we
		// only need to know "did we end up owning this row" - both paths
		// return at least one row. user_id/tenant_id ride along (right-to-erasure);
		// a takeover re-stamps them so the columns track the current owner.
		// A distinct owner_token is minted here and re-stamped on takeover, so a
		// prior owner's token no longer matches the row - its commit/abort no-op.
		const ownerToken = randomUuid();
		const values = [idempotencyKey, acquireTtl, userId ?? null, tenantId ?? null, ownerToken];
		let bound = false;
		const insert = {
			name: 'idem_acquire_' + table,
			text: `INSERT INTO ${table} (svti_idempotency_key, status, result, expires_at, user_id, tenant_id, owner_token)
			       VALUES ($1, 'pending', NULL, now() + ($2 || ' seconds')::interval, $3, $4, $5)
			       ON CONFLICT (svti_idempotency_key) DO UPDATE
			         SET status = 'pending',
			             result = NULL,
			             expires_at = now() + ($2 || ' seconds')::interval,
			             user_id = EXCLUDED.user_id,
			             tenant_id = EXCLUDED.tenant_id,
			             owner_token = EXCLUDED.owner_token
			         WHERE ${table}.expires_at < now()
			       RETURNING owner_token, current_database() AS database, tableoid AS relation`,
			// Read only once a connection is about to send the statement.
			get values() { bound = true; return values; }
		};
		let ins;
		try {
			ins = await client.query(insert);
		} catch (error) {
			// The row may be there although the reply never arrived.
			if (bound && !refusedBeforeAdmission(error) && !rejectedStatement(error)) {
				retryRelease(client, repeatRemoval, idempotencyKey, ownerToken, acquireTtl * 1000);
			}
			throw error;
		}

		if (ins.rowCount > 0) {
			if (resultTtl !== 0) {
				settleZeroTtl(inFlightZeroTtl.get(idempotencyKey), { committed: false });
			}
			const row = ins.rows[0];
			return { acquired: true, ownerToken: row.owner_token, database: row.database, relation: row.relation };
		}

		return readSlot(idempotencyKey);
	}

	async function readSlot(idempotencyKey) {
		const sel = await client.query({
			name: 'idem_read_' + table,
			text: `SELECT status, result FROM ${table} WHERE svti_idempotency_key = $1 AND expires_at >= now()`,
			values: [idempotencyKey]
		});

		if (sel.rowCount === 0) {
			return null;
		}

		const row = sel.rows[0];
		if (row.status === 'pending') {
			return { acquired: false, pending: true };
		}
		return { acquired: false, result: decodeJsonb(row.result) };
	}

	return {
		async acquire(idempotencyKey, ttlSec, meta) {
			validateKey(idempotencyKey);
			const resultTtl = ttlSec === undefined ? ttl : ttlSec;
			if (!Number.isInteger(resultTtl) || resultTtl < 0 || resultTtl > MAX_TTL_SECONDS) {
				throw new Error(`postgres idempotency: ttlSec must be a non-negative integer at most ${MAX_TTL_SECONDS}`);
			}
			// The caller's user and tenant identify the row for erasure.
			// Coerce non-null tenant values to string to match purgeUser() and
			// the Redis backend so non-string tenants never miss erasure. An
			// empty tenant is the untenanted scope there too.
			const userId = userIdText(meta?.user);
			const tenantId = String(meta?.tenant ?? '') || null;
			validateText(userId, 'user');
			validateText(tenantId, 'tenant');
			const wideKey = exceedsBytes(idempotencyKey, MAX_KEY_BYTES);
			const wideOwner = exceedsBytes((userId ?? '') + (tenantId ?? ''), MAX_OWNER_BYTES);

			// Coalesce concurrent same-process ttlSec === 0 callers before issuing
			// a DB write so a mid-flight commit cannot race with an incoming waiter
			// and trigger double-execution. Never bypass an already-broken breaker
			// or an expired local lease.
			let inFlightEntry = null;
			if (resultTtl === 0) {
				let retry = false;
				while (!b || b.state !== 'broken') {
					const existing = inFlightZeroTtl.get(idempotencyKey);
					if (!existing) break;
					if (monotonicNow() >= existing.expiresAt) {
						settleZeroTtl(existing, { committed: false });
						break;
					}
					const settled = await existing.promise;
					if (settled.committed) {
						mHits?.inc();
						return { acquired: false, result: settled.value };
					}
					if (!settled.fallbackToDb) {
						mPending?.inc();
						return { acquired: false, pending: true };
					}
					// A failed acquire lets one waiter try for the others. A caller
					// rejects with the second failure it waited through, so a down
					// backend costs two attempts per burst, not one per waiter.
					if (retry) throw settled.error;
					retry = true;
				}
				if (!wideKey && !wideOwner && (!b || b.state !== 'broken')) {
					inFlightEntry = registerZeroTtl(idempotencyKey, userId, tenantId);
				}
			}

			// A refused size is the caller's error, not a verdict on the backend.
			const task = wideKey || wideOwner ? undefined : taskAcquisition(idempotencyKey, b);
			const cacheBreaker = task?.release ? undefined : b;
			let outcome;
			try {
				outcome = await withBreaker(cacheBreaker, async () => {
					await ensureTable();
					// Compression can make older oversized rows fit the index.
					// Read those rows without attempting another insert.
					if (wideKey || wideOwner) return readSlot(idempotencyKey);
					// Retry once if a row was deleted between the conflict and the read.
					return await attemptAcquire(idempotencyKey, userId, tenantId, resultTtl)
						?? await attemptAcquire(idempotencyKey, userId, tenantId, resultTtl)
						?? { acquired: false, pending: true };
				});
			} catch (err) {
				settleZeroTtl(inFlightEntry, { committed: false, fallbackToDb: true, error: err });
				throw err;
			}

			if (!outcome) {
				if (wideKey) throw new Error(`postgres idempotency: idempotencyKey must be at most ${MAX_KEY_BYTES} UTF-8 bytes`);
				throw new Error(`postgres idempotency: user and tenant must total at most ${MAX_OWNER_BYTES} UTF-8 bytes`);
			}
			if (outcome.acquired) {
				mAcquired?.inc();
				if (task) {
					const namespace = ['postgres', outcome.database, outcome.relation, table.toLowerCase()];
					if (task.client === client || (client.pool && task.client.pool === client.pool)) {
						task.lease = outcome.lease = { namespace, table, key: idempotencyKey, token: outcome.ownerToken, inline: resultTtl !== 0 && task.breaker === b };
					} else {
						task.lease = { namespace, shared: !!task.release, current: async status => {
							const check = status === 'pending' ? withBreaker : sendRegardless;
							const res = await check(status === 'pending' ? cacheBreaker : b, () => client.query({
								name: 'idem_owner_' + table,
								text: `SELECT 1 FROM ${table} WHERE svti_idempotency_key = $1 AND owner_token = $2 AND status = $3`,
								values: [idempotencyKey, outcome.ownerToken, status]
							}));
							return res.rowCount > 0;
						} };
					}
				}
				return {
					acquired: true,
					renewAfterMs: Math.min(0x7fffffff, Math.floor(acquireTtl * 1000 / 3)),
					async renew() {
						const res = await withBreaker(cacheBreaker, () => client.query({
							name: 'idem_renew_' + table,
							text: `UPDATE ${table}
							          SET expires_at = GREATEST(expires_at, statement_timestamp() + ($3 || ' seconds')::interval)
							        WHERE svti_idempotency_key = $1 AND owner_token = $2
							          AND status = 'pending' AND ${pendingOwner('$2', true)}`,
							values: [idempotencyKey, outcome.ownerToken, acquireTtl]
						}));
						return res.rowCount === 1;
					},
					commit: commitFor(idempotencyKey, outcome, resultTtl, inFlightEntry),
					abort: abortFor(idempotencyKey, outcome, inFlightEntry, cacheBreaker)
				};
			}
			if (outcome.pending) {
				settleZeroTtl(inFlightEntry, { committed: false });
				mPending?.inc();
				return { acquired: false, pending: true };
			}
			settleZeroTtl(inFlightEntry, { committed: true, value: outcome.result });
			mHits?.inc();
			return { acquired: false, result: outcome.result };
		},

		async purge(idempotencyKey) {
			validateKey(idempotencyKey);
			settleZeroTtl(inFlightZeroTtl.get(idempotencyKey), { committed: false });
			await withBreaker(b, async () => {
				await ensureTable();
				return client.query({
					name: 'idem_purge_' + table,
					text: `DELETE FROM ${table} WHERE svti_idempotency_key = $1`,
					values: [idempotencyKey]
				});
			});
		},

		/**
		 * Right-to-erasure: delete every cached/pending row this user owns.
		 * `tenantId` disambiguates the user across tenants (a userId alone is
		 * insufficient); pass `null` for the untenanted scope. A missing or empty
		 * tenant throws. Rows of earlier versions with an empty tenant belong to
		 * the untenanted scope. Each scope has its own statement, so both use the
		 * (tenant_id, user_id) index.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} rows deleted
		 */
		async purgeUser(tenantId, userId) {
			if (tenantId === undefined || tenantId === '') {
				throw new TypeError('postgres idempotency: purgeUser needs a non-empty tenant id, or null for the untenanted scope');
			}
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			const normalizedTenant = tenantId === null ? null : String(tenantId);
			validateText(userId, 'user');
			validateText(normalizedTenant, 'tenant');
			for (const entry of [...inFlightZeroTtl.values()]) {
				if (entry.userId === userId && entry.tenantId === normalizedTenant) {
					settleZeroTtl(entry, { committed: false });
				}
			}
			return withBreaker(b, async () => {
				await ensureTable();
				const res = await client.query(normalizedTenant === null ? {
					name: 'idem_untenanted_' + table,
					text: `DELETE FROM ${table} WHERE user_id = $1 AND (tenant_id IS NULL OR tenant_id = '')`,
					values: [userId]
				} : {
					name: 'idem_purge_user_' + table,
					text: `DELETE FROM ${table} WHERE user_id = $1 AND tenant_id = $2`,
					values: [userId, normalizedTenant]
				});
				return res.rowCount || 0;
			});
		},

		async clear() {
			for (const entry of [...inFlightZeroTtl.values()]) {
				settleZeroTtl(entry, { committed: false });
			}
			await withBreaker(b, async () => {
				await ensureTable();
				return client.query(`DELETE FROM ${table}`);
			});
		},

		ready: schema.ready,
		status: schema.status,
		recheck: schema.recheck,
		sweepFailures: () => sweepFailureSnapshot(failedSweeps),

		destroy() {
			// Calls still running settle their own waiters, or their unref'd
			// acquireTtl timer does; releasing them here would let a waiter run
			// the work a second time.
			cleanup.stop();
		}
	};
}
