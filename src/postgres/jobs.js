/**
 * Postgres-backed job queue for svelte-adapter-uws.
 *
 * Minimal `SELECT ... FOR UPDATE SKIP LOCKED` queue that works on
 * vanilla Postgres 16+ without any extensions, for the common case of
 * standard managed Postgres without extension support.
 *
 * Pairs with `createTaskRunner` as the "enqueue here, task runner
 * dequeues" pattern. The task runner has full state-machine
 * semantics (idempotency, fence, retry); this queue is a lighter
 * batch-claim primitive. Pick the shape that fits the workload.
 *
 * Table schema (migrated automatically if autoMigrate is true):
 *   svti_jobs (
 *     svti_jobs_id  BIGSERIAL   PRIMARY KEY,
 *     queue         TEXT        NOT NULL,
 *     payload       JSONB,
 *     claimed_at    TIMESTAMPTZ,
 *     claimed_until TIMESTAMPTZ,
 *     claim_token   UUID,
 *     attempts      INTEGER     NOT NULL DEFAULT 0,
 *     created_at    TIMESTAMPTZ DEFAULT now()
 *   )
 *   + partial index on (queue, svti_jobs_id) WHERE claimed_at IS NULL
 *   + index on (claimed_until) for visibility-timeout sweeps
 *
 * @module svelte-adapter-uws-extensions/postgres/jobs
 */

import { safeLabelMapper } from '../shared/metric-labels.js';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { decodeJsonb, encodeJsonb } from './_jsonb.js';
import { createStoreSchema } from './migrations.js';
import { withBreaker } from './_breaker.js';
import { pastLimit } from './_pool-operations.js';
import {
	POSTGRES_TRACE_ATTRIBUTES,
	carriedTraceContext,
	explicitTraceContext,
	liveTraceContext,
	runTraceOperation
} from '../shared/trace-context.js';
import { defineOptions, describeArgument, option } from '../shared/options.js';
import { assertPgOpen } from './_client-lifecycle.js';
import { createBackgroundMetrics, createJobMeasurements } from '../shared/background-metrics.js';
import { samplePgBackgroundQueue } from '../shared/background-queue.js';
import { MAX_STORE_PAYLOAD_BYTES } from '../shared/caps.js';
import { monotonicNow } from '../shared/runtime.js';

// Safe upper bound (10 years in ms) for Postgres `($n || ' milliseconds')::interval`
// casts and timestamptz arithmetic without overflowing interval parsing (22008).
const MAX_VISIBILITY_MS = 315_360_000_000;

/**
 * @typedef {Object} JobQueueOptions
 * @property {string} [table='svti_jobs']
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {number} [maxAttempts=10] - Claims allowed for each newly enqueued job. Exhausted rows remain available for inspection in PostgreSQL.
 * @property {number} [maxPayloadBytes=262144] - Maximum UTF-8 bytes of one JSON payload.
 * @property {number} [visibilityTimeout=30000] - Default ms a claim is held before another worker can re-claim (at most 315360000000)
 * @property {(queue: string) => string} [mapQueue] - Optional Prometheus label mapper for queue names; defaults to identity.
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker]
 */

/**
 * @typedef {Object} Job
 * @property {string|number} id
 * @property {string} claimToken - Opaque token of this claim; complete, fail and extend require it
 * @property {string} queue
 * @property {unknown} payload
 * @property {number} attempts
 * @property {Date} created_at
 */

const validateOptions = defineOptions({
	factory: 'createJobQueue',
	label: 'postgres jobs',
	types: 'JobQueueOptions in postgres/jobs.d.ts'
}, {
	table: option.known,
	autoMigrate: option.boolean,
	visibilityTimeout: option.known,
	maxPayloadBytes: option.known,
	maxAttempts: option.known,
	mapQueue: option.function,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Postgres-backed job queue.
 *
 * @param {import('./index.js').PgClient} client
 * @param {JobQueueOptions} [options]
 */
export function createJobQueue(client, options = {}) {
	options = validateOptions(options);
	const rawTable = options.table || 'svti_jobs';
	assertSafeTableName(rawTable, 'postgres jobs');
	const table = rawTable.toLowerCase();
	const autoMigrate = options.autoMigrate !== false;
	const defaultVisibilityTimeout = options.visibilityTimeout ?? 30000;
	if (typeof defaultVisibilityTimeout !== 'number' || !Number.isFinite(defaultVisibilityTimeout) || defaultVisibilityTimeout <= 0 || defaultVisibilityTimeout > MAX_VISIBILITY_MS) {
		throw new Error(`postgres jobs: visibilityTimeout must be a positive number (ms) at most ${MAX_VISIBILITY_MS}`);
	}

	const maxAttempts = options.maxAttempts ?? 10;
	if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 2147483647) {
		throw new RangeError('postgres jobs: maxAttempts must be a positive PostgreSQL integer');
	}
	const maxPayloadBytes = options.maxPayloadBytes ?? MAX_STORE_PAYLOAD_BYTES;
	if (!Number.isSafeInteger(maxPayloadBytes) || maxPayloadBytes < 1) {
		throw new RangeError('postgres jobs: maxPayloadBytes must be a positive safe integer');
	}
	const b = options.breaker;
	const m = options.metrics;
	const mapQueue = safeLabelMapper(options.mapQueue);
	if (m) assertPgOpen(client);
	const mEnqueued = m?.counter('jobs_enqueued_total', 'Jobs enqueued', ['queue']);
	const mClaimed = m?.counter('jobs_claimed_total', 'Jobs claimed (rows returned by claim)', ['queue']);
	const mCompleted = m?.counter('jobs_completed_total', 'Jobs completed (deleted)', ['queue']);
	const mFailed = m?.counter('jobs_failed_total', 'Jobs released via fail() for retry', ['queue']);

	const schema = createStoreSchema(client, 'jobs', table, autoMigrate);
	const ensureTable = schema.ensure;
	const background = m ? createBackgroundMetrics(m, 'job') : null;
	const backgroundQueue = background ? samplePgBackgroundQueue(client, table,
		`SELECT count(*)::integer AS queued,
		        extract(epoch from min(created_at)) * 1000 AS oldest,
		        extract(epoch from clock_timestamp()) * 1000 AS observed
		   FROM (
		        SELECT created_at FROM ${table} WHERE attempts < max_attempts AND claimed_at IS NULL
		        UNION ALL
		        SELECT created_at FROM ${table} WHERE attempts < max_attempts AND claimed_at IS NOT NULL AND claimed_until < statement_timestamp()
		   ) ready_jobs`,
		ensureTable, background) : null;
	const measurements = background ? createJobMeasurements(background) : null;

	function asArray(idOrIds) {
		return Array.isArray(idOrIds) ? idOrIds : [idOrIds];
	}
	// Bound and validate id arrays at the boundary: an unbounded array makes
	// one call pathological, and an entry Postgres cannot parse as bigint
	// aborts the whole statement with a raw 22P02.
	//
	// Validated as DIGITS, not via Number(): the column is bigserial, which
	// runs to 2^63 - 1, and pg hands those ids back as strings.
	// Coercing every value through Number() would admit '0x10', '1e3',
	// '12.0' and `true` even though pg rejects them, while applying a safe-
	// integer check to strings would reject real ids above 2^53 that came
	// straight out of claim(). Canonical decimal strings sort exactly by length, then digits.
	const MAX_JOB_IDS_PER_CALL = 1000;
	const JOB_ID_RE = /^[0-9]{1,19}$/;
	const CLAIM_TOKEN_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
	const MAX_BIGINT = 9223372036854775807n;

	function invalidJobId(id) {
		return new Error(
			'postgres jobs: ids must be positive integers within bigint range ' +
			'(numbers must be safe integers; use a decimal string or bigint for larger ids), got ' +
			describeArgument(id)
		);
	}

	function asJobId(id) {
		let s = '';
		if (typeof id === 'number') {
			// An unsafe Number has already lost the caller's bigint identity:
			// 9007199254740993 arrives here as 9007199254740992. Sending it
			// can complete a different job, so larger ids must stay exact as
			// decimal strings or bigint values.
			if (!Number.isSafeInteger(id)) throw invalidJobId(id);
			s = String(id);
		} else if (typeof id === 'bigint' || typeof id === 'string') {
			s = String(id);
		}
		// Digits, non-zero, and inside the bigint range. A 19-digit value
		// above 2^63-1 is still unparseable by Postgres and would abort
		// the whole statement with a raw 22003, which is the class of
		// failure this guard exists to keep out.
		if (!JOB_ID_RE.test(s) || !/[1-9]/.test(s) || BigInt(s) > MAX_BIGINT) {
			throw invalidJobId(id);
		}
		return s[0] === '0' ? BigInt(s).toString() : s;
	}

	// A handle is the { id, claimToken } pair claim() returned; the job object
	// itself is one. The whole call is validated before any SQL runs, so a bad
	// entry never leaves a bulk acknowledgement half applied.
	function asClaims(handleOrHandles, method) {
		const handles = asArray(handleOrHandles);
		if (handles.length > MAX_JOB_IDS_PER_CALL) {
			throw new Error('postgres jobs: at most ' + MAX_JOB_IDS_PER_CALL + ' claims per call, got ' + handles.length);
		}
		const pairs = [];
		for (const handle of handles) {
			if (handle === null || typeof handle !== 'object' || Array.isArray(handle) || !('id' in handle) || !('claimToken' in handle)) {
				throw new TypeError('postgres jobs: ' + method + '() takes the claim handles claim() returned ({ id, claimToken }), not bare ids');
			}
			const token = handle.claimToken;
			if (typeof token !== 'string' || !CLAIM_TOKEN_RE.test(token)) {
				throw new TypeError('postgres jobs: ' + method + '() requires the claimToken claim() returned');
			}
			pairs.push({ id: asJobId(handle.id), token: token.toLowerCase() });
		}
		if (pairs.length > 1) pairs.sort((a, b) => {
			if (a.id.length !== b.id.length) return a.id.length - b.id.length;
			if (a.id === b.id) return 0;
			return a.id < b.id ? -1 : 1;
		});
		return pairs;
	}

	// The token is the acknowledgement authority: every claim writes a fresh
	// one, so a worker whose job was reclaimed holds a token that no longer
	// matches and changes nothing. Expiry alone does not revoke it; it only
	// lets another claim replace it. The id array gives Postgres an indexed
	// lookup. For distinct sorted ids, width_bucket finds the exact slot
	// once the id predicate matches. Several tokens for one id share that
	// slot, separated by a pipe, which cannot occur in a canonical UUID.
	// The claimed_at predicate also lets the planner use the partial
	// visibility index, which holds only claimed rows. An extension counts
	// from the moment the statement reads the row when the deadline already
	// passed (clock_timestamp(), not the transaction's start), so a resolved 1
	// holds the lease until at least that duration past the read. A row lock held by another transaction
	// that does not change the row makes the statement wait without reading it
	// again, so a wait longer than the extension can resolve 1 for a lease that
	// is already past. RETURNING is requested only when metrics need the matched
	// generation and its queue label.
	//
	// Statement names put a fixed-width code (method, arity, RETURNING)
	// before the table: no table name can make two shapes share a name, and
	// the 13-byte prefix plus a 42-byte table stays inside the 63 bytes
	// Postgres keeps of a prepared statement name.
	const indexed = 'j.svti_jobs_id = ANY($1::bigint[]) AND j.claimed_at IS NOT NULL AND ';
	const ownership = {
		'1': 'j.svti_jobs_id = $1::bigint AND j.claimed_at IS NOT NULL AND j.claim_token = $2::uuid',
		s: indexed + 'j.claim_token = ($2::uuid[])[width_bucket(j.svti_jobs_id, $1::bigint[])]',
		m: indexed + "j.claim_token::text = ANY(string_to_array(($2::text[])[width_bucket(j.svti_jobs_id, $1::bigint[])], '|'))"
	};
	function acknowledgement(method, shape) {
		const owned = ownership[shape];
		let text;
		if (method === 'complete') {
			text = `DELETE FROM ${table} j WHERE ${owned}`;
		} else if (method === 'fail') {
			text = `UPDATE ${table} j SET claimed_at = NULL, claimed_until = NULL, claim_token = NULL WHERE ${owned}`;
		} else {
			text = `UPDATE ${table} j SET claimed_until = GREATEST(j.claimed_until, clock_timestamp()) + ($3 || ' milliseconds')::interval WHERE ${owned}`;
		}
		if (measurements) {
			let token = 'j.claim_token';
			if (method === 'fail') {
				// Releasing clears the stored token. A single or distinct-id request
				// already names the exact matched token. For aliases of the same id
				// lock the matching row and carry its old token through the update.
				if (shape === '1') token = '$2::uuid';
				else if (shape === 's') token = '($2::uuid[])[width_bucket(j.svti_jobs_id, $1::bigint[])]';
				else {
					text = `WITH held AS (SELECT j.svti_jobs_id, j.claim_token FROM ${table} j WHERE ${owned} FOR UPDATE)
						UPDATE ${table} j SET claimed_at = NULL, claimed_until = NULL, claim_token = NULL
						FROM held WHERE j.svti_jobs_id = held.svti_jobs_id`;
					token = 'held.claim_token';
				}
			}
			text += ' RETURNING j.queue, j.svti_jobs_id AS id, ' + token + ' AS claim_token';
		}
		return { name: 'jobs_ack_' + method[0] + shape + (measurements ? 'b' : '_') + '_' + table, text };
	}
	const acknowledgements = {};
	for (const method of ['complete', 'fail', 'extend']) {
		acknowledgements[method] = Object.fromEntries(['1', 's', 'm'].map(shape => [shape, acknowledgement(method, shape)]));
	}
	function acknowledge(method, claims, additionalMs) {
		let shape = '1';
		let values;
		if (claims.length === 1) {
			values = [claims[0].id, claims[0].token];
		} else {
			shape = 's';
			const ids = [], tokens = [];
			for (const { id, token } of claims) {
				const last = ids.length - 1;
				if (id !== ids[last]) {
					ids.push(id);
					tokens.push(token);
				} else if (tokens[last] !== token) {
					tokens[last] += '|' + token;
					shape = 'm';
				}
			}
			// Decimal ids, canonical UUIDs and the separator need no array escaping.
			values = ['{' + ids.join(',') + '}', '{' + tokens.join(',') + '}'];
		}
		if (method === 'extend') values.push(String(additionalMs));
		const statement = acknowledgements[method][shape];
		return withBreaker(b, async () => {
			await ensureTable();
			// A refused one would have the finished job run again. The claims
			// that went out bound how many there are.
			return client.query({ name: statement.name, text: statement.text, values }, undefined, pastLimit);
		});
	}

	return {
		ready: schema.ready,
		status: schema.status,
		recheck: schema.recheck,
		async enqueue(queue, payload, opts = {}) {
			if (typeof queue !== 'string' || queue.length === 0) {
				throw new Error('postgres jobs: queue must be a non-empty string');
			}
			const requestId = resolveRequestId(opts);
			const encodedPayload = JSON.stringify(payload ?? null);
			if (typeof encodedPayload !== 'string') throw new TypeError('postgres jobs: payload must be JSON serializable');
			if (Buffer.byteLength(encodedPayload) > maxPayloadBytes) {
				throw new RangeError('postgres jobs: encoded payload exceeds maxPayloadBytes (' + maxPayloadBytes + ')');
			}
			const stored = encodeJsonb(encodedPayload);
			const insert = (traceContext) => withBreaker(b, async () => {
				await ensureTable();
				if (traceContext === null) {
					return client.query({
						name: 'jobs_add_limit_' + table,
						text: `INSERT INTO ${table} (queue, payload, request_id, max_attempts)
						            VALUES ($1, $2, $3, $4)
						        RETURNING svti_jobs_id AS id`,
						values: [queue, stored, requestId, maxAttempts]
					});
				}
				return client.query({
					name: 'jobs_add_trace_limit_' + table,
					text: `INSERT INTO ${table} (queue, payload, request_id, traceparent, tracestate, max_attempts)
					            VALUES ($1, $2, $3, $4, $5, $6)
					        RETURNING svti_jobs_id AS id`,
					values: [
						queue,
						stored,
						requestId,
						traceContext.traceparent,
						traceContext.tracestate ?? null,
						maxAttempts
					]
				});
			});
			// An explicit null (or invalid) traceContext opts this job out of
			// tracing: no producer operation, which under a provider would
			// otherwise parent itself on the request's active context.
			const explicit = explicitTraceContext(opts);
			const res = explicit === null
				? await insert(null)
				: await runTraceOperation(opts.platform, 'postgres.jobs.enqueue', 'producer',
					explicit ?? liveTraceContext(opts.platform), POSTGRES_TRACE_ATTRIBUTES, insert);
			mEnqueued?.inc({ queue: mapQueue(queue) });
			return res.rows[0].id;
		},

		async claim(queue, opts = {}) {
			if (typeof queue !== 'string' || queue.length === 0) {
				throw new Error('postgres jobs: queue must be a non-empty string');
			}
			const batchSize = opts.batchSize ?? 1;
			if (!Number.isInteger(batchSize) || batchSize < 1) {
				throw new Error('postgres jobs: batchSize must be a positive integer');
			}
			// Bounded by the SAME cap the id-taking calls enforce. A larger
			// batch is a trap rather than a feature: the rows come back
			// claimed, and every way to finish them - complete, fail, extend -
			// then refuses the array, so the batch can only expire and be
			// redelivered, re-running each job's side effects on every cycle.
			if (batchSize > MAX_JOB_IDS_PER_CALL) {
				throw new Error(
					`postgres jobs: batchSize must be at most ${MAX_JOB_IDS_PER_CALL} ` +
					'(the per-call claim limit shared with complete/fail/extend)'
				);
			}
			const visibilityTimeoutMs = opts.visibilityTimeoutMs ?? defaultVisibilityTimeout;
			if (typeof visibilityTimeoutMs !== 'number' || !Number.isFinite(visibilityTimeoutMs) || visibilityTimeoutMs <= 0 || visibilityTimeoutMs > MAX_VISIBILITY_MS) {
				throw new Error(`postgres jobs: visibilityTimeoutMs must be a positive number at most ${MAX_VISIBILITY_MS}`);
			}

			let metricsSubmitted;
			const res = await withBreaker(b, async () => {
				await ensureTable();
				if (measurements) metricsSubmitted = monotonicNow();
				// The repeated `claimed_at IS NOT NULL` lets the expired branch
				// read the partial visibility index instead of every live lease
				// of the queue. `statement_timestamp()` evaluates once per
				// statement so `claimed_at` and `claimed_until` derive from the
				// exact same instant (preserving `chk_svti_jobs_claim` across
				// clock steps) while staying current inside transactions.
				return client.query({
					name: 'jobs_claim_limit_' + table,
					text: `WITH claimed AS (
						SELECT svti_jobs_id FROM ${table}
						 WHERE queue = $1 AND attempts < max_attempts
						   AND (claimed_at IS NULL OR (claimed_at IS NOT NULL AND claimed_until < statement_timestamp()))
						 ORDER BY svti_jobs_id
						   FOR UPDATE SKIP LOCKED
						 LIMIT $2
					)
					UPDATE ${table} t
					   SET claimed_at = statement_timestamp(),
					       claimed_until = statement_timestamp() + ($3 || ' milliseconds')::interval,
					       claim_token = gen_random_uuid(),
					       attempts = t.attempts + 1
					  FROM claimed
					 WHERE t.svti_jobs_id = claimed.svti_jobs_id
					RETURNING t.svti_jobs_id AS id, t.claim_token, t.queue, t.payload, t.request_id,
					          t.traceparent, t.tracestate, t.attempts, t.created_at`,
					values: [queue, batchSize, String(visibilityTimeoutMs)]
				});
			});
			measurements?.claim(res.rows, queue, metricsSubmitted, visibilityTimeoutMs);
			if (res.rows.length > 0) mClaimed?.inc({ queue: mapQueue(queue) }, res.rows.length);
			// The stored context is handed back for the worker to continue; a
			// consumer operation belongs around the worker's processing of the
			// job, not around building this record.
			return res.rows.map((row) => ({
				id: row.id,
				claimToken: row.claim_token,
				queue: row.queue,
				payload: decodeJsonb(row.payload),
				requestId: row.request_id ?? null,
				traceContext: carriedTraceContext(row),
				attempts: row.attempts,
				created_at: row.created_at
			}));
		},

		async complete(handleOrHandles) {
			const claims = asClaims(handleOrHandles, 'complete');
			if (claims.length === 0) return 0;
			const observation = measurements?.begin(claims);
			const pending = acknowledge('complete', claims);
			const res = await (measurements ? measurements.observe(observation, pending, 'ok') : pending);
			if (mCompleted) {
				for (const row of res.rows) mCompleted.inc({ queue: mapQueue(row.queue) });
			}
			return res.rowCount;
		},

		async fail(handleOrHandles) {
			const claims = asClaims(handleOrHandles, 'fail');
			if (claims.length === 0) return 0;
			const observation = measurements?.begin(claims);
			const pending = acknowledge('fail', claims);
			const res = await (measurements ? measurements.observe(observation, pending, 'error') : pending);
			if (mFailed) {
				for (const row of res.rows) mFailed.inc({ queue: mapQueue(row.queue) });
			}
			return res.rowCount;
		},

		async extend(handleOrHandles, additionalMs) {
			if (typeof additionalMs !== 'number' || !Number.isFinite(additionalMs) || additionalMs <= 0 || additionalMs > MAX_VISIBILITY_MS) {
				throw new Error(`postgres jobs: additionalMs must be a positive number at most ${MAX_VISIBILITY_MS}`);
			}
			const claims = asClaims(handleOrHandles, 'extend');
			if (claims.length === 0) return 0;
			const res = await acknowledge('extend', claims, additionalMs);
			measurements?.extend(res.rows, additionalMs);
			return res.rowCount;
		},

		async pending(queue) {
			const res = await withBreaker(b, async () => {
				await ensureTable();
				if (queue !== undefined) {
					return client.query({
						name: 'jobs_ready_q_' + table,
						text: `SELECT COUNT(*)::int AS pending_count
						          FROM (
						               SELECT 1 FROM ${table}
						                WHERE queue = $1 AND attempts < max_attempts AND claimed_at IS NULL
						               UNION ALL
						               SELECT 1 FROM ${table}
						                WHERE queue = $1 AND attempts < max_attempts AND claimed_at IS NOT NULL AND claimed_until < statement_timestamp()
						          ) ready_jobs`,
						values: [queue]
					});
				}
				return client.query({
					name: 'jobs_ready_all_' + table,
					text: `SELECT COUNT(*)::int AS pending_count
					          FROM (
					               SELECT 1 FROM ${table}
					                WHERE attempts < max_attempts AND claimed_at IS NULL
					               UNION ALL
					               SELECT 1 FROM ${table}
					                WHERE attempts < max_attempts AND claimed_at IS NOT NULL AND claimed_until < statement_timestamp()
					          ) ready_jobs`
				});
			});
			return res.rows[0].pending_count;
		},

		async clear(queue) {
			await withBreaker(b, async () => {
				await ensureTable();
				if (queue !== undefined) {
					return client.query(`DELETE FROM ${table} WHERE queue = $1`, [queue]);
				}
				return client.query(`DELETE FROM ${table}`);
			});
			measurements?.clear(queue);
		},

		destroy() {
			backgroundQueue?.stop();
			measurements?.stop();
			background?.stop();
		}
	};
}

// Resolve a request id from enqueue options. Explicit `requestId` wins over
// the platform-extracted one so callers can override outside an HTTP/WS
// request context.
function resolveRequestId(opts) {
	if (typeof opts.requestId === 'string' && opts.requestId.length > 0) {
		return opts.requestId;
	}
	const fromPlatform = opts.platform && opts.platform.requestId;
	if (typeof fromPlatform === 'string' && fromPlatform.length > 0) {
		return fromPlatform;
	}
	return null;
}
