/**
 * Postgres client factory for svelte-adapter-uws-extensions.
 *
 * Wraps pg Pool with lifecycle management and graceful shutdown
 * via the SvelteKit `sveltekit:shutdown` event.
 *
 * @module svelte-adapter-uws-extensions/postgres
 */

import { registerClusterHealth, finiteReading } from '../shared/cluster-dashboard.js';
import pg from 'pg';
import { registerPgLifecycle, settlePgWork } from './_client-lifecycle.js';
import { connectionLoss, createPoolOperations, guardConnections, isPgTimeout, replayAdmission, stripPreparedName } from './_pool-operations.js';
import { createPoolClient } from './_pool-client.js';
import { withTimeoutSignal } from './_timeout-signal.js';
import { ConnectionError, TimeoutError, isNetworkFailure, nameAndCodeOnly } from '../shared/errors.js';
import { redactConnectionUrl } from '../shared/sensitive.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from '../shared/diagnostic.js';
import { clearTimer, monotonicNow, setTimer } from '../shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { credential, defineOptions, option } from '../shared/options.js';
import { POOLER_INDICATOR, detectTransactionPooler } from './migrations.js';
export { migrate, validateSchema, postgresMigrations, postgresReadiness } from './migrations.js';

const { Pool, Client } = pg;

/** What pg answers on a connection that has ended. */
const NOT_QUERYABLE = 'Client has encountered a connection error and is not queryable';

/**
 * @typedef {Object} PgClientOptions
 * @property {string} [connectionString] - Postgres connection string. Required UNLESS `pool` is provided.
 * @property {import('pg').Pool} [pool] - An existing `pg.Pool` to wrap instead of constructing a new one. Use when your app already maintains a pool (raw `pg` use elsewhere, another framework integration) and you want a single connection footprint against the database. When provided, `autoShutdown` defaults to `false` (the caller owns the pool's lifecycle); `end()` waits up to five seconds for replay writes and unstarted claim returns and never closes the pool.
 * @property {boolean} [autoShutdown=true] - Call `end()` on `sveltekit:shutdown`; only an owned pool is closed. Defaults to `false` when `pool` is provided.
 * @property {import('pg').PoolConfig} [options] - Extra pg Pool options. Owned defaults: 10s checkout, 30s query and statement deadlines; each accepts 0 to disable. Does not reconfigure an external pool; still configures standalone createClient() sessions when connectionString is supplied.
 * @property {number} [maxInFlight] - Maximum unsettled query/connect operations (100 owned, 0 external). 0 disables admission bounds.
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics] - Optional pool admission, waiter and duration metrics.
 * @property {boolean} [preparedStatements=true] - Send named prepared statements to PostgreSQL. Set to false for transaction-pooling proxies (PgBouncer < 1.23, max_prepared_statements = 0, AWS RDS Proxy) to omit `name` from query config objects.
 */

/**
 * @typedef {Object} PgClient
 * @property {import('pg').Pool} pool - The underlying pg Pool
 * @property {boolean} preparedStatements - Whether named prepared statements are sent to PostgreSQL
 * @property {(text: string | import('pg').QueryConfig, values?: any[], options?: { signal?: AbortSignal }) => Promise<import('pg').QueryResult>} query - Run a query
 * @property {() => Promise<void>} end - Stop registered notification bridges and task runners, drain replay writes on owned pools, wait up to five seconds for unstarted claims to return, close owned standalone sessions, then close the pool and remove the `sveltekit:shutdown` listener. When the pool was provided externally, waits up to five seconds for replay writes and unstarted claim returns and leaves the pool, live runners and standalone sessions open.
 */

const validateOptions = defineOptions({
	factory: 'createPgClient',
	label: 'postgres',
	types: 'PgClientOptions in postgres/index.d.ts'
}, {
	// The connection string, the pg options and a pool built from either
	// carry the password and TLS material.
	connectionString: credential(option.string),
	pool: credential(option.known),
	autoShutdown: option.boolean,
	options: credential(option.object),
	maxInFlight: option.known,
	metrics: option.collaborator,
	preparedStatements: option.boolean
});

/**
 * Create a Postgres client.
 *
 * Two construction modes:
 *
 *   1. Pass `connectionString`: a fresh `pg.Pool` is created and owned by
 *      this client. `end()` stops notification bridges and task runners, drains
 *      replay writes, waits up to five seconds for unstarted claim returns and
 *      closes standalone sessions before the pool. `autoShutdown` (default
 *      `true`) attaches a `sveltekit:shutdown` listener.
 *
 *   2. Pass `pool` (an existing `pg.Pool`): the client wraps the provided
 *      pool without constructing its own. `autoShutdown` defaults to `false`
 *      and `end()` waits up to five seconds for replay writes and unstarted
 *      claim returns. The caller closes the pool. Use this when your app
 *      already maintains a pool (e.g. shared with raw `pg` use elsewhere)
 *      and wants a single connection footprint against the database.
 *
 * `connectionString` and `pool` are mutually exclusive in spirit, but you may
 * pass `connectionString` alongside `pool` to enable `createClient()` (a
 * dedicated `pg.Client` for LISTEN/NOTIFY) without losing the
 * shared-pool ownership story.
 *
 * @param {PgClientOptions} opts
 * @returns {PgClient}
 */
export function createPgClient(opts) {
	if (!opts) {
		throw new TypeError('postgres: connectionString or pool is required');
	}
	opts = validateOptions(opts);
	const externalPool = opts.pool;
	if (externalPool === undefined && !opts.connectionString) {
		throw new TypeError('postgres: connectionString or pool is required');
	}
	if (externalPool !== undefined && (!externalPool || typeof externalPool !== 'object' || typeof externalPool.query !== 'function')) {
		throw new TypeError('postgres: pool must be a pg.Pool instance');
	}

	const ownedPool = externalPool === undefined;
	const maxInFlight = opts.maxInFlight ?? (ownedPool ? 100 : 0);
	if (!Number.isSafeInteger(maxInFlight) || maxInFlight < 0) throw new TypeError('maxInFlight must be a non-negative safe integer');
	const poolOptions = { ...(opts.options || {}) };
	if (ownedPool) {
		for (const [name, fallback] of [['connectionTimeoutMillis', 10000], ['query_timeout', 30000], ['statement_timeout', 30000]]) {
			if (poolOptions[name] === undefined) poolOptions[name] = fallback;
			if (!Number.isSafeInteger(poolOptions[name]) || poolOptions[name] < 0 || poolOptions[name] > 2147483647) throw new TypeError('postgres: options.' + name + ' must be an integer between 0 and 2147483647');
		}
	}
	const usedOptions = ownedPool ? poolOptions : externalPool.options;
	const poolerIndicator = detectTransactionPooler(opts.connectionString, poolOptions)
		?? detectTransactionPooler(usedOptions?.connectionString, usedOptions);
	const preparedStatements = opts.preparedStatements !== false;
	if (ownedPool && typeof poolOptions.onConnect === 'function' && poolOptions.connectionTimeoutMillis) {
		// pg stops its connection timer before this hook. Rejecting the
		// hook lets pg discard the connection and finish pool.end().
		const hook = poolOptions.onConnect;
		const ms = poolOptions.connectionTimeoutMillis;
		poolOptions.onConnect = async function (client) {
			let timer;
			try {
				return await Promise.race([
					new Promise((_, reject) => {
						timer = setTimer(() => reject(new TimeoutError('postgres', 'connection hook', ms)), ms);
						timer?.unref?.();
					}),
					hook.call(this, client)
				]);
			} finally { clearTimer(timer); }
		};
	}
	// Default: auto-shutdown the pool we own. Caller-owned pools default to
	// no auto-shutdown (the caller drives the lifecycle), but the option is
	// still honored if explicitly set.
	const autoShutdown = opts.autoShutdown !== undefined ? opts.autoShutdown !== false : ownedPool;

	/** @type {number | null} */
	let poolFailedAt = null;
	function reportPoolRecovered() {
		if (poolFailedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - poolFailedAt));
		poolFailedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.postgres',
			event: 'postgres.pool.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: `The Postgres pool connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { awayMs }
		});
	}

	let pool;
	if (ownedPool) {
		try {
			pool = new Pool({
				connectionString: opts.connectionString,
				...poolOptions,
				// An application's own Client or socket closes the way it always
				// did. Behind a transaction pooler a setting would stay on a
				// server connection that others share.
				...(!poolOptions.Client && !poolOptions.stream && {
					Client: createPoolClient(!poolerIndicator && preparedStatements)
				})
			});
		} catch (err) {
			throw new TypeError('postgres: failed to create pool', { cause: nameAndCodeOnly(err) });
		}
		pool.on('error', (err) => {
			if (poolFailedAt === null) poolFailedAt = monotonicNow();
			// Idle client errors should not crash the process; pg.Pool handles
			// reconnection. The registered emission redacts the connection DSN
			// pg embeds in some failure-mode messages (auth failed, host
			// unreachable, SSL mismatch) so the password never reaches a sink.
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_POOL_IDLE_CLIENT, { error: err });
		});
		pool.on('connect', () => {
			if (poolFailedAt !== null) reportPoolRecovered();
		});
	} else {
		pool = externalPool;
	}

	guardConnections(pool, ownedPool);
	const operations = createPoolOperations(pool, maxInFlight, opts.metrics, postgresFailure, preparedStatements);

	let ended = false;
	let ending = null;
	const dedicated = new Set();
	const lifecycle = { closing: false, stoppers: new Set() };
	const stopDashboard = registerClusterHealth('postgres', () => ({
		backend: 'postgres', ended: ended || pool.ended === true,
		connections: finiteReading(pool.totalCount), idle: finiteReading(pool.idleCount),
		waiters: finiteReading(pool.waitingCount), capacity: finiteReading(pool.options?.max)
	}));

	function end() {
		stopDashboard();
		// A client released by a development reload must not keep its listener.
		if (typeof process !== 'undefined') process.removeListener('sveltekit:shutdown', end);
		// An externally supplied pool and its standalone sessions remain caller-owned.
		// The owner may close the pool next, so let destroyed runners return claims.
		if (!ownedPool) return settlePgWork(api);
		if (ending) return ending;
		ended = true;
		poolFailedAt = null;
		lifecycle.closing = true;
		ending = (async () => {
			const stops = await Promise.allSettled([...lifecycle.stoppers].map((stop) => Promise.resolve().then(stop)));
			lifecycle.stoppers.clear();
			await settlePgWork(api);
			const closes = await Promise.allSettled([...dedicated].map((client) => client.end()));
			const poolClose = await Promise.allSettled([pool.end()]);
			const failed = [...stops, ...closes, ...poolClose].find((result) => result.status === 'rejected');
			if (failed) throw redactError(failed.reason);
		})();
		return ending;
	}

	if (autoShutdown && typeof process !== 'undefined') {
		process.once('sveltekit:shutdown', end);
	}

	// createClient() needs a connectionString. If the user only passed a
	// pool, we don't have one - defer the error until createClient() is
	// actually invoked, since most consumers (the task runner, idempotency
	// stores, etc.) only need pool.query() and never createClient().
	// Long-lived standalone sessions (such as LISTEN/NOTIFY) sit idle behind
	// load balancers and firewalls, so enable TCP keepalive by default unless
	// the caller explicitly disables it.
	const clientOptions = { ...poolOptions };
	if (clientOptions.keepAlive === undefined) clientOptions.keepAlive = true;
	if (clientOptions.keepAlive && clientOptions.keepAliveInitialDelayMillis === undefined) {
		clientOptions.keepAliveInitialDelayMillis = 30000;
	}
	const connectionConfig = opts.connectionString
		? { connectionString: opts.connectionString, ...clientOptions }
		: null;

	const query = function query(text, values, options) {
		const pending = operations.query(text, values, options);
		if (poolFailedAt === null) return pending;
		return pending.then((result) => {
			reportPoolRecovered();
			return result;
		});
	};
	const capacityCheck = Object.getOwnPropertyDescriptor(operations.query, Symbol.for('svti.pg.atCapacity'));
	if (capacityCheck) Object.defineProperty(query, Symbol.for('svti.pg.atCapacity'), capacityCheck);

	const api = {
		pool,
		preparedStatements,

		query,

		async check({ timeoutMs = 5000 } = {}) {
			if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2147483647) throw new TypeError('postgres check: timeoutMs must be a positive timer-sized integer');
			const result = await withTimeoutSignal(timeoutMs, signal => operations.query(
				{ text: 'SHOW server_version_num', query_timeout: timeoutMs },
				undefined,
				{ signal }
			).catch(error => {
				if (signal.aborted && error === signal.reason) throw new TimeoutError('postgres', 'check', timeoutMs, error);
				throw error;
			}));
			if (poolFailedAt !== null) reportPoolRecovered();
			const version = result.rows[0]?.server_version_num;
			if (typeof version !== 'string' || !/^\d{5,6}$/.test(version) || Number(version) < 160000) throw new Error('postgres check: PostgreSQL 16 or newer is required');
			return { serverVersionNum: Number(version) };
		},

		/**
		 * Acquire a dedicated connection from the pool. Use this rather than
		 * `pool.connect()` directly: connection ACQUISITION is the failure
		 * mode whose pg error text carries the DSN, so it is the one that
		 * most needs redacting, and a raw handle would bypass it entirely.
		 * The returned client's `query` redacts too, and `release` is
		 * unchanged.
		 */
		async connect(options) {
			const client = await operations.connect(options);
			const loss = connectionLoss(client);
			if (loss !== undefined) {
				client.release(loss);
				throw postgresFailure(loss);
			}
			if (poolFailedAt !== null) reportPoolRecovered();
			try {
				return wrapClientQuery(client, preparedStatements, true);
			} catch (err) {
				// The connection is already checked out. A caller-supplied
				// pool can hand back a frozen, sealed or proxied client that
				// refuses the wrap, and leaking the checkout would exhaust the
				// pool (pg's default max is 10) with no way back.
				try { client.release?.(err); } catch { /* release itself failed; nothing left to do */ }
				throw err;
			}
		},

		createClient() {
			if (ended) throw new ConnectionError('postgres', 'client is closing');
			if (!connectionConfig) {
				throw new TypeError('postgres: createClient() requires connectionString - pass it alongside pool when wrapping an external pool');
			}
			// pg parses the connection string here, and an older parser's
			// refusal carries the whole string.
			let client;
			try { client = new Client(connectionConfig); } catch (err) { throw redactError(err); }
			if (ownedPool) {
				dedicated.add(client);
				const untrack = () => {
					dedicated.delete(client);
					client.removeListener('end', untrack);
				};
				client.once('end', untrack);
				const rawEnd = client.end.bind(client);
				let closing = null;
				client.end = (callback) => {
					if (!closing) {
						try { closing = Promise.resolve(rawEnd()).finally(untrack); }
						catch (error) { untrack(); closing = Promise.reject(error); }
					}
					if (typeof callback === 'function') {
						closing.then(() => callback(), (error) => callback(redactError(error)));
						return;
					}
					return closing;
				};
			}
			const rawConnect = client.connect.bind(client);
			// LISTEN/NOTIFY runs on a dedicated client, and its connect() is
			// the DSN-bearing path.
			client.connect = (...args) => {
				if (typeof args[0] === 'function') {
					const callback = args[0];
					return rawConnect((error, ...values) => callback(error ? postgresFailure(error) : error, ...values));
				}
				const out = rawConnect(...args);
				return out && typeof out.catch === 'function' ? out.catch(redactAndRethrow) : out;
			};
			return wrapClientQuery(client, preparedStatements, false);
		},

		end
	};
	if (poolerIndicator) {
		Object.defineProperty(api, POOLER_INDICATOR, { value: poolerIndicator, enumerable: false, configurable: false });
	}
	if (maxInFlight) replayAdmission.set(api, operations.replay);
	if (ownedPool) registerPgLifecycle(api, lifecycle);
	return api;
}

/** Marks a client whose `query` this module has already wrapped, holding its active mode. */
const QUERY_WRAPPED = Symbol.for('svti.pg.queryWrapped');

/**
 * Fallback state map for a client that refuses the symbol (sealed or
 * non-extensible). The symbol stays primary because it is the only marker
 * that survives a duplicated module instance; this map stops the same
 * instance from stacking wrappers on a sealed client while letting checkout
 * mode updates reach it.
 */
const localWrapped = new WeakMap();

/**
 * Tracks wrapped `client.release` functions so mock pools that reuse one
 * `release` function across checkouts never stack wrappers, and double-release
 * from an older checkout cannot clobber a newer checkout's mode.
 */
const wrappedReleases = new WeakMap();

/**
 * Wrap `client.query` so its rejections are redacted and, when configured,
 * prepared-statement names are stripped, exactly once per client object.
 *
 * The once-only guard is load-bearing, not tidiness: `pg-pool` hands back
 * the SAME client object on every acquire and `release()` does not restore
 * the method, so wrapping unconditionally would stack one closure per
 * checkout. That degrades every query on the connection and eventually
 * throws `RangeError: Maximum call stack size exceeded` - measured at
 * roughly 8,350 transactions on one pooled connection.
 *
 * For pooled checkouts with `preparedStatements: false`, `client.release` is
 * wrapped to reset `stripPrepared = false` before handing the connection back
 * to the pool so subsequent `pool.query()` or `preparedStatements: true`
 * checkouts on a shared external pool keep their prepared statement names.
 *
 * All three pg call shapes are preserved: the callback form returns
 * `undefined` and must still invoke its callback, a submittable (pg-cursor,
 * pg-query-stream) is returned as-is, and only the promise form is
 * `.catch`-wrapped.
 *
 * @template T
 * @param {T} client
 * @param {boolean} [preparedStatements=true]
 * @param {boolean} [pooled=false]
 * @returns {T}
 */
function wrapClientQuery(client, preparedStatements = true, pooled = false) {
	if (!client) return client;
	let state = client[QUERY_WRAPPED] ?? localWrapped.get(client);
	if (!state) {
		if (typeof client.query !== 'function') return client;
		state = { stripPrepared: false, checkoutToken: 0, activeToken: 0 };
		const rawQuery = client.query.bind(client);
		// pg refuses every statement after the end of a connection without
		// saying what ended it.
		const failure = (error) => postgresFailure(error?.message === NOT_QUERYABLE ? connectionLoss(client) ?? error : error);
		// Swapped FIRST, and deliberately unguarded. A FROZEN client throws here;
		// connect() then releases the checkout and rethrows, because redaction is
		// genuinely impossible for that client and failing loudly beats handing
		// back a handle that leaks the DSN on every error.
		client.query = (...args) => {
			if (state.stripPrepared && args.length > 0) {
				args[0] = stripPreparedName(args[0]);
			}
			const last = args[args.length - 1];
			if (typeof last === 'function') {
				args[args.length - 1] = (err, res) => last(err ? failure(err) : err, res);
				return rawQuery(...args);
			}
			const out = rawQuery(...args);
			return out && typeof out.catch === 'function' ? out.catch((error) => { throw failure(error); }) : out;
		};
		// Marked only after the swap succeeded, and never at the cost of a throw.
		// A SEALED (or otherwise non-extensible) client accepts the swap above
		// but refuses a NEW property here - so marking first, or letting this
		// escape, failed every connect() on such a pool over a bookkeeping flag,
		// on a client that had just been wrapped successfully.
		try {
			Object.defineProperty(client, QUERY_WRAPPED, { value: state, enumerable: false, configurable: true });
		} catch {
			localWrapped.set(client, state);
		}
	}
	if (typeof state !== 'object') return client;
	state.stripPrepared = false;
	let token = state.activeToken;
	if (pooled) {
		token = (state.checkoutToken = (state.checkoutToken ?? 0) + 1);
		state.activeToken = token;
	}
	if (!preparedStatements && pooled && typeof client.release === 'function') {
		const existingRelease = wrappedReleases.get(client.release);
		if (existingRelease) {
			existingRelease.token = token;
		} else {
			const rawRelease = client.release;
			const entry = { token };
			const wrappedRelease = function (...args) {
				// Reset before rawRelease: pg-pool synchronously pulses its waiter
				// queue inside release, so a queued pool.query() or connect() must
				// see stripPrepared=false immediately.
				if (entry.token !== 0 && entry.token === state.activeToken) {
					entry.token = 0;
					state.stripPrepared = false;
				}
				return rawRelease.apply(this, args);
			};
			wrappedReleases.set(wrappedRelease, entry);
			client.release = wrappedRelease;
		}
	}
	state.stripPrepared = !preparedStatements;
	return client;
}

// Classify after redaction so no driver data bypasses the guarded copy.
function postgresFailure(error) {
	const cause = redactError(error);
	try {
		const code = cause?.code;
		if (code === 'OPERATION_TIMEOUT' || code === 'CONNECTION_FAILED') return cause;
		if (isPgTimeout(cause)) {
			const querying = cause.message === 'Query read timeout' || code === '57014';
			return new TimeoutError('postgres', querying ? 'query' : 'connection', undefined, cause);
		}
		if (isNetworkFailure(code) || (typeof code === 'string' && /^(?:08[0-9A-Z]{3}|57P0[123])$/.test(code))
			|| (!code && (cause?.message === 'Connection terminated unexpectedly' || cause?.message === 'Connection terminated' || cause?.message === NOT_QUERYABLE))) {
			return new ConnectionError('postgres', 'connection failed', cause);
		}
	} catch { /* a foreign pool may reject with an unreadable object */ }
	return cause;
}

/**
 * pg embeds the connection DSN in several failure-mode messages (auth
 * failed, host unreachable, SSL mismatch), and those errors reach logs,
 * error trackers and consumer-forwarded responses through every store.
 *
 * Returns a redacted COPY rather than mutating the original. `.stack` is
 * lazily materialized from `.message`, so assigning `err.message` fixes
 * `.stack` only when nothing has read it yet - any logger or pg internal
 * that touched it first pins the DSN in place. A caller-supplied pool can
 * also hand back a frozen error, where the assignment would throw and
 * destroy the original error entirely.
 *
 * The copy keeps the original prototype (so `err instanceof
 * pg.DatabaseError` still holds) and every own property (so `position`,
 * `hint`, `where`, `detail` and the rest - the fields that make a SQL error
 * diagnosable - survive), with string values passed through the redactor.
 *
 * @param {any} err
 * @returns {any}
 */
function redactError(err, seen) {
	if (typeof err === 'string') return redactConnectionUrl(err);
	if (!err || (typeof err !== 'object' && typeof err !== 'function')) return err;
	// Cycles: pg wraps errors in errors (pg-pool's connection-timeout error
	// carries the original as `cause`), and a self-referential chain must not
	// spin here.
	//
	// Memoizes the COPY, not merely "visited". A visited-set hands back the
	// RAW error on the second reference to the same object, so a cycle - or
	// a plain diamond, where the original is reachable as both `cause` and
	// some other key - put the unredacted DSN straight back into the output
	// the redactor was hiding it from. Registered BEFORE the walk so a cycle
	// resolves to this same copy once it is filled in.
	if (!seen) seen = new Map();
	const memo = seen.get(err);
	// An error's own properties are always walked from depth 0, so a memoized
	// error copy is always the most complete one there is.
	if (memo !== undefined) return memo.copy;

	// Guarded: a proxy can throw from its `getPrototypeOf` trap, and a revoked
	// one throws from every trap. An unguarded read here makes the REDACTOR
	// throw, and the caller receives that instead of its own error.
	let proto;
	try {
		proto = Object.getPrototypeOf(err);
	} catch {
		return unreadableErrorCopy(err);
	}
	const safe = Object.create(proto);
	seen.set(err, { copy: safe, depth: 0 });
	// `message` and `stack` are re-defined below with their original hidden
	// shape. Copying them here first would carry over a FROZEN error's
	// non-configurable descriptor, and the redefine would then throw
	// TypeError out of the redactor - destroying the DatabaseError and every
	// diagnostic on it (code, constraint, detail), which is what any store
	// retrying on `err.code === '40001'` reads.
	// Read ONCE, and guarded. `stack` is an accessor on V8 errors, and a
	// source-map or APM hook can install one that throws; an unguarded read
	// makes the REDACTOR throw, and the caller then receives that error
	// instead of the DatabaseError - losing `code`, `constraint` and `detail`,
	// which is exactly what a store retrying on `err.code === '40001'` reads.
	let ownMessage;
	try { ownMessage = err.message; } catch { ownMessage = undefined; }
	let ownStack;
	try { ownStack = err.stack; } catch { ownStack = undefined; }
	// Always claimed, even when the first read gave a non-string or threw.
	// Otherwise the loop below reaches the accessor and reads it a SECOND
	// time, so a non-idempotent getter is invoked twice and the copy takes
	// whichever value the second call happened to produce.
	const redefined = new Set(['message', 'stack']);
	// Guarded: `ownKeys` is a proxy trap, and it can throw or return
	// duplicates (which makes the for-of itself throw).
	let keys;
	try {
		keys = Reflect.ownKeys(err);
	} catch {
		return unreadableErrorCopy(err);
	}
	// The URL parser's refusal of a connection string carries the whole string
	// as `input`. pg-connection-string replaces it in current releases; an
	// older one leaves it, and a string the parser refused is exactly one whose
	// userinfo the redactor cannot bound (an unencoded '#', '/' or '?' in the
	// password), so it is not shown at all.
	let refusedUrl = false;
	try { refusedUrl = err.code === 'ERR_INVALID_URL'; } catch { /* unreadable code */ }
	for (const k of keys) {
		if (redefined.has(k)) continue;
		if (refusedUrl && k === 'input') {
			defineCopied(safe, k, '[redacted: unparsable url]', ownEnumerable(err, k));
			continue;
		}
		let desc;
		try {
			desc = Object.getOwnPropertyDescriptor(err, k);
		} catch {
			continue;
		}
		if (!desc) continue;
		// Descriptors, not assignment. Assigning would make `message` and
		// `stack` own ENUMERABLE properties, and an app that does
		// `JSON.stringify(err)` into an error response would start shipping
		// the whole server stack trace to the client - an information
		// disclosure introduced by a redactor.
		if ('value' in desc) {
			try {
				desc = { ...desc, value: redactValue(desc.value, seen, 0, k) };
			} catch {
				// The walk failed part-way (a proxy trap that throws, or a
				// RangeError from a pathological chain). Keeping the original
				// descriptor would put the RAW value - and any DSN inside it -
				// onto the copy the walk exists to sanitize, so the value is
				// dropped to a placeholder instead. Losing one diagnostic
				// field beats publishing the credential.
				desc = { ...desc, value: '[redacted: unreadable]' };
			}
		} else if (typeof desc.get === 'function') {
			// An accessor copied verbatim installs the ORIGINAL getter on the
			// copy, so reading the redacted error re-invokes it and returns
			// the DSN this walk exists to hide. Snapshot it through the getter
			// and store the redacted result: a redacted copy is a record for
			// logs, and a live accessor back onto the raw error has no meaning
			// on it.
			let snapshot;
			try {
				snapshot = redactValue(err[k], seen, 0, k);
			} catch {
				// Getter threw. Dropping the key loses one diagnostic field;
				// keeping the accessor would leak, so drop it.
				continue;
			}
			desc = {
				value: snapshot,
				writable: true,
				enumerable: desc.enumerable,
				configurable: true
			};
		}
		try {
			Object.defineProperty(safe, k, desc);
		} catch { /* non-configurable on the fresh object is not possible, but never lose the error over it */ }
	}
	// message and stack keep their ORIGINAL enumerability. Forcing them
	// non-enumerable is right for a real Error (where they already are, and
	// where making them enumerable would ship the stack into any
	// JSON.stringify'd error response), but a rejection that is a plain
	// object carries an enumerable `message`, and hiding it there deletes the
	// message from every structured log line.
	// Both are claimed above so the descriptor loop never re-reads them, which
	// means both shapes have to be handled here: the ordinary string, and a
	// value that is present but not a string (which the loop would otherwise
	// have copied).
	for (const [key, own] of [['message', ownMessage], ['stack', ownStack]]) {
		if (own === undefined) continue;
		const value = typeof own === 'string' ? redactConnectionUrl(own) : redactValue(own, seen);
		defineCopied(safe, key, value, ownEnumerable(err, key));
	}
	return safe;
}

/**
 * How deep to walk plain containers hanging off an error. Deep enough for
 * the shapes pg and its wrappers actually produce, shallow enough that a
 * pathological structure cannot turn error handling into a graph traversal.
 */
const REDACT_MAX_DEPTH = 6;

/**
 * Redact one property value. Nested errors matter: `util.inspect` prints
 * `cause` and `errors`, which is exactly what `console.error(err)` and every
 * structured logger's error serializer do, so a redacted outer message with
 * a raw inner one leaks anyway.
 *
 * Arrays and plain objects are walked for the same reason: a DSN one level
 * inside `err.details` or `err.errors[0].hint` prints exactly as loudly as
 * one on `message`. Only plain containers are rebuilt - a class instance
 * (a Client, a Socket) is passed through untouched rather than shallow-copied
 * into something that is no longer that class.
 *
 * @param {any} v
 * @param {Map<object, any>} seen
 * @param {number} [depth]
 * @param {PropertyKey} [propertyName]
 */
function redactValue(v, seen, depth = 0, propertyName) {
	if (typeof v === 'string') return redactConnectionUrl(v, propertyName);
	if (isErrorLike(v)) return redactError(v, seen);
	if (!v || typeof v !== 'object') return v;
	// Past the cap the subtree is NOT emitted. Returning it raw hands back
	// every string inside it unredacted, so a DSN one level deeper than the
	// walk goes is published by the redactor itself - and because a copy
	// built under this cap is memoized, that raw subtree then propagates up
	// to any shallower reference to the same object. A placeholder keeps the
	// bound the cap exists for without either leak. Strings and Errors are
	// handled above, so they stay redacted at any depth.
	if (depth >= REDACT_MAX_DEPTH) return '[redacted: max depth]';
	// The memo records the DEPTH its copy was built at. A copy built deep
	// carries placeholders for everything past the cap, and handing that same
	// copy back to a SHALLOWER reference to the object would truncate a
	// subtree the walk had budget to finish - making the output depend on
	// which reference the walk happened to reach first. A strictly shallower
	// encounter rebuilds. Depth only increases within a cycle, so a cycle
	// always takes the reuse branch, and the rebuild count per object is
	// bounded by REDACT_MAX_DEPTH.
	if (Array.isArray(v)) {
		const memo = seen.get(v);
		if (memo !== undefined && memo.depth <= depth) return memo.copy;
		const out = [];
		seen.set(v, { copy: out, depth });
		for (const e of v) out.push(redactValue(e, seen, depth + 1, propertyName));
		return out;
	}
	let proto;
	try {
		proto = Object.getPrototypeOf(v);
	} catch {
		return '[redacted: unreadable]';
	}
	// A plain object is one whose prototype is a ROOT. An identity check
	// against this realm's `Object.prototype` misses a plain object from
	// another realm (a vm context, a worker), which was then returned raw
	// with whatever DSN it carried. Class instances still fail this, because
	// their prototype's prototype is `Object.prototype`, not null.
	if (proto !== null) {
		let protoProto;
		try {
			protoProto = Object.getPrototypeOf(proto);
		} catch {
			return '[redacted: unreadable]';
		}
		if (protoProto !== null) return v;
	}
	const memo = seen.get(v);
	if (memo !== undefined && memo.depth <= depth) return memo.copy;
	const out = Object.create(proto);
	seen.set(v, { copy: out, depth });
	for (const k of Object.keys(v)) {
		try { out[k] = redactValue(v[k], seen, depth + 1, k); } catch { /* getter-only */ }
	}
	return out;
}

/**
 * Fallback when the error itself refuses to be inspected - a proxy whose
 * `getPrototypeOf` or `ownKeys` trap throws, or a revoked one. Returns a
 * plain redacted record rather than letting the redactor throw and replace
 * the caller's error with its own.
 *
 * @param {any} err
 * @returns {any}
 */
function unreadableErrorCopy(err) {
	const out = new Error('[redacted: error could not be inspected]');
	try {
		const m = err.message;
		if (typeof m === 'string') out.message = redactConnectionUrl(m);
	} catch { /* the trap that got us here */ }
	defineCopied(out, 'stack', out.message);
	return out;
}

/**
 * Is this an Error from ANY realm? `instanceof` is realm-bound, so an error
 * crossing a `vm` context or a worker boundary fails it, falls through to
 * the plain-object test, and is returned RAW with its message - the one
 * field most likely to carry a DSN - unredacted.
 *
 * @param {any} v
 * @returns {boolean}
 */
function isErrorLike(v) {
	if (v instanceof Error) return true;
	try {
		return Object.prototype.toString.call(v) === '[object Error]';
	} catch {
		return false;
	}
}

/**
 * Was `key` an own ENUMERABLE property of `obj`? Non-enumerable on a real
 * Error, enumerable on a plain-object rejection.
 *
 * @param {any} obj
 * @param {string} key
 * @returns {boolean}
 */
function ownEnumerable(obj, key) {
	try {
		const d = Object.getOwnPropertyDescriptor(obj, key);
		return d !== undefined && d.enumerable === true;
	} catch {
		return false;
	}
}

/**
 * @param {object} target
 * @param {string} key
 * @param {any} value
 * @param {boolean} [enumerable=false]
 */
function defineCopied(target, key, value, enumerable = false) {
	Object.defineProperty(target, key, { value, writable: true, enumerable, configurable: true });
}

/**
 * @param {any} err
 * @returns {never}
 */
function redactAndRethrow(err) {
	throw postgresFailure(err);
}
