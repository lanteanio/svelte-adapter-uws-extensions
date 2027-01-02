import { ConnectionError, TimeoutError } from '../shared/errors.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { clearTimer, monotonicNow, setTimer } from '../shared/runtime.js';

// Registry facades may return the same gauges. Each gauge owns its collector;
// scrape each pool once without retaining otherwise unreachable pools.
const poolCollectors = new WeakMap();
const atCapacity = Symbol.for('svti.pg.atCapacity');
const refusedAdmission = Symbol.for('svti.pg.capacityRefusal');

// Passed as `slot` by writes that belong to work already admitted, such as
// the result of a task whose handler has finished. They count toward the
// limit but are not refused by it. The caller bounds their number. Told by
// its symbol, because a bundler can keep a second copy of this module.
export const pastLimit = Object.freeze({ slot: Symbol.for('svti.pg.pastLimit') });

/** What withTransaction() needs of `client` for such a write. @param {any} client */
export function pastLimitClient(client) {
	return typeof client.connect === 'function' ? { connect: () => client.connect(pastLimit) } : client;
}

// Replay takes the same slots as query() and connect(), but waits in line for
// one instead of being refused. Kept on the client under a shared symbol, so
// that a store from a second copy of this module finds it too.
const replaySlots = Symbol.for('svti.pg.replaySlots');
export const replayAdmission = {
	get: client => client[replaySlots],
	set(client, replay) { Object.defineProperty(client, replaySlots, { value: replay }); }
};

/** An error that refusedBeforeAdmission() recognizes. */
export function capacityRefusal(message) {
	const error = new ConnectionError('postgres', message);
	error.code = 'PG_CAPACITY_EXCEEDED';
	Object.defineProperty(error, refusedAdmission, { value: true });
	return error;
}

export function poolAtCapacity(client) {
	return client.query[atCapacity]?.() ?? false;
}

// A driver or proxy can report a similarly named error after a write.
// Only a wrapper refusal proves that the query never reached the pool.
export function refusedBeforeAdmission(error) {
	return error?.[refusedAdmission] === true;
}

// PostgreSQL rolls back a failed autocommit statement. pg exposes the
// translated severity, so use SQLSTATE to exclude uncertain completion,
// connection failures and shutdown. A server cancellation is distinct
// from a client deadline that expired before the reply arrived.
export function rejectedStatement(error) {
	const reply = error instanceof TimeoutError && error.cause?.code === '57014' ? error.cause : error;
	const code = reply?.code;
	return typeof reply?.severity === 'string' && reply.severity !== 'FATAL' && reply.severity !== 'PANIC'
		&& typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code)
		&& !/^(?:08|57P|40003|XX)/.test(code);
}

/** @type {WeakMap<object, unknown>} connection -> what ended it while it was handed out */
const losses = new WeakMap();

/** What ended a connection that checkOut() has given, or undefined. @param {any} client */
export function connectionLoss(client) {
	return losses.get(client);
}

/** Hear the end of `client` until it is released. @param {any} client */
function listen(client) {
	if (typeof client?.removeListener !== 'function' || typeof client.release !== 'function') return client;
	const release = client.release;
	const onError = (error) => { if (losses.get(client) === undefined) losses.set(client, error); };
	// Not written into the assignment: V8 keeps such a function, with all it
	// refers to, until a full collection.
	function returned(error) {
		// Before the release: pg-pool can hand the connection on within it.
		client.release = release;
		client.removeListener('error', onError);
		return release.call(this, error);
	}
	try { client.release = returned; } catch { return client; /* a frozen stand-in, which connect() refuses */ }
	losses.set(client, undefined);
	client.on('error', onError);
	return client;
}

/**
 * Whether `pool.connect` is the method of pg-pool and not one of a wrapper.
 *
 * pg-pool returns no promise when it gets a callback, so a wrapper that waits
 * for the connection itself would fail and never give it back.
 *
 * @param {any} pool
 */
function connectsLikePgPool(pool) {
	let owner = pool;
	while (owner && !Object.hasOwn(owner, 'newClient')) owner = Object.getPrototypeOf(owner);
	return !!owner && pool.connect === owner.connect;
}

/**
 * Take a connection out of `pool` and listen for its end while it is out.
 *
 * pg-pool stops listening when it hands a connection out, and an `error`
 * event without a listener ends the process. The callback runs before any
 * other event can; a promise resolves a moment later. Connections that the
 * application takes by itself are left alone.
 *
 * @param {any} pool
 * @returns {Promise<any>}
 */
async function checkOut(pool) {
	if (!connectsLikePgPool(pool)) return listen(await pool.connect());
	return new Promise((resolve, reject) => {
		pool.connect((error, client) => {
			if (error) reject(error);
			else resolve(listen(client));
		});
	});
}

function labelsForOperation(operation) {
	return {
		active: Object.freeze({ operation }),
		aborted: Object.freeze({ operation, reason: 'aborted' }),
		capacity: Object.freeze({ operation, reason: 'capacity' }),
		ok: Object.freeze({ operation, result: 'ok' }),
		error: Object.freeze({ operation, result: 'error' }),
		timeout: Object.freeze({ operation, result: 'timeout' })
	};
}
const operationLabels = { query: labelsForOperation('query'), connect: labelsForOperation('connect') };
const idleLabels = Object.freeze({ state: 'idle' });
const activeLabels = Object.freeze({ state: 'active' });
const durationBuckets = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60];

// The fields pg reads from a query config. They can be getters of a statement
// class, which a copy of the own properties would lose.
const queryFields = ['text', 'values', 'rows', 'types', 'queryMode', 'binary', 'portal', 'callback', 'rowMode', 'query_timeout'];

/**
 * Shallow-clone a pg query config object without its prepared-statement `name`.
 * Strings, nullish inputs, submittables (pg-cursor, pg-query-stream), and
 * configs without `name` are returned untouched without mutating the input.
 *
 * @template T
 * @param {T} queryConfig
 * @returns {T}
 */
export function stripPreparedName(queryConfig) {
	if (!queryConfig || typeof queryConfig !== 'object' || typeof queryConfig.submit === 'function' || !('name' in queryConfig)) {
		return queryConfig;
	}
	// Read every field from the original, as pg does. A getter may need the
	// private fields of its instance, and pg assigns separate values to the
	// object it receives, which a frozen template cannot take.
	/** @type {Record<string, unknown>} */
	const copy = {};
	for (const key of Object.keys(queryConfig)) {
		if (key !== 'name') copy[key] = queryConfig[key];
	}
	for (const key of queryFields) {
		if (!(key in copy) && key in queryConfig) copy[key] = queryConfig[key];
	}
	return /** @type {T} */ (copy);
}

export function createPoolOperations(pool, maxInFlight, metrics, redactError, preparedStatements = true) {
	let inFlight = 0;
	const active = metrics?.gauge('postgres_operations_in_flight', 'Unsettled PostgreSQL wrapper operations', ['operation']);
	const duration = metrics?.histogram('postgres_operation_duration_seconds', 'PostgreSQL wrapper operation duration in seconds', ['operation', 'result'], durationBuckets);
	const timeouts = metrics?.counter('postgres_operation_timeouts_total', 'PostgreSQL driver timeout failures', ['operation']);
	const rejected = metrics?.counter('postgres_admission_rejected_total', 'PostgreSQL operations rejected before admission or cancelled by the caller', ['operation', 'reason']);
	if (metrics) registerPoolMetrics(metrics, pool);

	// The registry can belong to the application. What it throws must neither
	// keep a caller waiting nor hold a slot.
	const failedMetrics = new Set();
	function metricFailed(metric, error) {
		if (failedMetrics.has(metric)) return;
		failedMetrics.add(metric);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_POOL_METRICS, { error, attributes: { metric } });
	}
	function countRejection(labels) {
		try { rejected?.inc(labels); } catch (error) { metricFailed('postgres_admission_rejected_total', error); }
	}

	function capacityError(operation) {
		countRejection(operationLabels[operation].capacity);
		return capacityRefusal('maximum outstanding pool operations reached');
	}
	// A slot can cover startup, a grouped write and a single retry in turn.
	// If a deadline wins, the last driver operation still owns the slot
	// until it settles. Only this pool can issue a reservation it accepts.
	class Reservation {
		active = false;
		released = false;
		constructor() {
			reserved++;
			inFlight++;
		}

		release() {
			if (this.released) return;
			this.released = true;
			if (!this.active) vacate();
		}
	}
	// A burst over many topics leaves the other half to everybody else.
	const maxReserved = Math.ceil(maxInFlight / 2);
	let reserved = 0, first = null, last = null;
	const replay = {
		limit: maxInFlight,
		// Refused at the limit, for a start that nobody has queued.
		reserve(operation) {
			if (inFlight >= maxInFlight) throw capacityError(operation);
			return new Reservation();
		},
		// Null when the caller has to wait.
		place() {
			return first === null && reserved < maxReserved && inFlight < maxInFlight ? new Reservation() : null;
		},
		// Rejects at `due`, on the monotonic clock.
		wait(due) {
			return new Promise((resolve, reject) => {
				const turn = { resolve, reject, due, next: null };
				if (first === null) first = turn;
				else last.next = turn;
				last = turn;
				if (due < wakeAt) wake(due);
			});
		},
		// For work without a deadline of its own.
		take() { return replay.place() ?? replay.wait(Infinity); }
	};
	// One timer for the line. It may find nobody left whose time is up.
	let timer, wakeAt = Infinity;
	function wake(due) {
		if (timer !== undefined) clearTimer(timer);
		wakeAt = due;
		timer = setTimer(expire, Math.max(0, Math.ceil(due - monotonicNow())));
		timer?.unref?.();
	}
	function expire() {
		const now = monotonicNow();
		let turn = first, due = Infinity;
		timer = undefined;
		wakeAt = Infinity;
		first = last = null;
		for (; turn !== null; turn = turn.next) {
			if (turn.due <= now) {
				turn.reject(new TimeoutError('postgres', 'replay queue'));
				continue;
			}
			if (first === null) first = turn;
			else last.next = turn;
			last = turn;
			if (turn.due < due) due = turn.due;
		}
		if (last !== null) last.next = null;
		if (due < Infinity) wake(due);
	}
	function leave() {
		inFlight--;
		while (first !== null && reserved < maxReserved && inFlight < maxInFlight) {
			const turn = first;
			first = turn.next;
			turn.resolve(new Reservation());
		}
	}
	function vacate() {
		reserved--;
		leave();
	}

	// Shared settlement callbacks keep the normal bounded path allocation-free
	// apart from the promise reaction already needed for error redaction.
	function settled(value) { leave(); return value; }
	function failed(error) { leave(); throw redactError(error); }
	function rethrow(error) { throw redactError(error); }

	function record(operation, started, error, rejectedOperation) {
		try { active?.dec(operationLabels[operation].active); }
		catch (failure) { metricFailed('postgres_operations_in_flight', failure); }
		const timeout = isPgTimeout(error);
		if (timeout) {
			try { timeouts?.inc(operationLabels[operation].active); }
			catch (failure) { metricFailed('postgres_operation_timeouts_total', failure); }
		}
		try { duration?.observe(operationLabels[operation][timeout ? 'timeout' : rejectedOperation ? 'error' : 'ok'], Math.max(0, monotonicNow() - started) / 1000); }
		catch (failure) { metricFailed('postgres_operation_duration_seconds', failure); }
	}

	function run(operation, text, values, signal, slot) {
		if (signal !== undefined && (!signal || typeof signal.addEventListener !== 'function' || typeof signal.removeEventListener !== 'function' || typeof signal.aborted !== 'boolean')) {
			return Promise.reject(new TypeError('signal must be an AbortSignal'));
		}
		if (signal?.aborted) {
			countRejection(operationLabels[operation].aborted);
			return Promise.reject(signal.reason === undefined ? new DOMException('PostgreSQL operation aborted', 'AbortError') : signal.reason);
		}
		const ours = slot instanceof Reservation && !slot.active && !slot.released;
		if (ours) slot.active = true;
		else {
			if (maxInFlight && inFlight >= maxInFlight && slot !== pastLimit.slot) return Promise.reject(capacityError(operation));
			inFlight++;
		}
		function free() {
			if (!ours) return leave();
			slot.active = false;
			if (slot.released) vacate();
		}
		if (!signal && !metrics) {
			try {
				const pending = operation === 'query' ? pool.query(text, values) : checkOut(pool);
				if (!ours) return pending.then(settled, failed);
				return pending.then(value => { free(); return value; }, error => { free(); throw redactError(error); });
			} catch (error) {
				free();
				return Promise.reject(redactError(error));
			}
		}
		const started = duration ? monotonicNow() : 0;
		try { active?.inc(operationLabels[operation].active); }
		catch (error) { metricFailed('postgres_operations_in_flight', error); }
		let abandoned = false;
		let finished = false;
		let onAbort;
		function finish(error, rejectedOperation = false) {
			finished = true;
			if (onAbort) { try { signal.removeEventListener('abort', onAbort); } catch { /* foreign signal cleanup */ } }
			free();
			if (metrics) record(operation, started, error, rejectedOperation);
		}
		return new Promise((resolve, reject) => {
			onAbort = signal ? () => {
				if (finished || abandoned) return;
				abandoned = true;
				try { signal.removeEventListener('abort', onAbort); } catch { /* foreign signal cleanup */ }
				countRejection(operationLabels[operation].aborted);
				reject(signal.reason === undefined ? new DOMException('PostgreSQL operation aborted', 'AbortError') : signal.reason);
			} : undefined;
			try { if (onAbort) signal.addEventListener('abort', onAbort, { once: true }); }
			catch (error) { finish(error, true); reject(redactError(error)); return; }
			let pending;
			try { pending = operation === 'query' ? pool.query(text, values) : checkOut(pool); }
			catch (error) { finish(error, true); reject(redactError(error)); return; }
			Promise.resolve(pending).then((value) => {
				finish();
				if (abandoned && operation === 'connect') {
					// The caller never received this checkout. Return it once, only
					// after pg actually hands it to us; abort never frees capacity early.
					try { value.release(); } catch { /* caller-owned release failed */ }
				} else if (!abandoned) resolve(value);
			}, (error) => {
				finish(error, true);
				if (!abandoned) reject(redactError(error));
			});
		});
	}

	const operations = {
		replay,
		query(text, values, options) {
			let input = text;
			if (!preparedStatements) {
				try { input = stripPreparedName(text); } catch (error) { return Promise.reject(redactError(error)); }
			}
			if (!metrics && options?.signal === undefined && !options?.slot) {
				// pg-pool throws synchronously when it cannot build a client,
				// for one when the parser refuses the connection string.
				if (!maxInFlight) {
					try { return pool.query(input, values).catch(rethrow); }
					catch (error) { return Promise.reject(redactError(error)); }
				}
				if (inFlight >= maxInFlight) return Promise.reject(capacityError('query'));
				inFlight++;
				try { return pool.query(input, values).then(settled, failed); }
				catch (error) { leave(); return Promise.reject(redactError(error)); }
			}
			return run('query', input, values, options?.signal, options?.slot);
		},
		connect(options) {
			if (!maxInFlight && !metrics && options?.signal === undefined) {
				return checkOut(pool).catch(rethrow);
			}
			return run('connect', undefined, undefined, options?.signal, options?.slot);
		}
	};
	if (maxInFlight) Object.defineProperty(operations.query, atCapacity, { value: () => inFlight >= maxInFlight });
	return operations;
}

export function isPgTimeout(error) {
	try {
		if (error?.code === '57014') return /statement timeout/.test(error.message);
		if (error?.code) return error.code === 'OPERATION_TIMEOUT' || error.code === 'ETIMEDOUT';
		return error?.message === 'timeout expired'
			|| error?.message === 'Query read timeout'
			|| error?.message === 'timeout exceeded when trying to connect'
			|| error?.message === 'Connection terminated due to connection timeout';
	} catch { return false; }
}

// Keep the scrape closure outside the operation factory: its lexical context
// must never contain that factory's strong pool reference.
function registerPoolMetrics(metrics, pool) {
	registerPoolGauge(metrics.gauge('postgres_pool_waiters', 'PostgreSQL driver pool checkout waiters'), pool, 'waiters');
	registerPoolGauge(metrics.gauge('postgres_pool_connections', 'PostgreSQL driver connections by state', ['state']), pool, 'connections');
	registerPoolGauge(metrics.gauge('postgres_pool_capacity', 'Configured PostgreSQL pool connection capacity'), pool, 'capacity');
}

function registerPoolGauge(gauge, pool, kind) {
	let registration = poolCollectors.get(gauge);
	if (!registration) {
		registration = createPoolCollector(gauge, kind);
		poolCollectors.set(gauge, registration);
	}
	const { pools, finalizer } = registration;
	let registered = false;
	for (const ref of pools) {
		const current = ref.deref();
		if (!current || current.ended) { pools.delete(ref); finalizer.unregister(ref); }
		else if (current === pool) registered = true;
	}
	if (!registered && !pool.ended) {
		const ref = new WeakRef(pool);
		pools.add(ref);
		finalizer.register(pool, ref, ref);
	}
}

function createPoolCollector(gauge, kind) {
	const pools = new Set();
	// Owned by this gauge's registration, so discarded registries do not leave
	// finalizer records in a global collector for a still-live shared pool.
	const finalizer = new FinalizationRegistry(ref => pools.delete(ref));
	gauge.collect(() => {
		let count = 0, idle = 0;
		for (const ref of pools) {
			const pool = ref.deref();
			if (!pool || pool.ended) { pools.delete(ref); finalizer.unregister(ref); continue; }
			if (kind === 'waiters') {
				if (Number.isFinite(pool.waitingCount)) count += pool.waitingCount;
			} else if (kind === 'capacity') {
				if (Number.isFinite(pool.options?.max)) count += Math.max(0, pool.options.max);
			} else if (Number.isFinite(pool.totalCount) && Number.isFinite(pool.idleCount)) {
				idle += Math.max(0, pool.idleCount);
				count += Math.max(0, pool.totalCount - pool.idleCount);
			}
		}
		if (kind === 'connections') {
			gauge.set(idleLabels, idle);
			gauge.set(activeLabels, count);
		} else gauge.set(count);
	});
	return { pools, finalizer };
}
