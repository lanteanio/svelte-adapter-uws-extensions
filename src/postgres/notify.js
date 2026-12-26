/**
 * Postgres LISTEN/NOTIFY bridge for svelte-adapter-uws.
 *
 * Listens on a Postgres channel and forwards notifications to subscribers.
 * The application supplies the trigger that calls pg_notify().
 *
 * Uses a dedicated connection (not from the pool) since LISTEN requires
 * a persistent connection that cannot be shared.
 *
 * @module svelte-adapter-uws-extensions/postgres/notify
 */

import { registerClusterHealth, finiteReading } from '../shared/cluster-dashboard.js';
import { onPgShutdown } from './_client-lifecycle.js';
import { resolvePlatformContract } from '../shared/platform-contract.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { refusedBeforeAdmission } from './_pool-operations.js';
import { createNotifyGaps } from './_notify-gaps.js';
import { GAP_EVENT } from '../shared/source-gap.js';
import { WRAPPED_PLATFORM } from '../shared/topic-generation.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { setTimer, clearTimer, setImmediateTimer, setIntervalTimer, clearIntervalTimer, randomFloat, randomUuid, monotonicNow } from '../shared/runtime.js';
import { ConnectionError, isNetworkFailure } from '../shared/errors.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { watchStop } from '../shared/stop-signal.js';
import { EXTERNAL_DELIVERY, LOCAL_DEFAULT } from '../shared/sequence-authority.js';
import {
	POSTGRES_TRACE_ATTRIBUTES,
	normalizeTraceContext,
	runTraceOperation,
	withTraceContext,
	traceEnabled
} from '../shared/trace-context.js';
import { defineOptions, option } from '../shared/options.js';
import { synchronous } from '../shared/callbacks.js';

// The stream owner returns { data } for an accepted row, including null
// values. A missing hook keeps the standalone bridge's delivery contract.
const PROJECT_NOTIFY = Symbol.for('svelte-realtime.project-notify.v1');

function asynchronous(value) {
	if (typeof value?.then !== 'function') return false;
	// A deferred policy cannot preserve notification order.
	Promise.resolve(value).catch(() => {});
	return true;
}

function projectRow(platform, topic, event, data) {
	let owner = platform;
	let project = owner[PROJECT_NOTIFY];
	if (project === undefined && (owner = platform[WRAPPED_PLATFORM])) project = owner[PROJECT_NOTIFY];
	if (project === undefined) return { data };
	if (typeof project !== 'function') return null;
	const row = Reflect.apply(project, owner, [topic, data, event]);
	if (!row || asynchronous(row) || !Object.hasOwn(row, 'data')) return null;
	const value = row.data;
	return asynchronous(value) ? null : { data: value };
}

/**
 * @typedef {Object} NotifyBridgeOptions
 * @property {import('#adapter/platform-contract').PlatformContract} [platformContract] - The receiving adapter's worker capabilities. Defaults to the active adapter's production contract.
 * @property {string} channel - Postgres LISTEN channel name (1 to 63 ASCII identifier bytes, required)
 * @property {(payload: string, channel: string) => { topic: string, event: string, data?: unknown, traceContext?: unknown, traceparent?: unknown, tracestate?: unknown } | null} [parse] -
 *   Parse the notification payload into a publish call. Return null to skip.
 *   Defaults to JSON.parse expecting { topic, event, data }.
 * @property {readonly string[] | ((topics: string[]) => readonly string[] | Promise<readonly string[]>) | (() => readonly string[] | Promise<readonly string[]>)} [gapTopics] -
 *   In 'all' mode a provider receives the distinct local subscription and
 *   recently forwarded topics. In 'advisory' mode a complete catalog is
 *   required and the provider runs without arguments.
 * @property {boolean} [autoReconnect=true] - Reconnect on connection loss
 * @property {number} [reconnectInterval=3000] - Reconnect baseline in ms; retries are jittered from this value up to twice it
 * @property {'all' | 'advisory'} [multiListener='all'] -
 *   `'all'`: every instance opens its own LISTEN connection. `'advisory'`:
 *   one instance per cluster wins `pg_try_advisory_lock(lockId)` and holds
 *   the LISTEN connection; others poll for the lock. Requires `lockId`,
 *   `gapTopics`, and that the platform is wrapped by a cross-instance pub/sub
 *   bus so the leader's publishes reach non-leader replicas.
 * @property {number} [lockId] - Advisory lock id. Required when `multiListener: 'advisory'`.
 * @property {number} [pollInterval=5000] - ms between leader-election polls.
 * @property {number} [maxEnvelopeBytes=1048576] - Reject NOTIFY payloads larger than this many bytes (after the parser hands back a topic/event tuple). Defends against an actor with `pg_notify` privilege fanning out a giant envelope. Postgres caps NOTIFY at ~8000 bytes, so the default 1 MB is well above any legitimate use.
 * @property {boolean} [allowSystemTopics=false] - Default false: drop notifications whose parsed `topic` starts with `__`. Defense against a foreign publisher (or hostile DBA) injecting forged `__signal:*` / `__rpc` / plugin-internal frames via `pg_notify`. Apps that legitimately bridge user-defined `__`-prefixed topics (rare) can opt back in via `allowSystemTopics: true`.
 */

/**
 * @typedef {Object} NotifyBridge
 * @property {(platform: import('#adapter').Platform) => Promise<void>} activate -
 *   Start listening. While `init` runs it waits for a PostgreSQL that does
 *   not answer yet, unless `autoReconnect` is false. In 'all' mode a replacement platform takes over any
 *   pending recovery. Rejects with code `PG_NOTIFY_SESSION_UNSTABLE`
 *   when the session does not stay attached
 *   to one backend (a transaction- or statement-pooling proxy).
 * @property {() => Promise<void>} deactivate -
 *   Stop listening and release the connection.
 */

/**
 * Create a Postgres LISTEN/NOTIFY bridge.
 *
 * @param {import('./index.js').PgClient} client
 * @param {NotifyBridgeOptions} options
 * @returns {NotifyBridge}
 *
 * @example
 * ```js
 * import { pg } from './pg.js';
 * import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';
 *
 * const bridge = createNotifyBridge(pg, {
 *   channel: 'table_changes',
 *   parse: (payload) => {
 *     const row = JSON.parse(payload);
 *     return { topic: row.table, event: row.op, data: row.data };
 *   }
 * });
 *
 * // In your awaited init hook:
 * await bridge.activate(platform);
 * ```
 *
 * Then create a trigger on your table:
 * ```sql
 * CREATE OR REPLACE FUNCTION notify_table_change() RETURNS trigger AS $$
 * BEGIN
 *   PERFORM pg_notify('table_changes', json_build_object(
 *     'table', TG_TABLE_NAME,
 *     'op', CASE TG_OP
 *       WHEN 'INSERT' THEN 'created'
 *       WHEN 'UPDATE' THEN 'updated'
 *       WHEN 'DELETE' THEN 'deleted'
 *     END,
 *     'data', CASE TG_OP
 *       WHEN 'DELETE' THEN row_to_json(OLD)
 *       ELSE row_to_json(NEW)
 *     END
 *   )::text);
 *   RETURN COALESCE(NEW, OLD);
 * END;
 * $$ LANGUAGE plpgsql;
 *
 * CREATE TRIGGER messages_notify
 *   AFTER INSERT OR UPDATE OR DELETE ON messages
 *   FOR EACH ROW EXECUTE FUNCTION notify_table_change();
 * ```
 */
// How long a new notification session waits for its own probe notification,
// sent through the client's query route while the session is idle.
const SESSION_PROBE_TIMEOUT_MS = 5000;

const validateOptions = defineOptions({
	factory: 'createNotifyBridge',
	label: 'notify bridge',
	types: 'NotifyBridgeOptions in postgres/notify.d.ts'
}, {
	channel: option.known,
	platformContract: option.known,
	parse: option.known,
	gapTopics: option.known,
	autoReconnect: option.boolean,
	reconnectInterval: option.known,
	multiListener: option.known,
	lockId: option.known,
	pollInterval: option.known,
	maxEnvelopeBytes: option.known,
	allowSystemTopics: option.boolean,
	breaker: option.collaborator,
	metrics: option.collaborator
});

export function createNotifyBridge(client, options) {
	if (!options || typeof options.channel !== 'string' || options.channel.length === 0) {
		throw new Error('notify bridge: channel must be a non-empty string');
	}
	options = validateOptions(options);
	const platformCaps = resolvePlatformContract(options.platformContract, 'notify bridge', ['publish']);

	const channel = options.channel;
	// Validate the channel name against the same `[a-zA-Z_][a-zA-Z0-9_]*`
	// regex used for table names. The double-quote escape on `quotedChannel`
	// below is RFC-correct for delimited identifiers, but an unconstrained
	// channel name still admits Unicode tricks and reserved-namespace
	// confusion. Rejecting at the factory boundary catches the foot-gun
	// before any LISTEN / NOTIFY query goes out.
	if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(channel)) {
		throw new Error(
			`notify bridge: channel name must match [a-zA-Z_][a-zA-Z0-9_]* ` +
			`(no spaces, dashes, dots, quotes, or non-ASCII characters).`
		);
	}
	if (channel.length > 63) {
		throw new Error(
			`notify bridge: channel name exceeds PostgreSQL's 63-byte identifier limit`
		);
	}
	const lowerChannel = channel.toLowerCase();
	if (lowerChannel.startsWith('pg_') || lowerChannel.startsWith('information_schema')) {
		throw new Error(`notify bridge: channel name is in a reserved Postgres namespace`);
	}
	const quotedChannel = '"' + channel.replace(/"/g, '""') + '"';
	const autoReconnect = options.autoReconnect !== false;
	const validator = createBusValidator({
		label: 'postgres notify',
		maxBytes: options.maxEnvelopeBytes,
		allowSystemTopics: options.allowSystemTopics === true,
		allowedSystemTopics: []
	});
	const reconnectInterval = options.reconnectInterval ?? 3000;
	if (typeof reconnectInterval !== 'number' || !Number.isFinite(reconnectInterval) || reconnectInterval < 0 || reconnectInterval > 2147483647) {
		throw new Error('notify bridge: reconnectInterval must be a non-negative number no greater than 2147483647');
	}
	if (options.parse != null && typeof options.parse !== 'function') {
		throw new Error('notify bridge: parse must be a function');
	}
	const isDefaultParser = !options.parse;
	const parse = synchronous(options.parse) || defaultParse;

	const multiListener = options.multiListener ?? 'all';
	if (multiListener !== 'all' && multiListener !== 'advisory') {
		throw new Error("notify bridge: multiListener must be 'all' or 'advisory'");
	}
	const advisory = multiListener === 'advisory';
	let lockId;
	if (advisory) {
		if (typeof options.lockId !== 'number' || !Number.isInteger(options.lockId)) {
			throw new Error("notify bridge: lockId is required and must be an integer when multiListener is 'advisory'");
		}
		if (options.gapTopics == null) {
			throw new Error("notify bridge: gapTopics is required when multiListener is 'advisory'");
		}
		lockId = options.lockId;
	}
	const pollInterval = options.pollInterval ?? 5000;
	if (typeof pollInterval !== 'number' || !Number.isFinite(pollInterval) || pollInterval <= 0 || pollInterval > 2147483647) {
		throw new Error('notify bridge: pollInterval must be a positive number no greater than 2147483647');
	}

	const b = options.breaker;
	const m = options.metrics;
	const mReceived = m?.counter('notify_received_total', 'Notifications received', ['channel']);
	const mParseErrors = m?.counter('notify_parse_errors_total', 'Notification parse failures', ['channel']);
	const mProjectionDrops = m?.counter('notify_projection_dropped_total', 'Notifications withheld by stream projection', ['channel']);
	const mReconnects = m?.counter('notify_reconnects_total', 'Connection reconnect attempts');

	let conn = null;
	let generation = 0;
	let flight = null;
	let deactivating = null;
	let unsubscribeShutdown = null;
	const closing = new Set();
	/** @type {import('#adapter').Platform | null} */
	let activePlatform = null;
	// Whether activePlatform has a tracing provider, read once at activate.
	let activeTracing = false;
	let active = false;
	/** @type {ReturnType<typeof setTimeout> | null} */
	let reconnectTimer = null;
	/** @type {ReturnType<typeof setInterval> | null} */
	let pollTimer = null;
	let isLeader = false;
	let listenAttempted = false;
	/** @type {number | null} */
	let connectionFailedAt = null;
	/** @type {PromiseWithResolvers<void> | null} An activate() that waits for PostgreSQL while the server starts. */
	let starting = null;
	function endStart() {
		const start = starting;
		starting = null;
		return start;
	}
	const gaps = createNotifyGaps(options.gapTopics, advisory, () => conn?.listening && active ? activePlatform : null, channel, platformCaps);
	let stopDashboard = null;
	function startDashboard() {
		if (stopDashboard) return;
		stopDashboard = registerClusterHealth('notify', () => ({
			backend: 'postgres', attached: active, listening: conn?.listening === true,
			leader: advisory ? isLeader : null,
			poolConnections: finiteReading(client.pool?.totalCount),
			poolIdle: finiteReading(client.pool?.idleCount),
			poolWaiters: finiteReading(client.pool?.waitingCount)
		}));
	}

	function defaultParse(payload) {
		try {
			const obj = JSON.parse(payload);
			if (!obj.topic || !obj.event) return null;
			return {
				topic: obj.topic,
				event: obj.event,
				data: obj.data,
				traceparent: obj.traceparent,
				tracestate: obj.tracestate
			};
		} catch {
			return null;
		}
	}

	function onNotification(msg) {
		if (msg.channel !== channel) return;
		mReceived?.inc({ channel });
		// Postgres caps a NOTIFY payload at 8000 bytes, not characters. A
		// UTF-16 unit is at most three UTF-8 bytes, so a payload of 2500 units
		// or fewer cannot be near the cap and skips the byte count.
		if (msg.payload && msg.payload.length > 2500) {
			const bytes = Buffer.byteLength(msg.payload, 'utf8');
			if (bytes > 7500) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_PAYLOAD_NEAR_LIMIT, {
					attributes: { channel, bytes, limit: 8000 }
				});
			}
		}
		// Pre-parse size guard. Postgres caps NOTIFY at ~8000 bytes by
		// default, but the user's parser may unwrap into a larger object
		// graph. We bound the input the parser ever sees as defense
		// against an actor with `pg_notify` privilege injecting a giant
		// envelope across the cluster.
		if (!validator.acceptRaw(msg.payload ?? '')) {
			mParseErrors?.inc({ channel });
			return;
		}
		let parsed = false;
		try {
			const result = parse(msg.payload, msg.channel);
			parsed = true;
			if (result && activePlatform) {
				const { topic, event } = result;
				if (event === GAP_EVENT || !validator.acceptEnvelope(topic, event)) {
					mParseErrors?.inc({ channel });
					return;
				}
				const platform = activePlatform;
				let row;
				try {
					row = projectRow(platform, topic, event, result.data);
				} catch {
					// A transform error can include the original row.
				}
				if (!row) {
					mProjectionDrops?.inc({ channel });
					return;
				}
				const { data } = row;
				if (activePlatform !== platform) return;
				gaps.observe(topic);
				// In advisory mode, only the leader receives notifications;
				// it must publish *with* relay so the bus fans out to
				// non-leader replicas. In 'all' mode every instance has
				// its own LISTEN, so suppress relay to avoid duplicate
				// fan-out via the bus. A notification carries no seq: a
				// single worker stamps its counter, a multi-worker adapter
				// (which refuses that counter) gets seq: false.
				const publishOpts = advisory ? LOCAL_DEFAULT : EXTERNAL_DELIVERY;
				const method = advisory ? 'publish' : platformCaps.receive;
				// With a tracing provider, delivery is a consumer operation parented
				// on the notification's validated context, so a bus relaying this
				// publish carries the operation onward. Without one, nothing reads a
				// context during delivery and the trace fields are ignored.
				if (activeTracing) {
					const hasExplicitTrace = Object.prototype.hasOwnProperty.call(result, 'traceContext');
					const incomingTrace = normalizeTraceContext(hasExplicitTrace ? result.traceContext : result);
					const deliver = () => platform[method](topic, event, data, publishOpts);
					if (incomingTrace === null) withTraceContext(activePlatform, null, deliver);
					else runTraceOperation(activePlatform, 'postgres.notify.receive', 'consumer', incomingTrace, POSTGRES_TRACE_ATTRIBUTES, deliver);
				} else {
					platform[method](topic, event, data, publishOpts);
				}
			} else if (!result && isDefaultParser) {
				mParseErrors?.inc({ channel });
			}
		} catch (err) {
			mParseErrors?.inc({ channel });
			if (!isDefaultParser) {
				// A parser error can quote the payload (JSON.parse prints an excerpt
				// of its input), so only its name and code are reported.
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_PARSE, { error: err, redact: parsed ? undefined : true, attributes: { channel } });
			}
		}
	}

	function current(entry) {
		return active && conn === entry && entry.generation === generation && !entry.stopping;
	}

	function closeEntry(entry) {
		if (!entry) return Promise.resolve();
		if (entry.closing) return entry.closing;
		entry.stopping = true;
		entry.cancelWait?.();
		entry.cancelWait = null;
		entry.client.removeListener('notification', onNotification);
		entry.closing = (async () => {
			try { await entry.client.end(); }
			catch {
				try { entry.client.connection?.stream?.destroy?.(); } catch {}
			}
			finally {
				entry.client.removeListener('error', entry.onError);
				entry.client.removeListener('end', entry.onEnd);
			}
		})();
		closing.add(entry.closing);
		entry.closing.finally(() => closing.delete(entry.closing));
		return entry.closing;
	}

	function openEntry(epoch) {
		const entry = { client: client.createClient(), generation: epoch, closing: null, stopping: false, failed: false, listening: false, confirmed: false };
		entry.onError = (error) => handleError(entry, error);
		entry.onEnd = () => {
			entry.unexplained = !entry.failed;
			handleError(entry, new Error('Postgres notification connection ended'));
		};
		entry.client.on('error', entry.onError);
		entry.client.on('end', entry.onEnd);
		conn = entry;
		return entry;
	}

	function handleError(entry, error) {
		if (!current(entry) || entry.failed) return;
		gaps.cancel();
		entry.failed = true;
		entry.failureError = error;
		// During connect or polling, the socket event can beat the rejected
		// promise. Only that step can settle its admission. Idle disconnects
		// count as new failures while the breaker is healthy.
		if (entry.cancelAdmission) admittedBreaker(b, entry.cancelAdmission)?.failure(error);
		else if (b && b.isHealthy !== false) b.failure(error);
		if (connectionFailedAt === null) connectionFailedAt = monotonicNow();
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_CONNECTION, { error, attributes: { channel } });
		conn = null;
		isLeader = false;
		if (!autoReconnect) stopAfterFailure();
		closeEntry(entry).finally(() => {
			if (active && entry.generation === generation && autoReconnect) scheduleReconnect();
		});
	}

	function waitEntry(entry, operation) {
		// pg may leave connect() pending when end() interrupts startup. Stop our
		// wait when closing, while retaining handlers for any late rejection.
		return new Promise((resolve, reject) => {
			const cancel = () => {
				if (!entry.failed) resolve();
				// pg emits `end` before the rejection it has already issued reaches us.
				// Only that one says why, so it gets a turn to arrive.
				else if (entry.unexplained) setImmediateTimer(() => reject(entry.failureError));
				else reject(entry.failureError);
			};
			entry.cancelWait = cancel;
			if (entry.stopping) { entry.cancelWait = null; cancel(); }
			Promise.resolve(operation).then((value) => {
				if (entry.cancelWait === cancel) entry.cancelWait = null;
				resolve(value);
			}, (error) => {
				if (entry.cancelWait === cancel) entry.cancelWait = null;
				reject(error);
			});
		});
	}

	// A transaction- or statement-pooling proxy returns the backend to its pool
	// after each statement, so LISTEN and session advisory locks stay behind on
	// a backend this session no longer owns. Only a notification sent from
	// another connection while this session is idle proves the backend stays
	// attached; a check issued from this session can land on the same backend
	// again and pass. The probe runs before any advisory lock is taken, and one
	// deadline covers both sending it through the query route and receiving it.
	async function confirmSession(entry) {
		const probe = 'svti_notify_probe_' + randomUuid().replace(/-/g, '');
		const nonce = randomUuid();
		let arrived, timer = null;
		const deadline = new AbortController();
		const received = new Promise((resolve) => { arrived = resolve; });
		const onProbe = (msg) => { if (msg.channel === probe && msg.payload === nonce) arrived(true); };
		entry.client.on('notification', onProbe);
		try {
			await waitEntry(entry, entry.client.query(`LISTEN "${probe}"`));
			if (!current(entry)) return;
			const expired = new Promise((resolve) => {
				timer = setTimer(() => {
					const error = new ConnectionError('postgres', `notification session probe could not be sent through the query route within ${SESSION_PROBE_TIMEOUT_MS / 1000} seconds`);
					deadline.abort(error);
					resolve(false);
				}, SESSION_PROBE_TIMEOUT_MS);
			});
			try {
				// The signal abandons a pending pool checkout or query at the
				// deadline; the race also bounds a client that ignores it.
				const sent = client.query('SELECT pg_notify($1, $2)', [probe, nonce], { signal: deadline.signal });
				await waitEntry(entry, Promise.race([sent, expired.then(() => Promise.reject(deadline.signal.reason))]));
			} catch (error) {
				// A read-only query route (a hot standby) cannot send the probe;
				// that is a routing mismatch, not a dependency failure.
				if (error?.code === '25006') throw unstableSession('the query route is read-only (for example a hot standby) and cannot send its probe notification; route queries to the primary the session listens on', error);
				throw error;
			}
			if (!current(entry)) return;
			const confirmed = await waitEntry(entry, Promise.race([received, expired]));
			if (!current(entry)) return;
			if (confirmed !== true) {
				throw unstableSession('its probe notification sent through the query route never arrived; either a transaction- or statement-pooling proxy is in the session route (use a direct or session-pooled connection), or the query route reaches a different database or server than the session');
			}
			await waitEntry(entry, entry.client.query(`UNLISTEN "${probe}"`));
		} finally {
			if (timer) clearTimer(timer);
			// Abandon a probe still waiting on the pool when shutdown interrupts it.
			deadline.abort();
			entry.client.removeListener('notification', onProbe);
		}
	}

	function unstableSession(reason, cause) {
		const error = new ConnectionError('postgres', 'notification session is not stable: ' + reason, cause);
		error.code = 'PG_NOTIFY_SESSION_UNSTABLE';
		return error;
	}

	async function step(epoch) {
		await Promise.all([...closing]);
		if (!active || generation !== epoch) return;
		// Pages can subscribe after activate() rejects and before the
		// first successful LISTEN, even if connect or the probe failed.
		const recovering = listenAttempted;
		listenAttempted = true;
		const cancelAdmission = guardBreaker(b);
		let entry = conn;
		try {
			const connecting = !entry;
			entry ??= openEntry(epoch);
			entry.cancelAdmission = cancelAdmission;
			if (connecting) await waitEntry(entry, entry.client.connect());
			if (!current(entry)) { await closeEntry(entry); if (entry.failed) throw entry.failureError; return; }
			if (!entry.confirmed) {
				await confirmSession(entry);
				if (!current(entry)) { await closeEntry(entry); if (entry.failed) throw entry.failureError; return; }
				entry.confirmed = true;
			}
			if (advisory) {
				// Advisory locks are reentrant. Once acquired, check connection
				// liveness without repeatedly incrementing the session lock count.
				if (isLeader) await waitEntry(entry, entry.client.query('SELECT 1'));
				else {
					const result = await waitEntry(entry, entry.client.query('SELECT pg_try_advisory_lock($1) AS acquired', [lockId]));
					if (!current(entry)) { await closeEntry(entry); if (entry.failed) throw entry.failureError; return; }
					if (result.rows[0]?.acquired === true) {
						entry.client.on('notification', onNotification);
						await waitEntry(entry, entry.client.query(`LISTEN ${quotedChannel}`));
						if (!current(entry)) { await closeEntry(entry); if (entry.failed) throw entry.failureError; return; }
						entry.listening = true;
						isLeader = true;
						// A fresh leader cannot distinguish first deployment from a
						// predecessor already gone. Use the same recovery gate for both.
						gaps.recovered('leader-handover');
					}
				}
			} else if (!entry.listening) {
				entry.client.on('notification', onNotification);
				await waitEntry(entry, entry.client.query(`LISTEN ${quotedChannel}`));
				if (!current(entry)) { await closeEntry(entry); if (entry.failed) throw entry.failureError; return; }
				entry.listening = true;
				if (recovering) gaps.recovered('reconnect');
				else gaps.started();
			}
			if (current(entry)) {
				admittedBreaker(b, cancelAdmission)?.success();
				if (connectionFailedAt !== null) {
					const awayMs = Math.max(0, Math.round(monotonicNow() - connectionFailedAt));
					connectionFailedAt = null;
					emitOperationalEvent({
						source: PACKAGE_SOURCE,
						component: 'runtime.postgres.notify',
						event: 'postgres.notify.connection.recovered',
						severity: 'info',
						dataClass: 'operational',
						message: entry.listening
							? `The Postgres LISTEN connection of the NOTIFY bridge is back after ${formatAwayDuration(awayMs)}.`
							: `The Postgres connection of the NOTIFY bridge is back after ${formatAwayDuration(awayMs)}.`,
						attributes: { channel, awayMs }
					});
				}
			}
		} catch (error) {
			// Local admission refusals and an unconfirmable session (a routing
			// configuration error that repeats on every reconnect) are not a
			// dependency verdict; the finally block returns a half-open lease.
			// A failed session cannot receive notifications, even when a
			// connection setting was refused with a data exception.
			if (!entry?.failed && active && generation === epoch && error?.code !== 'PG_NOTIFY_SESSION_UNSTABLE'
				&& !refusedBeforeAdmission(error)) admittedBreaker(b, cancelAdmission)?.failure(error);
			if (conn === entry) { gaps.cancel(); conn = null; isLeader = false; }
			await closeEntry(entry);
			throw error;
		} finally {
			// A shutdown has no backend verdict. Return a half-open probe lease;
			// success/failure already invalidates this generation-bound cancellation.
			if (entry?.cancelAdmission === cancelAdmission) entry.cancelAdmission = null;
			cancelAdmission();
		}
	}

	function stopAfterFailure() {
		gaps.stop();
		active = false;
		connectionFailedAt = null;
		activePlatform = null;
		activeTracing = false;
		stopTimers();
		unsubscribeShutdown?.();
		unsubscribeShutdown = null;
	}

	function runFlight() {
		if (flight) return flight;
		if (!active) return Promise.resolve();
		const epoch = generation;
		const pending = step(epoch);
		flight = pending;
		pending.then(() => {
			if (flight === pending) flight = null;
			if (advisory && active && generation === epoch && conn) startPolling();
			if (generation === epoch) endStart()?.resolve();
		}, (error) => {
			if (flight === pending) flight = null;
			if (generation === epoch && !postgresAway(error)) endStart()?.reject(error);
			if (active && generation === epoch) {
				if (autoReconnect) scheduleReconnect();
				else stopAfterFailure();
			}
		});
		return pending;
	}

	function startPolling() {
		if (pollTimer || !active) return;
		pollTimer = setIntervalTimer(() => { if (conn && !reconnectTimer && !flight) runFlight().catch(() => {}); }, pollInterval);
		pollTimer.unref?.();
	}

	function stopTimers() {
		if (pollTimer) { clearIntervalTimer(pollTimer); pollTimer = null; }
		if (reconnectTimer) { clearTimer(reconnectTimer); reconnectTimer = null; }
	}

	function scheduleReconnect() {
		if (reconnectTimer || !active) return;
		mReconnects?.inc();
		// Never retry sooner than the configured baseline; spread fleet retries
		// across the following interval instead of aligning every replica.
		const delay = reconnectInterval === 0 ? 0 : Math.min(2147483647, Math.ceil(reconnectInterval * (1 + randomFloat())));
		reconnectTimer = setTimer(() => {
			reconnectTimer = null;
			if (active) runFlight().catch(() => {});
		}, delay);
		reconnectTimer.unref?.();
	}

	function deactivate() {
		gaps.clear();
		stopDashboard?.();
		stopDashboard = null;
		listenAttempted = false;
		// As with a session that deactivate() interrupts.
		endStart()?.resolve();
		if (deactivating) return deactivating;
		if (!active && !conn && !flight && closing.size === 0) return Promise.resolve();
		active = false;
		connectionFailedAt = null;
		generation++;
		activePlatform = null;
		activeTracing = false;
		stopTimers();
		unsubscribeShutdown?.();
		unsubscribeShutdown = null;
		const entry = conn;
		conn = null;
		isLeader = false;
		const pendingFlight = flight;
		const pending = (async () => {
			// Closing a dedicated session releases LISTEN and every advisory lock.
			// An in-progress connect/query is interrupted by pg.Client.end().
			await closeEntry(entry);
			if (pendingFlight) await pendingFlight.catch(() => {});
			await Promise.all([...closing]);
		})();
		deactivating = pending;
		pending.then(() => { if (deactivating === pending) deactivating = null; }, () => { if (deactivating === pending) deactivating = null; });
		return pending;
	}

	return {
		async activate(platform) {
			if (platform !== activePlatform || !platform) platformCaps.assertWorker(platform);
			if (deactivating) await deactivating;
			const tracing = traceEnabled(platform);
			if (!active) unsubscribeShutdown = onPgShutdown(client, deactivate);
			startDashboard();
			if (activePlatform !== platform) gaps.retarget(platform);
			activePlatform = platform;
			activeTracing = tracing;
			if (active) {
				if (starting) return starting.promise;
				if (flight || !conn) {
					if (reconnectTimer) { clearTimer(reconnectTimer); reconnectTimer = null; }
					await runFlight();
				}
				return;
			}
			active = true;
			gaps.activating(platform);
			const epoch = ++generation;
			const stop = watchStop();
			try { await runFlight(); }
			catch (error) {
				if (!autoReconnect && generation === epoch) stopAfterFailure();
				// Once `init` is done a failure is reported at once, and the bridge
				// reconnects on its own. Adapters without `ready` cannot tell.
				if (!autoReconnect || platform.ready === true || !postgresAway(error)) throw error;
				if (!active || generation !== epoch || stop.stopped) return;
				if (connectionFailedAt === null) connectionFailedAt = monotonicNow();
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_START_WAITING, { error, attributes: { channel } });
				starting = Promise.withResolvers();
				stop.onstop = () => { endStart()?.resolve(); };
				return await starting.promise;
			} finally { stop.off(); }
			if (advisory && active && generation === epoch) startPolling();
		},
		deactivate
	};
}

/**
 * Whether PostgreSQL only does not answer yet: nobody listens, the connection
 * broke, or the server is still starting. A wrong password, a missing database
 * or a session that is not stable has to be repaired by somebody.
 * @param {any} error
 */
function postgresAway(error) {
	if (error?.code === 'CIRCUIT_BROKEN' || error?.code === 'OPERATION_TIMEOUT') return true;
	for (let e = error, depth = 0; e && depth < 5; e = e.cause, depth++) {
		if (/^[0-9A-Z]{5}$/.test(e.code)) return /^(08|53|57P0[123])/.test(e.code);
		if (e.code === 'ETIMEDOUT' || isNetworkFailure(e.code)) return true;
		if (/^(Connection terminated|timeout expired|timeout exceeded)/.test(e.message)) return true;
	}
	return false;
}
