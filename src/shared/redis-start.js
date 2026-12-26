/**
 * Starting while Redis is away.
 *
 * Requests give up on Redis after one reconnect, so that nobody waits long for
 * an answer. A start is different: with `docker compose up` or after a power
 * cut the server is often there first, and an `init` that rejects ends it. So
 * what an application awaits while it starts goes on trying until Redis
 * answers. A refusal, such as a wrong password, still rejects at once.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/redis-start
 */

import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from './diagnostic.js';
import { isNetworkFailure } from './errors.js';
import { clearTimer, monotonicNow, setTimer } from './runtime.js';
import { isRefusal, isReplyError } from './redis-subscriber.js';
import { watchStop } from './stop-signal.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';

const RETRY_FIRST_MS = 1000;
const RETRY_MAX_MS = 30000;

const AWAY_CODES = new Set(['CONNECTION_FAILED', 'OPERATION_TIMEOUT', 'CIRCUIT_BROKEN', 'REDIS_CONNECTION_CLOSED', 'ETIMEDOUT']);
// What ioredis rejects with on a client the application built itself.
const AWAY_NAMES = new Set(['MaxRetriesPerRequestError', 'ClusterAllFailedError']);
const AWAY_MESSAGES = new Set(['Connection is closed.', 'Command timed out']);

// The client was given a password, but Redis lets everybody in.
const PASSWORDLESS = /default user has no password/;

/** An error with everything it was caused by. */
function* causes(err) {
	for (let depth = 0; err && typeof err === 'object' && depth < 5; depth++) {
		yield err;
		err = err.lastNodeError ?? err.cause;
	}
}

/**
 * Whether `err` only says that Redis does not answer yet. Anything Redis
 * refused has to be repaired by somebody.
 * @param {any} err
 */
export function redisAway(err) {
	for (const cause of causes(err)) if (isRefusal(cause) || PASSWORDLESS.test(cause.message)) return false;
	return isReplyError(err) || AWAY_CODES.has(err?.code) || isNetworkFailure(err?.code)
		|| AWAY_NAMES.has(err?.name) || AWAY_MESSAGES.has(err?.message);
}

/**
 * The last connection error of a client. A command that ran out of retries
 * does not say why.
 * @type {WeakMap<object, any>}
 */
const lastErrors = new WeakMap();
export function noteConnectionError(redis, err) { lastErrors.set(redis, err); }

/** Starts that wait, by connection: one line when the first begins and one when Redis answers. */
/** @type {WeakMap<object, { since: number, starts: number, reported: boolean }>} */
const waits = new WeakMap();

function beginWait(redis, err) {
	let wait = waits.get(redis);
	if (wait === undefined) waits.set(redis, wait = { since: monotonicNow(), starts: 0 });
	if (wait.starts++ > 0) return wait;
	const { host, port, path } = redis.options ?? {};
	const attributes = path ? { address: path } : host ? { address: host + ':' + port } : {};
	emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_START_WAITING, { error: lastErrors.get(redis) ?? err, attributes });
	return wait;
}

function endWait(redis, wait, reached) {
	if (reached && waits.get(redis) === wait) {
		waits.delete(redis);
		const awayMs = Math.max(0, Math.round(monotonicNow() - wait.since));
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.client',
			event: 'redis.start.continued',
			severity: 'info',
			dataClass: 'operational',
			message: `Redis answers after ${formatAwayDuration(awayMs)}, and the start goes on.`,
			attributes: { awayMs }
		});
	} else if (--wait.starts === 0 && waits.get(redis) === wait) waits.delete(redis);
}

/**
 * Repeat `attempt` while Redis is away. Between two attempts it waits for the
 * client to be ready, for at most 30 seconds. A signal to stop the server ends
 * the wait without a result, so that `init` can finish and the server shuts
 * down as always.
 *
 * @template T
 * @param {any} redis - the command connection of the client
 * @param {() => Promise<T>} attempt
 * @param {unknown} err - why the first attempt failed
 * @param {ReturnType<typeof watchStop>} stop - ended here
 * @returns {{ promise: Promise<T | undefined>, cancel(err: unknown): void, wake(): void }} cancel() rejects the start
 */
export function keepStarting(redis, attempt, err, stop) {
	let wake = () => {};
	/** @type {{ err: unknown } | null} */
	let cancelled = null;
	async function run() {
		const wait = beginWait(redis, err);
		stop.onstop = () => wake();
		let reached = false;
		try {
			for (let delay = RETRY_FIRST_MS; !stop.stopped; delay = Math.min(delay * 2, RETRY_MAX_MS)) {
				await new Promise((resolve) => {
					// Not unreferenced: somebody waits for this start.
					const timer = setTimer(done, delay);
					function done() {
						clearTimer(timer);
						redis.removeListener?.('ready', done);
						redis.removeListener?.('end', done);
						resolve(undefined);
					}
					wake = done;
					redis.once?.('ready', done);
					redis.once?.('end', done);
				});
				if (cancelled) throw cancelled.err;
				if (stop.stopped) break;
				// Closed by the application, or its retry strategy gave up.
				if (redis.status === 'end') throw err;
				try {
					const result = await attempt();
					reached = true;
					return result;
				} catch (error) {
					if (cancelled) throw cancelled.err;
					if (!redisAway(error)) throw error;
					err = error;
				}
			}
		} finally {
			stop.off();
			endWait(redis, wait, reached);
		}
	}
	return {
		promise: run(),
		cancel(reason) {
			cancelled ??= { err: reason };
			wake();
		},
		wake: () => wake()
	};
}

/**
 * An `activate(platform)` that waits for Redis while the server starts. Once
 * `init` is done it reports a failure at once: nobody's request should hang on
 * it, and the server stays up either way.
 *
 * @param {any} redis
 * @param {(platform: any) => Promise<void>} once - one activation
 */
export function startingActivation(redis, once) {
	/** @type {ReturnType<typeof keepStarting> | null} */
	let start = null;
	let latest;
	return {
		/** @param {any} platform */
		async activate(platform) {
			latest = platform;
			if (start !== null) return start.promise;
			// Adapters without `ready` cannot tell, and there it waits as well.
			if (platform?.ready === true) return once(platform);
			const stop = watchStop();
			try {
				await once(platform);
				stop.off();
			} catch (err) {
				if (start !== null || !redisAway(err) || redis?.status === 'end') {
					stop.off();
					// Another call began to wait in the same turn.
					if (start !== null && redisAway(err)) return start.promise;
					throw err;
				}
				const own = start = keepStarting(redis, () => once(latest), err, stop);
				const settled = () => { if (start === own) start = null; };
				own.promise.then(settled, settled);
				return own.promise;
			}
		},
		/** @param {unknown} err */
		cancel(err) {
			const own = start;
			start = null;
			own?.cancel(err);
		},
		/** An activation of its own succeeded, so look again now. */
		wake() { start?.wake(); }
	};
}
