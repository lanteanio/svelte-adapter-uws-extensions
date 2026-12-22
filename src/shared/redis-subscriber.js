import { operationError } from './errors.js';
/**
 * Subscriber connections that keep their channels across a reconnect.
 *
 * On a reconnect ioredis re-issues SUBSCRIBE, PSUBSCRIBE and SSUBSCRIBE for
 * the channels the connection held, with nothing handling the replies. When
 * Redis refuses one - NOPERM after the user lost access to the channel, which
 * is itself what makes Redis close a subscribed connection - the rejection is
 * unhandled, which ends a Node process in the default unhandled-rejection mode,
 * and a refused SUBSCRIBE carrying several channels leaves all of them
 * unsubscribed.
 *
 * openSubscriber() switches that re-subscription off and does it here: the
 * connection records the channels its owner holds, restores them on every
 * reconnect with each refusal handled and reported, restores the channels
 * Redis still accepts when it refuses some, and retries the refused ones with
 * a backoff while the connection stays up, because nothing else would ask
 * again once the ACL is fixed.
 *
 * A Redis Cluster subscribes through one connection to one of its nodes, and
 * ioredis moves that connection to another node whenever it ends, re-issuing
 * each kind of subscription as one command and dropping a refusal without
 * reporting or retrying it. A Cluster opened here keeps its subscriptions on
 * a node connection of its own instead, moves them to a new node connection
 * the same way, and restores them there as above.
 *
 * A subscriber connection only receives, so a host that died without closing
 * the socket, or a NAT or load balancer that dropped the idle flow, leaves it
 * open and silent until TCP keepalive gives up, about two hours at the OS
 * default ioredis uses. Each connection is asked for a PING every 30 seconds,
 * and one that does not answer within 10 seconds is closed as a dropped
 * connection would be: a standalone one reconnects, a Cluster's moves to
 * another node. A Cluster subscriber also reads the cluster's slot map every
 * minute, since a node removed from the cluster keeps its connections open and
 * answering while PUBLISH no longer reaches it.
 *
 * A Cluster opened with ioredis's `shardedSubscribers` also holds shard
 * channels, on a connection to each master, which is asked for a PING as well.
 * Every shard channel is confirmed on the connection that owns its slot before
 * SUBSCRIBER_RESTORED is emitted (see trackShards).
 *
 * @module svelte-adapter-uws-extensions/shared/redis-subscriber
 */

import Redis from 'ioredis';
import { microtask, setTimer, clearTimer, setIntervalTimer, clearIntervalTimer, setImmediateTimer, randomFloat, monotonicNow } from './runtime.js';
import { isCluster, keySlot } from './cluster.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from './diagnostic.js';
import { keepCommandDataOutOfErrors } from './command-errors.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';

const { ReplyError } = Redis;

const KINDS = Object.freeze([
	Object.freeze({ name: 'subscribe', undo: 'unsubscribe', batch: true }),
	Object.freeze({ name: 'psubscribe', undo: 'punsubscribe', batch: true }),
	// Standalone Redis accepts multiple channels per SSUBSCRIBE; Cluster excludes
	// ssubscribe via CLUSTER_KINDS and manages shard subscriptions per slot owner.
	Object.freeze({ name: 'ssubscribe', undo: 'sunsubscribe', batch: true })
]);

// Upper bound per batched restore command so reconnects with many channels do
// not exceed server or client command limits.
const RESTORE_CHUNK_SIZE = 512;

// A shard channel lives on the node owning its slot, which one node
// connection cannot follow, so trackShards() handles a Cluster's SSUBSCRIBE.
const CLUSTER_KINDS = Object.freeze(KINDS.filter((kind) => kind.name !== 'ssubscribe'));
const UNDO_NAMES = new Set(CLUSTER_KINDS.map((kind) => kind.undo));

const RETRY_FIRST_MS = 1000;
const RETRY_MAX_MS = 30000;

// Cluster node replacements grow by this step. Interrupted standalone
// restores double the delay from the same starting point up to the cap.
const REOPEN_STEP_MS = 100;
const REOPEN_MAX_MS = 2000;

// ioredis's default for how often a Cluster sends a command again after the
// connection under it closed.
const DEFAULT_MAX_REDIRECTIONS = 16;

// How often a subscriber connection is asked for a PING, and how long it has
// to answer before it is taken for dead (see the module comment).
const LIVENESS_INTERVAL_MS = 30000;
const LIVENESS_TIMEOUT_MS = 10000;

// A Cluster subscriber reads the slot map again every this many PING rounds,
// unless the Cluster already does so at least as often.
const MEMBERSHIP_ROUNDS = 2;

/** What a cluster node connection receives and the Cluster re-emits. */
const MESSAGE_EVENTS = Object.freeze(['message', 'messageBuffer']);
const PATTERN_EVENTS = Object.freeze(['pmessage', 'pmessageBuffer']);

// After these a Cluster's shard channels may have to be subscribed again. An
// unsubscribe nobody asked for, which Redis sends when a slot changes hands,
// reaches the owner as a 'nodeError'.
const SHARD_EVENTS = Object.freeze(['refresh', 'subscribersReady', 'nodeError']);

/** ioredis's message for a command on a connection that has ended. */
const CLOSED = 'Connection is closed.';

/** ioredis's message for a slot map no node it knows would give. */
const CLUSTER_ALL_FAILED = 'Failed to refresh slots cache.';

// Internal lifecycle events, emitted when a guarded subscriber reports a
// liveness/reachability failure or when a restore starts and succeeds.
export const SUBSCRIBER_DISCONNECTED = Symbol.for('uws.extensions.subscriber.disconnected');
export const SUBSCRIBER_FAILED = Symbol.for('uws.extensions.subscriber.failed');
export const SUBSCRIBER_RESTORING = Symbol.for('uws.extensions.subscriber.restoring');
export const SUBSCRIBER_RESTORED = Symbol.for('uws.extensions.subscriber.restored');
// The sharded bus can notify the viewers of restored channels while the
// remaining ones still need a retry.
export const SUBSCRIBER_PARTIAL = Symbol.for('uws.extensions.subscriber.partial');

// A Cluster can stay ready while the node carrying its channels is down.
const subscriberNodes = new WeakMap();

function subscriberConnection(sub) {
	return isCluster(sub) ? subscriberNodes.get(sub) : sub;
}

/** A socket can already be gone before ioredis emits close or end. */
export function connectionReady(conn) {
	return !!conn && (conn.status === undefined || conn.status === 'ready') &&
		!conn.stream?.destroyed && !conn.stream?.readableEnded && !conn.stream?.writableEnded;
}

export function subscriberConnected(sub) {
	return connectionReady(subscriberConnection(sub));
}

/** Force normal channel restoration after an unanswered subscription. */
export function reconnectSubscriber(sub) {
	const conn = subscriberConnection(sub);
	if (conn) dropSocket(conn);
}

/**
 * Per-instance subscriber recovery tracker for components that tear down and
 * recreate their subscriber connection when an initial subscribe fails.
 * Owning one per component instance keeps unrelated instances isolated and lets
 * destroy() clear any in-progress outage timestamp.
 *
 * @returns {{ failedAt: number | null, shared: true, reset(): void }}
 */
export function createSubscriberRecovery() {
	return {
		failedAt: null,
		shared: true,
		reset() { this.failedAt = null; }
	};
}

/**
 * Open a subscriber connection on `source`, a client wrapper from
 * createRedisClient, with guarded re-subscription.
 *
 * @param {{ duplicate(overrides?: object): any }} source
 * @param {string} owner - module name reported when a channel is refused
 * @param {{ failedAt: number | null, shared: boolean }} [recovery]
 * @param {(channel: string) => boolean} [keepShard] - check live demand before restoring shard channels
 * @returns {any}
 */
export function openSubscriber(source, owner, recovery, keepShard) {
	// A client the application built may open the duplicate itself.
	const connection = source.duplicate({ enableReadyCheck: false });
	keepCommandDataOutOfErrors(connection);
	return guardSubscriber(connection, owner, recovery, keepShard);
}

/** What a PING says of its connection (see answersPing). */
const ANSWERED = 'answered';
const SILENT = 'silent';
const MOOT = 'moot';

/**
 * Ask each connection `list()` returns for a PING every LIVENESS_INTERVAL_MS
 * and hand one that stopped answering to `onSilent`, which closes it: one
 * from which nothing came within LIVENESS_TIMEOUT_MS of its PING, or one
 * still in its connect handshake on the same socket a round later, which
 * ioredis waits for without a time limit. The first silent connection of a
 * streak is reported under `owner`, with the master `identify` names when it
 * names one, and each master has a streak of its own; an answered PING ends
 * it. `onRound` runs at the start of every round.
 *
 * @param {string} owner - module name reported
 * @param {() => Iterable<any>} list
 * @param {(conn: any) => void} onSilent
 * @param {{ onRound?: () => void, identify?: (conn: any) => string | undefined }} [hooks]
 * @returns {{ stop(): void }}
 */
export function watchLiveness(owner, list, onSilent, { onRound, identify } = {}) {
	/** @type {WeakSet<object>} connections with a PING out */
	const probing = new WeakSet();
	/** @type {WeakMap<object, unknown>} the socket each was in its handshake on at the last round */
	const handshaking = new WeakMap();
	/** @type {Set<string>} the streaks reported, by master ('' without one) */
	const reported = new Set();
	let stopped = false;

	/**
	 * @param {any} conn
	 * @param {number} waitedMs - how long it went unanswered at least
	 */
	function silent(conn, waitedMs) {
		const master = identify ? identify(conn) : undefined;
		const firstInStreak = !reported.has(master ?? '');
		if (firstInStreak) {
			reported.add(master ?? '');
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_SILENT, {
				attributes: master === undefined
					? { owner, timeoutMs: waitedMs }
					: { owner, master, timeoutMs: waitedMs }
			});
		}
		onSilent(conn, firstInStreak);
	}

	function round() {
		if (stopped) return;
		if (onRound) onRound();
		for (const conn of list()) {
			// TCP is up and the server does not answer the handshake; one still
			// connecting is bounded by ioredis's connect timeout.
			if (conn.status === 'connect') {
				if (handshaking.has(conn) && handshaking.get(conn) === conn.stream) {
					handshaking.delete(conn);
					silent(conn, LIVENESS_INTERVAL_MS);
				} else {
					handshaking.set(conn, conn.stream);
				}
				continue;
			}
			handshaking.delete(conn);
			if (probing.has(conn) || conn.status !== 'ready' || typeof conn.ping !== 'function') continue;
			probing.add(conn);
			answersPing(conn).then((verdict) => {
				probing.delete(conn);
				if (stopped || verdict === MOOT) return;
				if (verdict === ANSWERED) {
					reported.delete((identify ? identify(conn) : undefined) ?? '');
					return;
				}
				silent(conn, LIVENESS_TIMEOUT_MS);
			});
		}
	}

	const timer = setIntervalTimer(round, LIVENESS_INTERVAL_MS);
	if (timer && timer.unref) timer.unref();
	return {
		stop() {
			if (stopped) return;
			stopped = true;
			clearIntervalTimer(timer);
		}
	};
}

/**
 * Whether `err` is an error the server replied with, which proves the
 * connection works. The class is the test; its name stands in where a bundler
 * kept a second copy of it.
 *
 * @param {unknown} err
 * @returns {boolean}
 */
export function isReplyError(err) {
	return err instanceof ReplyError || /** @type {any} */ (err)?.name === 'ReplyError';
}

/**
 * Whether the server refused the command for good. Redirects and temporary
 * unavailability say nothing about the command itself.
 *
 * @param {unknown} err
 * @returns {boolean}
 */
export function isRefusal(err) {
	return isReplyError(err) && !/^(?:CLUSTERDOWN|MASTERDOWN|LOADING|TRYAGAIN|READONLY|MOVED|ASK|BUSY)\b/.test(/** @type {Error} */ (err).message);
}

// Only a definitive refusal warrants splitting a multi-channel command.
export const refusedShardSubscription = isRefusal;

/**
 * Send `conn` a PING and resolve what it says of the connection: ANSWERED
 * when anything came in over its socket meanwhile (the reply, an error reply,
 * or a message ahead of the reply on a busy connection); SILENT when nothing
 * did within LIVENESS_TIMEOUT_MS; MOOT when the connection closed or
 * reconnected meanwhile, which is handled where it ends or reconnects. The
 * PING carries no command deadline of its own (see untimedPing), and a
 * connection that rejects it for one anyway decides nothing: the reply can
 * still be on its way behind a burst of messages.
 *
 * @param {any} conn
 * @returns {Promise<string>}
 */
function answersPing(conn) {
	const stream = conn.stream;
	return new Promise((resolve) => {
		let settled = false;
		/** @param {string} verdict */
		const settle = (verdict) => {
			if (settled) return;
			settled = true;
			clearTimer(timer);
			if (listening) stream.removeListener('data', heard);
			resolve(verdict);
		};
		const heard = () => settle(ANSWERED);
		// Decided after the event loop has read what already arrived: a timer runs
		// before the socket is read in the same turn.
		const timer = setTimer(() => setImmediateTimer(() => settle(conn.status === 'ready' && conn.stream === stream ? SILENT : MOOT)), LIVENESS_TIMEOUT_MS);
		if (timer && timer.unref) timer.unref();
		const listening = !!stream && typeof stream.once === 'function' && typeof stream.removeListener === 'function';
		if (listening) stream.once('data', heard);
		try {
			const reply = typeof conn.sendCommand === 'function' ? conn.sendCommand(untimedPing()) : conn.ping();
			Promise.resolve(reply).then(heard, (/** @type {any} */ err) => {
				if (isReplyError(err)) settle(ANSWERED);
				else if (err?.message !== 'Command timed out' && !(err?.name === 'TimeoutError' && err?.service === 'redis')) settle(MOOT);
			});
		} catch {
			settle(MOOT);
		}
	});
}

/**
 * Mark `conn`'s socket and return whether anything came in over it since, the
 * same proof of life answersPing() takes. Without a socket nothing did. A
 * stream that does not count its bytes is taken for alive, which leaves it to
 * the PING watchdog. Ask only after the event loop had a turn to read what
 * already arrived.
 *
 * @param {any} conn
 * @returns {() => boolean}
 */
export function heardSince(conn) {
	const marked = conn.stream;
	const read = typeof marked?.bytesRead === 'number' ? marked.bytesRead : 0;
	return () => {
		const stream = conn.stream;
		if (!stream) return false;
		return typeof stream.bytesRead !== 'number' || stream.bytesRead > (stream === marked ? read : 0);
	};
}

/**
 * A PING command without a deadline. ioredis arms the connection's
 * commandTimeout through the command's setTimeout, and a client from
 * createRedisClient closes a connection whose sent command outlives it; on a
 * subscriber that would close a silent connection before the watchdog decides
 * and reports it. The watchdog's own LIVENESS_TIMEOUT_MS bounds the probe.
 *
 * @returns {any}
 */
function untimedPing() {
	const command = new Redis.Command('ping');
	command.setTimeout = () => {};
	return command;
}

/**
 * Destroy `conn`'s socket, which closes the connection at once the way a
 * dropped one closes. Ending it instead waits for the peer to acknowledge,
 * which a dead host never does (newer ioredis destroys it after its
 * disconnectTimeout, 2 seconds by default). Returns whether there was a
 * socket to destroy.
 *
 * @param {any} conn
 * @returns {boolean}
 */
function dropSocket(conn) {
	const stream = conn.stream;
	if (!stream || typeof stream.destroy !== 'function' || stream.destroyed) return false;
	stream.destroy();
	return true;
}

// ioredis clears this timer on the next data event. A socket destroyed
// with an unanswered command can never deliver that event.
export function clearSocketTimeout(conn) {
	if (conn.socketTimeoutTimer === undefined) return;
	clearTimer(conn.socketTimeoutTimer);
	conn.socketTimeoutTimer = undefined;
}

/**
 * Close a connection that is not to reconnect, at once, whatever state its
 * peer is in.
 *
 * Between two reconnect attempts the socket is already closed, so ioredis's
 * disconnect() only cancels the next attempt: no 'close' or 'end' follows,
 * the commands waiting for the next connection never settle, and a later
 * quit() queues behind them forever. Such a connection is ended here the way
 * ioredis ends one that closes while it is not to reconnect: its status moves
 * to 'end', which emits 'end', and every waiting command rejects.
 *
 * @param {any} conn
 */
export function closeConnection(conn) {
	const status = conn.status;
	if (status === 'end') return;
	if (isCluster(conn)) {
		closeCluster(conn, () => conn.disconnect());
		return;
	}
	// A handshake has its own command queue. The previous socket's queue
	// will never drain if shutdown interrupts the handshake.
	if (conn.prevCommandQueue && conn.prevCommandQueue !== conn.commandQueue) rejectPrevious(conn);
	conn.disconnect();
	dropSocket(conn);
	clearSocketTimeout(conn);
	if (status === 'reconnecting' && conn.status === 'reconnecting') endBetweenAttempts(conn);
}

// Capture the pool before disconnect empties it. Nodes waiting between
// attempts have no socket left to produce the end event that drains the pool.
export function closeCluster(conn, close) {
	keepClusterEnded(conn);
	const status = conn.status;
	const nodes = conn.nodes();
	// Change the Cluster's status first. Rejecting commands while the
	// Cluster still looks ready schedules failover retries on other nodes.
	const result = close();
	for (const node of nodes) {
		if (node.status === 'reconnecting') closeConnection(node);
		else if (node.prevCommandQueue && node.prevCommandQueue !== node.commandQueue) rejectPrevious(node);
	}
	// A slot refresh that outlived the last connection can fill the pool again
	// between two attempts, when no close handler of ioredis is left.
	if ((status === 'reconnecting' || (status === 'connecting' && !nodes.length)) && conn.status === 'disconnecting') {
		endIdleCluster(conn, status === 'connecting');
	}
	return result;
}

// disconnect() empties the pool before its nodes end, so ioredis reports a
// drained pool once per node. The first report ends the Cluster. Another one,
// or a later quit() or disconnect(), would take it out of end, and new
// commands would wait forever. Only connect() opens it again.
const ENDED_GUARD = Symbol.for('svti.redis.endedCluster');
export function keepClusterEnded(conn) {
	if (conn[ENDED_GUARD] || typeof conn.setStatus !== 'function') return;
	conn[ENDED_GUARD] = true;
	const { setStatus, delayUntilReady } = conn;
	conn.setStatus = function (status) {
		if (this.status !== 'end' || (status !== 'close' && status !== 'disconnecting')) setStatus.apply(this, arguments);
	};
	// A pipeline without a slot map would wait for the first one.
	conn.delayUntilReady = function (callback) {
		if (this.status === 'end') callback(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
		else delayUntilReady.call(this, callback);
	};
}

// Pipelines without a slot map wait separately from offline commands.
// Both queues are private to ioredis, as in endBetweenAttempts below.
function endIdleCluster(conn, starting) {
	if (typeof conn.setStatus !== 'function' || typeof conn.flushQueue !== 'function') return;
	if (starting) guardCancelledLookup(conn);
	// No pool drain will consume the flag. The next explicit connect must
	// be able to apply its own retry strategy to a new lookup failure.
	conn.manuallyClosing = false;
	const error = operationError('REDIS_CONNECTION_CLOSED', CLOSED);
	conn.setStatus('end');
	conn.flushQueue(error);
	conn.invokeReadyDelayedCallbacks?.(error);
}

// ioredis checks connectionEpoch on lookup success only. Its rejection
// path calls setStatus('close'), handleCloseEvent(error) and then fails
// delayed pipelines, even if a different connection now owns the pool.
const LOOKUP_GUARD = Symbol.for('svti.redis.cancelledLookup');
function guardCancelledLookup(conn) {
	if (conn[LOOKUP_GUARD] || !conn.connectionPool?.prependListener) return;
	conn[LOOKUP_GUARD] = true;
	const { setStatus, handleCloseEvent, invokeReadyDelayedCallbacks, resolveStartupNodeHostnames } = conn;
	const failures = new Map();
	conn.resolveStartupNodeHostnames = function () {
		const epoch = this.connectionEpoch;
		return resolveStartupNodeHostnames.call(this).catch(error => {
			failures.set(error, epoch);
			throw error;
		});
	};
	// Pool drains use the same status, followed by an asynchronous close
	// event. Leave them alone. A lookup reports its reason synchronously.
	let draining = false;
	conn.connectionPool.prependListener('drain', () => { draining = true; });
	conn.setStatus = function (status) {
		if (status !== 'close' || draining) {
			draining = false;
			return setStatus.apply(this, arguments);
		}
		this.handleCloseEvent = function (error) {
			this.handleCloseEvent = handleCloseEvent;
			const epoch = failures.get(error);
			failures.delete(error);
			if (epoch === this.connectionEpoch && this.status === 'connecting') {
				setStatus.call(this, 'close');
				return handleCloseEvent.call(this, error);
			}
			this.invokeReadyDelayedCallbacks = function () {
				this.invokeReadyDelayedCallbacks = invokeReadyDelayedCallbacks;
			};
		};
	};
}

/**
 * Make `conn.disconnect()` end a connection that waits between two reconnect
 * attempts, as {@link closeConnection} does, so an application calling it
 * directly gets 'end' and rejected commands instead of a connection stuck in
 * 'reconnecting'. `disconnect(true)` keeps ioredis's behaviour.
 *
 * @param {any} conn
 */
export function endOnDisconnectBetweenAttempts(conn) {
	const disconnect = conn.disconnect;
	if (typeof disconnect !== 'function') return;
	conn.disconnect = function (reconnect = false) {
		const betweenAttempts = !reconnect && this.status === 'reconnecting';
		const result = disconnect.call(this, reconnect);
		if (betweenAttempts && this.status === 'reconnecting') endBetweenAttempts(this);
		return result;
	};
}

/**
 * End a connection whose next reconnect attempt disconnect() just cancelled,
 * with the two methods ioredis's own close path runs. Its typings mark them
 * private, so test/shared/redis-subscriber-close.test.js drives this against
 * a real ioredis, where a change to them fails.
 *
 * @param {any} conn
 */
function endBetweenAttempts(conn) {
	if (typeof conn.setStatus !== 'function' || typeof conn.flushQueue !== 'function') return;
	// disconnect() set it for a 'close' that is not coming.
	conn.manuallyClosing = false;
	conn.setStatus('end');
	const error = operationError('REDIS_CONNECTION_CLOSED', CLOSED);
	conn.flushQueue(error);
	rejectPrevious(conn);
}

function rejectPrevious(conn) {
	// Commands written to a connection that then closed, kept to be sent again
	// on the next one. A connection that closed while it was ready shares this
	// with its command queue, flushed above; a later attempt that also failed
	// replaced the command queue.
	const prev = conn.prevCommandQueue;
	if (prev && prev !== conn.commandQueue) {
		const error = operationError('REDIS_CONNECTION_CLOSED', CLOSED);
		let item;
		while ((item = prev.shift())) item.command.reject(error);
	}
	conn.prevCommandQueue = null;
}

/**
 * A node's address, as ioredis keys its node list.
 *
 * @param {any} node
 * @returns {string}
 */
function addressOf(node) {
	return node.options.host + ':' + node.options.port;
}

/**
 * The channel arguments of a (un)subscribe call: strings or arrays of them,
 * with an optional trailing callback.
 *
 * @param {unknown[]} args
 * @returns {string[]}
 */
function channelArgs(args) {
	const out = [];
	for (const arg of args) {
		if (typeof arg === 'function') continue;
		if (Array.isArray(arg)) {
			for (const channel of arg) out.push(String(channel));
		} else {
			out.push(String(arg));
		}
	}
	return out;
}

/**
 * Take over re-subscription for one ioredis connection. A Cluster gets a node
 * connection of its own (see guardCluster). Anything without `options`, such
 * as a test double that never reconnects, is returned untouched.
 *
 * @param {any} conn
 * @param {string} owner
 * @param {{ failedAt: number | null, shared: boolean }} [recovery]
 * @param {(channel: string) => boolean} [keepShard]
 * @returns {any}
 */
export function guardSubscriber(conn, owner, recovery = { failedAt: null, shared: false }, keepShard) {
	if (!conn || !conn.options || typeof conn.on !== 'function') return conn;
	if (isCluster(conn)) return guardCluster(conn, owner, recovery);
	conn.options.autoResubscribe = false;
	// A timer left on a closed stream would destroy its replacement.
	conn.on('close', () => clearSocketTimeout(conn));

	let closed = false;
	let restoring = false;
	let restoreDelay = 0;
	function resetBackoff() {
		restoring = false;
		restoreDelay = 0;
	}
	const noteFailure = () => {
		if (closed) return;
		if (recovery.failedAt === null) recovery.failedAt = monotonicNow();
	};
	const reportRecovered = () => {
		if (closed || owner === 'pubsub' || owner === 'sharded-pubsub' || recovery.failedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - recovery.failedAt));
		recovery.failedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.subscriber',
			event: 'redis.subscriber.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: `The Redis ${owner} subscriber connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { owner, awayMs }
		});
	};

	/** @type {Map<string, Function>} */
	const original = new Map();
	for (const kind of KINDS) {
		original.set(kind.name, conn[kind.name]);
		original.set(kind.undo, conn[kind.undo]);
	}
	const send = (name, args) => /** @type {Function} */ (original.get(name)).apply(conn, args);
	const subs = trackSubscriptions(conn, owner, KINDS, {
		send,
		restore: send,
		keepShard,
		isUp: () => conn.status === 'ready',
		// Hold handshake calls behind ioredis's older offline/unanswered queues.
		handshakeSocket: () => (conn.status === 'connect' && conn.stream ? conn.stream : null),
		onReleased: () => {
			// A new subscription can arrive before the refusal retry. It
			// belongs to this socket, not to the interrupted restore.
			if (restoring && !subs.holdsAny()) resetBackoff();
		},
		onSubscribed: () => {
			if (!restoring && !subs.hasRefused() && !subs.hasPending()) reportRecovered();
		}
	});

	// ioredis resets its retry counter at ready, before any subscription
	// reply. Leave the first reconnect to the client's strategy. If another
	// socket closes during restoration, keep a floor across handshakes until
	// all the held channels are back. A strategy may still stop or wait longer.
	const retryStrategy = conn.options.retryStrategy;
	if (typeof retryStrategy === 'function') {
		conn.options.retryStrategy = function (...args) {
			const delay = retryStrategy.apply(this, args);
			if (closed || !restoring || !subs.holdsAny() || typeof delay !== 'number') return delay;
			// Report after ioredis has scheduled the retry. A diagnostic listener
			// can close the subscriber synchronously.
			if (restoreDelay === 0) conn.once('reconnecting', reportInterrupted);
			restoreDelay = restoreDelay === 0 ? REOPEN_STEP_MS : Math.min(restoreDelay * 2, REOPEN_MAX_MS);
			return Math.max(delay, restoreDelay);
		};
	}
	function reportInterrupted() {
		if (closed) return;
		noteFailure();
		conn.emit(SUBSCRIBER_FAILED);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_INTERRUPTED, { attributes: { owner } });
	}

	// The first ready sends what the owner queued while connecting; every later
	// one follows a reconnect that dropped the subscriptions. Either may follow
	// a socket that closed in its handshake.
	let readyBefore = false;
	conn.on(SUBSCRIBER_RESTORED, () => {
		resetBackoff();
		reportRecovered();
	});
	conn.on('ready', () => {
		subs.flushHeld();
		if (!readyBefore) {
			readyBefore = true;
			if (!subs.holdsAny() && !subs.hasPending() && !recovery.shared) reportRecovered();
			return;
		}
		restoring = subs.holdsAny();
		if (!restoring) {
			restoreDelay = 0;
			if (!subs.hasPending()) reportRecovered();
		}
		subs.restoreAll();
	});
	// A failed socket can leave older commands queued for the next attempt.
	// Held owner calls must keep their order until those queues flush or fail.
	const flushQueue = conn.flushQueue;
	if (typeof flushQueue === 'function') conn.flushQueue = function (error, options) {
		const previous = this.prevCommandQueue;
		const result = flushQueue.call(this, error, options);
		if (options?.offlineQueue !== false && options?.commandQueue !== false) {
			// ioredis keeps this older queue separately during a failed handshake.
			// Reject it with the others so a failed undo cannot precede its resend.
			if (previous && previous !== this.commandQueue) {
				let item;
				while ((item = previous.shift())) item.command.reject(error);
				if (this.prevCommandQueue === previous) this.prevCommandQueue = null;
			}
			subs.failHeld(error);
		}
		return result;
	};
	conn.on('error', (err) => {
		noteFailure();
		if (conn.status === 'end') subs.failHeld(err);
	});
	// A connection that went silent, or stuck in its handshake, is closed so
	// ioredis reconnects it, and the 'ready' after restores its channels.
	const liveness = watchLiveness(owner, () => [conn], (c, firstInStreak) => {
		if (firstInStreak) {
			noteFailure();
			conn.emit(SUBSCRIBER_FAILED);
		}
		dropSocket(c);
	});
	/** @type {any} */
	let quitTimer = null;
	conn.on('end', () => {
		clearSocketTimeout(conn);
		closed = true;
		if (!recovery.shared) recovery.failedAt = null;
		subs.end();
		liveness.stop();
		if (quitTimer !== null) {
			clearTimer(quitTimer);
			quitTimer = null;
		}
	});
	// A QUIT goes out at once on a ready connection or in its handshake, and
	// closing it on purpose then stops the PINGs: a QUIT to a server that
	// stopped answering leaves the connection open until it times out. One
	// its QUIT has not closed within LIVENESS_TIMEOUT_MS is closed at once,
	// since a dead host never answers the QUIT and the open socket would keep
	// the process alive until TCP gives up. At any other time ioredis queues
	// the QUIT for the next connection, or closes the connection at once when
	// nothing else is queued, and the PINGs go on until it ends.
	const quit = conn.quit;
	if (typeof quit === 'function') {
		conn.quit = function (...args) {
			closed = true;
			subs.failHeld(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
			if (conn.status === 'ready' || conn.status === 'connect') {
				liveness.stop();
				if (quitTimer === null) {
					quitTimer = setTimer(() => {
						quitTimer = null;
						// Between two attempts the QUIT was queued, not sent.
						if (conn.status !== 'end' && conn.status !== 'reconnecting') closeConnection(conn);
					}, LIVENESS_TIMEOUT_MS);
					if (quitTimer && quitTimer.unref) quitTimer.unref();
				}
			}
			return quit.apply(this, args);
		};
	}
	const disconnect = conn.disconnect;
	if (typeof disconnect === 'function') {
		conn.disconnect = function (reconnect, ...rest) {
			// Closed for good. Between two attempts ioredis then emits no 'end'.
			if (!reconnect) {
				closed = true;
				liveness.stop();
				subs.end();
			}
			return disconnect.call(this, reconnect, ...rest);
		};
	}

	return conn;
}

/**
 * Record the channels the owner holds through `target`'s (un)subscribe
 * methods, which are replaced to do the bookkeeping and send each call with
 * `io.send`, and restore them on request with `io.restore` on the connection
 * that carries the subscriptions.
 *
 * Calls made during a handshake are held until ready, after ioredis flushes
 * its older offline and unanswered commands. Temporary socket failures keep
 * held calls pending; rejecting the older queues rejects held calls as well.
 *
 * @param {any} target
 * @param {string} owner
 * @param {ReadonlyArray<typeof KINDS[number]>} kinds - the subscription kinds taken over
 * @param {{
 *   send: (name: string, args: unknown[]) => Promise<unknown>,
 *   restore: (name: string, args: unknown[]) => Promise<unknown>,
 *   isUp: () => boolean,
 *   handshakeSocket?: () => unknown,
 *   keepShard?: (channel: string) => boolean,
 *   onSubscribed?: () => void,
 *   onReleased?: () => void,
 *   onRestored?: () => void
 * }} io - `isUp` says whether that connection is ready; `handshakeSocket`
 *   names the socket whose handshake holds owner calls, null otherwise;
 *   `onRestored` runs instead of emitting SUBSCRIBER_RESTORED on `target`
 */
function trackSubscriptions(target, owner, kinds, { send, restore, isUp, handshakeSocket, keepShard, onSubscribed, onReleased, onRestored }) {
	/** @type {Map<string, Set<string>>} kind -> channels the owner holds */
	const held = new Map();
	for (const kind of kinds) held.set(kind.name, new Set());
	// kind + channel -> id of the latest call on it still awaiting its reply.
	// A reply only updates `held` while its call is still the latest, so a
	// subscribe answered after a later unsubscribe does not re-add the channel.
	/** @type {Map<string, number>} */
	const inFlight = new Map();
	let callSeq = 0;
	/** @typedef {{ name: string, prefix: string, keys: string[], id: number, resolve: (v: unknown) => void, reject: (e: unknown) => void }} HeldCall */
	/** @type {HeldCall[]} owner calls held during the handshake, in order */
	let handshakeCalls = [];

	function dispatch(name, args, prefix, keys, id) {
		if (!handshakeSocket || handshakeSocket() === null) return send(name, args);
		const callback = typeof args[args.length - 1] === 'function' ? args[args.length - 1] : null;
		const reply = new Promise((resolve, reject) => {
			handshakeCalls.push({ name, prefix, keys, id, resolve, reject });
		});
		if (callback) reply.then((value) => callback(null, value), (error) => callback(error));
		return reply;
	}

	function failHeld(error) {
		const calls = handshakeCalls;
		handshakeCalls = [];
		for (const call of calls) call.reject(error);
	}

	for (const kind of kinds) {
		const set = /** @type {Set<string>} */ (held.get(kind.name));
		// Nothing of a kind the connection cannot subscribe to is ever held.
		if (typeof target[kind.name] !== 'function' || typeof target[kind.undo] !== 'function') continue;
		const prefix = kind.name + '\n';

		target[kind.name] = function (...args) {
			const channels = channelArgs(args);
			const id = ++callSeq;
			for (const channel of channels) inFlight.set(prefix + channel, id);
			const reply = dispatch(kind.name, args, prefix, channels.map((channel) => prefix + channel), id);
			const settle = (subscribed) => {
				for (const channel of channels) {
					if (inFlight.get(prefix + channel) !== id) continue;
					inFlight.delete(prefix + channel);
					if (subscribed) set.add(channel);
				}
				if (subscribed) onSubscribed?.();
			};
			// Records the outcome only; the caller gets the same promise and its
			// rejection.
			reply.then(() => settle(true), () => settle(false));
			return reply;
		};

		target[kind.undo] = function (...args) {
			const channels = channelArgs(args);
			const id = ++callSeq;
			/** @type {string[]} */
			const keys = [];
			if (channels.length === 0) {
				// No channels: every channel of this kind, held or still being
				// subscribed.
				const all = new Set();
				for (const channel of set) all.add(prefix + channel);
				for (const key of inFlight.keys()) {
					if (key.startsWith(prefix)) all.add(key);
				}
				set.clear();
				keys.push(...all);
			} else {
				for (const channel of channels) {
					set.delete(channel);
					keys.push(prefix + channel);
				}
			}
			for (const key of keys) inFlight.set(key, id);
			onReleased?.();
			const reply = dispatch(kind.undo, args, prefix, keys, id);
			const settle = () => {
				for (const key of keys) {
					if (inFlight.get(key) === id) inFlight.delete(key);
				}
			};
			reply.then(settle, settle);
			return reply;
		};
	}

	// Restoring ------------------------------------------------------------

	let ended = false;
	// Bumped by every restore; a result from an earlier one is dropped.
	let round = 0;
	/** @type {Array<{ kind: typeof KINDS[number], channel: string }>} */
	let refused = [];
	let refusedReported = false;
	let retryMs = 0;
	/** @type {any} */
	let retryTimer = null;

	function cancelRetry() {
		if (retryTimer !== null) {
			clearTimer(retryTimer);
			retryTimer = null;
		}
	}

	/** Resolves to the refusal, or null when Redis accepted the channel. */
	function restoreOne(kind, channel) {
		return restore(kind.name, [channel]).then(
			() => null,
			(err) => ({ kind, channel, err })
		);
	}

	/**
	 * Restore a slice via one batched command; on refusal, binary-split so
	 * accepted channels still restore without launching N concurrent commands.
	 * Channels released while restoring are skipped so unsubscribed channels
	 * are never re-added.
	 */
	async function restoreSlice(kind, slice, set, id, out) {
		if (id !== round || ended) return;
		// The last socket may already have left while an earlier chunk
		// of its SUNSUBSCRIBE is still waiting for the old connection.
		const active = slice.filter(channel => {
			if (!set.has(channel)) return false;
			if (kind.name !== 'ssubscribe' || !keepShard || keepShard(channel)) return true;
			set.delete(channel);
			return false;
		});
		if (active.length === 0) return;
		if (active.length === 1) {
			const res = await restoreOne(kind, active[0]);
			if (res !== null) out.push(res);
			return;
		}
		try {
			await restore(kind.name, active);
		} catch (err) {
			if (id !== round || ended || !isUp()) return;
			if (kind.name === 'ssubscribe' && !refusedShardSubscription(err)) {
				for (const channel of active) out.push({ kind, channel, err });
				return;
			}
			const mid = active.length >> 1;
			await restoreSlice(kind, active.slice(0, mid), set, id, out);
			if (id !== round || ended || !isUp()) return;
			await restoreSlice(kind, active.slice(mid), set, id, out);
		}
	}

	async function restoreKind(kind, channels, id) {
		const set = /** @type {Set<string>} */ (held.get(kind.name));
		/** @type {Array<{ kind: typeof KINDS[number], channel: string, err: unknown }>} */
		const out = [];
		if (!kind.batch) {
			for (let i = 0; i < channels.length; i++) {
				if (id !== round || ended || (i > 0 && !isUp())) break;
				const channel = channels[i];
				if (!set.has(channel)) continue;
				const res = await restoreOne(kind, channel);
				if (res !== null) out.push(res);
			}
			return out;
		}
		for (let i = 0; i < channels.length; i += RESTORE_CHUNK_SIZE) {
			if (id !== round || ended || (i > 0 && !isUp())) break;
			await restoreSlice(kind, channels.slice(i, i + RESTORE_CHUNK_SIZE), set, id, out);
		}
		return out;
	}

	function settle(id, results) {
		// Results that arrive once the connection is gone describe that
		// connection; the next one restores everything again.
		if (id !== round || ended || !isUp()) return;
		refused = [];
		for (const result of results) {
			// A channel the owner dropped while it was being restored is not
			// retried.
			if (result && held.get(result.kind.name)?.has(result.channel)) refused.push(result);
		}
		if (refused.length === 0) {
			refusedReported = false;
			retryMs = 0;
			if (onRestored) onRestored();
			else target.emit?.(SUBSCRIBER_RESTORED);
			return;
		}
		if (owner === 'sharded-pubsub') target.emit?.(SUBSCRIBER_PARTIAL, refused);
		if (!refusedReported) {
			refusedReported = true;
			const first = refused[0];
			// The channel is built from a topic; cut it should the error repeat it.
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_RESUBSCRIBE, {
				error: first.err,
				redact: [first.channel],
				attributes: { owner, kind: first.kind.name, refused: refused.length }
			});
		}
		retryMs = retryMs === 0 ? RETRY_FIRST_MS : Math.min(retryMs * 2, RETRY_MAX_MS);
		retryTimer = setTimer(retryRefused, retryMs);
		if (retryTimer && retryTimer.unref) retryTimer.unref();
	}

	function restoreAll() {
		if ([...held.values()].some((channels) => channels.size > 0)) target.emit?.(SUBSCRIBER_RESTORING);
		cancelRetry();
		const id = ++round;
		const attempts = [];
		for (const kind of kinds) {
			const channels = [.../** @type {Set<string>} */ (held.get(kind.name))];
			if (channels.length > 0) attempts.push(restoreKind(kind, channels, id));
		}
		if (attempts.length === 0) {
			// Nothing held is nothing refused, whatever state the connection is in.
			refused = [];
			refusedReported = false;
			retryMs = 0;
			return;
		}
		Promise.all(attempts).then((results) => settle(id, results.flat()));
	}

	function retryRefused() {
		retryTimer = null;
		// While the connection is down the next one restores everything.
		if (ended || !isUp()) return;
		const id = ++round;
		/** @type {Map<typeof KINDS[number], string[]>} */
		const byKind = new Map();
		for (const { kind, channel } of refused) {
			if (!held.get(kind.name)?.has(channel)) continue;
			let list = byKind.get(kind);
			if (!list) {
				list = [];
				byKind.set(kind, list);
			}
			list.push(channel);
		}
		const attempts = [];
		for (const [kind, channels] of byKind) {
			attempts.push(restoreKind(kind, channels, id));
		}
		Promise.all(attempts).then((results) => settle(id, results.flat()));
	}

	return {
		restoreAll,
		/** Send held calls after ioredis has flushed older commands. */
		flushHeld() {
			const calls = handshakeCalls;
			handshakeCalls = [];
			for (const call of calls) {
				const open = [];
				for (const key of call.keys) {
					if (inFlight.get(key) === call.id) open.push(key.slice(call.prefix.length));
				}
				if (open.length === 0) {
					call.resolve(0);
					continue;
				}
				try { send(call.name, [open]).then(call.resolve, call.reject); }
				catch (error) { call.reject(error); }
			}
		},
		failHeld,
		/** Stop for good: held calls cannot reach another socket. */
		end() {
			ended = true;
			cancelRetry();
			failHeld(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
		},
		/** Whether the owner holds any channel. */
		holdsAny() {
			for (const set of held.values()) {
				if (set.size > 0) return true;
			}
			return false;
		},
		/** Whether any subscribe or handshake call is still in flight. */
		hasPending() {
			return inFlight.size > 0 || handshakeCalls.length > 0;
		},
		/** Whether any channel from a restore round is still waiting to retry. */
		hasRefused() {
			return refused.length > 0;
		}
	};
}

/**
 * Carry the shard channels of a Cluster opened with `shardedSubscribers`, each
 * on the connection to the master that owns its slot. A channel stays until
 * the Cluster closes; nothing here gives one up.
 *
 * ioredis opens and replaces those connections, but is never told of the
 * channels. It would subscribe them again without reading the reply, so one
 * that Redis refuses stays lost, and it never settles an SSUBSCRIBE answered
 * with MOVED. Here every channel is asked for until Redis confirms it on the
 * connection that owns its slot by then.
 *
 * @param {any} cluster
 * @param {string} owner
 * @param {{ lost: () => void, complete: () => void }} on - `lost` runs when a
 *   check finds a confirmed channel missing, `complete` when none is missing
 */
function trackShards(cluster, owner, on) {
	const prefix = cluster.options.keyPrefix ?? '';
	/** @typedef {{ channels: string[], resolve: (count: number) => void, reject: (err: unknown) => void }} ShardCall */
	/** @typedef {{ channels: Set<string>, held: boolean, asked: any, calls: ShardCall[] }} Shard - `asked` is the connection its channels were last asked on, `calls` the owner's calls not answered yet */
	/** @type {Map<number, Shard>} by slot */
	const shards = new Map();
	let scheduled = false;
	let ended = false;
	let refusedReported = false;
	let retryMs = 0;
	/** @type {any} */
	let retryTimer = null;

	// The channels of one slot per call, as ioredis takes them.
	cluster.ssubscribe = (...args) => new Promise((resolve, reject) => {
		if (ended) {
			reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
			return;
		}
		const channels = channelArgs(args).map((channel) => prefix + channel);
		const slot = keySlot(channels[0]);
		let shard = shards.get(slot);
		if (!shard) shards.set(slot, shard = { channels: new Set(), held: false, asked: null, calls: [] });
		for (const channel of channels) shard.channels.add(channel);
		shard.held = false;
		shard.asked = null;
		shard.calls.push({ channels, resolve, reject });
		if (scheduled) return;
		scheduled = true;
		microtask(() => {
			scheduled = false;
			check();
		});
	});

	function connectionTo(slot) {
		// Throws while the slot map names no owner for the slot.
		try { return cluster.shardedSubscribers.getResponsibleSubscriber(slot)?.getInstance() ?? null; } catch { return null; }
	}

	/** Redis itself unsubscribes a channel whose slot moves away. */
	function holds(conn, channels) {
		const held = conn.condition?.subscriber?.set?.ssubscribe;
		if (!held || !connectionReady(conn)) return false;
		for (const channel of channels) if (!held[channel]) return false;
		return true;
	}

	function check(again = false) {
		if (ended) return;
		let missing = false;
		const asks = [];
		for (const [slot, shard] of shards) {
			const conn = connectionTo(slot);
			if (conn !== null && holds(conn, shard.channels)) {
				shard.held = true;
				shard.asked = null;
				for (const call of shard.calls.splice(0)) call.resolve(call.channels.length);
				continue;
			}
			missing = true;
			if (shard.held) on.lost();
			shard.held = false;
			if (conn === null || conn.status === 'end' || (conn === shard.asked && !(again && conn.status === 'ready'))) continue;
			shard.asked = conn;
			// Not conn.ssubscribe(), which would prefix the names once more.
			asks.push(conn.sendCommand(new Redis.Command('ssubscribe', [...shard.channels]))
				.then(() => null, (err) => (refusedShardSubscription(err) ? { slot, shard, err } : null)));
		}
		if (!missing) {
			cancelRetry();
			refusedReported = false;
			retryMs = 0;
			on.complete();
			return;
		}
		if (asks.length > 0) {
			Promise.all(asks).then(settle);
			// A replaced connection says nothing of how long Redis kept refusing.
			if (!again) {
				cancelRetry();
				retryMs = 0;
			}
		}
		// Also for a command ioredis leaves unanswered.
		if (retryTimer === null) {
			retryMs = retryMs === 0 ? RETRY_FIRST_MS : Math.min(retryMs * 2, RETRY_MAX_MS);
			retryTimer = setTimer(() => {
				retryTimer = null;
				check(true);
			}, retryMs);
			if (retryTimer && retryTimer.unref) retryTimer.unref();
		}
	}

	function settle(replies) {
		if (ended) return;
		const refused = replies.filter((reply) => reply !== null && !rejectCalls(reply));
		if (refused.length > 0 && !refusedReported) {
			refusedReported = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_RESUBSCRIBE, {
				error: refused[0].err,
				redact: [...refused[0].shard.channels],
				attributes: { owner, kind: 'ssubscribe', refused: refused.reduce((sum, { shard }) => sum + shard.channels.size, 0) }
			});
		}
		check();
	}

	/** Channels refused to a call of the owner are not kept, and the caller learns why. */
	function rejectCalls({ slot, shard, err }) {
		if (shard.calls.length === 0) return false;
		for (const call of shard.calls.splice(0)) {
			for (const channel of call.channels) shard.channels.delete(channel);
			call.reject(err);
		}
		if (shard.channels.size === 0) shards.delete(slot);
		return true;
	}

	function cancelRetry() {
		if (retryTimer !== null) clearTimer(retryTimer);
		retryTimer = null;
	}

	return {
		check: () => check(),
		connections: () => [...shards.keys()].map(connectionTo).filter((conn) => conn !== null),
		end() {
			ended = true;
			cancelRetry();
			for (const { calls } of shards.values()) {
				for (const call of calls.splice(0)) call.reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
			}
		}
	};
}

/**
 * Keep a Cluster's subscriptions on a node connection of its own. The Cluster
 * object stays what the owner and the client wrapper hold: its subscribe and
 * psubscribe methods and their undo go to the node connection, what that
 * connection receives is emitted on the Cluster, and quitting the Cluster
 * closes it. ioredis's own cluster subscriber is never given such a channel.
 *
 * The node is sampled from every node the Cluster knows once it is ready, as
 * ioredis does: a classic PUBLISH reaches every node of a cluster. The
 * guard owns retries on its subscriber socket, even when the pool retries
 * individual nodes. A socket that ends, goes silent, or disappears from the
 * slot map is replaced by a connection to a sampled node and the held
 * channels are restored there. The owner's calls
 * it had not answered go to the replacement in the order they were made, as
 * the Cluster would send them again; an undo with no subscribe ahead of it is
 * settled instead, since no server holds what it would undo.
 *
 * A node whose connection failed is sampled again only once every other node
 * the Cluster knows failed too. Then the slot map is read again, and the
 * failure reported when no node could be opened at all; when no known node
 * answers that read either, the Cluster reconnects, which reads it from the
 * startup nodes, as ioredis does for its own sharded subscribers. It would
 * not on its own: its connections to nodes it never sent a command to stay
 * unopened, so they never fail, and a rolling restart that gives every node a
 * new address leaves it dialling none of them.
 *
 * @param {any} cluster
 * @param {string} owner
 * @returns {any}
 */
function guardCluster(cluster, owner, recovery = { failedAt: null, shared: false }) {
	/** @type {any} the node connection carrying the subscriptions */
	let current = null;
	/** @typedef {{ name: string, args: unknown[], attempts: number, conn: any, resolve: (v: unknown) => void, reject: (e: unknown) => void }} Call */
	/** @type {Call[]} owner calls sent on `current` and not answered, in order */
	let sent = [];
	// Set once a command on `current` succeeded, which a login the server
	// refused or a connection it closed at once never gets to.
	let proven = false;
	// Set when `current` raised an error before that: ioredis can report such
	// a connection ready, and what it answers then says nothing of a channel.
	let faulted = false;
	let closed = false;
	/** @type {Call[]} owner calls waiting for a node connection, in order */
	let waiting = [];
	// Node connections in a row that ended unproven.
	let failedOpens = 0;
	/** @type {any} */
	let reopenTimer = null;
	// Addresses of the nodes whose connection ended unproven or went silent
	// since one last proved itself, of those that ended unproven, and the last
	// error such a connection raised.
	/** @type {Set<string>} */
	const failed = new Set();
	/** @type {Set<string>} */
	const unopened = new Set();
	/** @type {unknown} */
	let lastError = null;
	let unreachableReported = false;
	const noteFailure = () => {
		if (closed) return;
		if (recovery.failedAt === null) recovery.failedAt = monotonicNow();
	};
	const reportRecovered = () => {
		if (closed || owner === 'pubsub' || owner === 'sharded-pubsub' || recovery.failedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - recovery.failedAt));
		recovery.failedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.subscriber',
			event: 'redis.subscriber.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: `The Redis ${owner} subscriber connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { owner, awayMs }
		});
	};
	// Set while the slot map is read again after every known node failed.
	let rediscovering = false;
	let rounds = 0;
	const maxAttempts = cluster.options.maxRedirections > 0 ? cluster.options.maxRedirections : DEFAULT_MAX_REDIRECTIONS;
	const ownRefresh = !(cluster.options.slotsRefreshInterval > 0 &&
		cluster.options.slotsRefreshInterval <= LIVENESS_INTERVAL_MS * MEMBERSHIP_ROUNDS);

	// Set while a reconnect of the Cluster is this guard's doing, one it forced
	// when no node it knows answered (see rediscover) or one a slot map read of
	// its own set off (see readSlotMap), until the Cluster is ready again.
	let forcing = false;
	// ioredis reports each attempt of such a reconnect that finds no node as an
	// 'error', which the owner reports, and its default strategy tries again
	// about every 100 ms, so those attempts are spaced as the node connections
	// here are redialled, growing to 2 seconds, or longer when the strategy
	// asks. They do not stop, which the strategy may ask for, since without the
	// reconnect the subscriber would have gone on redialling its nodes. Any
	// other reconnect is the strategy's alone.
	const retryStrategy = cluster.options.clusterRetryStrategy;
	cluster.options.clusterRetryStrategy = function (/** @type {number} */ times, /** @type {unknown} */ reason) {
		const delay = typeof retryStrategy === 'function' ? retryStrategy.call(this, times, reason) : null;
		if (!forcing) return delay;
		const spaced = Math.min(Math.max(1, times) * REOPEN_STEP_MS, REOPEN_MAX_MS);
		return typeof delay === 'number' ? Math.max(delay, spaced) : spaced;
	};

	const subs = trackSubscriptions(cluster, owner, CLUSTER_KINDS, {
		send(name, args) {
			if (closed) return Promise.reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
			return new Promise((resolve, reject) => {
				const call = { name, args, attempts: 0, conn: null, resolve, reject };
				if (current !== null) {
					transmit(call);
					return;
				}
				waiting.push(call);
				if (settleIdleUndos()) schedule();
			});
		},
		// Restores run right after a connection opens, or as retries while it is
		// up, so there always is one.
		restore: (name, args) => (current !== null ? run(current, name, args) : Promise.reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED))),
		isUp: () => current !== null && !faulted && current.status === 'ready',
		onSubscribed: () => {
			if (!subs.hasRefused() && !subs.hasPending()) reportRecovered();
		},
		onRestored() {
			nodeDown = false;
			gap = true;
			if (shards) shards.check();
			else restored();
		}
	});

	// One loss can take the node connection and those to several masters. The
	// owner hears once, when all of them carry their channels again.
	let gap = false;
	let nodeDown = false;
	function restored() {
		if (!gap || nodeDown) return;
		gap = false;
		cluster.emit(SUBSCRIBER_RESTORED);
	}
	const shards = cluster.options.shardedSubscribers
		? trackShards(cluster, owner, { lost: () => { gap = true; }, complete: restored })
		: null;

	/** Send a command on `conn`; its success proves the connection. */
	function run(conn, name, args) {
		const reply = conn[name](...args);
		reply.then(() => {
			if (conn !== current) return;
			proven = true;
			failedOpens = 0;
			failed.clear();
			unopened.clear();
			lastError = null;
			unreachableReported = false;
			if (!subs.holdsAny() && !subs.hasPending()) reportRecovered();
		}, () => {});
		return reply;
	}

	/** @param {Call} call */
	function transmit(call) {
		const conn = current;
		call.conn = conn;
		call.attempts++;
		sent.push(call);
		run(conn, call.name, call.args).then((value) => {
			if (call.conn !== conn) return;
			drop(call);
			call.resolve(value);
		}, (err) => {
			// Moved to the next connection by the end of this one.
			if (call.conn !== conn) return;
			// The end of this connection, still to come, moves it.
			if (!closed && conn === current && /** @type {any} */ (err)?.message === CLOSED) return;
			drop(call);
			call.reject(err);
		});
	}

	/** @param {Call} call */
	function drop(call) {
		call.conn = null;
		const i = sent.indexOf(call);
		if (i !== -1) sent.splice(i, 1);
	}

	/**
	 * With no node connection, settle each waiting undo that has no subscribe
	 * ahead of it: no server holds a subscription of this Cluster then, and it
	 * must not wait for an outage to end. True when something still waits.
	 */
	function settleIdleUndos() {
		let subscribeAhead = false;
		waiting = waiting.filter((call) => {
			if (!UNDO_NAMES.has(call.name)) {
				subscribeAhead = true;
				return true;
			}
			if (subscribeAhead) return true;
			call.resolve(0);
			return false;
		});
		return waiting.length > 0;
	}

	function open() {
		if (current !== null || closed || reopenTimer !== null || rediscovering) return;
		// Nothing is sent before the Cluster is ready, as the Cluster itself
		// does; one created with lazyConnect is connected here, since nothing
		// else sends through it. 'ready' and '+node' call this again.
		if (cluster.status !== 'ready') {
			if (cluster.status === 'wait') cluster.connect().catch(() => {});
			return;
		}
		let nodes = [];
		try { nodes = cluster.nodes('all'); } catch { /* reset while reconnecting */ }
		if (!Array.isArray(nodes) || nodes.length === 0) return;
		const untried = nodes.filter((node) => !failed.has(addressOf(node)));
		if (untried.length === 0) {
			// Reported when none of them could be opened; one that only went
			// silent may well open again.
			if (nodes.every((node) => unopened.has(addressOf(node)))) reportUnreachable(nodes.length);
			rediscover();
			return;
		}
		const node = untried[Math.min(untried.length - 1, Math.floor(randomFloat() * untried.length))];
		const address = addressOf(node);
		let conn;
		try {
			conn = node.duplicate({ enableReadyCheck: false, autoResubscribe: false, retryStrategy: null });
			keepCommandDataOutOfErrors(conn);
		} catch (err) {
			// Options the node's own connection was built from; this fails only
			// for good, so the waiting calls learn why.
			const calls = waiting;
			waiting = [];
			for (const call of calls) call.reject(err);
			return;
		}
		current = conn;
		subscriberNodes.set(cluster, conn);
		sent = [];
		proven = false;
		faulted = false;
		// Not reported, as ioredis's own subscriber does not report its
		// connection's errors: one that fails the connection ends it, and it is
		// replaced then. The last one is reported once every node failed.
		conn.on('error', (err) => {
			if (conn !== current || proven) return;
			faulted = true;
			lastError = err;
		});
		// Forwarded exactly as ioredis does; a connection that stops carrying the
		// subscriptions drops these listeners instead of checking each message.
		// Block bodies: EventEmitter inspects whatever a listener returns.
		for (const event of MESSAGE_EVENTS) {
			conn.on(event, (channel, message) => { cluster.emit(event, channel, message); });
		}
		for (const event of PATTERN_EVENTS) {
			conn.on(event, (pattern, channel, message) => { cluster.emit(event, pattern, channel, message); });
		}
		conn.on('end', () => {
			clearSocketTimeout(conn);
			retire(conn);
			if (conn !== current) return;
			current = null;
			// The Cluster can stay up while no node carries its channels.
			if (subs.holdsAny()) {
				nodeDown = true;
				cluster.emit(SUBSCRIBER_DISCONNECTED);
			}
			// The calls it did not answer go first, in the order they were made.
			const cut = [];
			for (const call of sent) {
				call.conn = null;
				if (call.attempts >= maxAttempts) call.reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
				else cut.push(call);
			}
			sent = [];
			waiting = cut.concat(waiting);
			settleIdleUndos();
			if (!proven) {
				failedOpens++;
				failed.add(address);
				unopened.add(address);
			}
			reopen();
		});
		// Sent through the connection's offline queue, which also connects it.
		subs.restoreAll();
		const calls = waiting;
		waiting = [];
		for (const call of calls) transmit(call);
	}

	/** Stop re-emitting what `conn` receives. */
	function retire(conn) {
		if (subscriberNodes.get(cluster) === conn) subscriberNodes.delete(cluster);
		for (const event of MESSAGE_EVENTS) conn.removeAllListeners(event);
		for (const event of PATTERN_EVENTS) conn.removeAllListeners(event);
	}

	function reopen() {
		if (!subs.holdsAny() && waiting.length === 0) return;
		schedule();
	}

	/**
	 * No node the Cluster knows could be opened since a connection last proved
	 * itself: reported once per streak.
	 *
	 * @param {number} known - how many nodes the Cluster knows
	 */
	function reportUnreachable(known) {
		noteFailure();
		if (unreachableReported) return;
		unreachableReported = true;
		cluster.emit(SUBSCRIBER_FAILED);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_UNREACHABLE, lastError === null
			? { attributes: { owner, nodes: known } }
			: { error: lastError, attributes: { owner, nodes: known } });
	}

	/**
	 * Every node the Cluster knows failed: read the slot map again, or
	 * reconnect the Cluster when no known node answers that either (see
	 * guardCluster). Its 'ready' then opens the next connection.
	 */
	function rediscover() {
		failed.clear();
		unopened.clear();
		if (typeof cluster.refreshSlotsCache !== 'function') {
			schedule();
			return;
		}
		rediscovering = true;
		readSlotMap((/** @type {any} */ err) => {
			rediscovering = false;
			if (closed) return;
			// ioredis tells this error by its message too. A Cluster already
			// reconnecting reads its startup nodes anyway.
			if (err && err.message === CLUSTER_ALL_FAILED && cluster.status === 'ready') {
				forcing = true;
				cluster.disconnect(true);
			} else {
				schedule();
			}
		});
	}

	/**
	 * Read the slot map. A node with no slots, one reset after it was removed
	 * for example, answers with an empty map, on which ioredis drops every node
	 * before the callback runs and reconnects the Cluster once the first of them
	 * has closed: that reconnect is this guard's doing, so the retry strategy
	 * treats it as forced (see above) until the Cluster is ready.
	 *
	 * @param {(err: unknown) => void} [onRead]
	 */
	function readSlotMap(onRead) {
		cluster.refreshSlotsCache((/** @type {any} */ err) => {
			if (!err && !closed && cluster.status === 'ready') {
				let known = 1;
				try { known = cluster.nodes('all').length; } catch { /* reset while reconnecting */ }
				if (known === 0) forcing = true;
			}
			if (onRead) onRead(err);
		});
	}

	/** Open a node connection now, or after the delay that unproven ones earned. */
	function schedule() {
		if (current !== null || closed || reopenTimer !== null) return;
		if (failedOpens === 0) {
			open();
			return;
		}
		reopenTimer = setTimer(() => {
			reopenTimer = null;
			open();
		}, Math.min(failedOpens * REOPEN_STEP_MS, REOPEN_MAX_MS));
		if (reopenTimer && reopenTimer.unref) reopenTimer.unref();
	}

	const onTopology = () => {
		if (current === null && (subs.holdsAny() || waiting.length > 0)) open();
	};
	// Whether the node still belongs to the cluster is read from the slot map
	// once it is refreshed, which this does every MEMBERSHIP_ROUNDS PING rounds
	// besides whatever else refreshes it. '-node' is no sign: ioredis also
	// emits it when its own connection to the node ends, which leaves this one
	// working.
	// A map that lists no node came from a node with no slots, one reset after
	// it was removed for example, and says nothing of this one's.
	const onRefresh = () => {
		if (current === null) return;
		let nodes = [];
		try { nodes = cluster.nodes('all'); } catch { return; }
		if (nodes.length === 0) return;
		const address = addressOf(current);
		if (!nodes.some((node) => addressOf(node) === address)) closeConnection(current);
	};
	const onReady = () => {
		forcing = false;
		if (!subs.holdsAny() && !subs.hasPending() && !recovery.shared) reportRecovered();
	};
	const onClusterError = () => { noteFailure(); };
	cluster.on('error', onClusterError);
	cluster.on(SUBSCRIBER_RESTORED, reportRecovered);
	cluster.on('ready', onReady);
	cluster.on('ready', onTopology);
	cluster.on('+node', onTopology);
	cluster.on('refresh', onRefresh);
	if (shards) for (const event of SHARD_EVENTS) cluster.on(event, shards.check);

	const watched = () => new Set([...(current !== null ? [current] : []), ...(shards ? shards.connections() : [])]);
	const liveness = watchLiveness(owner, watched, (conn, firstInStreak) => {
		if (!watched().has(conn)) return;
		if (firstInStreak) {
			noteFailure();
			cluster.emit(SUBSCRIBER_FAILED);
		}
		// Once a shard connection ends, ioredis reads the slot map and opens
		// the next one.
		if (conn === current) failed.add(addressOf(conn));
		closeConnection(conn);
	}, {
		onRound() {
			if (++rounds % MEMBERSHIP_ROUNDS !== 0 || !ownRefresh || typeof cluster.refreshSlotsCache !== 'function') return;
			if (current !== null && cluster.status === 'ready') readSlotMap();
		}
	});

	function close() {
		if (closed) return;
		closed = true;
		if (!recovery.shared) recovery.failedAt = null;
		forcing = false;
		subs.end();
		shards?.end();
		liveness.stop();
		if (reopenTimer !== null) {
			clearTimer(reopenTimer);
			reopenTimer = null;
		}
		cluster.removeListener('error', onClusterError);
		cluster.removeListener(SUBSCRIBER_RESTORED, reportRecovered);
		cluster.removeListener('ready', onReady);
		cluster.removeListener('ready', onTopology);
		cluster.removeListener('+node', onTopology);
		cluster.removeListener('refresh', onRefresh);
		if (shards) for (const event of SHARD_EVENTS) cluster.removeListener(event, shards.check);
		// Including calls sent on a connection whose closing rejection was set
		// aside for an end that is no longer handled.
		const calls = sent.concat(waiting);
		sent = [];
		waiting = [];
		for (const call of calls) {
			call.conn = null;
			call.reject(operationError('REDIS_CONNECTION_CLOSED', CLOSED));
		}
		if (current !== null) {
			const conn = current;
			current = null;
			retire(conn);
			// Not a QUIT, as ioredis stops its own subscriber: one would wait
			// behind a connect still in progress, or forever on a dead host,
			// and keep the process alive meanwhile.
			closeConnection(conn);
		}
	}

	const quit = cluster.quit;
	cluster.quit = function (...args) {
		close();
		return quit.apply(this, args);
	};
	const disconnect = cluster.disconnect;
	cluster.disconnect = function (reconnect, ...rest) {
		// With reconnect set ioredis is reconnecting the Cluster. The node
		// connection is its own and stays; the refresh that follows tells
		// whether its node still belongs to the cluster.
		if (!reconnect) close();
		return disconnect.call(this, reconnect, ...rest);
	};
	cluster.on('end', close);

	return cluster;
}
