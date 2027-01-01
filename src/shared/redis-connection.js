import Redis from 'ioredis';
import { ConnectionError, TimeoutError, isNetworkFailure } from './errors.js';
import { MAX_REDIS_QUEUED_COMMANDS } from './caps.js';
import { clearTimer, microtask, monotonicNow, setTimer } from './runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from './diagnostic.js';
import { keepCommandDataOutOfErrors, withoutCommandData } from './command-errors.js';
import { endOnDisconnectBetweenAttempts } from './redis-subscriber.js';
import { clearSocketTimeout, shareSocketDeadline } from './redis-socket-deadline.js';
import { noteConnectionError } from './redis-start.js';
import { isSocketDeadline, resetOnSocketDeadline, resetSocket } from './redis-reset.js';

const DEADLINE = Symbol('deadline');
const PREVIOUS = Symbol('previous');
const NEXT = Symbol('next');
const TURN = Symbol('turn');

// Verify the private completion seam once per connection. If ioredis changes
// it, keep its native per-command timers instead of risking lost deadlines.
function supportsSharedDeadlines() {
	const Command = Redis.Command;
	if (typeof Command?.prototype?._clearTimers !== 'function' || typeof Command?.prototype?.setTimeout !== 'function') return false;
	try {
		for (const settle of ['resolve', 'reject']) {
			const command = new Command('ping');
			command.promise.catch(() => {});
			let cleared = false;
			command._clearTimers = () => { cleared = true; };
			command[settle](undefined);
			if (!cleared) return false;
		}
		return true;
	} catch { return false; }
}

function defaultUserHasNoPassword(error) {
	const message = error?.message;
	return typeof message === 'string' && (
		message.startsWith('ERR Client sent AUTH, but no password is set') ||
		message.startsWith('ERR AUTH <password> called without any password configured for the default user')
	);
}

// Before ready ioredis writes its own handshake commands and any user command
// of the same name (INFO, SELECT, CLIENT, AUTH). Only the handshake's own
// commands may stay unsettled when that connection drops, so they are told
// apart by when they are sent, never by name. The connect handler enters
// the connect state and then writes AUTH, SELECT, CLIENT SETNAME and CLIENT
// SETINFO LIB-NAME synchronously, before the 'connect' event that ioredis
// emits on the next tick, so no application code runs in that window. The
// window closes when that event is emitted, ahead of every listener,
// including ones an application prepends later. The ready check writes INFO
// synchronously from `_readyCheck`. Its CLIENT SETINFO LIB-VER waits for a file read and can
// follow application commands, so it is not tracked; ioredis ignores its
// outcome. Rejecting it on a pre-ready drop can complete the handshake's
// CLIENT commands and start that connection's ready check after it closed,
// and that check would refuse INFO and fail the client, so a ready check only
// runs while a connection is in its handshake. The sending hook is installed
// when a connection starts its handshake and removed at ready, so commands on
// a ready connection pay nothing for it. Call this before installing a ready
// listener that replaces `sendCommand`. Returns null when those private seams
// are missing, so callers fall back to the command name alone.
function trackHandshake(redis, startQueuedDeadline) {
	const readyCheck = redis._readyCheck;
	const setStatus = redis.setStatus;
	if (typeof readyCheck !== 'function' || typeof setStatus !== 'function') return null;
	const own = new WeakSet();
	let inConnect = false;
	let inReadyCheck = false;
	let base = null;
	let auth = null;
	let passwordlessDefaultReported = false;

	// ioredis sets retryAttempts to zero right after it asked for ready, also
	// when that is refused here. An accessor in its place would make every other
	// property of the connection slow to read.
	function keepRetryAttempts(conn) {
		const attempts = conn.retryAttempts;
		microtask(() => { conn.retryAttempts = attempts; });
	}

	function releaseWaiter(attempt, command) {
		const entry = attempt.waiting.get(command);
		attempt.waiting.delete(command);
		command.reject = entry.reject;
		if (entry.stream?.isPipeline) {
			const group = attempt.pipelines.get(entry.stream);
			group.delete(command);
			if (group.size === 0) attempt.pipelines.delete(entry.stream);
		}
		return entry;
	}

	function rejectPipeline(attempt, pipeline, error) {
		attempt.rejected.set(pipeline, error);
		const group = attempt.pipelines.get(pipeline);
		if (!group) return;
		for (const command of group) {
			releaseWaiter(attempt, command);
			command.reject(error);
		}
	}

	function rejectWaiting(attempt, detail = 'connection closed or authentication was not accepted before the command was sent', cause = undefined) {
		if (attempt.error) return;
		attempt.error = new ConnectionError('redis', detail, cause);
		for (const command of attempt.waiting.keys()) command.reject(attempt.error);
	}

	function settleAuth(attempt, accepted, passwordlessDefault = false, refusal = undefined) {
		if (auth !== attempt || attempt.error) return;
		if (!accepted || redis.stream !== attempt.socket || attempt.socket?.destroyed || redis.status !== 'connect') {
			rejectWaiting(attempt, passwordlessDefault
				? 'password-only authentication refused because the Redis default user has no password'
				: undefined, passwordlessDefault ? undefined : withoutCommandData(refusal));
			// Some AUTH errors are warnings to the driver. This client was
			// configured with credentials, so discard that unauthenticated socket.
			if (redis.stream === attempt.socket && redis.status === 'connect') {
				redis.flushQueue(attempt.error);
				redis.disconnect(true);
			}
			if (passwordlessDefault && !passwordlessDefaultReported) {
				passwordlessDefaultReported = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_AUTH_PASSWORDLESS_DEFAULT);
			}
			return;
		}
		auth = null;
		passwordlessDefaultReported = false;
		if (attempt.ready) {
			redis.retryAttempts = 0;
			setStatus.call(redis, 'ready');
		}
		for (const command of attempt.waiting.keys()) {
			const { stream } = releaseWaiter(attempt, command);
			try { base.call(redis, command, stream); }
			catch (error) { command.reject(error); }
		}
	}

	function sendNoting(command, stream) {
		if (redis.status === 'connect' && (inConnect || (inReadyCheck && command.name === 'info'))) own.add(command);
		if (auth && redis.status === 'connect') {
			const attempt = auth;
			if (!attempt.started && inConnect && command.name === 'auth') {
				attempt.started = true;
				const passwordOnly = !Array.isArray(redis.condition.auth);
				const reply = base.call(this, command, stream);
				reply.then(
					value => settleAuth(attempt, String(value) === 'OK'),
					error => settleAuth(attempt, false, passwordOnly && defaultUserHasNoPassword(error), error)
				);
				return reply;
			}
			const pipeline = stream?.isPipeline ? stream : null;
			const refused = pipeline && attempt.rejected.get(pipeline);
			if (attempt.error || refused || attempt.waiting.size >= MAX_REDIS_QUEUED_COMMANDS) {
				const error = attempt.error || refused || new ConnectionError('redis', 'authentication command queue capacity exceeded');
				if (pipeline && !refused) rejectPipeline(attempt, pipeline, error);
				command.reject(error);
				return command.promise;
			}
			attempt.waiting.set(command, { stream, reject: command.reject });
			if (pipeline) {
				let group = attempt.pipelines.get(pipeline);
				if (!group) { group = new Set(); attempt.pipelines.set(pipeline, group); }
				group.add(command);
			}
			// A deadline may already be running from the offline queue. Withdraw
			// synchronously from this new owner before a successful AUTH can drain it.
			command.reject = function (error) {
				if (pipeline) rejectPipeline(attempt, pipeline, error);
				else {
					releaseWaiter(attempt, command);
					command.reject(error);
				}
			};
			try { startQueuedDeadline(command); } catch (error) { command.reject(error); }
			return command.promise;
		}
		return base.call(this, command, stream);
	}
	// setStatus binds `this.emit` when it queues the status event, so the
	// 'connect' event emitted through this wrapper closes the window before
	// any listener runs. Other events and later emits use `emit` unchanged.
	redis.setStatus = function (status) {
		// With ready checks and client metadata disabled, ioredis can finish
		// startup before AUTH returns. Its offline queue still drains through
		// sendNoting; expose readiness only once the socket has authenticated.
		if (status === 'ready') {
			// A delayed metadata callback can finish after the socket has closed.
			if (this.status !== 'connect' || !this.stream || this.stream.destroyed) {
				keepRetryAttempts(this);
				return;
			}
			if (auth) {
				if (!auth.error && this.stream === auth.socket) auth.ready = true;
				keepRetryAttempts(this);
				return;
			}
		}
		if (auth && (status === 'close' || status === 'end')) {
			const failed = auth;
			auth = null;
			rejectWaiting(failed);
		}
		if (status !== 'connect') return setStatus.apply(this, arguments);
		// ioredis 5 resets the command queue after entering connect, and
		// ioredis 6 resets it before. Both send the handshake after setStatus.
		inConnect = true;
		if (auth) rejectWaiting(auth);
		auth = this.condition?.auth
			? { socket: this.stream, started: false, waiting: new Map(), pipelines: new WeakMap(), rejected: new WeakMap(), ready: false, error: null }
			: null;
		if (this.sendCommand !== sendNoting) {
			base = this.sendCommand;
			this.sendCommand = sendNoting;
		}
		const hadOwn = Object.hasOwn(this, 'emit');
		const emit = this.emit;
		this.emit = function () {
			inConnect = false;
			return emit.apply(this, arguments);
		};
		try { return setStatus.apply(this, arguments); } finally {
			if (hadOwn) this.emit = emit;
			else delete this.emit;
		}
	};
	redis._readyCheck = function () {
		// Covers the loading retry too, which calls back in here on a timer.
		if (this.status !== 'connect') return;
		inReadyCheck = true;
		try { return readyCheck.apply(this, arguments); } finally { inReadyCheck = false; }
	};
	redis.on('ready', () => {
		if (redis.status === 'ready' && !redis.stream?.destroyed && !auth && redis.sendCommand === sendNoting) redis.sendCommand = base;
	});
	return { has(command) { return own.has(command); } };
}

// ioredis fails an entire queue when retries run out. Translate that
// failure once, before command callbacks and pipeline result tuples split.
function redisFailure(redis, error) {
	if (error?.name === 'MaxRetriesPerRequestError') {
		return new ConnectionError('redis', 'connection retries exhausted', withoutCommandData(error));
	}
	if (isNetworkFailure(error?.code)) {
		return new ConnectionError('redis', 'connection failed', withoutCommandData(error));
	}
	if (error?.code === 'ETIMEDOUT') {
		return new TimeoutError('redis', 'connection', redis.options.connectTimeout, withoutCommandData(error));
	}
	if (error?.code || error?.name === 'ReplyError') return error;
	if (error?.message === 'Command timed out') {
		return new TimeoutError('redis', 'command', redis.options.commandTimeout, withoutCommandData(error));
	}
	if (error?.message === 'Connection is closed.' ||
		error?.message === "Stream isn't writeable and enableOfflineQueue options is false") {
		return socketDeadline(redis) ?? new ConnectionError('redis', 'connection closed', withoutCommandData(error));
	}
	return error;
}

function socketDeadline(redis) {
	const cause = redis.stream?.errored;
	if (isSocketDeadline(cause)) {
		return new TimeoutError('redis', 'socket', redis.options.socketTimeout, withoutCommandData(cause));
	}
	if (cause?.code === 'ETIMEDOUT') {
		return new TimeoutError('redis', 'connection', redis.options.connectTimeout, withoutCommandData(cause));
	}
}

function classifyConnectionFailures(redis) {
	const flush = redis.flushQueue;
	if (typeof flush === 'function') redis.flushQueue = function (error, options) {
		return flush.call(this, redisFailure(this, error), options);
	};
	const connect = redis.connect;
	if (typeof connect === 'function') redis.connect = function (callback) {
		const cb = typeof callback === 'function'
			? (error, ...args) => callback(error ? redisFailure(this, error) : error, ...args)
			: undefined;
		const promise = connect.call(this, cb).catch(error => { throw redisFailure(this, error); });
		// Native callback callers may ignore the returned promise.
		if (cb) promise.catch(() => {});
		return promise;
	};
}

/**
 * Lets the commands of one turn leave in one write.
 *
 * ioredis writes each command to the socket by itself, which costs more than
 * everything else about it. Here the first command of a turn is still written
 * at once, so that one alone is never later than before. The socket holds back
 * the others until the turn is over and then writes them together, in order.
 * A command that finds the connection idle does not even start a turn.
 */
function turnWriter() {
	/** @type {any} */
	let socket = null;
	let held = false;
	function end() {
		const written = socket;
		socket = null;
		if (!held) return;
		held = false;
		written.uncork();
	}
	return (/** @type {any} */ redis, /** @type {any} */ pipeline) => {
		if (redis.commandQueue.length === 0) return;
		// A pipeline writes once, after its last command.
		if (pipeline?.isPipeline) {
			if (pipeline[TURN]) return;
			pipeline[TURN] = true;
		}
		if (socket === null) {
			socket = redis.stream;
			process.nextTick(end);
		} else if (!held && socket === redis.stream) {
			held = true;
			socket.cork();
		}
	};
}

// ioredis rejects timed-out commands without removing them from its offline
// queue. Unsent pipelines must be cancelled as a whole: ioredis only writes
// their buffered bytes after every member has passed through sendCommand.
function boundOfflineQueue(redis, keepOfflineQueue) {
	const rejectedPipelines = new WeakMap();
	const send = redis.sendCommand;
	const handshake = typeof send === 'function' && trackHandshake(redis, startQueuedDeadline);
	if (!handshake && (redis.options?.username || redis.options?.password)) {
		redis.disconnect();
		throw new ConnectionError('redis', 'cannot guard authentication on this Redis driver');
	}
	if (typeof send !== 'function') return;
	// One timer per connection, including pipelines. Native per-command timers
	// materially slow large pipelines; their completion hook removes entries
	// from this scheduler without changing command promises or reply ordering.
	// The timer outlives the commands it was set for: it is never later than
	// the next deadline, and expire() moves it to the one that is then the
	// earliest. Without commands it does not hold the process open.
	// The commands themselves form the list. A Map left copies of its table
	// behind, and every answered command in them was copied by the collections
	// of the young generation until a full one came.
	let first = null;
	let last = null;
	const sharedDeadlines = supportsSharedDeadlines();
	const nativeClear = Redis.Command?.prototype?._clearTimers;
	const nativeTimeout = Redis.Command?.prototype?.setTimeout;
	let timer = null;
	let due = Infinity;
	let idle = false;
	function arm(at) {
		if (idle) {
			idle = false;
			timer?.ref?.();
		}
		if (at >= due) return;
		if (timer !== null) clearTimer(timer);
		due = at;
		timer = setTimer(expire, Math.max(0, at - monotonicNow()));
	}
	function retireConnection(error) {
		// A reply timeout cannot free one protocol slot safely. Retire the socket
		// and its whole queue before reconnecting, so rejected writes and WAIT
		// never re-enter ioredis's unanswered-command resend path.
		redis.flushQueue(error);
		const previous = redis.prevCommandQueue;
		if (previous && previous !== redis.commandQueue) {
			let entry;
			while ((entry = previous.shift())) entry.command.reject(error);
			redis.prevCommandQueue = null;
		}
		// A reconnect delay already has a retry scheduled and no live socket
		// to retire. Preserve that native retry and only close live connections.
		if (redis.status !== 'reconnecting' && redis.stream && !redis.stream.destroyed) {
			resetSocket(redis.stream);
			redis.disconnect(true);
		}
	}
	function wasSent(command) {
		for (const queue of [redis.commandQueue, redis.prevCommandQueue]) {
			if (!queue) continue;
			for (let i = 0; i < queue.length; i++) if (queue.peekAt(i).command === command) return true;
		}
		return false;
	}
	// Status events are emitted in order, so this tracks whether the
	// connection that just closed had reached ready. Before ready ioredis
	// writes handshake commands (AUTH, SELECT, the INFO ready check) and any
	// command flagged `loading` (PUBLISH, SUBSCRIBE, MULTI, ...); everything
	// else waits unsent in the offline queue. Rejecting a handshake command
	// makes ioredis treat the handshake as fatal and flush that offline queue,
	// so ioredis's own handshake commands stay with its retry. The other sent
	// commands, user commands named like handshake ones included, are
	// uncertain, and ioredis neither resends them nor keeps them once the next
	// connection starts, so they are rejected here even when unanswered-command
	// resend is enabled; otherwise they never settle.
	const Command = Redis.Command;
	let connectionReady = false;
	redis.on('end', () => {
		if (first !== null || timer === null) return;
		clearTimer(timer);
		timer = null;
		due = Infinity;
	});
	redis.on('ready', () => { connectionReady = redis.status === 'ready' && !redis.stream?.destroyed; });
	redis.on('close', () => {
		clearSocketTimeout(redis);
		const wasReady = connectionReady;
		connectionReady = false;
		const error = socketDeadline(redis) ?? new ConnectionError('redis', 'connection closed before the command reply; execution is uncertain', withoutCommandData(redis.stream?.errored));
		if (!wasReady) {
			const queue = redis.commandQueue;
			for (let i = queue.length - 1; i >= 0; i--) {
				const entry = queue.peekAt(i);
				if (handshake ? handshake.has(entry.command) : Command?.checkFlag('HANDSHAKE_COMMANDS', entry.command.name)) continue;
				queue.remove(i, 1);
				entry.command.reject(error);
			}
			return;
		}
		if (redis.options.autoResendUnfulfilledCommands) return;
		const previous = redis.prevCommandQueue;
		redis.flushQueue(error, { offlineQueue: false });
		if (previous && previous !== redis.commandQueue) {
			let entry;
			while ((entry = previous.shift())) entry.command.reject(error);
		}
		redis.prevCommandQueue = null;
	});
	function expire() {
		timer = null;
		due = Infinity;
		const now = monotonicNow();
		const expired = [];
		for (let command = first; command !== null; command = command[NEXT]) if (command[DEADLINE] <= now) expired.push(command);
		for (const command of expired) {
			// Retiring the connection settles the others with the first one.
			if (command[DEADLINE] === undefined) continue;
			const error = new TimeoutError('redis', 'command', redis.options.commandTimeout);
			if (wasSent(command)) retireConnection(error);
			else command.reject(error);
		}
		let next = Infinity;
		for (let command = first; command !== null; command = command[NEXT]) next = Math.min(next, command[DEADLINE]);
		if (next !== Infinity) arm(next);
	}

	function setDeadline(ms) {
		if (!Number.isFinite(ms)) return nativeTimeout.call(this, ms);
		if (this[DEADLINE] !== undefined) return;
		const deadline = monotonicNow() + ms;
		this[DEADLINE] = deadline;
		this[PREVIOUS] = last;
		this[NEXT] = null;
		if (last === null) first = this;
		else last[NEXT] = this;
		last = this;
		arm(deadline);
	}
	function clearDeadline() {
		if (this[DEADLINE] !== undefined) {
			const previous = this[PREVIOUS], next = this[NEXT];
			this[DEADLINE] = undefined;
			this[PREVIOUS] = this[NEXT] = null;
			if (previous === null) first = next;
			else previous[NEXT] = next;
			if (next === null) last = previous;
			else next[PREVIOUS] = previous;
			if (first === null) {
				idle = true;
				timer?.unref?.();
			}
		}
		nativeClear.call(this);
	}
	function prepareDeadline(command) {
		// A command that brings its own setTimeout keeps it, as the subscriber
		// liveness PING does to opt out of the connection's deadline.
		if (Object.hasOwn(command, 'setTimeout') && command.setTimeout !== setDeadline) return false;
		if (sharedDeadlines && (command._clearTimers === nativeClear || command._clearTimers === clearDeadline)) {
			command.setTimeout = setDeadline;
			command._clearTimers = clearDeadline;
		}
		return true;
	}
	function startQueuedDeadline(command) {
		if (typeof redis.options.commandTimeout !== 'number' || typeof command.setTimeout !== 'function') return;
		prepareDeadline(command);
		command.setTimeout(redis.options.commandTimeout); // determinism-allow: ioredis Command.prototype.setTimeout deadline hook
	}
	const classified = new WeakSet();
	const inTurn = turnWriter();
	function sendTimed(command, stream) {
		// Direct send refusals and native fallback deadlines bypass flushQueue.
		// Leave ordinary ready commands on the allocation-free path.
		if ((!sharedDeadlines || this.status !== 'ready' || !this.stream?.writable) && !classified.has(command)) {
			classified.add(command);
			const reject = command.reject;
			command.reject = error => reject.call(command, redisFailure(redis, error));
		}
		if (this.status === 'ready') inTurn(this, stream);
		if (prepareDeadline(command) && !sharedDeadlines) command.promise.catch(error => {
			if (error?.code === 'OPERATION_TIMEOUT' && wasSent(command)) retireConnection(error);
		});
		return send.call(this, command, stream);
	}
	if (!keepOfflineQueue) redis.on('ready', () => {
		if (redis.status !== 'ready' || redis.stream?.destroyed) return;
		redis.options.enableOfflineQueue = false;
		// Offline admission no longer needs checking after first ready.
		redis.sendCommand = sendTimed;
	});
	function cancelOffline(command, stream, error) {
		const pipeline = stream?.isPipeline ? stream : null;
		if (pipeline) {
			if (rejectedPipelines.has(pipeline)) return;
			rejectedPipelines.set(pipeline, error);
		}
		const queue = redis.offlineQueue;
		for (let i = queue.length - 1; i >= 0; i--) {
			const entry = queue.peekAt(i);
			if (entry.command !== command && (!pipeline || entry.stream !== pipeline)) continue;
			queue.remove(i, 1);
			entry.command.reject(error);
		}
	}
	redis.sendCommand = function (command, stream) {
		if (stream?.isPipeline && rejectedPipelines.has(stream)) {
			command.reject(rejectedPipelines.get(stream));
			return command.promise;
		}
		const reply = sendTimed.call(this, command, stream);
		const queue = this.offlineQueue;
		if (queue?.peekAt(queue.length - 1)?.command !== command) return reply;
		if (queue.length > MAX_REDIS_QUEUED_COMMANDS) {
			cancelOffline(command, stream, new ConnectionError('redis', 'offline command queue capacity exceeded'));
			return reply;
		}
		command.promise.catch(error => cancelOffline(command, stream, error));
		return reply;
	};
}

// A private connection may come from the client's duplicate factory or
// directly from a pinned Cluster node. Never wrap the handshake twice.
const guarded = new WeakSet();

export function guardRedisConnection(redis, keepOfflineQueue) {
	if (guarded.has(redis)) return;
	keepCommandDataOutOfErrors(redis);
	boundOfflineQueue(redis, keepOfflineQueue);
	if (typeof redis.sendCommand === 'function') {
		classifyConnectionFailures(redis);
		resetOnSocketDeadline(redis);
		shareSocketDeadline(redis);
		endOnDisconnectBetweenAttempts(redis);
	}
	guarded.add(redis);
}

// Without a listener ioredis prints its own unindexed "Unhandled error
// event" line, with the connection error unredacted. Once a connection that
// reported an error reaches ready again, log one info line with its downtime.
export function reportRedisErrors(redis) {
	let failedAt = null;
	redis.on('error', (err) => {
		if (failedAt === null) failedAt = monotonicNow();
		// A Cluster that got no slot map only says so, the reason is in here.
		noteConnectionError(redis, err?.lastNodeError ?? err);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_CLIENT, { error: err?.lastNodeError ?? err });
	});
	redis.on('ready', () => {
		if (failedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - failedAt));
		failedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.client',
			event: 'redis.client.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: `The Redis client connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { awayMs }
		});
	});
	redis.on('end', () => { failedAt = null; });
}
