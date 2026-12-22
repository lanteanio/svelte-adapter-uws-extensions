/**
 * Keeping what a Redis command carried out of the error that reports its
 * failure.
 *
 * ioredis attaches `command = { name, args }` to the error of a refused or
 * aborted command. The arguments are whatever was sent: the key, the payload,
 * a session token, a Lua script, and for a refused AUTH the password. ioredis
 * rejects every command queued behind that AUTH with the same error object,
 * so the password rides on errors of calls that never mentioned it. Redis
 * itself repeats arguments in one reply: a command the server does not know
 * is answered with its first arguments in the message.
 *
 * An error is an ordinary value to application code: `console.error` prints
 * its own properties and its `cause`, and structured loggers serialize both.
 * So an error that leaves this package toward the application carries the
 * command's name and never its arguments, and its message is cut where the
 * server or the driver repeated them.
 *
 * Two forms, for the two places the cut happens:
 *
 * - {@link stripCommandData} changes the error in place. It is for the moment
 *   a connection this package created produces the error, before anything
 *   else holds a reference to it.
 * - {@link withoutCommandData} leaves the error alone and returns a copy when
 *   there is something to remove. It is for an error of unknown origin on its
 *   way to a callback, a rejection or a `cause`: another holder may still read
 *   the original, and a client built by the application is not this package's
 *   to change.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/command-errors
 */

import { types as utilTypes } from 'node:util';
import { redactConnectionUrl } from './sensitive.js';
import { ANSWERED_WITH_ERROR, lostWriteReply } from './script-write.js';

// ioredis reports a reply that matches no queued command as "Command queue
// state error. ... Last reply: <the reply>" (or "Last error: <its text>"),
// and the reply is whatever the server sent: after a slot migration the
// server-initiated sunsubscribe naming a shard channel, a late pub/sub message
// with its channel and payload, or any command's data. Only a pub/sub reply
// kind, or an error's capitalized code, is kept.
const UNMATCHED_REPLY = /^(Command queue state error\. If you can reproduce this, please report it\. Last (reply|error): )([\s\S]*)$/;
const PUSH_REPLY_KINDS = new Set(['message', 'pmessage', 'smessage', 'subscribe', 'psubscribe', 'ssubscribe', 'unsubscribe', 'punsubscribe', 'sunsubscribe', 'pong']);
// A command the server does not know is answered with "ERR unknown command
// '<name>', with args beginning with: '<arg>' ..." (backticks before Redis 7),
// the one Redis and Valkey reply that repeats a command's arguments (keys,
// channels, and the password when the unknown command is AUTH). They are cut.
const UNKNOWN_COMMAND_ARGS = /^((?:ERR )?unknown command ['`][^'`]*['`], with args beginning with: )[\s\S]*$/;

/**
 * Cut the parts of a backend error message that repeat what was sent or
 * received.
 *
 * @param {string} message
 * @returns {string}
 */
export function cutEchoedData(message) {
	const unmatched = UNMATCHED_REPLY.exec(message);
	if (unmatched) {
		const [, head, which, rest] = unmatched;
		const kind = which === 'reply' ? /^[a-z]+/.exec(rest)?.[0] : /^[A-Z]+\b/.exec(rest)?.[0];
		if (kind === undefined || (which === 'reply' && !PUSH_REPLY_KINDS.has(kind))) return head + '<redacted>';
		return rest.length > kind.length ? head + kind + ' <redacted>' : head + kind;
	}
	return message.replace(UNKNOWN_COMMAND_ARGS, '$1<redacted>');
}

/** A message with echoed command data cut and connection URL passwords masked. */
function cleanMessage(message) {
	return redactConnectionUrl(cutEchoedData(message));
}

/**
 * The stack an error should show once its message became `cleaned`. The stack
 * repeats the message in its first line, so the same text is replaced there
 * and the URL masking covers the rest.
 *
 * @param {string} stack
 * @param {string} message
 * @param {string} cleaned
 */
function cleanStack(stack, message, cleaned) {
	const prefix = /^[^:\r\n]+: /.exec(stack)?.[0] ?? '';
	const header = stack.slice(prefix.length);
	if (header === message || header.startsWith(message + '\n')) {
		return redactConnectionUrl(prefix + cleaned + header.slice(message.length));
	}
	// The driver can replace its message after V8 materializes its stack.
	// Redis arguments may span lines and resemble frames, so discard the
	// stale echo together with its entire unknown continuation.
	if (UNKNOWN_COMMAND_ARGS.test(header) || UNMATCHED_REPLY.test(header)) {
		return redactConnectionUrl(prefix + cleaned);
	}
	return redactConnectionUrl(stack);
}

/**
 * ioredis's record of the command an error answers. Anything else under the
 * name `command` (a string an application put there) is not this module's.
 *
 * @param {unknown} value
 */
function isCommandRecord(value) {
	return value !== null && typeof value === 'object' && 'args' in value;
}

/** @param {any} record */
function commandName(record) {
	const name = Object.getOwnPropertyDescriptor(record, 'name')?.value;
	return typeof name === 'string' ? { name } : undefined;
}

/**
 * Remove a command's arguments from the error that reports its failure, in
 * place: `command` keeps only its name, and the message and stack lose what
 * the server or the driver repeated.
 *
 * Only for an error nothing else holds yet. A value that is not an object is
 * returned as it is. An immutable error is replaced with the cleaned copy.
 *
 * @template T
 * @param {T} error
 * @returns {T}
 */
export function stripCommandData(error) {
	if (error === null || typeof error !== 'object') return error;
	const safe = withoutCommandData(error);
	if (safe === error) return error;
	const dom = readDomException(error);
	if (dom && dom.message !== readDomException(safe)?.message) return safe;
	try {
		// The driver keeps references to this error. Replace its own report
		// before it rejects the other commands queued behind the first one.
		for (const key of Reflect.ownKeys(error)) {
			if (!Object.hasOwn(safe, key) && !Reflect.deleteProperty(error, key)) return safe;
		}
		Object.defineProperties(error, Object.getOwnPropertyDescriptors(safe));
		return error;
	} catch { return safe; }
}

/** What a parser error's `buffer` reads once the reply bytes are removed. */
const PARSER_BYTES = '<redacted>';

/**
 * Marks a connection or Cluster whose errors are already cleaned. A symbol of
 * the global registry, so a second copy of this module sees the mark as well.
 */
const CLEANED = Symbol.for('svti.redis.commandDataOutOfErrors');

/**
 * Whether `value` is a reply parser's error: ioredis fails every queued command
 * with it when the stream stops parsing, and its `buffer` holds the raw bytes
 * of the chunk being read, which can be any reply's data.
 *
 * @param {any} value
 */
function isParserError(value) {
	if (!Object.hasOwn(value, 'buffer')) return false;
	for (let current = value; current !== null; current = Object.getPrototypeOf(current)) {
		const name = Object.getOwnPropertyDescriptor(current, 'name');
		if (name?.value === 'ParserError' || Object.getOwnPropertyDescriptor(current, 'constructor')?.value?.name === 'ParserError') return true;
	}
	return false;
}

const CONNECTION_ERROR_EVENTS = new Set(['error']);
const CLUSTER_ERROR_EVENTS = new Set(['error', 'nodeError', 'node error']);

/**
 * Clean errors emitted directly by an EventEmitter before any listener or
 * ioredis's unhandled-error fallback sees them (such as `Command queue state
 * error` emitted from DataHandler, or Cluster `nodeError` events).
 *
 * @param {any} emitter
 * @param {Set<string>} events
 */
function cleanEmittedErrors(emitter, events) {
	const emit = emitter.emit;
	if (typeof emit === 'function') {
		emitter.emit = function (event, error) {
			if (events.has(event) && arguments.length > 1) {
				const safe = withoutCommandData(error);
				if (safe !== error) {
					const args = Array.from(arguments);
					args[1] = safe;
					return emit.apply(this, args);
				}
			}
			return emit.apply(this, arguments);
		};
	}
	const silentEmit = emitter.silentEmit;
	if (typeof silentEmit === 'function') {
		emitter.silentEmit = function (event, error) {
			if (events.has(event) && arguments.length > 1) {
				const safe = withoutCommandData(error);
				if (safe !== error) {
					const args = Array.from(arguments);
					args[1] = safe;
					return silentEmit.apply(this, args);
				}
			}
			return silentEmit.apply(this, arguments);
		};
	}
}

/**
 * Make a connection, or a Cluster with every connection it opens, clean its
 * command errors as it produces them. Applied by `createRedisClient` to the
 * connections it makes, and by every store to the client it is given, so a
 * client the application built gets the same cut; once per connection.
 *
 * ioredis builds an error from a command in these places, and each is met
 * before anything else holds the error, so it is changed in place and a
 * command that succeeds pays nothing:
 *
 * - A reply error is decorated with the command it answers and then passed to
 *   `handleReconnection`, before the command's promise, the `reconnectOnError`
 *   option or an 'error' listener sees it. A refused AUTH is such a reply,
 *   which keeps the password out of every command ioredis then rejects with
 *   that error.
 * - When a connection closes, ioredis aborts a pipelined command or an EXEC it
 *   could only complete in part, with an error built from that command. It
 *   announces the close through `setStatus` first, so the commands still
 *   queued at that moment are made to clean what they are rejected with.
 * - When the reply stream cannot be parsed, ioredis fails every queued command
 *   through `recoverFromFatalError` with the parser's error, whose `buffer`
 *   holds raw reply bytes. The bytes are removed before the queue is failed.
 * - When a reply matches no queued command, ioredis builds a `Command queue
 *   state error` and emits it directly on `'error'`. Wrapping `emit` (and
 *   `silentEmit`) gives listeners and fallbacks a clean copy because callers
 *   can also emit errors that they still hold.
 *
 * A Cluster opens its connections itself: one per node, as it learns of them
 * (`nodes()` lists those it holds, `'+node'` announces each new one), one for
 * its subscriptions, one per shard subscriber (cleaned as each entry is
 * registered in `shardedSubscribers`, before `start()`), and short-lived
 * duplicates of a node to read the slot map. Each of them is cleaned, and so
 * is every duplicate made from a cleaned connection or Cluster.
 *
 * Does nothing for a seam ioredis no longer has, or for an object that cannot
 * be marked; the boundaries that use {@link withoutCommandData} still apply.
 *
 * @param {any} redis - an ioredis connection or Cluster
 */
export function keepCommandDataOutOfErrors(redis) {
	if (redis === null || typeof redis !== 'object') return;
	try {
		if (redis[CLEANED] === true) return;
		Object.defineProperty(redis, CLEANED, { value: true });
	} catch { return; }
	cleanDuplicates(redis);
	if (typeof redis.nodes === 'function') {
		cleanCluster(redis);
		return;
	}
	cleanEmittedErrors(redis, CONNECTION_ERROR_EVENTS);
	const recover = redis.recoverFromFatalError;
	if (typeof recover === 'function') {
		redis.recoverFromFatalError = function (commandError, error, options) {
			const safe = stripCommandData(commandError);
			return recover.call(this, safe, error === commandError ? safe : stripCommandData(error), options);
		};
	}
	const handle = redis?.handleReconnection;
	if (typeof handle === 'function') {
		redis.handleReconnection = function (error, item) {
			// The command may go out again instead of failing with this reply.
			item?.command?.[ANSWERED_WITH_ERROR]?.();
			return handle.call(this, stripCommandData(error), item);
		};
	}
	const setStatus = redis?.setStatus;
	if (typeof setStatus === 'function') {
		// A command can outlive many reconnects in a queue; it is wrapped once.
		const cleaning = new WeakSet();
		redis.setStatus = function (status) {
			if (status === 'close') {
				for (const queue of [this.commandQueue, this.offlineQueue]) {
					if (typeof queue?.peekAt !== 'function') continue;
					for (let i = queue.length - 1; i >= 0; i--) {
						const command = queue.peekAt(i)?.command;
						// Retire unanswered writes before a reconnect can strand or
						// resend them. Keep pipeline slots for unrelated commands.
						// Non-retrying Cluster nodes flush their queue here. Let the
						// Cluster refresh its slots and block any resend in ScriptWrite.
						if (queue === this.commandQueue && command?.[ANSWERED_WITH_ERROR] && this.options.retryStrategy) {
							if (command.pipelineIndex === undefined) queue.remove(i, 1);
							command.reject(lostWriteReply());
							continue;
						}
						if (typeof command?.reject !== 'function' || cleaning.has(command)) continue;
						cleaning.add(command);
						const reject = command.reject;
						command.reject = (error) => reject.call(command, stripCommandData(error));
					}
				}
			}
			return setStatus.apply(this, arguments);
		};
	}
}

/**
 * Clean every connection a duplicate of `redis` opens, connection or Cluster.
 *
 * @param {any} redis
 */
function cleanDuplicates(redis) {
	const duplicate = redis.duplicate;
	if (typeof duplicate !== 'function') return;
	redis.duplicate = function () {
		const copy = duplicate.apply(this, arguments);
		keepCommandDataOutOfErrors(copy);
		return copy;
	};
}

/**
 * When a command is answered with ASK, the Cluster calls `asking()` on the
 * node it is sent to next and drops the promise. A connection that closes
 * before that reply would end the process with an unhandled rejection. The
 * repeated command still reports the failure to its caller.
 *
 * @param {any} node
 */
function settleAsking(node) {
	const asking = node?.asking;
	if (typeof asking !== 'function') return;
	node.asking = function () {
		const reply = asking.apply(this, arguments);
		reply?.catch?.(() => {});
		return reply;
	};
}

/**
 * Clean the connections a Cluster holds and every one it opens later. The
 * subscriber connections are not among its nodes; they are cleaned as soon
 * as they are selected or registered, as well as when picked for a command.
 *
 * @param {any} cluster
 */
function cleanCluster(cluster) {
	cleanEmittedErrors(cluster, CLUSTER_ERROR_EVENTS);
	let nodes = [];
	try { nodes = cluster.nodes('all'); } catch { /* no nodes yet */ }
	const adopt = (node) => {
		keepCommandDataOutOfErrors(node);
		settleAsking(node);
	};
	for (const node of nodes) adopt(node);
	if (typeof cluster.on === 'function') cluster.on('+node', adopt);
	const subscriber = cluster.subscriber;
	if (typeof subscriber?.getInstance === 'function') {
		keepCommandDataOutOfErrors(subscriber.getInstance());
		const getInstance = subscriber.getInstance;
		subscriber.getInstance = function () {
			const connection = getInstance.apply(this, arguments);
			keepCommandDataOutOfErrors(connection);
			return connection;
		};
	}
	if (typeof subscriber?.selectSubscriber === 'function') {
		const selectSubscriber = subscriber.selectSubscriber;
		subscriber.selectSubscriber = function () {
			const result = selectSubscriber.apply(this, arguments);
			if (typeof this.getInstance === 'function') keepCommandDataOutOfErrors(this.getInstance());
			return result;
		};
	}
	const shards = cluster.shardedSubscribers;
	const shardMap = shards?.shardedSubscribers;
	if (shardMap instanceof Map) {
		for (const shard of shardMap.values()) {
			if (typeof shard?.getInstance === 'function') keepCommandDataOutOfErrors(shard.getInstance());
		}
		const set = shardMap.set;
		shardMap.set = function (key, shard) {
			if (typeof shard?.getInstance === 'function') keepCommandDataOutOfErrors(shard.getInstance());
			return set.call(this, key, shard);
		};
	}
	if (typeof shards?.getResponsibleSubscriber === 'function') {
		const responsible = shards.getResponsibleSubscriber;
		shards.getResponsibleSubscriber = function () {
			const shard = responsible.apply(this, arguments);
			if (typeof shard?.getInstance === 'function') keepCommandDataOutOfErrors(shard.getInstance());
			return shard;
		};
	}
}

/**
 * Clean the errors of the connections of a client handed to a store: the
 * wrapper's `redis`, connection or Cluster. Every store calls it with the
 * client it is given.
 *
 * @param {any} client - a client wrapper (`{ redis, duplicate, ... }`)
 */
export function keepClientCommandDataOutOfErrors(client) {
	try { keepCommandDataOutOfErrors(client?.redis); } catch { /* a client the store refuses itself */ }
}

/** How deep a chain of nested errors is followed before the rest is summarized. */
const MAX_DEPTH = 8;

/** @param {unknown} value */
function isError(value) {
	// A revoked proxy throws from `instanceof`; it is then not treated as one.
	try { return value instanceof Error || utilTypes.isNativeError(value); } catch { return false; }
}

// Application-provided error details can be cyclic, very wide or sparse.
const MAX_FIELDS = 512;
const OMITTED = '<redacted>';
const nativeStackGetter = Object.getOwnPropertyDescriptor(new Error(), 'stack')?.get;
const domMessageGetter = typeof DOMException === 'function'
	? Object.getOwnPropertyDescriptor(DOMException.prototype, 'message')?.get
	: undefined;
const domNameGetter = typeof DOMException === 'function'
	? Object.getOwnPropertyDescriptor(DOMException.prototype, 'name')?.get
	: undefined;

/** Read a branded DOMException's internal message and name without calling custom accessors. */
function readDomException(value) {
	if (!domMessageGetter || !domNameGetter) return null;
	try {
		if (!(value instanceof DOMException)) return null;
		return { message: domMessageGetter.call(value), name: domNameGetter.call(value) };
	} catch { return null; }
}

/** Whether any prototype strictly below `stop` defines an accessor for `name`, `message` or `code`. */
function hasBrandedErrorAccessor(prototype, stop) {
	for (let current = prototype; current && current !== stop; current = Object.getPrototypeOf(current)) {
		for (const key of ['name', 'message', 'code']) {
			const desc = Object.getOwnPropertyDescriptor(current, key);
			if (desc && typeof desc.get === 'function') return true;
		}
	}
	return false;
}

/** Build an Error copy that keeps its class unless prototype getters require private internals. */
function createErrorCopy(prototype, dom, cleaned) {
	if (dom) {
		const copy = new DOMException(cleaned, dom.name);
		if (prototype && prototype !== DOMException.prototype && !hasBrandedErrorAccessor(prototype, DOMException.prototype)) {
			try { Object.setPrototypeOf(copy, prototype); } catch { /* keep DOMException.prototype */ }
		}
		return copy;
	}
	const copy = Object.setPrototypeOf(new Error(), prototype);
	if (hasBrandedErrorAccessor(prototype, Error.prototype)) {
		try {
			void copy.name;
			void copy.message;
			void copy.code;
		} catch {
			return new Error(cleaned);
		}
	}
	return copy;
}

/** Read data fields and V8's native stack without calling custom accessors. */
function readField(value, key, descriptor) {
	if ('value' in descriptor) return { value: descriptor.value };
	if (key === 'stack' && descriptor.get && descriptor.get === nativeStackGetter) {
		return { value: descriptor.get.call(value) };
	}
	return null;
}

/**
 * Copy the bounded tree of errors, arrays and ordinary detail objects. A
 * single map keeps shared references and cycles, and a single property
 * budget bounds the number of fields inspected and projected across the report.
 * Enumerating own keys first can allocate proportional to the width of one object.
 * Uninspected containers are summarized rather than returned by reference.
 *
 * @param {any} value
 * @param {{ copies: Map<object, any>, remaining: number, changed: boolean, unreadable?: string }} state
 * @param {number} depth
 * @returns {any}
 */
function cleanValue(value, state, depth) {
	if (value === null || typeof value !== 'object') return value;
	if (state.copies.has(value)) return state.copies.get(value);
	const error = isError(value);
	const array = Array.isArray(value);
	const prototype = Object.getPrototypeOf(value);
	if (!error && !array && prototype !== null && prototype !== Object.prototype) {
		// Map, Set and class instances can carry errors in internal slots or
		// custom inspection hooks. Without a verified projection, omit them.
		state.changed = true;
		return OMITTED;
	}
	if (depth > MAX_DEPTH || state.remaining <= 0 || (array && value.length > MAX_FIELDS)) {
		state.changed = true;
		return error ? new Error('error details omitted') : OMITTED;
	}
	const keys = Reflect.ownKeys(value);
	if (keys.length > state.remaining) {
		state.changed = true;
		return error ? new Error('error details omitted') : OMITTED;
	}
	state.remaining -= keys.length;
	const dom = error ? readDomException(value) : null;
	const messageField = error && Object.getOwnPropertyDescriptor(value, 'message');
	const message = messageField && 'value' in messageField && typeof messageField.value === 'string'
		? messageField.value
		: (dom ? dom.message : '');
	const cleaned = error ? cleanMessage(message) : '';
	if (dom && cleaned !== dom.message) state.changed = true;
	const copy = error ? createErrorCopy(prototype, dom, cleaned) : array ? [] : Object.create(prototype);
	state.copies.set(value, copy);
	const parser = error && isParserError(value);
	for (const key of keys) {
		const descriptor = Object.getOwnPropertyDescriptor(value, key);
		if (!descriptor) continue;
		const field = readField(value, key, descriptor);
		if (field === null) {
			// The coordinator already tried this optional count and it threw.
			// It has no exposed value; keep the original safe error's identity.
			if (!(depth === 0 && key === state.unreadable && !descriptor.enumerable)) state.changed = true;
			continue;
		}
		const current = field.value;
		let next;
		if (key === 'command' && isCommandRecord(current)) {
			next = commandName(current);
			state.changed = true;
		} else if (error && key === 'buffer' && parser) {
			next = PARSER_BYTES;
			if (next !== current) state.changed = true;
		} else if (error && key === 'message' && typeof current === 'string') {
			next = cleaned;
			if (next !== current) state.changed = true;
		} else if (error && key === 'stack' && typeof current === 'string') {
			next = cleanStack(current, message, cleaned);
			if (next !== current) state.changed = true;
		} else {
			next = cleanValue(current, state, depth + 1);
		}
		if (array && key === 'length') copy.length = next;
		else Object.defineProperty(copy, key, { value: next, enumerable: descriptor.enumerable, writable: true, configurable: true });
	}
	return copy;
}

/**
 * The error to hand to application code: `error` itself when neither it nor
 * an error it holds carries command arguments or echoed data, otherwise a copy
 * without them. The copy is a real Error of the same class with the same
 * name, code, message (cleaned), stack and own properties; `command` keeps
 * its name. The original is never changed.
 *
 * A value that is not an Error is returned as it is.
 *
 * @template T
 * @param {T} error
 * @param {string} [unreadable] - verified unreadable non-enumerable own accessor
 * @returns {T}
 */
export function withoutCommandData(error, unreadable) {
	if (!isError(error)) return error;
	try {
		const state = { copies: new Map(), remaining: MAX_FIELDS, changed: false, unreadable };
		const copy = cleanValue(error, state, 0);
		return state.changed ? copy : error;
	} catch {
		return /** @type {any} */ (new Error('error could not be inspected'));
	}
}

/**
 * A rejection handler: rethrow what {@link withoutCommandData} returns.
 *
 * @param {unknown} error
 * @returns {never}
 */
export function rethrowWithoutCommandData(error) {
	throw withoutCommandData(error);
}

/**
 * Hand an error to the application's `onError`. A callback that throws or
 * rejects must not reach the caller or end the process.
 * @param {{ onError?: (error: unknown) => unknown }} options
 * @param {unknown} error
 */
export async function reportCommandError(options, error) {
	try {
		await options.onError?.(withoutCommandData(error));
	} catch { /* the application's own failure */ }
}
