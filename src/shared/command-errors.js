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
	const at = message.length > 0 ? stack.indexOf(message) : -1;
	const swapped = at === -1 ? stack : stack.slice(0, at) + cleaned + stack.slice(at + message.length);
	return redactConnectionUrl(swapped);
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
	return typeof record.name === 'string' ? { name: record.name } : undefined;
}

/**
 * Remove a command's arguments from the error that reports its failure, in
 * place: `command` keeps only its name, and the message and stack lose what
 * the server or the driver repeated.
 *
 * Only for an error nothing else holds yet. A value that is not an object is
 * returned as it is, and so is an error that cannot be written to.
 *
 * @template T
 * @param {T} error
 * @returns {T}
 */
export function stripCommandData(error) {
	if (error === null || typeof error !== 'object') return error;
	const target = /** @type {any} */ (error);
	try {
		if (isCommandRecord(target.command)) target.command = commandName(target.command);
		if (isParserError(target)) target.buffer = PARSER_BYTES;
		const message = target.message;
		if (typeof message === 'string') {
			const cleaned = cleanMessage(message);
			if (cleaned !== message) {
				const stack = target.stack;
				target.message = cleaned;
				if (typeof stack === 'string') target.stack = cleanStack(stack, message, cleaned);
			}
		}
	} catch { /* frozen or hostile: left as produced */ }
	return error;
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
	try { return value.name === 'ParserError' && 'buffer' in value; } catch { return false; }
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
 *
 * A Cluster opens its connections itself: one per node, as it learns of them
 * (`nodes()` lists those it holds, `'+node'` announces each new one), one for
 * its subscriptions, one per shard subscriber, and short-lived duplicates of
 * a node to read the slot map. Each of them is cleaned, and so is every
 * duplicate made from a cleaned connection or Cluster.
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
	const recover = redis.recoverFromFatalError;
	if (typeof recover === 'function') {
		redis.recoverFromFatalError = function (commandError, error, options) {
			stripCommandData(commandError);
			if (error !== commandError) stripCommandData(error);
			return recover.call(this, commandError, error, options);
		};
	}
	const handle = redis?.handleReconnection;
	if (typeof handle === 'function') {
		redis.handleReconnection = function (error, item) {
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
					for (let i = 0; i < queue.length; i++) {
						const command = queue.peekAt(i)?.command;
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
 * Clean the connections a Cluster holds and every one it opens later. The
 * subscriber connections are not among its nodes; they are cleaned when the
 * Cluster picks one for a command, before the command is written.
 *
 * @param {any} cluster
 */
function cleanCluster(cluster) {
	let nodes = [];
	try { nodes = cluster.nodes('all'); } catch { /* no nodes yet */ }
	for (const node of nodes) keepCommandDataOutOfErrors(node);
	if (typeof cluster.on === 'function') {
		cluster.on('+node', (node) => { keepCommandDataOutOfErrors(node); });
	}
	const subscriber = cluster.subscriber;
	if (typeof subscriber?.getInstance === 'function') {
		const getInstance = subscriber.getInstance;
		subscriber.getInstance = function () {
			const connection = getInstance.apply(this, arguments);
			keepCommandDataOutOfErrors(connection);
			return connection;
		};
	}
	const shards = cluster.shardedSubscribers;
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

/**
 * Whether an error, or an error it holds (`cause`, an AggregateError's
 * `errors`, ioredis's `previousErrors` and `lastNodeError`, or any other own
 * property), has something {@link withoutCommandData} removes.
 *
 * @param {any} error
 * @param {Set<object>} visited
 * @param {number} depth
 * @returns {boolean}
 */
function carriesCommandData(error, visited, depth) {
	if (visited.has(error)) return false;
	visited.add(error);
	// Past the bound nothing is verified, so the rest is treated as carrying.
	if (depth > MAX_DEPTH) return true;
	let keys;
	try { keys = Reflect.ownKeys(error); } catch { return true; }
	if (isParserError(error) && error.buffer !== PARSER_BYTES) return true;
	for (const key of keys) {
		// The stack is not read here: producing it is the expensive part of an
		// error, and it repeats the message, which is checked.
		if (key === 'stack') continue;
		let value;
		try { value = error[key]; } catch { continue; }
		if (key === 'command') {
			if (isCommandRecord(value)) return true;
		} else if (key === 'message') {
			if (typeof value === 'string' && cleanMessage(value) !== value) return true;
		} else if (isError(value)) {
			if (carriesCommandData(value, visited, depth + 1)) return true;
		} else if (Array.isArray(value)) {
			for (const item of value) {
				if (isError(item) && carriesCommandData(item, visited, depth + 1)) return true;
			}
		}
	}
	return false;
}

/**
 * @param {any} value - an own property value of an error being copied
 * @param {Map<object, Error>} copies
 * @param {number} depth
 */
function copyNested(value, copies, depth) {
	if (isError(value)) return copyError(value, copies, depth);
	if (Array.isArray(value) && value.some(isError)) {
		return value.map((item) => (isError(item) ? copyError(item, copies, depth) : item));
	}
	return value;
}

/**
 * A real Error of the same class as `error` with the same name, code, stack
 * and own properties, minus the command arguments, with the message and stack
 * cleaned and every nested error copied the same way.
 *
 * @param {any} error
 * @param {Map<object, Error>} copies - one copy per original, so a cycle or a
 *   shared member resolves to the same copy
 * @param {number} depth
 * @returns {Error}
 */
function copyError(error, copies, depth) {
	const known = copies.get(error);
	if (known !== undefined) return known;
	let message;
	try { message = error.message; } catch { message = undefined; }
	const cleaned = typeof message === 'string' ? cleanMessage(message) : undefined;
	const copy = cleaned === undefined ? new Error() : new Error(cleaned);
	copies.set(error, copy);
	if (depth > MAX_DEPTH) {
		// The name is all that is kept of what lies past the bound.
		try { if (typeof error.name === 'string') copy.name = error.name; } catch { /* default name */ }
		return copy;
	}
	try { Object.setPrototypeOf(copy, Object.getPrototypeOf(error)); } catch { /* stays a plain Error */ }
	let stack;
	try { stack = error.stack; } catch { stack = undefined; }
	if (typeof stack === 'string') {
		Object.defineProperty(copy, 'stack', {
			value: typeof message === 'string' ? cleanStack(stack, message, /** @type {string} */ (cleaned)) : redactConnectionUrl(stack),
			writable: true, enumerable: false, configurable: true
		});
	}
	let keys;
	try { keys = Reflect.ownKeys(error); } catch { keys = []; }
	const parserError = isParserError(error);
	for (const key of keys) {
		if (key === 'message' || key === 'stack') continue;
		let enumerable;
		let value;
		try {
			enumerable = Object.getOwnPropertyDescriptor(error, key)?.enumerable === true;
			value = error[key];
		} catch { continue; }
		if (key === 'command' && isCommandRecord(value)) value = commandName(value);
		else if (key === 'buffer' && parserError) value = PARSER_BYTES;
		else value = copyNested(value, copies, depth + 1);
		try { Object.defineProperty(copy, key, { value, writable: true, enumerable, configurable: true }); } catch { /* one property less */ }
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
 * @returns {T}
 */
export function withoutCommandData(error) {
	if (!isError(error)) return error;
	try {
		if (!carriesCommandData(error, new Set(), 0)) return error;
		return /** @type {any} */ (copyError(error, new Map(), 0));
	} catch {
		// Unreadable beyond repair: the name and nothing else.
		const summary = new Error('error could not be inspected');
		try { if (typeof (/** @type {any} */ (error)).name === 'string') summary.name = (/** @type {any} */ (error)).name; } catch { /* default name */ }
		return /** @type {any} */ (summary);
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
