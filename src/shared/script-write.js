/**
 * Whether a failed script call can have changed the server.
 *
 * ioredis may retry a command (a Cluster redirect or failover, `reconnectOnError`
 * answering 2) and reports the last failure only, often with one error shared
 * by commands that were sent and commands that were not. So the error cannot
 * answer the question. A {@link ScriptWrite} follows its own commands instead:
 * it allows another attempt only after an error reply to the last one.
 * A call that was never written, or whose every attempt was answered with an
 * error, did nothing. Other commands are not touched.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/script-write
 */

import { evalCachedName } from './eval-cached.js';
import { ConnectionError } from './errors.js';

export const REDIS_LIFECYCLE = Symbol.for('svti.redis.lifecycle');

export function writesClosed(redis) {
	const shutdown = redis[REDIS_LIFECYCLE];
	return redis.status === 'end' || redis.status === 'disconnecting' ||
		(shutdown !== undefined && shutdown.epoch === redis.connectionEpoch);
}

/**
 * Method a followed command carries for the connection to call on an error
 * reply (see command-errors.js). In the global registry, because a second copy
 * of this package may be the one watching the connection.
 */
export const ANSWERED_WITH_ERROR = Symbol.for('svti.redis.answeredWithError');

/** Marks a command function of a Redis double that takes a ScriptWrite. */
export const FOLLOWS_WRITES = Symbol.for('svti.redis.followsWrites');

const NOTHING_TO_DO = '*1\r\n$4\r\nPING\r\n';

// Use a distinct error. Cluster treats ioredis's generic connection closed
// message as permission to try the command on another node.
export function lostWriteReply() {
	return new ConnectionError('redis', 'connection closed before the write reply');
}

const REFUSAL = /^(?:OOM|READONLY|NOPERM|NOAUTH|LOADING|MISCONF|NOREPLICAS|BUSY|CLUSTERDOWN|TRYAGAIN|MOVED|ASK|WRONGTYPE|CROSSSLOT)\b|^ERR (?:ACL failure in script|The user executing the script can't run this command)\b/;

/**
 * Whether `error` is the server's error reply to a script. ioredis names the
 * command an error answers, and fails other queued commands with a refused
 * AUTH; clients that keep no name are judged by the reply code.
 */
function answersScript(error) {
	if (error?.name !== 'ReplyError') return false;
	const name = error.command?.name;
	return name === undefined ? REFUSAL.test(error.message) : name === 'eval' || name === 'evalsha';
}

export class ScriptWrite {
	// The latest attempt went out and no error reply to it was seen.
	#open = false;
	#withdrawn = false;

	sent() {
		this.#open = true;
	}

	refused() {
		// A refused placeholder cannot answer the original write.
		if (!this.#withdrawn) this.#open = false;
	}

	/**
	 * Follow an ioredis command this package created.
	 *
	 * The functions have names of their own. V8 puts one that is written on the
	 * right side of an assignment to a property among the old objects at once,
	 * where it keeps the command and its payload until a full collection.
	 */
	follow(command) {
		const write = this;
		const toWritable = command.toWritable;
		function writable() {
			// ioredis leaves a command that timed out offline in its queue and
			// sends it after the reconnect. The caller was already told that
			// nothing was stored, so only keep the reply order intact.
			if (write.#withdrawn) return NOTHING_TO_DO;
			// A retained pipeline or Cluster failover needs a reply slot.
			// Reject immediately and permanently retire the script before
			// giving the driver bytes for that slot.
			if (write.#open) {
				write.#withdrawn = true;
				this.reject(lostWriteReply());
				return NOTHING_TO_DO;
			}
			const encoded = toWritable.apply(this, arguments);
			write.sent();
			return encoded;
		}
		const refused = () => write.refused();
		command.toWritable = writable;
		command[ANSWERED_WITH_ERROR] = refused;
	}

	/**
	 * Judge the failure of the call. True only when no attempt can have run,
	 * and then none will run later either.
	 *
	 * Only for a script whose write is its last command that can fail.
	 *
	 * @param {any} error
	 */
	failedUnapplied(error) {
		if (answersScript(error)) this.refused();
		this.#withdrawn = true;
		return !this.#open;
	}
}

/**
 * Make the commands of a script this package defined accept a ScriptWrite
 * behind their arguments. ioredis builds every command of a script from this
 * class, whether it goes out alone, in a pipeline or again after NOSCRIPT.
 */
function followScript(script) {
	const Command = script?.Command;
	if (typeof Command !== 'function' || typeof Command.prototype?.toWritable !== 'function') return false;
	script.Command = class extends Command {
		constructor(name, args, options, callback) {
			const write = args?.[args.length - 1];
			if (!(write instanceof ScriptWrite)) {
				super(name, args, options, callback);
				return;
			}
			super(name, args.slice(0, -1), options, callback);
			write.follow(this);
		}
	};
	return true;
}

/** @type {WeakMap<any, Map<string, boolean>>} client -> command name -> whether it takes a ScriptWrite */
const followed = new WeakMap();

function takesWrites(redis, name) {
	let names = followed.get(redis);
	if (!names) followed.set(redis, names = new Map());
	let takes = names.get(name);
	if (takes === undefined) {
		takes = redis[name]?.[FOLLOWS_WRITES] === true || followScript(redis.scriptsSet?.[name]);
		names.set(name, takes);
	}
	return takes;
}

/**
 * `evalCached` for a script whose failure has to be judged afterwards.
 *
 * @param {any} redis an ioredis Redis or Cluster instance (or the test double)
 * @param {ScriptWrite} write a new one for each call
 * @param {string} script the Lua source
 * @param {number} numKeys number of KEYS arguments
 * @param {...any} args the KEYS then ARGV values
 * @returns {Promise<any>} the script's reply
 */
export function evalWrite(redis, write, script, numKeys, ...args) {
	// QUIT can resolve before the driver observes the socket close. Reject
	// before toWritable marks a command as sent on the retiring connection.
	if (writesClosed(redis)) {
		return Promise.reject(new ConnectionError('redis', 'connection closed'));
	}
	const name = evalCachedName(redis, script);
	if (takesWrites(redis, name)) return redis[name](numKeys, ...args, write);
	// Nothing is known about this client, so a lost reply is possible.
	write.sent();
	return redis[name](numKeys, ...args);
}

/**
 * Follow the command just added to an ioredis pipeline.
 *
 * @param {any} pipeline
 * @param {ScriptWrite} write
 */
export function followQueued(pipeline, write) {
	const queue = pipeline._queue;
	const command = Array.isArray(queue) ? queue[queue.length - 1] : undefined;
	if (typeof command?.toWritable === 'function') write.follow(command);
	else write.sent();
}
