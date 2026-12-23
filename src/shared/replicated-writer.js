/**
 * Writes confirmed with WAIT, for the Redis stores that offer
 * `durability: 'replicated'`: the replay buffers (sorted-set and stream) and
 * the aggregate generation store.
 *
 * WAIT counts only the writes made before it on the connection it runs on,
 * and on a Redis Cluster a keyless WAIT goes to whichever node the client
 * picks. So a write and the WAIT that confirms it go out in ONE pipeline on
 * the store's own connection: the pipeline carries the write's keys, the
 * client sends all of it to the master of those keys over one connection, and
 * the WAIT at its end counts exactly the writes in front of it. A WAIT that
 * waits on a lagging replica holds up only this connection, never the client
 * the rest of the store shares.
 *
 * The writes of one turn share a pipeline, and writes that arrive while it is
 * out join the next one for the same node, so a burst pays one WAIT per node
 * per round trip instead of one per write; nothing waits for a window to fill.
 *
 * @module svelte-adapter-uws-extensions/shared/replicated-writer
 */
import { createHash } from 'node:crypto';
import { isCluster, keySlot } from './cluster.js';
import { setTimer, microtask } from './runtime.js';
import { MAX_REDIS_PIPELINE_COMMANDS, MAX_REDIS_QUEUED_COMMANDS } from './caps.js';
import { ConnectionError, operationError } from './errors.js';
import { admittedBreaker, guardBreaker } from './breaker-admission.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from './diagnostic.js';
import { keepClientCommandDataOutOfErrors, keepCommandDataOutOfErrors, withoutCommandData } from './command-errors.js';
import { ReplicationTimeoutError } from './replay-helpers.js';
import { closeConnection } from './redis-subscriber.js';
import { resetOnSocketDeadline, resetSocket, tlsConnector } from './redis-reset.js';
import { followQueued, writesClosed } from './script-write.js';
import { watchWriterShutdown } from './redis-write-lifecycle.js';

/** A redirect or a transient Cluster state: the script did not run. */
const REDIRECT = /^(MOVED|ASK|TRYAGAIN|CLUSTERDOWN)\b/;

/** Sends of one write through redirects, as many as the Cluster client allows by default. */
const DEFAULT_MAX_REDIRECTIONS = 16;

/** Pause before resending a write whose slot is still moving. */
const MOVING_SLOT_RETRY_MS = 100;

/** How much longer than the WAIT timeout the own connection waits for a reply. */
const WAIT_DEADLINE_MARGIN_MS = 5000;

/** Writes in one pipeline; the WAIT behind them takes the last place. */
const MAX_WRITES_PER_PIPELINE = MAX_REDIS_PIPELINE_COMMANDS - 1;

// One owner may retain two full batches. The store-wide budget remains in
// force while requests are in a pipeline, waiting to send, or redirected.
const MAX_ASK_CONNECTIONS = 32;
const ignoreClosedError = () => {};
const MAX_WRITES_PER_OWNER = 2 * MAX_WRITES_PER_PIPELINE;
const MAX_RETAINED_BYTES = 8 * 1024 * 1024;
export const REPLICATION_CAPACITY = 'REDIS_REPLICATION_CAPACITY';

function capacityError() {
	return operationError(REPLICATION_CAPACITY, 'redis: replicated write capacity exceeded', RangeError);
}

/** @param {Array<string | number>} parts */
function argumentBytes(parts) {
	let bytes = 0;
	for (const part of parts) bytes += typeof part === 'string' ? Buffer.byteLength(part) : 8;
	return bytes;
}

/** The refusal ioredis gives, before writing anything, for a pipeline split across nodes. */
const SPLIT_PIPELINE = 'All keys in the pipeline should belong to the same slots allocation group';

/** @type {Map<string, string>} script -> SHA1 digest */
const digests = new Map();

/** @param {string} script */
function digest(script) {
	let sha = digests.get(script);
	if (sha === undefined) {
		sha = createHash('sha1').update(script).digest('hex');
		digests.set(script, sha);
	}
	return sha;
}

/** The default report of a connection error: the Redis client's own. */
function reportClientError(error) {
	emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_CLIENT, { error });
}

/** @param {any} err */
function messageOf(err) {
	return err && typeof err.message === 'string' ? err.message : '';
}

/** @param {any} err */
function commandDeadline(err) {
	return err?.message === 'Command timed out' || (err?.code === 'OPERATION_TIMEOUT' && err.service === 'redis');
}

/**
 * @typedef {Object} ReplicatedOutcome
 * @property {any} reply - The script's reply.
 * @property {number} ack - The replica count the WAIT behind the write answered.
 * @property {any} waitError - The WAIT's failure, or null.
 * @property {boolean} wrote - Whether the script wrote, so the WAIT covers it.
 */

/**
 * @typedef {Object} PendingWrite
 * @property {{ retained: number } | null} owner - Current owner's admission, also held in flight.
 * @property {string} script
 * @property {string[]} keys
 * @property {number} slot - Cluster slot of the prefixed keys.
 * @property {Array<string | number>} args
 * @property {boolean} body - Send the script text (EVAL) rather than its digest.
 * @property {number} attempts - Sends that came back redirected.
 * @property {boolean} [cancelled] - The connection closed during this write.
 * @property {import('./script-write.js').ScriptWrite | undefined} follow
 * @property {string | null} ask - The node an ASK redirect named, for the next send.
 * @property {(outcome: { reply: any, ack: number, waitError: any }) => void} resolve
 * @property {(err: any) => void} reject
 */

/**
 * Create the replicated writer of one store.
 *
 * @param {import('../redis/index.js').RedisClient} client
 * @param {{ minReplicas: number, timeoutMs: number, onConnectionError?: (error: any) => void }} options -
 *   `onConnectionError` reports an error of the writer's own connections,
 *   once per failure streak
 */
export function createReplicatedWriter(client, { minReplicas, timeoutMs, onConnectionError = reportClientError }) {
	keepClientCommandDataOutOfErrors(client);
	const shared = client.redis;
	const onCluster = isCluster(shared);
	const maxAttempts = onCluster && Number.isInteger(shared.options?.maxRedirections) && shared.options.maxRedirections > 0
		? shared.options.maxRedirections
		: DEFAULT_MAX_REDIRECTIONS;

	// The own connection waits for a WAIT reply longer than the WAIT itself
	// can take, also when the socket is idle for the whole of it, and never
	// resends a command on its own after a reconnect: a WAIT resent without
	// the writes in front of it would count nothing, or answer for the wrong
	// command.
	const deadline = timeoutMs + WAIT_DEADLINE_MARGIN_MS;
	/** @type {Record<string, unknown>} */
	const inherited = onCluster ? shared.options?.redisOptions : shared.options;
	const reconnect = inherited?.reconnectOnError;
	const connectionOptions = {
		commandTimeout: deadline,
		autoResendUnfulfilledCommands: false,
		// In ioredis 2 reconnects AND repeats the command. Keep the requested
		// reconnect, including ordinary 1/true results, and drop only the repeat.
		reconnectOnError: typeof reconnect === 'function' ? function (error) {
			const action = reconnect.call(this, error);
			return action === 2 ? 1 : action;
		} : null
	};
	if (onCluster) connectionOptions.Connector = tlsConnector(inherited ?? {});
	const socketTimeout = inherited?.socketTimeout;
	if (typeof socketTimeout === 'number' && socketTimeout > 0 && socketTimeout < deadline) connectionOptions.socketTimeout = deadline;

	/** @type {any} */
	let own = null;
	let unwatch;
	let destroyed = false;
	let connectionFailing = false;
	/** @type {Map<string, any>} host:port -> connection for ASK redirects to that node */
	const askConnections = new Map();
	/** @type {Map<any, number>} connection -> its pipelines without a reply */
	const inFlight = new Map();
	/** Connections given up, open until their last pipeline has settled. */
	const leaving = new Set();

	// One report per failure streak; without a listener ioredis prints its
	// own unindexed line with the connection error unredacted.
	/** @param {any} error */
	function reportConnectionError(error) {
		if (connectionFailing) return;
		connectionFailing = true;
		onConnectionError(error);
	}

	function connectionReady() {
		connectionFailing = false;
	}

	function releaseConnection(conn) {
		conn.removeListener?.('error', reportConnectionError);
		conn.removeListener?.('ready', connectionReady);
		if (onCluster) conn.removeListener?.('-node', forgetPrimary);
		// A late socket error after teardown must have a listener without
		// retaining the writer through its old connection callbacks.
		if (conn.listenerCount?.('error') === 0) conn.on('error', ignoreClosedError);
		if (conn.status !== 'end') closeConnection(conn);
	}

	// Closing a connection fails what it still carries, so it stays open for
	// that. Every pipeline settles within the command deadline.
	function leaveConnection(conn) {
		if (inFlight.has(conn)) leaving.add(conn);
		else releaseConnection(conn);
	}

	function leaveAskConnections() {
		for (const conn of askConnections.values()) leaveConnection(conn);
		askConnections.clear();
	}

	/**
	 * A driver deadline only settles the command promise. Redis may still be
	 * executing WAIT and would hold subsequent writes on that socket, and the
	 * write given up must not arrive behind the next one.
	 */
	async function retireWriterConnection(conn, pipe) {
		if (isCluster(conn)) {
			// Only this node's connection goes. A fresh Cluster would hold up
			// the writes to every other node until it has a slot map.
			const node = nodeCarrying(conn, pipe);
			if (node) {
				resetSocket(node.stream);
				closeConnection(node);
			}
			// The slot map brings the node back, or names its successor.
			if (!await refreshSlots(conn, null) || own !== conn) return;
			// No other node answered: start over from the startup nodes.
		} else resetSocket(conn.stream);
		if (own === conn) {
			own = null;
			leaveAskConnections();
		} else {
			for (const [address, target] of askConnections) {
				if (target === conn) { askConnections.delete(address); break; }
			}
		}
		leaveConnection(conn);
	}

	// A Cluster's node connections take their options from its `redisOptions`,
	// which a duplicate made through the client wrapper inherits unchanged, so
	// the writer duplicates the Cluster itself with node options of its own and
	// closes that connection when the client it came from ends.
	function closeOwned() {
		unwatch?.();
		unwatch = null;
		const error = destroyed ? stoppedError() : new ConnectionError('redis', 'client is shut down');
		for (const group of groups.values()) {
			for (const write of group.queue) write.reject(error);
			group.queue.length = 0;
			for (const write of group.active ?? []) {
				// A redirect or script reload can still complete after reconnect.
				write.cancelled = true;
				write.reject(error);
			}
		}
		groups.clear();
		const open = [...leaving, ...askConnections.values()];
		if (own) open.push(own);
		own = null;
		leaving.clear();
		askConnections.clear();
		for (const conn of open) releaseConnection(conn);
	}

	function stoppedError() {
		return new ConnectionError('redis', 'replicated writer is destroyed');
	}

	function connection() {
		if (destroyed) throw stoppedError();
		if (writesClosed(shared)) throw new ConnectionError('redis', 'client is shut down');
		if (own === null || writesClosed(own)) {
			let conn;
			if (onCluster) {
				leaveAskConnections();
				// ioredis can redirect a single EVAL out of its pipeline. Its
				// original WAIT would then confirm the wrong master's offset.
				// Handle redirects here by resending the write and WAIT together.
				// Never repeat an ambiguous non-idempotent write after a disconnect.
				conn = shared.duplicate([], {
					maxRedirections: 0,
					retryDelayOnFailover: 0,
					retryDelayOnClusterDown: 0,
					// ioredis asks a random master whether the Cluster is ready
					// and sends nothing until it answers. One that hangs would
					// hold up the writes to all others, and the client this one
					// comes from has asked already.
					...(shared.status === 'ready' && { enableReadyCheck: false }),
					redisOptions: { ...shared.options?.redisOptions, ...connectionOptions }
				});
				sentByPrimary.clear();
				conn.on('-node', forgetPrimary);
				conn.on('+node', resetOnSocketDeadline);
			} else {
				conn = client.duplicate(connectionOptions);
				resetOnSocketDeadline(conn);
			}
			unwatch ??= watchWriterShutdown(shared, closeOwned);
			// A client the application built may open the duplicate itself.
			keepCommandDataOutOfErrors(conn);
			conn.on('error', reportConnectionError);
			conn.on('ready', connectionReady);
			own = conn;
		}
		return own;
	}

	// A script known to one primary may be cold on another. Guessing EVALSHA
	// there would retry a NOSCRIPT behind later writes in the same pipeline.
	/** @type {Set<string>} */
	const standaloneScripts = new Set();
	/** @type {Map<string | number, Set<string>>} */
	const sentByPrimary = new Map();

	function forgetPrimary(node) {
		sentByPrimary.delete(node.options.host + ':' + node.options.port);
	}

	function scriptsFor(conn, slot) {
		if (!onCluster) return standaloneScripts;
		// The duplicate discovers its slots during the first pipeline. Clients
		// without a slot map can only share a digest within the same slot.
		const primary = Array.isArray(conn.slots) ? conn.slots[slot]?.[0] : slot;
		if (primary === undefined) return null;
		let scripts = sentByPrimary.get(primary);
		if (!scripts) sentByPrimary.set(primary, scripts = new Set());
		return scripts;
	}

	/** @type {Map<string, { busy: boolean, retained: number, queue: PendingWrite[], active: PendingWrite[] | null }>} */
	const groups = new Map();
	let outstanding = 0, retainedBytes = 0;

	/** The key prefix the Cluster client adds, which its node connections may not. */
	function clusterPrefix(conn) {
		return typeof conn.options?.keyPrefix === 'string' ? conn.options.keyPrefix : '';
	}

	/**
	 * The node a key's pipeline goes to: the owner allocation the client's
	 * slot map names, or the slot itself while the map does not name one.
	 * @param {any} conn
	 * @param {number} slot
	 */
	function groupOf(conn, slot) {
		if (!onCluster) return '';
		const owners = Array.isArray(conn.slots) ? conn.slots[slot] : undefined;
		return Array.isArray(owners) && owners.length > 0 ? owners.join(';') : 'slot:' + slot;
	}

	/**
	 * @param {PendingWrite} write
	 * @param {boolean} [first] - queue ahead of the writes waiting already
	 */
	function enqueue(write, first = false) {
		if (write.cancelled) return;
		if (destroyed) { write.reject(stoppedError()); return; }
		let id;
		try {
			id = write.ask !== null ? 'ask:' + write.ask : groupOf(connection(), write.slot);
		} catch (err) {
			write.reject(err);
			return;
		}
		let group = groups.get(id);
		if (!group) {
			group = { busy: false, retained: 0, queue: [], active: null };
			groups.set(id, group);
		}
		if (group !== write.owner) {
			if (group.retained >= MAX_WRITES_PER_OWNER) {
				write.reject(capacityError());
				return;
			}
			if (write.owner) write.owner.retained--;
			group.retained++;
			write.owner = group;
		}
		if (first) group.queue.unshift(write);
		else group.queue.push(write);
		if (!group.busy) {
			// Start at the end of the turn, so the writes of one turn share
			// the first pipeline instead of the first going out alone.
			group.busy = true;
			microtask(() => drain(id, group));
		}
	}

	/**
	 * @param {string} id
	 * @param {{ busy: boolean, retained: number, queue: PendingWrite[], active: PendingWrite[] | null }} group
	 */
	async function drain(id, group) {
		try {
			while (group.queue.length > 0) {
				const batch = id.startsWith('ask:') ? group.queue.splice(0, 1) : group.queue.splice(0, MAX_WRITES_PER_PIPELINE);
				group.active = batch;
				try {
					await flush(batch);
				} catch (err) {
					for (const write of batch) write.reject(err);
				} finally {
					group.active = null;
				}
			}
		} finally {
			group.busy = false;
			if (group.queue.length === 0 && groups.get(id) === group) groups.delete(id);
		}
	}

	/**
	 * The connection to the node an ASK redirect names, and the key prefix to
	 * add, or null while the Cluster client knows no node to copy options from.
	 * The node may own no slot yet (a master being added), so it need not be
	 * in the client's node list: the connection is a copy of one of the
	 * client's node connections with the redirect's address and no key prefix
	 * of its own, opened once per address and closed with the store's
	 * connection.
	 * @param {any} conn
	 * @param {string} address - host:port as the redirect named it
	 */
	function askTarget(conn, address) {
		const natMap = conn.options?.natMap;
		const mapped = typeof natMap === 'function' ? natMap(address) : (natMap && typeof natMap === 'object' ? natMap[address] : null);
		const split = address.lastIndexOf(':');
		let host = mapped ? mapped.host : address.slice(0, split);
		if (typeof host === 'string' && host.startsWith('[') && host.endsWith(']')) host = host.slice(1, -1);
		const port = Number(mapped ? mapped.port : address.slice(split + 1));
		if (!host || !Number.isInteger(port) || port < 1 || port > 65535) return null;
		const key = host + ':' + port;
		let node = askConnections.get(key);
		if (node === undefined || node.status === 'end') {
			if (node) releaseConnection(node);
			const template = typeof conn.nodes === 'function' ? conn.nodes('master')[0] : undefined;
			if (!template || typeof template.duplicate !== 'function') return null;
			// Redirects can outlive a slot migration. Bound idle sockets without
			// disconnecting a pipeline awaiting its replication reply.
			if (node === undefined && askConnections.size >= MAX_ASK_CONNECTIONS) {
				let freed = false;
				for (const [address, idle] of askConnections) {
					if (inFlight.has(idle)) continue;
					askConnections.delete(address);
					releaseConnection(idle);
					freed = true;
					break;
				}
				if (!freed) throw capacityError();
			}
			node = template.duplicate({ host, port, keyPrefix: '' });
			keepCommandDataOutOfErrors(node);
			resetOnSocketDeadline(node);
			node.on('error', reportConnectionError);
			node.on('ready', connectionReady);
		}
		// Map iteration visits the least recently used idle target first.
		askConnections.delete(key);
		askConnections.set(key, node);
		return { node, prefix: clusterPrefix(conn) };
	}

	/**
	 * Send one pipeline: the writes, then the WAIT. Settles every write of the
	 * batch, now or by queueing it again; never throws.
	 * @param {PendingWrite[]} batch
	 */
	async function flush(batch) {
		let results;
		let conn;
		let transport;
		let pipe;
		let sent = false;
		let scripts;
		let retired;
		try {
			conn = connection();
			transport = conn;
			let prefix = '';
			const ask = batch[0].ask;
			if (ask !== null) {
				// A slot being imported: the importing node answers only a
				// command right behind ASKING, on its own connection, and the
				// WAIT follows on that same connection. Keep the original command
				// for this single write without warming the source's script cache.
				const target = askTarget(conn, ask);
				batch[0].ask = null;
				if (target === null) {
					await refreshSlots(conn, null);
					enqueue(batch[0], true);
					return;
				}
				transport = target.node;
				pipe = transport.pipeline();
				pipe.asking();
				prefix = target.prefix;
			} else {
				pipe = conn.pipeline();
				scripts = scriptsFor(conn, batch[0].slot);
			}
			for (const write of batch) {
				const keys = prefix === '' ? write.keys : write.keys.map((k) => prefix + k);
				if (ask === null && !scripts?.has(write.script)) write.body = true;
				if (write.body) pipe.eval(write.script, keys.length, ...keys, ...write.args);
				else pipe.evalsha(digest(write.script), keys.length, ...keys, ...write.args);
				if (write.follow) followQueued(pipe, write.follow);
			}
			pipe.wait(minReplicas, timeoutMs);
			inFlight.set(transport, (inFlight.get(transport) ?? 0) + 1);
			sent = true;
			results = await pipe.exec();
			if (batch[0].cancelled) return;
			if (!Array.isArray(results)) throw new Error('the pipeline returned no replies');
			if (commandDeadline(results.at(-1)?.[0])) retired = retireWriterConnection(transport, pipe);
			if (ask !== null) results = results.slice(1);
			else if (!scripts) scripts = scriptsFor(conn, batch[0].slot);
		} catch (err) {
			if (batch[0].cancelled) return;
			if (sent && commandDeadline(err)) retired = retireWriterConnection(transport, pipe);
			// The slot map moved between grouping and sending; nothing was
			// written, so group each write again on the new map.
			if (onCluster && batch.length > 1 && messageOf(err) === SPLIT_PIPELINE) {
				for (let i = batch.length - 1; i >= 0; i--) {
					const write = batch[i];
					write.follow?.refused();
					if (++write.attempts < maxAttempts) enqueue(write, true);
					else write.reject(err);
				}
				return;
			}
			for (const write of batch) write.reject(err);
			await retired;
			return;
		} finally {
			if (sent) {
				const remaining = inFlight.get(transport) - 1;
				if (remaining) inFlight.set(transport, remaining);
				else {
					inFlight.delete(transport);
					if (leaving.delete(transport)) releaseConnection(transport);
				}
			}
		}
		const waitReply = results[batch.length];
		const waitError = waitReply ? waitReply[0] : new Error('the pipeline returned no WAIT reply');
		const ack = waitReply && !waitReply[0] ? Number(waitReply[1]) : 0;
		/** @type {PendingWrite[]} */
		const again = [];
		let moved = null;
		for (let i = 0; i < batch.length; i++) {
			const write = batch[i];
			const [err, reply] = results[i] ?? [new Error('the pipeline returned no reply for a write'), undefined];
			if (!err) {
				if (write.body) scripts?.add(write.script);
				write.resolve({ reply, ack, waitError: waitError ?? null });
				continue;
			}
			const message = messageOf(err);
			if (!write.body && message.startsWith('NOSCRIPT')) {
				scripts?.delete(write.script);
				write.follow?.refused();
				write.body = true;
				again.push(write);
				continue;
			}
			if (onCluster && REDIRECT.test(message) && ++write.attempts < maxAttempts) {
				write.follow?.refused();
				if (message.startsWith('ASK ')) write.ask = message.split(' ')[2] ?? null;
				else moved = moved ?? err;
				again.push(write);
				continue;
			}
			write.reject(err);
		}
		if (moved !== null) {
			try {
				await refreshSlots(conn, moved);
			} catch {
				// A failed refresh leaves the old map; the resend redirects again.
			}
		}
		if (retired) await retired;
		for (let i = again.length - 1; i >= 0; i--) enqueue(again[i], true);
	}

	return {
		destroy() {
			if (destroyed) return;
			destroyed = true;
			closeOwned();
		},

		/**
		 * Run one store script with a WAIT behind it, and report it to the
		 * breaker once: a script that did not answer, or a WAIT that failed
		 * behind a write, is a failure, anything else a success. Rejects with
		 * the script's failure; resolves the reply and the WAIT outcome for
		 * {@link confirm}.
		 *
		 * @param {import('./breaker.js').CircuitBreaker | undefined} b
		 * @param {string} script
		 * @param {string[]} keys - one slot, as a Lua script on a Cluster needs
		 * @param {Array<string | number>} args
		 * @param {(reply: any) => boolean} wrote - whether a reply means the script wrote
		 * @param {import('./script-write.js').ScriptWrite} [follow] - judges a failure of this call
		 * @returns {Promise<ReplicatedOutcome>}
		 */
		async run(b, script, keys, args, wrote, follow) {
			if (destroyed) throw stoppedError();
			const cancelProbe = guardBreaker(b);
			const bytes = argumentBytes(keys) + argumentBytes(args);
			// Preserve an individually valid large write on an idle store, but it
			// cannot accumulate any backlog. Scripts are shared module constants.
			if (outstanding >= MAX_REDIS_QUEUED_COMMANDS || (outstanding > 0 && retainedBytes + bytes > MAX_RETAINED_BYTES)) {
				cancelProbe();
				throw capacityError();
			}
			outstanding++;
			retainedBytes += bytes;
			let write, outcome;
			try {
				// Keys on more than one slot are refused for this write alone,
				// as the server would refuse the script, rather than letting the
				// client refuse the whole pipeline it would share.
				let slot = 0;
				if (onCluster) {
					const prefix = clusterPrefix(shared);
					slot = keySlot(prefix + keys[0]);
					for (let i = 1; i < keys.length; i++) {
						if (keySlot(prefix + keys[i]) !== slot) throw new Error("CROSSSLOT Keys in request don't hash to the same slot");
					}
				}
				outcome = await new Promise((resolve, reject) => {
					write = { script, keys, slot, args, body: false, attempts: 0, ask: null, owner: null, follow, resolve, reject };
					enqueue(write);
				});
			} catch (err) {
				if (destroyed || err?.code === REPLICATION_CAPACITY) cancelProbe();
				else admittedBreaker(b, cancelProbe)?.failure(err);
				throw withoutCommandData(err);
			} finally {
				if (write?.owner) write.owner.retained--;
				outstanding--;
				retainedBytes -= bytes;
			}
			const didWrite = wrote(outcome.reply);
			if (didWrite && outcome.waitError) admittedBreaker(b, cancelProbe)?.failure(outcome.waitError);
			else admittedBreaker(b, cancelProbe)?.success();
			return { reply: outcome.reply, ack: outcome.ack, waitError: outcome.waitError, wrote: didWrite };
		},

		/**
		 * Throw unless the WAIT behind the write confirmed it: the WAIT's own
		 * failure (without the command's arguments), fewer than `minReplicas`
		 * acknowledgements as `ReplicationTimeoutError`.
		 *
		 * @param {ReplicatedOutcome} outcome
		 * @param {{ inc(): void } | null | undefined} mReplications
		 * @param {{ inc(): void } | null | undefined} mReplicationTimeouts
		 */
		confirm(outcome, mReplications, mReplicationTimeouts) {
			if (outcome.waitError) throw withoutCommandData(outcome.waitError);
			if (!(outcome.ack >= minReplicas)) {
				mReplicationTimeouts?.inc();
				throw new ReplicationTimeoutError(outcome.ack, minReplicas, timeoutMs);
			}
			mReplications?.inc();
		}
	};
}

/**
 * The node connection of a Cluster that holds `pipe`, sent or not. ioredis
 * keeps a command that missed its deadline in the queue of its connection.
 * @param {any} cluster
 * @param {any} pipe
 */
function nodeCarrying(cluster, pipe) {
	const last = pipe._queue?.at(-1);
	return cluster.nodes().find((node) => [node.commandQueue, node.offlineQueue]
		.some((queue) => queue?.toArray().some((entry) => entry.command === last)));
}

/**
 * Refresh a Cluster client's slot map; wait briefly first unless the slot has
 * moved for good (MOVED).
 * @param {any} cluster
 * @param {any} err - the redirect, or null for a node this client has no connection to
 * @returns {Promise<any>} the error when no node answered
 */
async function refreshSlots(cluster, err) {
	if (!/^MOVED\b/.test(messageOf(err))) await new Promise((resolve) => setTimer(resolve, MOVING_SLOT_RETRY_MS));
	if (typeof cluster.refreshSlotsCache === 'function') {
		return new Promise((resolve) => cluster.refreshSlotsCache(resolve));
	}
}
